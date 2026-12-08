"""v1/v2/v3 萎凋契约字段桥接、Magnus 露点差派生及失水率分箱服务。"""

from __future__ import annotations

import math
from bisect import bisect_right
from typing import Any, Iterable

from ..tea_feat_vault.contracts import WitherFeatureContract
from ..wither_journal_db import WitherJournalDB, canonical_contract_hash
from ..wither_stream_guard.contracts import GuardedTroughEvent
from .contracts import (
    BRIDGED_FEATURE_NAMES,
    V1_FIELD_ALIASES,
    BridgedSchemaBatch,
    BridgedTroughRecord,
)


class LeafSchemaBridgeService:
    """兼容历史 v1 传感字段并按当前契约分箱规则生成标准萎凋中间特征。"""

    STAGE_CACHE_KEY = "leaf_schema_bridge"

    def __init__(self, db: WitherJournalDB | None = None) -> None:
        self.db = db

    @staticmethod
    def _coerce_sensor_float(raw: Any) -> float | None:
        if raw is None or isinstance(raw, bool):
            return None
        try:
            val = float(raw)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(val) or val <= -900.0:
            return None
        return val

    @staticmethod
    def compute_dewpoint_spread(temp_c: float | None, humidity_pct: float | None) -> float | None:
        """按 Magnus-Tetens 近似公式计算萎凋槽空气温度与露点温度差。"""
        if temp_c is None or humidity_pct is None:
            return None
        if humidity_pct <= 1.0 or humidity_pct > 100.0 or temp_c < -30.0 or temp_c > 75.0:
            return None
        a = 17.27
        b = 237.7
        gamma = (a * temp_c) / (b + temp_c) + math.log(humidity_pct / 100.0)
        denom = a - gamma
        if abs(denom) < 1e-9:
            return None
        dewpoint = (b * gamma) / denom
        return round(temp_c - dewpoint, 6)

    @staticmethod
    def assign_moisture_bin(rate: float | None, bins: tuple[float, ...]) -> int | None:
        if rate is None or not bins:
            return None
        if rate < bins[0]:
            return 0
        if rate >= bins[-1]:
            return len(bins) - 2
        idx = bisect_right(bins, rate) - 1
        return max(0, min(len(bins) - 2, idx))

    def bridge_single_event(
        self,
        event: GuardedTroughEvent,
        contract: WitherFeatureContract,
    ) -> BridgedTroughRecord:
        raw = event.raw_fields
        notes: list[str] = []
        values: dict[str, float | None] = {name: None for name in BRIDGED_FEATURE_NAMES}

        # 先尝试标准键，再兼容 v1 别名键
        for std_key in ("trough_temp_c", "rel_humidity_pct", "airflow_mps", "leaf_bed_cm"):
            if std_key in raw:
                values[std_key] = self._coerce_sensor_float(raw.get(std_key))

        if event.schema_version == "v1" or any(alias in raw for alias in V1_FIELD_ALIASES):
            for alias, std_key in V1_FIELD_ALIASES.items():
                if values[std_key] is None and alias in raw:
                    values[std_key] = self._coerce_sensor_float(raw.get(alias))
            notes.append("SCHEMA_V1_BRIDGED")

        # 失水率优先取直报值，否则用鲜叶初始重量与当前重量差推算
        mlr = self._coerce_sensor_float(raw.get("moisture_loss_rate"))
        if mlr is None:
            w0 = self._coerce_sensor_float(raw.get("initial_weight_kg"))
            w1 = self._coerce_sensor_float(raw.get("current_weight_kg"))
            if w0 is not None and w1 is not None and w0 > 0.0 and 0.0 <= w1 <= w0:
                mlr = round((w0 - w1) / w0, 6)
                notes.append("MOISTURE_DERIVED_FROM_WEIGHT")
        values["moisture_loss_rate"] = mlr

        # 露点差若未直报且温湿度有效则在线派生
        dp = self._coerce_sensor_float(raw.get("dewpoint_spread_c"))
        if dp is None:
            dp = self.compute_dewpoint_spread(values["trough_temp_c"], values["rel_humidity_pct"])
        values["dewpoint_spread_c"] = dp

        if event.stripped_future_fields:
            notes.append("FUTURE_LEAK_STRIPPED")

        bin_idx = self.assign_moisture_bin(mlr, contract.moisture_loss_bins)
        return BridgedTroughRecord(
            trough_id=event.trough_id,
            room_id=event.room_id,
            cultivar=event.cultivar,
            source_schema=event.schema_version,
            target_schema=contract.schema_generation,
            event_utc=event.event_utc,
            sensor_values=values,
            moisture_bin_index=bin_idx,
            quality_target=event.quality_target,
            bridge_notes=tuple(notes),
        )

    def bridge_batch(
        self,
        events: Iterable[GuardedTroughEvent],
        contract: WitherFeatureContract,
        config_hash: str,
    ) -> BridgedSchemaBatch:
        ev_list = list(events)
        sig = canonical_contract_hash(
            {
                "config_hash": config_hash,
                "events": [
                    {
                        "trough_id": e.trough_id,
                        "event_utc": e.event_utc,
                        "schema": e.schema_version,
                        "raw": e.raw_fields,
                    }
                    for e in ev_list
                ],
            }
        )
        if self.db is not None:
            cached = self.db.fetch_fresh_stage_cache(self.STAGE_CACHE_KEY, config_hash)
            if cached is not None and cached.get("sig") == sig:
                rebuilt = tuple(
                    BridgedTroughRecord(
                        **{**row, "bridge_notes": tuple(row.get("bridge_notes", ()))}
                    )
                    for row in cached["records"]
                )
                return BridgedSchemaBatch(
                    config_hash=config_hash,
                    target_generation=contract.schema_generation,
                    recomputed=False,
                    records=rebuilt,
                )

        bridged = [self.bridge_single_event(ev, contract) for ev in ev_list]
        if self.db is not None:
            self.db.store_stage_cache(
                self.STAGE_CACHE_KEY,
                config_hash,
                {"sig": sig, "records": [r.to_dict() for r in bridged]},
            )
        return BridgedSchemaBatch(
            config_hash=config_hash,
            target_generation=contract.schema_generation,
            recomputed=True,
            records=tuple(bridged),
        )
