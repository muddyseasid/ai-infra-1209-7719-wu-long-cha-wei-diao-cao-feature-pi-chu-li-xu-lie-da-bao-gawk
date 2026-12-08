"""温湿探头三级兜底服务：物理界限检查、自由能 OOD 漂移检测、同室邻槽插值与品种基线回退。"""

from __future__ import annotations

import math
from bisect import bisect_right
from typing import Iterable

from ..dewpoint_welford_stat.contracts import CultivarBaselineBook
from ..leaf_schema_bridge.contracts import BRIDGED_FEATURE_NAMES, BridgedTroughRecord
from ..tea_feat_vault.contracts import WitherFeatureContract
from ..wither_journal_db import WitherJournalDB, canonical_contract_hash
from .contracts import (
    FALLBACK_L1_LIVE,
    FALLBACK_L2_NEIGHBOR,
    FALLBACK_L3_BASELINE,
    MuxedTroughBatch,
    ResolvedTroughSensors,
)


class ProbeOutageMuxService:
    """对萎凋槽缺失或飘移探头依次执行 L1实时 -> L2同室邻槽 -> L3品种基线兜底。"""

    STAGE_CACHE_KEY = "probe_outage_mux"

    def __init__(self, db: WitherJournalDB | None = None) -> None:
        self.db = db

    @staticmethod
    def _within_physical_bounds(
        key: str,
        value: float | None,
        contract: WitherFeatureContract,
    ) -> bool:
        if value is None or not math.isfinite(value):
            return False
        if key == "trough_temp_c":
            lo, hi = contract.temp_bounds_c
            return lo <= value <= hi
        if key == "rel_humidity_pct":
            lo, hi = contract.humidity_bounds_pct
            return lo <= value <= hi
        if key == "airflow_mps":
            lo, hi = contract.airflow_bounds_mps
            return lo <= value <= hi
        if key == "leaf_bed_cm":
            return 0.5 <= value <= 35.0
        if key == "moisture_loss_rate":
            return 0.0 <= value <= 0.65
        if key == "dewpoint_spread_c":
            return -5.0 <= value <= 35.0
        return True

    @staticmethod
    def _derive_dewpoint_if_needed(temp_c: float, humidity_pct: float) -> float:
        a = 17.27
        b = 237.7
        h = max(2.0, min(100.0, humidity_pct))
        gamma = (a * temp_c) / (b + temp_c) + math.log(h / 100.0)
        return round(temp_c - (b * gamma) / (a - gamma), 6)

    @staticmethod
    def _probe_confidence_from_z(max_z: float, temp: float) -> float:
        # 偏离均值越大置信度越低，温度缩放防止假高置信度
        logit = (2.5 - max_z) / max(temp, 1e-4)
        if logit >= 0.0:
            return 1.0 / (1.0 + math.exp(-logit))
        ez = math.exp(logit)
        return ez / (1.0 + ez)

    def resolve_batch(
        self,
        records: Iterable[BridgedTroughRecord],
        contract: WitherFeatureContract,
        baseline_book: CultivarBaselineBook,
        config_hash: str,
    ) -> MuxedTroughBatch:
        rec_list = list(records)
        sig = canonical_contract_hash(
            {
                "config_hash": config_hash,
                "records": [r.to_dict() for r in rec_list],
            }
        )
        if self.db is not None:
            cached = self.db.fetch_fresh_stage_cache(self.STAGE_CACHE_KEY, config_hash)
            if cached is not None and cached.get("sig") == sig:
                items = tuple(
                    ResolvedTroughSensors(
                        **{**row, "diagnostic_codes": tuple(row.get("diagnostic_codes", ()))}
                    )
                    for row in cached["items"]
                )
                return MuxedTroughBatch(
                    config_hash=config_hash,
                    recomputed=False,
                    items=items,
                    outage_count=int(cached["outage_count"]),
                    ood_alert_count=int(cached["ood_alert_count"]),
                )

        # 第一遍：收集每个萎凋室健康探头读数池，供 L2 同室邻槽均值插值使用
        room_healthy_pools: dict[str, dict[str, list[float]]] = {}
        for rec in rec_list:
            stats = baseline_book.stats_for_cultivar(rec.cultivar)
            for key in BRIDGED_FEATURE_NAMES:
                val = rec.sensor_values.get(key)
                if not self._within_physical_bounds(key, val, contract):
                    continue
                z_abs = abs(float(val) - stats[key].running_mean) / stats[key].std_with_eps(
                    contract.welford_eps
                )
                if z_abs <= contract.probe_ood_z_limit:
                    room_healthy_pools.setdefault(rec.room_id, {}).setdefault(key, []).append(float(val))

        resolved_items: list[ResolvedTroughSensors] = []
        outage_count = 0
        ood_alert_count = 0

        for rec in rec_list:
            stats = baseline_book.stats_for_cultivar(rec.cultivar)
            resolved: dict[str, float] = {}
            tiers: dict[str, str] = {}
            diag: list[str] = list(rec.bridge_notes)
            max_raw_z = 0.0
            ood_hit = False

            for key in BRIDGED_FEATURE_NAMES:
                if key == "dewpoint_spread_c":
                    continue
                raw_val = rec.sensor_values.get(key)
                in_bounds = self._within_physical_bounds(key, raw_val, contract)
                z_dev = 0.0
                if in_bounds and raw_val is not None:
                    z_dev = abs(float(raw_val) - stats[key].running_mean) / stats[key].std_with_eps(
                        contract.welford_eps
                    )
                    max_raw_z = max(max_raw_z, z_dev)

                if in_bounds and raw_val is not None and z_dev <= contract.probe_ood_z_limit:
                    resolved[key] = float(raw_val)
                    tiers[key] = FALLBACK_L1_LIVE
                else:
                    if raw_val is not None and (not in_bounds or z_dev > contract.probe_ood_z_limit):
                        ood_hit = True
                    neighbors = room_healthy_pools.get(rec.room_id, {}).get(key, [])
                    if neighbors:
                        resolved[key] = sum(neighbors) / float(len(neighbors))
                        tiers[key] = FALLBACK_L2_NEIGHBOR
                    else:
                        resolved[key] = stats[key].running_mean
                        tiers[key] = FALLBACK_L3_BASELINE

            # 根据补全后的温度与湿度决定露点差，确保物理一致
            raw_dp = rec.sensor_values.get("dewpoint_spread_c")
            dp_bounds = self._within_physical_bounds("dewpoint_spread_c", raw_dp, contract)
            if (
                tiers["trough_temp_c"] == FALLBACK_L1_LIVE
                and tiers["rel_humidity_pct"] == FALLBACK_L1_LIVE
                and dp_bounds
                and raw_dp is not None
            ):
                resolved["dewpoint_spread_c"] = float(raw_dp)
                tiers["dewpoint_spread_c"] = FALLBACK_L1_LIVE
            else:
                resolved["dewpoint_spread_c"] = self._derive_dewpoint_if_needed(
                    resolved["trough_temp_c"], resolved["rel_humidity_pct"]
                )
                tiers["dewpoint_spread_c"] = (
                    FALLBACK_L3_BASELINE
                    if FALLBACK_L3_BASELINE in (tiers["trough_temp_c"], tiers["rel_humidity_pct"])
                    else FALLBACK_L2_NEIGHBOR
                )

            tier_rank = {FALLBACK_L1_LIVE: 1, FALLBACK_L2_NEIGHBOR: 2, FALLBACK_L3_BASELINE: 3}
            highest_tier = max(tiers.values(), key=lambda t: tier_rank[t])
            if highest_tier != FALLBACK_L1_LIVE:
                outage_count += 1
                if highest_tier not in diag:
                    diag.append(highest_tier)
            if ood_hit:
                ood_alert_count += 1
                if "OOD_PROBE_ALERT" not in diag:
                    diag.append("OOD_PROBE_ALERT")

            mlr_val = resolved["moisture_loss_rate"]
            bins = contract.moisture_loss_bins
            if mlr_val < bins[0]:
                bin_idx = 0
            elif mlr_val >= bins[-1]:
                bin_idx = len(bins) - 2
            else:
                bin_idx = max(0, min(len(bins) - 2, bisect_right(bins, mlr_val) - 1))

            conf = self._probe_confidence_from_z(max_raw_z, contract.probe_confidence_temp)
            if ood_hit:
                conf = min(conf, 0.25)

            resolved_items.append(
                ResolvedTroughSensors(
                    trough_id=rec.trough_id,
                    room_id=rec.room_id,
                    cultivar=rec.cultivar,
                    source_schema=rec.source_schema,
                    event_utc=rec.event_utc,
                    resolved_values=resolved,
                    fallback_levels=tiers,
                    highest_fallback_tier=highest_tier,
                    probe_confidence=conf,
                    ood_probe_alert=ood_hit,
                    moisture_bin_index=bin_idx,
                    quality_target=rec.quality_target,
                    diagnostic_codes=tuple(diag),
                )
            )

        if self.db is not None:
            self.db.store_stage_cache(
                self.STAGE_CACHE_KEY,
                config_hash,
                {
                    "sig": sig,
                    "outage_count": outage_count,
                    "ood_alert_count": ood_alert_count,
                    "items": [it.to_dict() for it in resolved_items],
                },
            )

        return MuxedTroughBatch(
            config_hash=config_hash,
            recomputed=True,
            items=tuple(resolved_items),
            outage_count=outage_count,
            ood_alert_count=ood_alert_count,
        )
