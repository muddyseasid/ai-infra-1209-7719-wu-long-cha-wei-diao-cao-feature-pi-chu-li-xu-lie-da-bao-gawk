"""温湿探头多路兜底级别与修复后读数契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

FALLBACK_L1_LIVE = "L1_PRIMARY_LIVE"
FALLBACK_L2_NEIGHBOR = "L2_NEIGHBOR_INTERP"
FALLBACK_L3_BASELINE = "L3_CULTIVAR_BASELINE"


@dataclass(frozen=True)
class ResolvedTroughSensors:
    """经过三级探头兜底与 OOD 漂移检测后的单萎凋槽完整特征数值。"""

    trough_id: str
    room_id: str
    cultivar: str
    source_schema: str
    event_utc: str
    resolved_values: dict[str, float]
    fallback_levels: dict[str, str]
    highest_fallback_tier: str
    probe_confidence: float
    ood_probe_alert: bool
    moisture_bin_index: int
    quality_target: int
    diagnostic_codes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "trough_id": self.trough_id,
            "room_id": self.room_id,
            "cultivar": self.cultivar,
            "source_schema": self.source_schema,
            "event_utc": self.event_utc,
            "resolved_values": {k: round(v, 6) for k, v in self.resolved_values.items()},
            "fallback_levels": dict(self.fallback_levels),
            "highest_fallback_tier": self.highest_fallback_tier,
            "probe_confidence": round(self.probe_confidence, 6),
            "ood_probe_alert": self.ood_probe_alert,
            "moisture_bin_index": self.moisture_bin_index,
            "quality_target": self.quality_target,
            "diagnostic_codes": list(self.diagnostic_codes),
        }


@dataclass(frozen=True)
class MuxedTroughBatch:
    """探头多路选择器阶段批次结果。"""

    config_hash: str
    recomputed: bool
    items: tuple[ResolvedTroughSensors, ...]
    outage_count: int
    ood_alert_count: int
