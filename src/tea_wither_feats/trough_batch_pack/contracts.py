"""推荐模型输入特征帧打包契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class PackedFeatureFrame:
    """单个萎凋槽的最终推荐模型输入特征帧。"""

    trough_id: str
    room_id: str
    cultivar: str
    event_utc: str
    contract_revision: int
    config_hash: str
    normalized_vector: dict[str, float]
    wither_drive_index: float
    moisture_bin_index: int
    highest_fallback_tier: str
    probe_confidence: float
    ood_probe_alert: bool
    quality_target: int
    diagnostic_codes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "trough_id": self.trough_id,
            "room_id": self.room_id,
            "cultivar": self.cultivar,
            "event_utc": self.event_utc,
            "contract_revision": self.contract_revision,
            "config_hash": self.config_hash,
            "normalized_vector": {k: round(v, 8) for k, v in self.normalized_vector.items()},
            "wither_drive_index": round(self.wither_drive_index, 8),
            "moisture_bin_index": self.moisture_bin_index,
            "highest_fallback_tier": self.highest_fallback_tier,
            "probe_confidence": round(self.probe_confidence, 6),
            "ood_probe_alert": self.ood_probe_alert,
            "quality_target": self.quality_target,
            "diagnostic_codes": list(self.diagnostic_codes),
        }


@dataclass(frozen=True)
class TroughFeatureBundle:
    """多槽位特征帧打包输出集合。"""

    batch_id: str
    config_hash: str
    frames: tuple[PackedFeatureFrame, ...]
    invariant_verified: bool = True
