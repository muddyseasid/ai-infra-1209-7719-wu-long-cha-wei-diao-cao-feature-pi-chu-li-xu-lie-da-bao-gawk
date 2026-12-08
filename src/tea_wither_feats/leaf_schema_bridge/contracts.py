"""萎凋槽多版本字段映射与失水率分箱契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

BRIDGED_FEATURE_NAMES: tuple[str, ...] = (
    "trough_temp_c",
    "rel_humidity_pct",
    "airflow_mps",
    "leaf_bed_cm",
    "moisture_loss_rate",
    "dewpoint_spread_c",
)

V1_FIELD_ALIASES: dict[str, str] = {
    "temp_c": "trough_temp_c",
    "humidity_pct": "rel_humidity_pct",
    "fan_mps": "airflow_mps",
    "leaf_depth_cm": "leaf_bed_cm",
}


@dataclass(frozen=True)
class BridgedTroughRecord:
    """统一桥接至当前契约格式的萎凋槽特征中间记录（允许传感器部分缺失供后续兜底）。"""

    trough_id: str
    room_id: str
    cultivar: str
    source_schema: str
    target_schema: str
    event_utc: str
    sensor_values: dict[str, float | None]
    moisture_bin_index: int | None
    quality_target: int
    bridge_notes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "trough_id": self.trough_id,
            "room_id": self.room_id,
            "cultivar": self.cultivar,
            "source_schema": self.source_schema,
            "target_schema": self.target_schema,
            "event_utc": self.event_utc,
            "sensor_values": dict(self.sensor_values),
            "moisture_bin_index": self.moisture_bin_index,
            "quality_target": self.quality_target,
            "bridge_notes": list(self.bridge_notes),
        }


@dataclass(frozen=True)
class BridgedSchemaBatch:
    """契约桥接阶段输出结果与缓存刷新标记。"""

    config_hash: str
    target_generation: str
    recomputed: bool
    records: tuple[BridgedTroughRecord, ...]
