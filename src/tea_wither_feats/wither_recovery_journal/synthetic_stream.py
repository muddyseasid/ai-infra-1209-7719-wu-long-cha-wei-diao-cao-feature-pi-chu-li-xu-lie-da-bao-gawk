"""确定性夜间萎凋遥测流合成器（测试与故障重放共用）。

生成的数据覆盖 v1/v2 契约、多萎凋室与多茶青品种，并固定附带一条越过 ``cutoff_ts``
的未来穿越诱饵，便于在同一输入上对比连续参照跑与断点续跑。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

_ROOMS = ("ROOM-EAST", "ROOM-WEST", "ROOM-NORTH")
_CULTIVARS = ("tieguanyin", "dahongpao", "shuixian")
_START = datetime(2026, 5, 12, 20, 0, 0, tzinfo=timezone.utc)


def synthesize_night_stream(event_count: int, batch_id: str = "synthetic-night") -> dict[str, Any]:
    """生成确定性的多槽多品种夜间遥测流，末尾附一条未来穿越诱饵。"""
    records: list[dict[str, Any]] = []
    for i in range(event_count):
        room = _ROOMS[i % len(_ROOMS)]
        cultivar = _CULTIVARS[i % len(_CULTIVARS)]
        event_utc = (_START + timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%SZ")
        record: dict[str, Any] = {
            "trough_id": f"TRG-{i % 12:02d}",
            "room_id": room,
            "cultivar": cultivar,
            "schema_version": "v2" if i % 2 == 0 else "v1",
            "event_utc": event_utc,
            "trough_temp_c": round(22.0 + (i % 7) * 0.7, 3),
            "rel_humidity_pct": round(60.0 + (i % 9) * 1.8, 3),
            "airflow_mps": round(0.8 + (i % 5) * 0.12, 3),
            "leaf_bed_cm": round(5.5 + (i % 4) * 0.4, 3),
            "moisture_loss_rate": round(0.05 + (i % 10) * 0.012, 4),
            "quality_target": i % 3,
        }
        if record["schema_version"] == "v1":
            # v1 报文使用历史别名与重量推算失水率，覆盖契约桥接路径。
            record.pop("trough_temp_c", None)
            record.pop("rel_humidity_pct", None)
            record.pop("airflow_mps", None)
            record.pop("leaf_bed_cm", None)
            record.pop("moisture_loss_rate", None)
            record.update(
                {
                    "temp_c": round(22.0 + (i % 7) * 0.7, 3),
                    "humidity_pct": round(60.0 + (i % 9) * 1.8, 3),
                    "fan_mps": round(0.8 + (i % 5) * 0.12, 3),
                    "leaf_depth_cm": round(5.5 + (i % 4) * 0.4, 3),
                    "initial_weight_kg": 100.0,
                    "current_weight_kg": round(100.0 * (1.0 - (0.05 + (i % 10) * 0.012)), 4),
                }
            )
        records.append(record)

    records.append(
        {
            "trough_id": "TRG-FUTURE",
            "room_id": "ROOM-EAST",
            "cultivar": "tieguanyin",
            "schema_version": "v2",
            "event_utc": "2026-05-13T08:00:00Z",
            "trough_temp_c": 30.0,
            "rel_humidity_pct": 55.0,
            "airflow_mps": 1.5,
            "leaf_bed_cm": 6.0,
            "moisture_loss_rate": 0.22,
            "post_ferment_score": 99.0,
            "quality_target": 1,
        }
    )
    return {
        "batch_id": batch_id,
        "cutoff_utc": "2026-05-13T06:00:00Z",
        "records": records,
    }
