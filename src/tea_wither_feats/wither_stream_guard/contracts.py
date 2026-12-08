"""防未来做青成茶标签穿越时间护栏契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

FUTURE_LABEL_FIELDS: frozenset[str] = frozenset(
    {"post_ferment_score", "cupping_aroma_label", "finished_tea_grade", "final_roast_score"}
)


@dataclass(frozen=True)
class GuardedTroughEvent:
    """经过 cutoff_ts 严格截断并清除未来标签后的萎凋槽事件。"""

    trough_id: str
    room_id: str
    cultivar: str
    schema_version: str
    event_utc: str
    event_epoch: int
    raw_fields: dict[str, Any]
    quality_target: int
    stripped_future_fields: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class StrippedFutureEvent:
    """越过截止时刻而被隔离的未来时间观测记录。"""

    trough_id: str
    event_utc: str
    cutoff_utc: str
    reason_code: str
    detail: str


@dataclass(frozen=True)
class GuardedStreamResult:
    """流护栏截断输出：合规历史事件与被拦截未来事件。"""

    batch_id: str
    cutoff_utc: str
    cutoff_epoch: int
    admitted: tuple[GuardedTroughEvent, ...]
    blocked_future: tuple[StrippedFutureEvent, ...] = field(default_factory=tuple)
    dag_order: tuple[str, ...] = field(default_factory=tuple)
