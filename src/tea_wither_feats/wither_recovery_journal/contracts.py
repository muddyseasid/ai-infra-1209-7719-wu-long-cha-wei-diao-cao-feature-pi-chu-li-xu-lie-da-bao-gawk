"""断点续跑存档、露点汇总与对齐核验的数据契约。

设计约束（对应清晨做青前的崩溃恢复需求）：

* ``CheckpointDocument`` 是单次落盘的完整存档单元，写入走临时文件 + ``os.replace``
  原子替换，掉电只会留下上一版完整存档，绝不可能出现半写存档被当真相读取。
* ``SegmentArchiveEntry`` 以 Welford 三元组 ``(n, mean, m2)`` 表达已落盘槽段的归约态，
  段间通过 Chan/Welford 并行合并公式拼接，合并结果与单趟全程递推仅存在浮点舍入级差异。
* ``FrameAlignmentVerdict`` 是可复查对齐单的一行：逐槽、逐特征维度比对续跑与参照值，
  显式给出最大偏差与容差判定，不允许只给“看起来一致”的结论。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

# 存档结构演进时单调递增；恢复侧只接受同一主版本，拒绝跨版本误读。
CHECKPOINT_FORMAT_VERSION = 1

# 特征帧逐位对齐容差：与 trough_batch_pack 批不变式保持同一数量级，
# 覆盖 Welford 分段合并与全程递推之间的浮点舍入差异。
FRAME_ALIGNMENT_TOLERANCE = 1e-9

# 存档节奏的工程缺省值：每 32 条合规事件落盘一次。
# 该值由 bench 在 1/8/32/128 四档间权衡得出（见 docs/RECOVERY.md 与对齐单）。
DEFAULT_CHECKPOINT_INTERVAL = 32
DEFAULT_RECOVERY_TIME_BUDGET_SEC = 3.0
DEFAULT_MEMORY_BUDGET_MB = 64.0


@dataclass(frozen=True)
class CheckpointCadence:
    """存档节奏策略：按事件条数触发，必要时再叠加墙钟间隔上限。"""

    event_interval: int = DEFAULT_CHECKPOINT_INTERVAL
    max_wall_seconds: float | None = None

    def __post_init__(self) -> None:
        if int(self.event_interval) <= 0:
            raise ValueError("event_interval 必须为正整数")
        if self.max_wall_seconds is not None and float(self.max_wall_seconds) <= 0.0:
            raise ValueError("max_wall_seconds 必须为正数")

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_interval": int(self.event_interval),
            "max_wall_seconds": self.max_wall_seconds,
        }


@dataclass(frozen=True)
class StreamChunkSpec:
    """一次故障重放实验的分片规格，用于在实验中模拟夜间掉电点。"""

    chunk_index: int
    start_event_index: int
    end_event_index: int  # 左闭右开
    crash_after_chunk: bool = False

    @property
    def size(self) -> int:
        return self.end_event_index - self.start_event_index

    def to_dict(self) -> dict[str, Any]:
        return {
            "chunk_index": self.chunk_index,
            "start_event_index": self.start_event_index,
            "end_event_index": self.end_event_index,
            "event_count": self.size,
            "crash_after_chunk": self.crash_after_chunk,
        }


@dataclass(frozen=True)
class SegmentArchiveEntry:
    """已落盘槽段的 Welford 归约快照，按 (茶青品种, 特征维度) 组织。"""

    cultivar: str
    feature_key: str
    sample_count: int
    running_mean: float
    sum_sq_dev: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "cultivar": self.cultivar,
            "feature_key": self.feature_key,
            "n": int(self.sample_count),
            "mean": float(self.running_mean),
            "m2": float(self.sum_sq_dev),
        }

    @classmethod
    def from_dict(cls, row: dict[str, Any]) -> "SegmentArchiveEntry":
        return cls(
            cultivar=str(row["cultivar"]),
            feature_key=str(row["feature_key"]),
            sample_count=int(row["n"]),
            running_mean=float(row["mean"]),
            sum_sq_dev=float(row["m2"]),
        )


@dataclass(frozen=True)
class DewpointAggregateSummary:
    """全槽段（含尾段茶青）合并后的露点与六维特征汇总。"""

    sample_count: int
    running_mean: float
    sum_sq_dev: float
    variance: float
    std_with_eps: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "sample_count": int(self.sample_count),
            "running_mean": round(self.running_mean, 12),
            "sum_sq_dev": round(self.sum_sq_dev, 12),
            "variance": round(self.variance, 12),
            "std_with_eps": round(self.std_with_eps, 12),
        }


@dataclass(frozen=True)
class FrameAlignmentVerdict:
    """单槽特征帧续跑值相对连续参照值的对齐核验结论。"""

    trough_id: str
    event_utc: str
    max_abs_delta: float
    max_feature_key: str
    drive_index_delta: float
    within_tolerance: bool
    tolerance: float = FRAME_ALIGNMENT_TOLERANCE

    def to_dict(self) -> dict[str, Any]:
        return {
            "trough_id": self.trough_id,
            "event_utc": self.event_utc,
            "max_abs_delta": float(self.max_abs_delta),
            "max_feature_key": self.max_feature_key,
            "drive_index_delta": float(self.drive_index_delta),
            "within_tolerance": bool(self.within_tolerance),
            "tolerance": float(self.tolerance),
        }


@dataclass(frozen=True)
class CheckpointDocument:
    """一次存档落盘的完整内容。

    ``processed_fingerprints`` 只保留当前存档窗口内事件的去重指纹，规模恒不超过
    ``event_interval``，保证内存峰值不随总事件数膨胀。
    """

    stream_id: str
    format_version: int
    sequence: int
    config_hash: str
    contract_revision: int
    cutoff_epoch: int
    processed_event_count: int
    last_event_index: int
    segments: tuple[SegmentArchiveEntry, ...]
    processed_fingerprints: tuple[str, ...]
    archived_frame_count: int
    created_at_utc: str
    cadence: CheckpointCadence
    content_sha256: str

    def canonical_payload(self) -> dict[str, Any]:
        """不含 content_sha256 的规范化载荷，用于自校验。"""
        return {
            "stream_id": self.stream_id,
            "format_version": self.format_version,
            "sequence": self.sequence,
            "config_hash": self.config_hash,
            "contract_revision": self.contract_revision,
            "cutoff_epoch": self.cutoff_epoch,
            "processed_event_count": self.processed_event_count,
            "last_event_index": self.last_event_index,
            "segments": [s.to_dict() for s in self.segments],
            "processed_fingerprints": list(self.processed_fingerprints),
            "archived_frame_count": self.archived_frame_count,
            "created_at_utc": self.created_at_utc,
            "cadence": self.cadence.to_dict(),
        }

    @staticmethod
    def digest_payload(payload: dict[str, Any]) -> str:
        import json

        serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(serialized.encode("utf-8")).hexdigest()

    def to_dict(self) -> dict[str, Any]:
        payload = self.canonical_payload()
        payload["content_sha256"] = self.content_sha256
        return payload

    @classmethod
    def from_dict(cls, doc: dict[str, Any]) -> "CheckpointDocument":
        version = int(doc.get("format_version", 0))
        if version != CHECKPOINT_FORMAT_VERSION:
            raise ValueError(
                f"存档格式版本不兼容: 期望 {CHECKPOINT_FORMAT_VERSION}, 实际 {version}"
            )
        cadence_raw = doc.get("cadence", {})
        cadence = CheckpointCadence(
            event_interval=int(cadence_raw.get("event_interval", DEFAULT_CHECKPOINT_INTERVAL)),
            max_wall_seconds=cadence_raw.get("max_wall_seconds"),
        )
        return cls(
            stream_id=str(doc["stream_id"]),
            format_version=version,
            sequence=int(doc["sequence"]),
            config_hash=str(doc["config_hash"]),
            contract_revision=int(doc["contract_revision"]),
            cutoff_epoch=int(doc["cutoff_epoch"]),
            processed_event_count=int(doc["processed_event_count"]),
            last_event_index=int(doc["last_event_index"]),
            segments=tuple(SegmentArchiveEntry.from_dict(r) for r in doc.get("segments", ())),
            processed_fingerprints=tuple(doc.get("processed_fingerprints", ())),
            archived_frame_count=int(doc.get("archived_frame_count", 0)),
            created_at_utc=str(doc["created_at_utc"]),
            cadence=cadence,
            content_sha256=str(doc["content_sha256"]),
        )


@dataclass(frozen=True)
class RecoveryRunReport:
    """一次（含模拟掉点的）续跑实验的可复查对齐单。"""

    stream_id: str
    total_event_count: int
    admitted_event_count: int
    blocked_future_count: int
    reference_run: dict[str, Any]
    recovered_run: dict[str, Any]
    checkpoints_written: int
    crash_count: int
    replay_span_events: int
    frame_verdicts: tuple[FrameAlignmentVerdict, ...]
    frames_aligned: bool
    frame_count_match: bool
    tail_events_present: bool
    no_data_loss: bool
    dewpoint_reference: dict[str, Any]
    dewpoint_recovered: dict[str, Any]
    dewpoint_max_abs_delta: float
    dewpoint_aligned: bool
    recovery_elapsed_seconds: float
    recovery_cpu_seconds: float
    peak_traced_memory_mb: float
    time_budget_seconds: float
    memory_budget_mb: float
    within_time_budget: bool
    within_memory_budget: bool
    cadence: dict[str, Any]
    status_code: str
    notes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "stream_id": self.stream_id,
            "status_code": self.status_code,
            "total_event_count": self.total_event_count,
            "admitted_event_count": self.admitted_event_count,
            "blocked_future_count": self.blocked_future_count,
            "reference_run": self.reference_run,
            "recovered_run": self.recovered_run,
            "checkpoints_written": self.checkpoints_written,
            "crash_count": self.crash_count,
            "replay_span_events": self.replay_span_events,
            "frames_aligned": self.frames_aligned,
            "frame_count_match": self.frame_count_match,
            "tail_events_present": self.tail_events_present,
            "no_data_loss": self.no_data_loss,
            "dewpoint_reference": self.dewpoint_reference,
            "dewpoint_recovered": self.dewpoint_recovered,
            "dewpoint_max_abs_delta": float(self.dewpoint_max_abs_delta),
            "dewpoint_aligned": self.dewpoint_aligned,
            "frame_verdicts": [v.to_dict() for v in self.frame_verdicts],
            "recovery_elapsed_seconds": round(self.recovery_elapsed_seconds, 6),
            "recovery_cpu_seconds": round(self.recovery_cpu_seconds, 6),
            "peak_traced_memory_mb": round(self.peak_traced_memory_mb, 6),
            "time_budget_seconds": float(self.time_budget_seconds),
            "memory_budget_mb": float(self.memory_budget_mb),
            "within_time_budget": self.within_time_budget,
            "within_memory_budget": self.within_memory_budget,
            "cadence": dict(self.cadence),
            "notes": list(self.notes),
        }
