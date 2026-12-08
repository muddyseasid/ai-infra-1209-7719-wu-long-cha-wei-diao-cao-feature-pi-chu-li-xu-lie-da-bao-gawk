"""萎凋槽断点续跑与高频存档恢复引擎。"""

from .contracts import (
    CHECKPOINT_FORMAT_VERSION,
    CheckpointCadence,
    CheckpointDocument,
    DewpointAggregateSummary,
    FrameAlignmentVerdict,
    RecoveryRunReport,
    SegmentArchiveEntry,
    StreamChunkSpec,
)
from .checkpoint_store import CheckpointCorruptionError, CheckpointStore
from .service import FrameStreamAccumulator, SimulatedCrash, WitherRecoveryJournalService
from .synthetic_stream import synthesize_night_stream

__all__ = [
    "CHECKPOINT_FORMAT_VERSION",
    "CheckpointCadence",
    "CheckpointCorruptionError",
    "CheckpointDocument",
    "CheckpointStore",
    "DewpointAggregateSummary",
    "FrameAlignmentVerdict",
    "FrameStreamAccumulator",
    "RecoveryRunReport",
    "SegmentArchiveEntry",
    "SimulatedCrash",
    "StreamChunkSpec",
    "WitherRecoveryJournalService",
    "synthesize_night_stream",
]
