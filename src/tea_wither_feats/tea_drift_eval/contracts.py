"""特征漂移指标与穿越泄露验证输出契约。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class DriftEvalSummary:
    """萎凋特征分布稳定性（PSI）、探头覆盖率与空集保护评测报告。"""

    status_code: str
    frame_count: int
    positive_label_count: int
    live_probe_ratio: float
    moisture_bin_psi: float
    positive_rate: float
    notes: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": self.status_code,
            "frame_count": self.frame_count,
            "positive_label_count": self.positive_label_count,
            "live_probe_ratio": round(self.live_probe_ratio, 6),
            "moisture_bin_psi": round(self.moisture_bin_psi, 6),
            "positive_rate": round(self.positive_rate, 6),
            "notes": list(self.notes),
        }


@dataclass(frozen=True)
class LeakageProbeResult:
    """未来做青审评标签扰动对比验证结论。"""

    leak_free: bool
    max_feature_delta: float
    checked_trough_count: int
