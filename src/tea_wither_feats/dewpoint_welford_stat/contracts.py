"""萎凋温湿 Welford 统计契约与品种基线字典定义。"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

from ..leaf_schema_bridge.contracts import BRIDGED_FEATURE_NAMES


@dataclass(frozen=True)
class DewpointStatEntry:
    """单维温湿或失水特征的 Welford 在线统计快照。"""

    feature_key: str
    sample_count: int
    running_mean: float
    sum_sq_dev: float

    @property
    def variance(self) -> float:
        if self.sample_count <= 0:
            return 0.0
        return max(0.0, self.sum_sq_dev / float(self.sample_count))

    def std_with_eps(self, eps: float) -> float:
        return math.sqrt(self.variance + eps)

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_key": self.feature_key,
            "n": self.sample_count,
            "mean": self.running_mean,
            "m2": self.sum_sq_dev,
            "variance": self.variance,
        }


@dataclass(frozen=True)
class CultivarBaselineBook:
    """按乌龙茶青品种组织的锁定历史基线统计量集合。"""

    by_cultivar: dict[str, dict[str, DewpointStatEntry]]

    def stats_for_cultivar(self, cultivar: str) -> dict[str, DewpointStatEntry]:
        key = cultivar.strip().lower()
        if key in self.by_cultivar:
            return self.by_cultivar[key]
        # 未知茶青品种回退至首个已登记品种基线
        first_key = next(iter(self.by_cultivar))
        return self.by_cultivar[first_key]


@dataclass(frozen=True)
class NormalizedSensorFrame:
    """单槽位经过 Welford 中心化与零方差保护归一化后的特征向量。"""

    trough_id: str
    cultivar: str
    z_vector: dict[str, float]
    zero_var_features: tuple[str, ...] = field(default_factory=tuple)

    def ordered_tuple(self) -> tuple[float, ...]:
        return tuple(self.z_vector[k] for k in BRIDGED_FEATURE_NAMES)
