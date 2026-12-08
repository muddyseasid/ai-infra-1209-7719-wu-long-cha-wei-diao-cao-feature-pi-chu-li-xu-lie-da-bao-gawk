"""单趟 Welford 在线归约统计服务：防大数相消、零方差除零保护与单样本标准转换。"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Iterable

from ..leaf_schema_bridge.contracts import BRIDGED_FEATURE_NAMES
from .contracts import (
    CultivarBaselineBook,
    DewpointStatEntry,
    NormalizedSensorFrame,
)


class DewpointWelfordStatService:
    """维护茶青萎凋槽温湿露点特征的 Welford 在线均值/方差与零方差保护标准化。"""

    def __init__(self, eps: float = 1e-8) -> None:
        if eps <= 0.0:
            raise ValueError(f"eps 必须大于 0: {eps}")
        self.eps = float(eps)

    @staticmethod
    def accumulate_series(feature_key: str, values: Iterable[float]) -> DewpointStatEntry:
        """单趟 Welford 中心化递推，避免大偏置常量下 E[x^2]-E[x]^2 产生负方差。"""
        n = 0
        mean = 0.0
        m2 = 0.0
        for raw in values:
            val = float(raw)
            if not math.isfinite(val):
                raise ValueError(f"特征 {feature_key} 含非有限数值: {val}")
            n += 1
            d1 = val - mean
            mean += d1 / float(n)
            d2 = val - mean
            m2 += d1 * d2
        return DewpointStatEntry(
            feature_key=feature_key,
            sample_count=n,
            running_mean=mean,
            sum_sq_dev=max(0.0, m2),
        )

    @staticmethod
    def combine_segments(a: DewpointStatEntry, b: DewpointStatEntry) -> DewpointStatEntry:
        if a.feature_key != b.feature_key:
            raise ValueError("不同特征维度不可合并")
        if a.sample_count == 0:
            return b
        if b.sample_count == 0:
            return a
        total = a.sample_count + b.sample_count
        diff = b.running_mean - a.running_mean
        mean = a.running_mean + diff * (float(b.sample_count) / float(total))
        m2 = a.sum_sq_dev + b.sum_sq_dev + (diff * diff) * (
            float(a.sample_count * b.sample_count) / float(total)
        )
        return DewpointStatEntry(
            feature_key=a.feature_key,
            sample_count=total,
            running_mean=mean,
            sum_sq_dev=max(0.0, m2),
        )

    @staticmethod
    def load_cultivar_book(seed_path: str | Path) -> CultivarBaselineBook:
        raw = json.loads(Path(seed_path).read_text(encoding="utf-8"))
        raw_book = raw.get("cultivar_baselines", {})
        if not raw_book:
            raise ValueError("seed 文件缺少 cultivar_baselines")
        parsed: dict[str, dict[str, DewpointStatEntry]] = {}
        for cultivar, feat_map in raw_book.items():
            entries: dict[str, DewpointStatEntry] = {}
            for key in BRIDGED_FEATURE_NAMES:
                item = feat_map[key]
                entries[key] = DewpointStatEntry(
                    feature_key=key,
                    sample_count=int(item["n"]),
                    running_mean=float(item["mean"]),
                    sum_sq_dev=max(0.0, float(item["m2"])),
                )
            parsed[cultivar.lower()] = entries
        return CultivarBaselineBook(by_cultivar=parsed)

    def zscore_scalar(
        self,
        value: float,
        stat: DewpointStatEntry,
        eps_override: float | None = None,
    ) -> tuple[float, bool]:
        eff_eps = self.eps if eps_override is None else float(eps_override)
        denom = math.sqrt(stat.variance + eff_eps)
        z = (float(value) - stat.running_mean) / denom
        zero_var = stat.variance <= 1e-12
        return z, zero_var

    def normalize_resolved_values(
        self,
        trough_id: str,
        cultivar: str,
        resolved_values: dict[str, float],
        cultivar_stats: dict[str, DewpointStatEntry],
        eps_override: float | None = None,
    ) -> NormalizedSensorFrame:
        z_map: dict[str, float] = {}
        zero_keys: list[str] = []
        for key in BRIDGED_FEATURE_NAMES:
            if key not in resolved_values:
                raise KeyError(f"缺少已补全的特征维度: {key}")
            z_val, is_zero = self.zscore_scalar(
                resolved_values[key],
                cultivar_stats[key],
                eps_override=eps_override,
            )
            z_map[key] = z_val
            if is_zero:
                zero_keys.append(key)
        return NormalizedSensorFrame(
            trough_id=trough_id,
            cultivar=cultivar,
            z_vector=z_map,
            zero_var_features=tuple(zero_keys),
        )

    def summarize_cultivar_spread(
        self,
        book: CultivarBaselineBook,
        cultivar: str,
        eps_override: float | None = None,
    ) -> dict[str, dict[str, float]]:
        """返回指定茶青品种各特征维度的均值、方差与安全缩放标准差摘要。"""
        eff_eps = self.eps if eps_override is None else float(eps_override)
        stats = book.stats_for_cultivar(cultivar)
        report: dict[str, dict[str, float]] = {}
        for key, entry in stats.items():
            report[key] = {
                "count": float(entry.sample_count),
                "mean": round(entry.running_mean, 6),
                "variance": round(entry.variance, 8),
                "std": round(entry.std_with_eps(eff_eps), 6),
            }
        return report
