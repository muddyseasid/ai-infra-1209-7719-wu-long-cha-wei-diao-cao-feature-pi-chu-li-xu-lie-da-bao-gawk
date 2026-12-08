"""特征漂移 PSI 评测、空集防除零与时间防穿越验证服务。"""

from __future__ import annotations

import math
from typing import Sequence

from ..trough_batch_pack.contracts import PackedFeatureFrame
from .contracts import DriftEvalSummary, LeakageProbeResult


class TeaDriftEvalService:
    """评估萎凋槽特征帧稳定性，保护空样本与零正例，并核验未来标签零影响。"""

    @staticmethod
    def compute_psi(
        baseline_probs: Sequence[float],
        current_probs: Sequence[float],
        smooth_eps: float = 1e-6,
    ) -> float:
        if not baseline_probs or len(baseline_probs) != len(current_probs):
            return 0.0
        base_sum = sum(max(0.0, float(x)) for x in baseline_probs)
        curr_sum = sum(max(0.0, float(x)) for x in current_probs)
        if base_sum <= 0.0 or curr_sum <= 0.0:
            return 0.0

        psi = 0.0
        for b_raw, c_raw in zip(baseline_probs, current_probs):
            p = max(smooth_eps, float(b_raw) / base_sum)
            q = max(smooth_eps, float(c_raw) / curr_sum)
            psi += (q - p) * math.log(q / p)
        return max(0.0, psi)

    def evaluate_frames(
        self,
        frames: Sequence[PackedFeatureFrame],
        num_moisture_bins: int = 4,
        baseline_bin_dist: Sequence[float] | None = None,
    ) -> DriftEvalSummary:
        total = len(frames)
        if total == 0:
            return DriftEvalSummary(
                status_code="EMPTY_EVAL_BATCH",
                frame_count=0,
                positive_label_count=0,
                live_probe_ratio=0.0,
                moisture_bin_psi=0.0,
                positive_rate=0.0,
                notes=("输入萎凋特征帧为空，安全返回零指标",),
            )

        pos_count = sum(1 for f in frames if f.quality_target > 0)
        live_count = sum(1 for f in frames if f.highest_fallback_tier == "L1_PRIMARY_LIVE")
        live_ratio = float(live_count) / float(total)
        pos_rate = float(pos_count) / float(total)

        bins_count = max(1, int(num_moisture_bins))
        counts = [0] * bins_count
        for f in frames:
            idx = max(0, min(bins_count - 1, int(f.moisture_bin_index)))
            counts[idx] += 1
        current_dist = [float(c) / float(total) for c in counts]
        ref_dist = (
            list(baseline_bin_dist)
            if baseline_bin_dist and len(baseline_bin_dist) == bins_count
            else [1.0 / float(bins_count)] * bins_count
        )
        psi = self.compute_psi(ref_dist, current_dist)

        notes: list[str] = []
        status = "EVAL_OK"
        if pos_count == 0:
            status = "ZERO_POSITIVE_LABELS"
            notes.append("当前批无正例标签，已防除零并返回显式状态码")
        if live_ratio < 1.0:
            notes.append(f"存在探头兜底帧，实时探头占比 {live_ratio:.2%}")

        return DriftEvalSummary(
            status_code=status,
            frame_count=total,
            positive_label_count=pos_count,
            live_probe_ratio=live_ratio,
            moisture_bin_psi=psi,
            positive_rate=pos_rate,
            notes=tuple(notes),
        )

    @staticmethod
    def compare_frames_for_leakage(
        baseline_frames: Sequence[PackedFeatureFrame],
        perturbed_future_frames: Sequence[PackedFeatureFrame],
    ) -> LeakageProbeResult:
        """比对修改未来时间节点与审评得分前后的历史特征帧，断言零差异。"""
        base_map = {f.trough_id: f for f in baseline_frames}
        pert_map = {f.trough_id: f for f in perturbed_future_frames}
        common_ids = sorted(set(base_map.keys()) & set(pert_map.keys()))
        if not common_ids:
            return LeakageProbeResult(
                leak_free=len(base_map) == len(pert_map) == 0,
                max_feature_delta=0.0,
                checked_trough_count=0,
            )

        max_delta = 0.0
        for tid in common_ids:
            f1 = base_map[tid]
            f2 = pert_map[tid]
            for k in f1.normalized_vector:
                delta = abs(f1.normalized_vector[k] - f2.normalized_vector.get(k, 0.0))
                if delta > max_delta:
                    max_delta = delta
            drive_delta = abs(f1.wither_drive_index - f2.wither_drive_index)
            if drive_delta > max_delta:
                max_delta = drive_delta

        return LeakageProbeResult(
            leak_free=(max_delta < 1e-12) and (len(base_map) == len(pert_map)),
            max_feature_delta=max_delta,
            checked_trough_count=len(common_ids),
        )

    @staticmethod
    def compute_feature_mean_shifts(
        baseline_frames: Sequence[PackedFeatureFrame],
        current_frames: Sequence[PackedFeatureFrame],
    ) -> dict[str, float]:
        """逐维计算两个萎凋特征批标准化向量的均值偏移量。"""
        if not baseline_frames or not current_frames:
            return {}
        keys = sorted(baseline_frames[0].normalized_vector.keys())
        shifts: dict[str, float] = {}
        for k in keys:
            b_mean = sum(f.normalized_vector.get(k, 0.0) for f in baseline_frames) / float(
                len(baseline_frames)
            )
            c_mean = sum(f.normalized_vector.get(k, 0.0) for f in current_frames) / float(
                len(current_frames)
            )
            shifts[k] = round(abs(c_mean - b_mean), 6)
        return shifts

    @staticmethod
    def evaluate_room_outage_breakdown(
        frames: Sequence[PackedFeatureFrame],
    ) -> dict[str, dict[str, int]]:
        """按萎凋室统计实时、兜底与漂移告警数量。"""
        breakdown: dict[str, dict[str, int]] = {}
        for f in frames:
            bucket = breakdown.setdefault(
                f.room_id, {"total": 0, "live": 0, "fallback": 0, "ood": 0}
            )
            bucket["total"] += 1
            if f.highest_fallback_tier == "L1_PRIMARY_LIVE":
                bucket["live"] += 1
            else:
                bucket["fallback"] += 1
            if f.ood_probe_alert:
                bucket["ood"] += 1
        return breakdown
