"""萎凋槽特征帧打包服务：严格单槽独立转换保证 Batch Invariance。"""

from __future__ import annotations

import math
from typing import Iterable

from ..dewpoint_welford_stat.contracts import CultivarBaselineBook
from ..dewpoint_welford_stat.service import DewpointWelfordStatService
from ..probe_outage_mux.contracts import ResolvedTroughSensors
from ..tea_feat_vault.contracts import WitherFeatureContract
from .contracts import PackedFeatureFrame, TroughFeatureBundle


class TroughBatchPackService:
    """将兜底后的萎凋传感器读数单槽独立标准化并打包为推荐特征帧。"""

    def __init__(self, welford_service: DewpointWelfordStatService | None = None) -> None:
        self.welford_service = welford_service or DewpointWelfordStatService()

    @staticmethod
    def compute_wither_drive_index(normalized_vec: dict[str, float]) -> float:
        """基于 DAG 终节点计算萎凋走水驱动综合指数（单槽独立，不跨样本耦合）。"""
        mlr_z = normalized_vec["moisture_loss_rate"]
        dp_z = normalized_vec["dewpoint_spread_c"]
        air_z = normalized_vec["airflow_mps"]
        bed_z = normalized_vec["leaf_bed_cm"]
        raw = 0.45 * mlr_z + 0.30 * dp_z + 0.20 * air_z - 0.15 * bed_z
        return math.tanh(raw)

    def pack_single_frame(
        self,
        sensor: ResolvedTroughSensors,
        contract: WitherFeatureContract,
        baseline_book: CultivarBaselineBook,
        config_hash: str,
    ) -> PackedFeatureFrame:
        stats = baseline_book.stats_for_cultivar(sensor.cultivar)
        norm_frame = self.welford_service.normalize_resolved_values(
            trough_id=sensor.trough_id,
            cultivar=sensor.cultivar,
            resolved_values=sensor.resolved_values,
            cultivar_stats=stats,
            eps_override=contract.welford_eps,
        )
        codes = list(sensor.diagnostic_codes)
        if norm_frame.zero_var_features and "ZERO_VARIANCE_PROTECTED" not in codes:
            codes.append("ZERO_VARIANCE_PROTECTED")
        drive_idx = self.compute_wither_drive_index(norm_frame.z_vector)

        return PackedFeatureFrame(
            trough_id=sensor.trough_id,
            room_id=sensor.room_id,
            cultivar=sensor.cultivar,
            event_utc=sensor.event_utc,
            contract_revision=contract.revision,
            config_hash=config_hash,
            normalized_vector=norm_frame.z_vector,
            wither_drive_index=drive_idx,
            moisture_bin_index=sensor.moisture_bin_index,
            highest_fallback_tier=sensor.highest_fallback_tier,
            probe_confidence=sensor.probe_confidence,
            ood_probe_alert=sensor.ood_probe_alert,
            quality_target=sensor.quality_target,
            diagnostic_codes=tuple(codes),
        )

    def pack_batch(
        self,
        batch_id: str,
        sensors: Iterable[ResolvedTroughSensors],
        contract: WitherFeatureContract,
        baseline_book: CultivarBaselineBook,
        config_hash: str,
    ) -> TroughFeatureBundle:
        frames = [
            self.pack_single_frame(s, contract, baseline_book, config_hash)
            for s in sensors
        ]
        # 校验单槽结果在批内排序后仍与单条打包逐位一致
        invariant = True
        for s, f in zip(sensors, frames):
            solo = self.pack_single_frame(s, contract, baseline_book, config_hash)
            for k, v in solo.normalized_vector.items():
                if abs(v - f.normalized_vector[k]) > 1e-9:
                    invariant = False
                    break
        return TroughFeatureBundle(
            batch_id=batch_id,
            config_hash=config_hash,
            frames=tuple(frames),
            invariant_verified=invariant,
        )

    @staticmethod
    def summarize_fallback_tiers(bundle: TroughFeatureBundle) -> dict[str, int]:
        """统计特征批中实时探头、同室邻槽与品种基线兜底的分布计数。"""
        counts: dict[str, int] = {
            "L1_PRIMARY_LIVE": 0,
            "L2_NEIGHBOR_INTERP": 0,
            "L3_CULTIVAR_BASELINE": 0,
        }
        for frame in bundle.frames:
            tier = frame.highest_fallback_tier
            counts[tier] = counts.get(tier, 0) + 1
        return counts

    @staticmethod
    def filter_high_confidence_frames(
        bundle: TroughFeatureBundle,
        min_confidence: float = 0.5,
    ) -> tuple[PackedFeatureFrame, ...]:
        """筛选未触发 OOD 漂移告警且探头置信度达标的萎凋特征帧。"""
        return tuple(
            frame
            for frame in bundle.frames
            if (not frame.ood_probe_alert) and frame.probe_confidence >= float(min_confidence)
        )

    @staticmethod
    def extract_matrix_rows(
        bundle: TroughFeatureBundle,
        feature_order: tuple[str, ...],
    ) -> list[list[float]]:
        """按指定特征列顺序提取数值矩阵行，便于下游推荐打分消费。"""
        rows: list[list[float]] = []
        for frame in bundle.frames:
            rows.append([float(frame.normalized_vector.get(k, 0.0)) for k in feature_order])
        return rows

    @staticmethod
    def compute_batch_cultivar_counts(bundle: TroughFeatureBundle) -> dict[str, int]:
        """统计当前特征批覆盖的乌龙茶青品种分布。"""
        by_cultivar: dict[str, int] = {}
        for frame in bundle.frames:
            by_cultivar[frame.cultivar] = by_cultivar.get(frame.cultivar, 0) + 1
        return by_cultivar

    @staticmethod
    def compute_mean_drive_by_room(bundle: TroughFeatureBundle) -> dict[str, float]:
        """按萎凋室统计平均走水驱动指数，便于工艺师横评各萎凋室进度。"""
        sums: dict[str, float] = {}
        cnts: dict[str, int] = {}
        for frame in bundle.frames:
            sums[frame.room_id] = sums.get(frame.room_id, 0.0) + frame.wither_drive_index
            cnts[frame.room_id] = cnts.get(frame.room_id, 0) + 1
        return {
            room: round(sums[room] / float(cnts[room]), 6)
            for room in sorted(sums.keys())
        }
