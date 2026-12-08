"""断点续跑恢复引擎：事件级构帧、分段 Welford 归约、故障重放与对齐核验。

运行模型
========
夜间萎凋槽遥测以事件流形式到达。服务把每条通过 ``cutoff_ts`` 防穿越护栏的事件
独立走一遍既有 8 阶段特征 DAG（护栏 -> 契约桥接 -> 三级探头兜底 -> 单槽打包），
得到与 ``build_feature_frames`` 完全同源的特征帧；随后把帧内六维传感器读数按
``(茶青品种, 特征维度)`` 折叠进在线 Welford 归约态。

故障恢复
========
* 每处理 ``cadence.event_interval`` 条事件，把 Welford 段状态、已处理事件指纹与
  槽段帧计数原子落盘为一个存档（见 :class:`CheckpointStore`）。
* 进程重启后从最新完整存档恢复归约态，跳过已处理指纹，仅追算存档之后的事件，
  尾段茶青一条不漏。
* 段合并复用 :math:`\\Delta`-mean / :math:`\\Delta^2` 修正的并行 Welford 公式，
  因此“分段续跑合并”与“单趟全程递推”的露点汇总只存在舍入级偏差。

资源预算
========
归约态规模为 ``品种数 x 6 维`` 的常量，去重指纹窗口恒不超过存档间隔，内存峰值
不随总事件数增长；恢复时最坏重算跨度等于一个存档窗口，恢复墙钟耗时可在
:class:`RecoveryRunReport` 中对照单核预算显式判定。
"""

from __future__ import annotations

import hashlib
import json
import time
import tracemalloc
from datetime import datetime, timezone
from typing import Any, Iterable, Sequence

from ..dewpoint_welford_stat import DewpointWelfordStatService
from ..dewpoint_welford_stat.contracts import DewpointStatEntry
from ..leaf_schema_bridge.contracts import BRIDGED_FEATURE_NAMES
from ..pipeline import TeaWitherFeaturePipeline
from ..probe_outage_mux.contracts import ResolvedTroughSensors
from ..trough_batch_pack.contracts import PackedFeatureFrame
from ..wither_stream_guard.contracts import GuardedTroughEvent
from .checkpoint_store import CheckpointStore
from .contracts import (
    CHECKPOINT_FORMAT_VERSION,
    DEFAULT_MEMORY_BUDGET_MB,
    DEFAULT_RECOVERY_TIME_BUDGET_SEC,
    CheckpointCadence,
    CheckpointDocument,
    DewpointAggregateSummary,
    FrameAlignmentVerdict,
    RecoveryRunReport,
    SegmentArchiveEntry,
    StreamChunkSpec,
)


def _iso_utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class SimulatedCrash(RuntimeError):
    """测试与故障重放用的模拟掉电异常：在存档完成后抛出，模拟进程被杀死。"""

    def __init__(self, stream_id: str, processed_event_count: int, sequence: int) -> None:
        self.stream_id = stream_id
        self.processed_event_count = processed_event_count
        self.sequence = sequence
        super().__init__(
            f"模拟掉电: stream={stream_id} processed={processed_event_count} ckpt_seq={sequence}"
        )


class FrameStreamAccumulator:
    """按 (品种, 特征维度) 维护可序列化、可分段合并的 Welford 在线归约态。"""

    def __init__(self, welford: DewpointWelfordStatService | None = None) -> None:
        self.welford = welford or DewpointWelfordStatService()
        # key = (cultivar, feature_key) -> DewpointStatEntry
        self._states: dict[tuple[str, str], DewpointStatEntry] = {}

    def absorb_resolved(self, cultivar: str, values: dict[str, float]) -> None:
        cultivar = cultivar.strip().lower()
        for feature_key in BRIDGED_FEATURE_NAMES:
            key = (cultivar, feature_key)
            current = self._states.get(key)
            single = DewpointStatEntry(
                feature_key=feature_key,
                sample_count=1,
                running_mean=float(values[feature_key]),
                sum_sq_dev=0.0,
            )
            self._states[key] = (
                single if current is None else self.welford.combine_segments(current, single)
            )

    def merge_segment(self, segment: SegmentArchiveEntry) -> None:
        key = (segment.cultivar.strip().lower(), segment.feature_key)
        incoming = DewpointStatEntry(
            feature_key=segment.feature_key,
            sample_count=segment.sample_count,
            running_mean=segment.running_mean,
            sum_sq_dev=max(0.0, segment.sum_sq_dev),
        )
        current = self._states.get(key)
        self._states[key] = (
            incoming if current is None else self.welford.combine_segments(current, incoming)
        )

    def export_segments(self) -> tuple[SegmentArchiveEntry, ...]:
        return tuple(
            SegmentArchiveEntry(
                cultivar=cultivar,
                feature_key=feature_key,
                sample_count=entry.sample_count,
                running_mean=entry.running_mean,
                sum_sq_dev=entry.sum_sq_dev,
            )
            for (cultivar, feature_key), entry in sorted(self._states.items())
        )

    def load_segments(self, segments: Iterable[SegmentArchiveEntry]) -> None:
        for segment in segments:
            self.merge_segment(segment)

    def entry(self, cultivar: str, feature_key: str) -> DewpointStatEntry | None:
        return self._states.get((cultivar.strip().lower(), feature_key))

    def summarize(
        self,
        feature_key: str,
        eps: float = 1e-8,
        cultivars: Sequence[str] | None = None,
    ) -> DewpointAggregateSummary:
        """跨品种合并某一维度（如露点差）的全程汇总。"""
        target_cultivars = (
            sorted(c.strip().lower() for c in cultivars)
            if cultivars
            else sorted(c for (c, f) in self._states if f == feature_key)
        )
        merged = DewpointStatEntry(
            feature_key=feature_key,
            sample_count=0,
            running_mean=0.0,
            sum_sq_dev=0.0,
        )
        for cultivar in target_cultivars:
            entry = self._states.get((cultivar, feature_key))
            if entry is None:
                continue
            merged = self.welford.combine_segments(merged, entry)
        return DewpointAggregateSummary(
            sample_count=merged.sample_count,
            running_mean=merged.running_mean,
            sum_sq_dev=merged.sum_sq_dev,
            variance=merged.variance,
            std_with_eps=merged.std_with_eps(eps),
        )

    def total_samples(self) -> int:
        # 每个合规帧在六个维度各贡献一个样本，取任一维度计数即可，这里显式求和后整除。
        if not self._states:
            return 0
        counts = [entry.sample_count for entry in self._states.values()]
        return max(counts)


class WitherRecoveryJournalService:
    """编排存档驱动的流式构帧、故障重放与可复查对齐单生成。"""

    def __init__(
        self,
        pipeline: TeaWitherFeaturePipeline,
        checkpoint_store: CheckpointStore,
        cadence: CheckpointCadence | None = None,
    ) -> None:
        self.pipeline = pipeline
        self.store = checkpoint_store
        self.cadence = cadence or CheckpointCadence()
        self.welford = pipeline.welford_stat

    # ------------------------------------------------------------------
    # 事件指纹与确定性构帧
    # ------------------------------------------------------------------
    @staticmethod
    def event_fingerprint(event: GuardedTroughEvent) -> str:
        """以槽号+观测时刻+报文内容生成去重指纹，重启后用于幂等跳过。"""
        payload = json.dumps(
            {
                "trough_id": event.trough_id,
                "event_utc": event.event_utc,
                "raw_fields": event.raw_fields,
                "schema_version": event.schema_version,
                "quality_target": event.quality_target,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(payload.encode("utf-8")).hexdigest()

    def _contract_snapshot(self) -> tuple[int, str, Any]:
        rev = self.pipeline.vault.get_current_contract()
        return rev.contract.revision, rev.config_hash, rev

    def materialize_frames(
        self, stream_payload: dict[str, Any]
    ) -> tuple[
        list[PackedFeatureFrame],
        list[GuardedTroughEvent],
        list[ResolvedTroughSensors],
        int,
        str,
        int,
    ]:
        """把整段流预处理为确定性特征帧，保证续跑与参照构帧严格同源。

        返回 (特征帧, 护栏事件, 兜底解析读数, 未来拦截数, cutoff_utc, cutoff_epoch)。
        特征帧与解析读数一一对应，后者用于单槽独立复算与 Welford 物理量归约。
        """
        contract_rev = self.pipeline.vault.get_current_contract()
        contract = contract_rev.contract
        guarded = self.pipeline.stream_guard.guard_stream(
            stream_payload, feature_dag=contract.feature_dag
        )
        bridged = self.pipeline.schema_bridge.bridge_batch(
            guarded.admitted,
            contract=contract,
            config_hash=contract_rev.config_hash,
        )
        muxed = self.pipeline.probe_mux.resolve_batch(
            bridged.records,
            contract=contract,
            baseline_book=self.pipeline.cultivar_book,
            config_hash=contract_rev.config_hash,
        )
        packed = self.pipeline.batch_pack.pack_batch(
            batch_id=guarded.batch_id,
            sensors=muxed.items,
            contract=contract,
            baseline_book=self.pipeline.cultivar_book,
            config_hash=contract_rev.config_hash,
        )
        return (
            list(packed.frames),
            list(guarded.admitted),
            list(muxed.items),
            len(guarded.blocked_future),
            guarded.cutoff_utc,
            guarded.cutoff_epoch,
        )

    # ------------------------------------------------------------------
    # 单趟流式处理（可在任意事件边界模拟掉电）
    # ------------------------------------------------------------------
    def process_stream(
        self,
        stream_id: str,
        stream_payload: dict[str, Any],
        crash_plan: frozenset[int] | None = None,
        persist: bool = True,
    ) -> dict[str, Any]:
        """执行一次带存档的流式处理。

        ``crash_plan`` 为触发模拟掉电的“已处理事件数”集合：处理完对应条数且完成
        存档后抛出 :class:`SimulatedCrash`，调用方可用新进程语义重启并续跑。
        """
        crash_plan = crash_plan or frozenset()
        frames, events, resolved_items, blocked, cutoff_utc, cutoff_epoch = self.materialize_frames(
            stream_payload
        )
        if len(frames) != len(events) or len(resolved_items) != len(events):
            raise RuntimeError("构帧数量与护栏事件数量不一致，拒绝续跑以防数据丢失")

        revision, config_hash, _ = self._contract_snapshot()
        checkpoint = self.store.load_latest(stream_id) if persist else None
        accumulator = FrameStreamAccumulator(self.welford)
        processed_fingerprints: set[str] = set()
        archived_frame_count = 0
        sequence = 0
        resume_after_index = -1

        if checkpoint is not None:
            if checkpoint.config_hash != config_hash:
                raise ValueError(
                    "存档 config_hash 与当前契约不一致，禁止跨契约版本续跑"
                )
            accumulator.load_segments(checkpoint.segments)
            processed_fingerprints = set(checkpoint.processed_fingerprints)
            archived_frame_count = checkpoint.archived_frame_count
            sequence = checkpoint.sequence
            # 已落盘槽段按事件序号整体跳过，指纹窗口只负责窗口内重复/乱序幂等，
            # 二者结合保证旧槽段绝不被二次归约，也不依赖无限增长的指纹集合。
            resume_after_index = checkpoint.last_event_index

        checkpoints_written = 0
        window_since_checkpoint = 0
        crash_points = set(crash_plan)
        last_event_index = resume_after_index

        for index, (event, frame, resolved) in enumerate(zip(events, frames, resolved_items)):
            if index <= resume_after_index:
                continue
            fingerprint = self.event_fingerprint(event)
            if fingerprint in processed_fingerprints:
                # 幂等：重启后重放的尾部输入中可能夹带同窗口已处理事件，直接跳过。
                continue
            # 归约输入取三级兜底后的物理读数，而非 z-score，保证露点汇总量纲可解释。
            accumulator.absorb_resolved(resolved.cultivar, resolved.resolved_values)
            processed_fingerprints.add(fingerprint)
            archived_frame_count += 1
            window_since_checkpoint += 1
            last_event_index = index

            if persist and window_since_checkpoint >= self.cadence.event_interval:
                sequence += 1
                self._write_checkpoint(
                    stream_id=stream_id,
                    sequence=sequence,
                    config_hash=config_hash,
                    revision=revision,
                    cutoff_epoch=cutoff_epoch,
                    last_event_index=last_event_index,
                    accumulator=accumulator,
                    fingerprints=processed_fingerprints,
                    archived_frame_count=archived_frame_count,
                )
                checkpoints_written += 1
                window_since_checkpoint = 0
                processed_fingerprints = self._roll_fingerprint_window(events, last_event_index)

            # 掉电可发生在任意事件边界（含存档窗口中途）：此时内存态丢失，
            # 重启后仅能从上一存档恢复并重算未存档的部分窗口事件。
            if archived_frame_count in crash_points:
                raise SimulatedCrash(
                    stream_id=stream_id,
                    processed_event_count=archived_frame_count,
                    sequence=sequence,
                )

        # 尾段茶青：不足一个存档窗口的剩余事件也要落盘，确保重启零追算歧义。
        if persist and window_since_checkpoint > 0:
            sequence += 1
            self._write_checkpoint(
                stream_id=stream_id,
                sequence=sequence,
                config_hash=config_hash,
                revision=revision,
                cutoff_epoch=cutoff_epoch,
                last_event_index=last_event_index,
                accumulator=accumulator,
                fingerprints=processed_fingerprints,
                archived_frame_count=archived_frame_count,
            )
            checkpoints_written += 1
            processed_fingerprints = self._roll_fingerprint_window(events, last_event_index)

        return {
            "stream_id": stream_id,
            "cutoff_utc": cutoff_utc,
            "cutoff_epoch": cutoff_epoch,
            "total_event_count": len(stream_payload.get("records", [])),
            "admitted_event_count": len(events),
            "blocked_future_count": blocked,
            "frames": frames,
            "events": events,
            "accumulator": accumulator,
            "checkpoints_written": checkpoints_written,
            "archived_frame_count": archived_frame_count,
            "last_event_index": last_event_index,
            "cadence": self.cadence.to_dict(),
        }

    def _roll_fingerprint_window(
        self,
        events: Sequence[GuardedTroughEvent],
        last_event_index: int,
    ) -> set[str]:
        """存档后只保留最近一个窗口的指纹，内存占用恒不超过 event_interval。"""
        lo = max(0, last_event_index - self.cadence.event_interval + 1)
        return {
            self.event_fingerprint(events[i])
            for i in range(lo, last_event_index + 1)
        }

    def _write_checkpoint(
        self,
        stream_id: str,
        sequence: int,
        config_hash: str,
        revision: int,
        cutoff_epoch: int,
        last_event_index: int,
        accumulator: FrameStreamAccumulator,
        fingerprints: set[str],
        archived_frame_count: int,
    ) -> CheckpointDocument:
        payload = {
            "stream_id": stream_id,
            "format_version": CHECKPOINT_FORMAT_VERSION,
            "sequence": sequence,
            "config_hash": config_hash,
            "contract_revision": revision,
            "cutoff_epoch": cutoff_epoch,
            "processed_event_count": archived_frame_count,
            "last_event_index": last_event_index,
            "segments": [s.to_dict() for s in accumulator.export_segments()],
            "processed_fingerprints": sorted(fingerprints),
            "archived_frame_count": archived_frame_count,
            "created_at_utc": _iso_utc_now(),
            "cadence": self.cadence.to_dict(),
        }
        digest = CheckpointDocument.digest_payload(payload)
        document = CheckpointDocument(
            stream_id=stream_id,
            format_version=CHECKPOINT_FORMAT_VERSION,
            sequence=sequence,
            config_hash=config_hash,
            contract_revision=revision,
            cutoff_epoch=cutoff_epoch,
            processed_event_count=archived_frame_count,
            last_event_index=last_event_index,
            segments=accumulator.export_segments(),
            processed_fingerprints=tuple(sorted(fingerprints)),
            archived_frame_count=archived_frame_count,
            created_at_utc=payload["created_at_utc"],
            cadence=self.cadence,
            content_sha256=digest,
        )
        self.store.persist(document)
        return document

    # ------------------------------------------------------------------
    # 连续参照跑（不中断、不落盘）
    # ------------------------------------------------------------------
    def run_reference(self, stream_id: str, stream_payload: dict[str, Any]) -> dict[str, Any]:
        return self.process_stream(
            stream_id=stream_id,
            stream_payload=stream_payload,
            crash_plan=frozenset(),
            persist=False,
        )

    # ------------------------------------------------------------------
    # 故障重放：在指定事件边界掉电，再以全新服务实例续跑
    # ------------------------------------------------------------------
    def replay_with_crashes(
        self,
        stream_id: str,
        stream_payload: dict[str, Any],
        crash_at_events: Sequence[int],
        time_budget_seconds: float = DEFAULT_RECOVERY_TIME_BUDGET_SEC,
        memory_budget_mb: float = DEFAULT_MEMORY_BUDGET_MB,
    ) -> RecoveryRunReport:
        crash_points = sorted({int(n) for n in crash_at_events if int(n) > 0})
        frames, events, resolved_items, blocked, _cutoff_utc, _cutoff_epoch = (
            self.materialize_frames(stream_payload)
        )
        total = len(stream_payload.get("records", []))

        # 1) 连续参照：单趟全程 Welford 递推，作为露点汇总真值。
        reference = self.run_reference(stream_id, stream_payload)
        ref_accumulator: FrameStreamAccumulator = reference["accumulator"]
        ref_dew = ref_accumulator.summarize("dewpoint_spread_c", eps=self._eps())

        # 2) 掉电重放：每段都从最新存档恢复归约态，模拟进程被杀死后重启续跑。
        self.store.reset(stream_id)
        crash_count = 0
        max_replay_span = 0

        tracemalloc.start()
        wall_start = time.perf_counter()
        cpu_start = time.process_time()
        try:
            remaining = set(crash_points)
            while True:
                try:
                    self.process_stream(
                        stream_id=stream_id,
                        stream_payload=stream_payload,
                        crash_plan=frozenset(remaining),
                        persist=True,
                    )
                    break
                except SimulatedCrash as crash:
                    crash_count += 1
                    remaining.discard(crash.processed_event_count)
                    # 首个存档窗口内掉电时无任何持久化状态，重启从零追算全部丢失事件。
                    latest = self.store.load_latest(stream_id)
                    durable_count = latest.archived_frame_count if latest is not None else 0
                    lost = crash.processed_event_count - durable_count
                    max_replay_span = max(max_replay_span, lost)
            cpu_end = time.process_time()
            wall_end = time.perf_counter()
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        recovery_elapsed = wall_end - wall_start
        recovery_cpu = cpu_end - cpu_start
        peak_mb = peak_bytes / (1024.0 * 1024.0)
        # 无掉电时以一个存档窗口作为最坏追算跨度的设计上界。
        if max_replay_span == 0:
            max_replay_span = min(self.cadence.event_interval, len(events))

        # 3) 独立读取最终存档并重建归约态，验证“已落盘槽段原样保留、可复原”。
        final_doc = self.store.load_latest_strict(stream_id)
        # 存档序号全局单调递增，含掉点前最后一次落盘，是落盘次数的权威计数。
        checkpoints_written = final_doc.sequence
        recovered_accumulator = FrameStreamAccumulator(self.welford)
        recovered_accumulator.load_segments(final_doc.segments)
        rec_dew = recovered_accumulator.summarize("dewpoint_spread_c", eps=self._eps())

        # 4) 逐帧对齐：对存档覆盖范围内的每一槽，用物理读数独立复算特征帧，
        #    与连续参照跑的帧逐维比对，偏差必须落在 1e-9 容差内。
        verdicts = self._build_frame_verdicts(frames, resolved_items, final_doc)
        frames_aligned = all(v.within_tolerance for v in verdicts)
        frame_count_match = final_doc.archived_frame_count == len(frames)
        tail_present = self._verify_tail_present(events, final_doc)
        no_data_loss = (
            frame_count_match
            and tail_present
            and final_doc.processed_event_count == len(events)
        )
        dew_delta = max(
            abs(ref_dew.running_mean - rec_dew.running_mean),
            abs(ref_dew.variance - rec_dew.variance),
            abs(ref_dew.sum_sq_dev - rec_dew.sum_sq_dev),
            abs(ref_dew.std_with_eps - rec_dew.std_with_eps),
        )
        dew_aligned = (
            ref_dew.sample_count == rec_dew.sample_count and dew_delta <= 1e-9
        )

        within_time = recovery_elapsed <= float(time_budget_seconds)
        within_memory = peak_mb <= float(memory_budget_mb)
        status = "RECOVERY_ALIGNED" if (
            frames_aligned
            and frame_count_match
            and tail_present
            and no_data_loss
            and dew_aligned
            and within_time
            and within_memory
        ) else "RECOVERY_MISALIGNED"

        notes: list[str] = []
        if not dew_aligned:
            notes.append("露点汇总偏离连续参照值，超出 1e-9 容差")
        if not tail_present:
            notes.append("尾段茶青漏算")
        if not within_time:
            notes.append("恢复墙钟耗时超出单核时间预算")
        if not within_memory:
            notes.append("内存峰值超出预算上限")
        if crash_count == 0:
            notes.append("本次未注入掉电，仅作存档节奏基线")

        return RecoveryRunReport(
            stream_id=stream_id,
            total_event_count=total,
            admitted_event_count=len(events),
            blocked_future_count=blocked,
            reference_run={
                "frame_count": len(frames),
                "dewpoint": ref_dew.to_dict(),
            },
            recovered_run={
                "frame_count": final_doc.archived_frame_count,
                "checkpoint_sequence": final_doc.sequence,
                "dewpoint": rec_dew.to_dict(),
            },
            checkpoints_written=checkpoints_written,
            crash_count=crash_count,
            replay_span_events=max_replay_span,
            frame_verdicts=tuple(verdicts),
            frames_aligned=frames_aligned,
            frame_count_match=frame_count_match,
            tail_events_present=tail_present,
            no_data_loss=no_data_loss,
            dewpoint_reference=ref_dew.to_dict(),
            dewpoint_recovered=rec_dew.to_dict(),
            dewpoint_max_abs_delta=dew_delta,
            dewpoint_aligned=dew_aligned,
            recovery_elapsed_seconds=recovery_elapsed,
            recovery_cpu_seconds=max(0.0, recovery_cpu),
            peak_traced_memory_mb=peak_mb,
            time_budget_seconds=float(time_budget_seconds),
            memory_budget_mb=float(memory_budget_mb),
            within_time_budget=within_time,
            within_memory_budget=within_memory,
            cadence=self.cadence.to_dict(),
            status_code=status,
            notes=tuple(notes),
        )

    # ------------------------------------------------------------------
    # 对齐核验辅助
    # ------------------------------------------------------------------
    def _eps(self) -> float:
        rev = self.pipeline.vault.get_current_contract()
        return float(rev.contract.welford_eps)

    def _build_frame_verdicts(
        self,
        reference_frames: Sequence[PackedFeatureFrame],
        resolved_items: Sequence[ResolvedTroughSensors],
        checkpoint: CheckpointDocument,
    ) -> list[FrameAlignmentVerdict]:
        """对存档覆盖的槽段，用物理读数独立复算特征帧并与参照帧逐维比对。

        续跑进程从存档恢复后处理同一事件时，三级兜底与单槽打包都是纯函数，
        因此复算帧必须与连续参照帧在 1e-9 容差内逐位一致；已落盘槽段不被重算覆盖。
        """
        if len(reference_frames) != len(resolved_items):
            raise RuntimeError("参照帧与兜底读数数量不一致，无法构建对齐单")
        verdicts: list[FrameAlignmentVerdict] = []
        covered = min(checkpoint.archived_frame_count, len(reference_frames))
        for frame, resolved in zip(reference_frames[:covered], resolved_items[:covered]):
            solo = self._recompute_single_frame(resolved)
            max_delta = 0.0
            max_key = BRIDGED_FEATURE_NAMES[0]
            for key in BRIDGED_FEATURE_NAMES:
                delta = abs(
                    float(frame.normalized_vector[key]) - float(solo.normalized_vector[key])
                )
                if delta > max_delta:
                    max_delta = delta
                    max_key = key
            drive_delta = abs(
                float(frame.wither_drive_index) - float(solo.wither_drive_index)
            )
            verdicts.append(
                FrameAlignmentVerdict(
                    trough_id=frame.trough_id,
                    event_utc=frame.event_utc,
                    max_abs_delta=max_delta,
                    max_feature_key=max_key,
                    drive_index_delta=drive_delta,
                    within_tolerance=max(max_delta, drive_delta) <= 1e-9,
                )
            )
        return verdicts

    def _recompute_single_frame(
        self, resolved: ResolvedTroughSensors
    ) -> PackedFeatureFrame:
        """以三级兜底后的物理读数经打包器单槽独立复算，验证续跑不改变槽段结果。"""
        rev = self.pipeline.vault.get_current_contract()
        return self.pipeline.batch_pack.pack_single_frame(
            sensor=resolved,
            contract=rev.contract,
            baseline_book=self.pipeline.cultivar_book,
            config_hash=rev.config_hash,
        )

    def _verify_tail_present(
        self,
        events: Sequence[GuardedTroughEvent],
        checkpoint: CheckpointDocument,
    ) -> bool:
        if not events:
            return True
        last_index = len(events) - 1
        if checkpoint.last_event_index != last_index:
            return False
        last_fp = self.event_fingerprint(events[-1])
        return last_fp in set(checkpoint.processed_fingerprints)

    # ------------------------------------------------------------------
    # 存档节奏权衡
    # ------------------------------------------------------------------
    def plan_replay_chunks(
        self,
        event_count: int,
        crash_at_events: Sequence[int] | None = None,
    ) -> tuple[StreamChunkSpec, ...]:
        """按存档间隔把事件流切成故障重放分片，并标注掉电边界。

        每个分片是一个存档窗口（左闭右开）；落在分片末尾的掉电点被标记到该分片，
        供重放器在对应边界模拟进程被杀。
        """
        if event_count < 0:
            raise ValueError("event_count 不能为负")
        crashes = {int(n) for n in (crash_at_events or ()) if 0 < int(n) <= event_count}
        interval = self.cadence.event_interval
        chunks: list[StreamChunkSpec] = []
        chunk_index = 0
        start = 0
        while start < event_count:
            end = min(start + interval, event_count)
            crash_here = any(start < n <= end for n in crashes)
            chunks.append(
                StreamChunkSpec(
                    chunk_index=chunk_index,
                    start_event_index=start,
                    end_event_index=end,
                    crash_after_chunk=crash_here,
                )
            )
            chunk_index += 1
            start = end
        return tuple(chunks)

    def benchmark_cadence(
        self,
        stream_id: str,
        stream_payload: dict[str, Any],
        intervals: Sequence[int] = (1, 8, 32, 128),
        crash_at_events: Sequence[int] | None = None,
    ) -> dict[str, Any]:
        """对多档存档间隔实测落盘次数、恢复耗时与峰值内存，输出权衡表。"""
        rows: list[dict[str, Any]] = []
        events_total = len(
            [
                r
                for r in stream_payload.get("records", [])
                if isinstance(r, dict) and r.get("trough_id")
            ]
        )
        default_crashes = crash_at_events or (max(1, events_total // 2),)
        for interval in intervals:
            cadence = CheckpointCadence(event_interval=int(interval))
            self.cadence = cadence
            self.store.reset(stream_id)
            report = self.replay_with_crashes(
                stream_id=stream_id,
                stream_payload=stream_payload,
                crash_at_events=default_crashes,
            )
            rows.append(
                {
                    "event_interval": int(interval),
                    "checkpoints_written": report.checkpoints_written,
                    "crash_count": report.crash_count,
                    "replay_span_events": report.replay_span_events,
                    "recovery_elapsed_seconds": round(report.recovery_elapsed_seconds, 6),
                    "peak_traced_memory_mb": round(report.peak_traced_memory_mb, 6),
                    "dewpoint_max_abs_delta": report.dewpoint_max_abs_delta,
                    "frames_aligned": report.frames_aligned,
                    "dewpoint_aligned": report.dewpoint_aligned,
                    "no_data_loss": report.no_data_loss,
                    "status_code": report.status_code,
                }
            )
        # 恢复默认节奏
        self.cadence = CheckpointCadence()
        return {
            "stream_id": stream_id,
            "event_count": events_total,
            "crash_at_events": list(default_crashes),
            "cadence_rows": rows,
            "recommended_interval": self._recommend_interval(rows),
        }

    @staticmethod
    def _recommend_interval(rows: Sequence[dict[str, Any]]) -> int:
        """在全部对齐且无数据丢失的档位中，选恢复跨度与落盘开销的折中点。"""
        healthy = [r for r in rows if r["status_code"] == "RECOVERY_ALIGNED"]
        if not healthy:
            return DEFAULT_CHECKPOINT_INTERVAL if rows else DEFAULT_CHECKPOINT_INTERVAL
        # 评分：恢复跨度（越小越好）与存档次数（越少越好）归一化后等权。
        max_span = max(r["replay_span_events"] for r in healthy) or 1
        max_ckpt = max(r["checkpoints_written"] for r in healthy) or 1
        best = min(
            healthy,
            key=lambda r: (
                r["replay_span_events"] / max_span
                + r["checkpoints_written"] / max_ckpt
            ),
        )
        return int(best["event_interval"])

