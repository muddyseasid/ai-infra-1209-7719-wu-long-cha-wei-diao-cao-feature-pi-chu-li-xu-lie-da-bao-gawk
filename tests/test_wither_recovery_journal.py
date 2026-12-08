"""断点续跑恢复引擎单元与对齐核验测试。"""

import json
import math
import tempfile
import unittest
from pathlib import Path

from tea_wither_feats.dewpoint_welford_stat import DewpointWelfordStatService
from tea_wither_feats.leaf_schema_bridge.contracts import BRIDGED_FEATURE_NAMES
from tea_wither_feats.pipeline import TeaWitherFeaturePipeline
from tea_wither_feats.wither_recovery_journal import (
    CHECKPOINT_FORMAT_VERSION,
    CheckpointCadence,
    CheckpointCorruptionError,
    CheckpointDocument,
    CheckpointStore,
    FrameStreamAccumulator,
    SimulatedCrash,
    WitherRecoveryJournalService,
    synthesize_night_stream,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DEGRADED = PROJECT_ROOT / "sample_data" / "probe_outage_and_leak.json"


def _load_sample() -> dict:
    return json.loads(SAMPLE_DEGRADED.read_text(encoding="utf-8"))


def _synthesize_stream(event_count: int, batch_id: str = "synthetic-night") -> dict:
    return synthesize_night_stream(event_count, batch_id=batch_id)


class RecoveryTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_file = Path(self.tmpdir.name) / "wither.sqlite"
        self.ckpt_dir = Path(self.tmpdir.name) / "ckpt"
        self.payload = _load_sample()
        self.pipeline = TeaWitherFeaturePipeline(db_file=self.db_file)
        self.store = CheckpointStore(self.ckpt_dir)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def build_service(self, interval: int = 2) -> WitherRecoveryJournalService:
        return WitherRecoveryJournalService(
            pipeline=self.pipeline,
            checkpoint_store=self.store,
            cadence=CheckpointCadence(event_interval=interval),
        )


class TestCheckpointStore(RecoveryTestBase):
    def test_persist_and_reload_roundtrip(self) -> None:
        service = self.build_service()
        service.process_stream("stream-a", self.payload, persist=True)
        doc = self.store.load_latest_strict("stream-a")
        self.assertEqual(doc.format_version, CHECKPOINT_FORMAT_VERSION)
        self.assertGreater(doc.sequence, 0)
        self.assertTrue(doc.segments)
        # 重新加载的文档自校验通过且内容一致。
        again = self.store.load_latest("stream-a")
        self.assertEqual(again.to_dict(), doc.to_dict())

    def test_rolling_retention_keeps_last_two(self) -> None:
        service = self.build_service(interval=1)
        stream = _synthesize_stream(6)
        service.process_stream("stream-roll", stream, persist=True)
        sequences = self.store.list_sequences("stream-roll")
        # 6 条事件 + 尾段 => 6 个序号，但滚动只保留最近两版。
        self.assertLessEqual(len(sequences), CheckpointStore.RETAIN_VERSIONS)
        self.assertEqual(sequences, sorted(sequences)[-CheckpointStore.RETAIN_VERSIONS:])

    def test_corrupted_latest_falls_back_to_older(self) -> None:
        service = self.build_service(interval=1)
        stream = _synthesize_stream(5)
        service.process_stream("stream-corrupt", stream, persist=True)
        paths = self.store._glob_paths("stream-corrupt")
        self.assertGreaterEqual(len(paths), 2)
        latest = max(paths, key=lambda p: p.name)
        latest.write_text("{not-a-valid-checkpoint", encoding="utf-8")
        # 最新档损坏时自动回退到更早的完整存档，而不是抛错或带病续跑。
        fallback = self.store.load_latest("stream-corrupt")
        self.assertIsNotNone(fallback)
        self.assertLess(fallback.sequence, int(latest.stem.split(".")[-1]))

    def test_tampered_checksum_rejected(self) -> None:
        service = self.build_service(interval=1)
        service.process_stream("stream-tamper", self.payload, persist=True)
        path = max(self.store._glob_paths("stream-tamper"), key=lambda p: p.name)
        doc = json.loads(path.read_text(encoding="utf-8"))
        doc["processed_event_count"] = doc["processed_event_count"] + 100
        path.write_text(json.dumps(doc), encoding="utf-8")
        # 严格校验最新档本身必须拒绝被篡改的存档。
        with self.assertRaises(CheckpointCorruptionError):
            self.store.verify_newest("stream-tamper")
        # 容错读取则回退到上一版完整存档，恢复流程不带病续跑。
        fallback = self.store.load_latest("stream-tamper")
        self.assertIsNotNone(fallback)
        self.assertLess(fallback.sequence, int(path.stem.split(".")[-1]))

    def test_unknown_format_version_rejected(self) -> None:
        service = self.build_service()
        service.process_stream("stream-ver", self.payload, persist=True)
        path = self.store._glob_paths("stream-ver")[0]
        doc = json.loads(path.read_text(encoding="utf-8"))
        doc["format_version"] = 999
        with self.assertRaises(ValueError):
            CheckpointDocument.from_dict(doc)


class TestFrameStreamAccumulator(unittest.TestCase):
    def setUp(self) -> None:
        self.welford = DewpointWelfordStatService()

    def test_segmented_merge_equals_single_pass(self) -> None:
        values = [68.0, 71.5, 73.2, 69.8, 74.1, 70.4, 72.0, 67.9]
        full = self.welford.accumulate_series("rel_humidity_pct", values)

        acc = FrameStreamAccumulator(self.welford)
        # 分三段独立存档后再合并。
        for chunk in (values[:2], values[2:5], values[5:]):
            for v in chunk:
                acc.absorb_resolved(
                    "tieguanyin",
                    {k: (v if k == "rel_humidity_pct" else 1.0) for k in BRIDGED_FEATURE_NAMES},
                )
        merged = acc.entry("tieguanyin", "rel_humidity_pct")
        self.assertEqual(merged.sample_count, full.sample_count)
        self.assertAlmostEqual(merged.running_mean, full.running_mean, places=12)
        self.assertAlmostEqual(merged.sum_sq_dev, full.sum_sq_dev, places=9)

    def test_export_and_reload_segments_preserves_state(self) -> None:
        acc = FrameStreamAccumulator(self.welford)
        for i in range(4):
            acc.absorb_resolved(
                "dahongpao",
                {k: float(i + 1) for k in BRIDGED_FEATURE_NAMES},
            )
        exported = acc.export_segments()
        rebuilt = FrameStreamAccumulator(self.welford)
        rebuilt.load_segments(exported)
        for segment in exported:
            again = rebuilt.entry(segment.cultivar, segment.feature_key)
            self.assertEqual(again.sample_count, segment.sample_count)
            self.assertEqual(again.running_mean, segment.running_mean)
            self.assertEqual(again.sum_sq_dev, segment.sum_sq_dev)


class TestCrashRecoveryAlignment(RecoveryTestBase):
    def test_mid_window_crash_recovers_exact_dewpoint(self) -> None:
        service = self.build_service(interval=2)
        report = service.replay_with_crashes(
            "stream-mid", self.payload, crash_at_events=[3]
        ).to_dict()
        self.assertEqual(report["status_code"], "RECOVERY_ALIGNED")
        self.assertTrue(report["frames_aligned"])
        self.assertTrue(report["dewpoint_aligned"])
        self.assertEqual(report["dewpoint_max_abs_delta"], 0.0)
        # 掉点发生在第二窗口的第 1 条，追算跨度恰为 1。
        self.assertEqual(report["replay_span_events"], 1)
        self.assertEqual(report["crash_count"], 1)

    def test_multiple_crashes_no_data_loss(self) -> None:
        service = self.build_service(interval=1)
        report = service.replay_with_crashes(
            "stream-multi", self.payload, crash_at_events=[1, 2, 3]
        ).to_dict()
        self.assertEqual(report["status_code"], "RECOVERY_ALIGNED")
        self.assertTrue(report["no_data_loss"])
        self.assertTrue(report["tail_events_present"])
        self.assertEqual(report["crash_count"], 3)
        self.assertEqual(
            report["recovered_run"]["frame_count"],
            report["reference_run"]["frame_count"],
        )

    def test_crash_before_first_checkpoint_starts_from_zero(self) -> None:
        service = self.build_service(interval=8)
        report = service.replay_with_crashes(
            "stream-early", self.payload, crash_at_events=[1]
        ).to_dict()
        self.assertEqual(report["status_code"], "RECOVERY_ALIGNED")
        # 首窗口内掉电，重启从零追算该事件。
        self.assertEqual(report["replay_span_events"], 1)
        self.assertTrue(report["no_data_loss"])

    def test_future_leak_records_never_enter_reduction(self) -> None:
        service = self.build_service(interval=2)
        report = service.replay_with_crashes(
            "stream-leak", self.payload, crash_at_events=[2]
        ).to_dict()
        self.assertEqual(report["blocked_future_count"], 1)
        # 样本含 4 条记录，其中 1 条未来诱饵被拦截，归约样本仅 3 条。
        self.assertEqual(report["admitted_event_count"], 3)
        self.assertEqual(report["dewpoint_reference"]["sample_count"], 3)
        self.assertEqual(report["dewpoint_recovered"]["sample_count"], 3)

    def test_frame_verdicts_cover_all_archived_frames(self) -> None:
        service = self.build_service(interval=2)
        report = service.replay_with_crashes(
            "stream-verdicts", self.payload, crash_at_events=[2]
        )
        self.assertEqual(len(report.frame_verdicts), report.admitted_event_count)
        for verdict in report.frame_verdicts:
            self.assertTrue(verdict.within_tolerance)
            self.assertLessEqual(verdict.max_abs_delta, 1e-9)

    def test_resume_skips_archived_segment_by_index(self) -> None:
        service = self.build_service(interval=2)
        # 第一段处理后掉电。
        with self.assertRaises(SimulatedCrash):
            service.process_stream(
                "stream-resume", self.payload, crash_plan=frozenset({2})
            )
        doc_after_crash = self.store.load_latest_strict("stream-resume")
        self.assertEqual(doc_after_crash.archived_frame_count, 2)
        # 重启续跑：已落盘的 2 条按序号跳过，仅处理剩余 1 条，不重复归约。
        outcome = service.process_stream("stream-resume", self.payload, persist=True)
        self.assertEqual(outcome["archived_frame_count"], 3)
        final = self.store.load_latest_strict("stream-resume")
        self.assertEqual(final.processed_event_count, 3)
        self.assertEqual(final.last_event_index, 2)

    def test_cross_contract_checkpoint_rejected(self) -> None:
        service = self.build_service(interval=2)
        service.process_stream("stream-hash", self.payload, persist=True)
        path = max(self.store._glob_paths("stream-hash"), key=lambda p: p.name)
        doc = json.loads(path.read_text(encoding="utf-8"))
        # 仅篡改 config_hash 并重算校验和，隔离出版本漂移这一变量。
        doc["config_hash"] = "deadbeefdeadbeef"
        body = {k: v for k, v in doc.items() if k != "content_sha256"}
        doc["content_sha256"] = CheckpointDocument.digest_payload(body)
        path.write_text(json.dumps(doc), encoding="utf-8")
        with self.assertRaises(ValueError):
            service.process_stream("stream-hash", self.payload, persist=True)

    def test_recovered_matches_reference_on_large_synthetic_stream(self) -> None:
        stream = _synthesize_stream(120)
        service = self.build_service(interval=16)
        report = service.replay_with_crashes(
            "stream-large", stream, crash_at_events=[37, 88]
        ).to_dict()
        self.assertEqual(report["status_code"], "RECOVERY_ALIGNED")
        self.assertEqual(report["admitted_event_count"], 120)
        self.assertEqual(report["dewpoint_reference"]["sample_count"], 120)
        self.assertTrue(report["frames_aligned"])
        self.assertTrue(report["dewpoint_aligned"])
        self.assertTrue(report["no_data_loss"])
        self.assertLessEqual(report["replay_span_events"], 16)

    def test_fresh_service_instance_resumes_from_disk_checkpoint(self) -> None:
        """用全新 pipeline/service 实例模拟真实进程重启，仅依赖磁盘存档续跑。"""
        stream = _synthesize_stream(50)
        first = self.build_service(interval=10)
        with self.assertRaises(SimulatedCrash):
            first.process_stream("stream-restart", stream, crash_plan=frozenset({25}))
        on_disk = self.store.load_latest_strict("stream-restart")
        self.assertEqual(on_disk.archived_frame_count, 20)  # 最近一次存档落在第 20 条

        # 全新对象：无任何内存态，只能从磁盘存档恢复。
        restarted_pipeline = TeaWitherFeaturePipeline(
            db_file=Path(self.tmpdir.name) / "wither_restart.sqlite"
        )
        restarted = WitherRecoveryJournalService(
            pipeline=restarted_pipeline,
            checkpoint_store=CheckpointStore(self.ckpt_dir),
            cadence=CheckpointCadence(event_interval=10),
        )
        outcome = restarted.process_stream("stream-restart", stream, persist=True)
        self.assertEqual(outcome["archived_frame_count"], 50)
        self.assertEqual(outcome["last_event_index"], 49)

        # 重启实例的汇总与一个不中断参照实例的单趟递推一致。
        ref_pipeline = TeaWitherFeaturePipeline(
            db_file=Path(self.tmpdir.name) / "wither_ref.sqlite"
        )
        ref_service = WitherRecoveryJournalService(
            pipeline=ref_pipeline,
            checkpoint_store=CheckpointStore(Path(self.tmpdir.name) / "ckpt_ref"),
            cadence=CheckpointCadence(event_interval=10),
        )
        reference = ref_service.run_reference("stream-ref", stream)
        ref_dew = reference["accumulator"].summarize(
            "dewpoint_spread_c", eps=ref_pipeline.vault.get_current_contract().contract.welford_eps
        )
        final = self.store.load_latest_strict("stream-restart")
        recovered = FrameStreamAccumulator(restarted_pipeline.welford_stat)
        recovered.load_segments(final.segments)
        rec_dew = recovered.summarize(
            "dewpoint_spread_c", eps=restarted_pipeline.vault.get_current_contract().contract.welford_eps
        )
        self.assertEqual(rec_dew.sample_count, ref_dew.sample_count)
        self.assertAlmostEqual(rec_dew.running_mean, ref_dew.running_mean, places=12)
        self.assertAlmostEqual(rec_dew.variance, ref_dew.variance, places=12)

    def test_budget_breach_flips_status_and_note(self) -> None:
        service = self.build_service(interval=2)
        # 刻意把预算压到不可能满足的值，验证状态码与备注如实反映越界。
        report = service.replay_with_crashes(
            "stream-budget",
            self.payload,
            crash_at_events=[2],
            time_budget_seconds=0.0,
            memory_budget_mb=0.0,
        ).to_dict()
        self.assertEqual(report["status_code"], "RECOVERY_MISALIGNED")
        self.assertFalse(report["within_time_budget"])
        self.assertFalse(report["within_memory_budget"])
        self.assertTrue(any("时间预算" in n for n in report["notes"]))
        self.assertTrue(any("内存峰值" in n for n in report["notes"]))


class TestCadenceBenchmark(RecoveryTestBase):
    def test_benchmark_ranks_intervals_and_recommends(self) -> None:
        stream = _synthesize_stream(80)
        service = self.build_service(interval=32)
        result = service.benchmark_cadence(
            "stream-bench",
            stream,
            intervals=(1, 8, 32, 128),
            crash_at_events=(40,),
        )
        self.assertEqual(len(result["cadence_rows"]), 4)
        for row in result["cadence_rows"]:
            self.assertEqual(row["status_code"], "RECOVERY_ALIGNED")
            self.assertTrue(row["no_data_loss"])
            self.assertEqual(row["dewpoint_max_abs_delta"], 0.0)
        # 存档越密，落盘次数越多。
        ckpt_counts = [r["checkpoints_written"] for r in result["cadence_rows"]]
        self.assertEqual(ckpt_counts, sorted(ckpt_counts, reverse=True))
        # 推荐档位必须来自实测健康档位。
        self.assertIn(
            result["recommended_interval"],
            [r["event_interval"] for r in result["cadence_rows"]],
        )

    def test_denser_cadence_caps_replay_span(self) -> None:
        stream = _synthesize_stream(64)
        service = self.build_service(interval=1)
        result = service.benchmark_cadence(
            "stream-span", stream, intervals=(1, 32), crash_at_events=(30,)
        )
        by_interval = {r["event_interval"]: r for r in result["cadence_rows"]}
        self.assertLessEqual(
            by_interval[1]["replay_span_events"],
            by_interval[32]["replay_span_events"],
        )


class TestCadenceContract(unittest.TestCase):
    def test_invalid_interval_rejected(self) -> None:
        with self.assertRaises(ValueError):
            CheckpointCadence(event_interval=0)

    def test_invalid_wall_seconds_rejected(self) -> None:
        with self.assertRaises(ValueError):
            CheckpointCadence(event_interval=4, max_wall_seconds=-1.0)


class TestReplayChunkPlanning(RecoveryTestBase):
    def test_chunks_partition_full_range_and_flag_crashes(self) -> None:
        service = self.build_service(interval=10)
        chunks = service.plan_replay_chunks(25, crash_at_events=[10, 23])
        self.assertEqual([c.start_event_index for c in chunks], [0, 10, 20])
        self.assertEqual([c.end_event_index for c in chunks], [10, 20, 25])
        self.assertEqual([c.size for c in chunks], [10, 10, 5])
        self.assertTrue(chunks[0].crash_after_chunk)
        self.assertFalse(chunks[1].crash_after_chunk)
        self.assertTrue(chunks[2].crash_after_chunk)
        # 分片首尾相接、无重叠无缺口。
        for prev, nxt in zip(chunks, chunks[1:]):
            self.assertEqual(prev.end_event_index, nxt.start_event_index)

    def test_out_of_range_crash_ignored(self) -> None:
        service = self.build_service(interval=10)
        chunks = service.plan_replay_chunks(10, crash_at_events=[0, 11, 10])
        self.assertEqual(len(chunks), 1)
        self.assertTrue(chunks[0].crash_after_chunk)


if __name__ == "__main__":
    unittest.main()
