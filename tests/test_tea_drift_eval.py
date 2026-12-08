import unittest

from tea_wither_feats.tea_drift_eval import TeaDriftEvalService
from tea_wither_feats.trough_batch_pack.contracts import PackedFeatureFrame


def _frame(tid: str, bin_idx: int, tier: str, target: int, drive: float = 0.2) -> PackedFeatureFrame:
    return PackedFeatureFrame(
        trough_id=tid,
        room_id="R1",
        cultivar="tieguanyin",
        event_utc="2026-05-12T10:25:00Z",
        contract_revision=1,
        config_hash="h1",
        normalized_vector={"trough_temp_c": 0.1, "moisture_loss_rate": 0.2},
        wither_drive_index=drive,
        moisture_bin_index=bin_idx,
        highest_fallback_tier=tier,
        probe_confidence=0.9,
        ood_probe_alert=False,
        quality_target=target,
    )


class TestTeaDriftEval(unittest.TestCase):
    def setUp(self) -> None:
        self.evaluator = TeaDriftEvalService()

    def test_empty_and_zero_positive_safe(self) -> None:
        empty_res = self.evaluator.evaluate_frames([], num_moisture_bins=4)
        self.assertEqual(empty_res.status_code, "EMPTY_EVAL_BATCH")
        self.assertEqual(empty_res.frame_count, 0)

        zero_pos = self.evaluator.evaluate_frames(
            [_frame("T1", 1, "L1_PRIMARY_LIVE", target=0), _frame("T2", 2, "L2_NEIGHBOR_INTERP", target=0)],
            num_moisture_bins=4,
        )
        self.assertEqual(zero_pos.status_code, "ZERO_POSITIVE_LABELS")
        self.assertEqual(zero_pos.positive_rate, 0.0)
        self.assertAlmostEqual(zero_pos.live_probe_ratio, 0.5, places=6)

    def test_psi_zero_when_distributions_match(self) -> None:
        psi = self.evaluator.compute_psi([0.25, 0.25, 0.25, 0.25], [0.25, 0.25, 0.25, 0.25])
        self.assertAlmostEqual(psi, 0.0, places=9)

    def test_psi_increases_with_distribution_shift(self) -> None:
        low_shift = self.evaluator.compute_psi([0.25, 0.25, 0.25, 0.25], [0.30, 0.25, 0.25, 0.20])
        high_shift = self.evaluator.compute_psi([0.25, 0.25, 0.25, 0.25], [0.85, 0.05, 0.05, 0.05])
        self.assertGreater(high_shift, low_shift)

    def test_leakage_probe_detects_clean_vs_leaked(self) -> None:
        f_base = [_frame("T1", 1, "L1_PRIMARY_LIVE", 1, drive=0.20)]
        f_clean = [_frame("T1", 1, "L1_PRIMARY_LIVE", 1, drive=0.20)]
        f_dirty = [_frame("T1", 1, "L1_PRIMARY_LIVE", 1, drive=0.45)]
        self.assertTrue(self.evaluator.compare_frames_for_leakage(f_base, f_clean).leak_free)
        self.assertFalse(self.evaluator.compare_frames_for_leakage(f_base, f_dirty).leak_free)

    def test_eval_ok_with_positive_and_live_probes(self) -> None:
        frames = [
            _frame("A1", 0, "L1_PRIMARY_LIVE", 1),
            _frame("A2", 1, "L1_PRIMARY_LIVE", 1),
            _frame("A3", 2, "L1_PRIMARY_LIVE", 0),
            _frame("A4", 3, "L1_PRIMARY_LIVE", 1),
        ]
        summary = self.evaluator.evaluate_frames(frames, num_moisture_bins=4)
        self.assertEqual(summary.status_code, "EVAL_OK")
        self.assertAlmostEqual(summary.live_probe_ratio, 1.0, places=6)
        self.assertAlmostEqual(summary.moisture_bin_psi, 0.0, places=6)

    def test_compute_psi_handles_zero_sums(self) -> None:
        self.assertEqual(self.evaluator.compute_psi([0.0, 0.0], [1.0, 0.0]), 0.0)


if __name__ == "__main__":
    unittest.main()
