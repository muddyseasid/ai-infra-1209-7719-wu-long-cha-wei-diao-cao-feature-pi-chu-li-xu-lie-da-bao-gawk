import math
import unittest
from pathlib import Path

from tea_wither_feats.dewpoint_welford_stat import DewpointWelfordStatService
from tea_wither_feats.leaf_schema_bridge import BRIDGED_FEATURE_NAMES


class TestDewpointWelfordStat(unittest.TestCase):
    def setUp(self) -> None:
        self.service = DewpointWelfordStatService(eps=1e-8)

    def test_large_offset_and_constant_series(self) -> None:
        offset_series = [1e9 + 1.0, 1e9 + 2.0, 1e9 + 3.0, 1e9 + 4.0]
        stat = self.service.accumulate_series("trough_temp_c", offset_series)
        self.assertAlmostEqual(stat.running_mean, 1e9 + 2.5, places=5)
        self.assertAlmostEqual(stat.variance, 1.25, places=6)

        const_stat = self.service.accumulate_series("airflow_mps", [1.2, 1.2, 1.2])
        self.assertEqual(const_stat.variance, 0.0)
        z, zero_flag = self.service.zscore_scalar(1.2, const_stat)
        self.assertTrue(zero_flag)
        self.assertTrue(math.isfinite(z))
        self.assertEqual(z, 0.0)

    def test_combine_segments_matches_full_pass(self) -> None:
        vals = [68.0, 71.5, 73.2, 69.8, 74.1, 70.4]
        full = self.service.accumulate_series("rel_humidity_pct", vals)
        part_a = self.service.accumulate_series("rel_humidity_pct", vals[:2])
        part_b = self.service.accumulate_series("rel_humidity_pct", vals[2:])
        combined = self.service.combine_segments(part_a, part_b)
        self.assertEqual(combined.sample_count, full.sample_count)
        self.assertAlmostEqual(combined.running_mean, full.running_mean, places=11)
        self.assertAlmostEqual(combined.variance, full.variance, places=11)

    def test_eps_inside_sqrt_denominator(self) -> None:
        stat = self.service.accumulate_series("leaf_bed_cm", [6.5, 6.5, 6.5])
        z, is_zero = self.service.zscore_scalar(6.501, stat, eps_override=1e-8)
        self.assertTrue(is_zero)
        self.assertAlmostEqual(z, 0.001 / math.sqrt(1e-8), places=5)

    def test_load_cultivar_book_and_fallback(self) -> None:
        seed_path = Path(__file__).resolve().parents[1] / "configs" / "wither_seed.json"
        book = self.service.load_cultivar_book(seed_path)
        tgy = book.stats_for_cultivar("tieguanyin")
        unknown = book.stats_for_cultivar("unknown_cultivar")
        self.assertEqual(set(tgy.keys()), set(BRIDGED_FEATURE_NAMES))
        self.assertEqual(len(unknown), len(BRIDGED_FEATURE_NAMES))

    def test_normalize_resolved_values_flags_zero_var(self) -> None:
        stats = {
            k: self.service.accumulate_series(k, [1.0, 1.0, 1.0] if k == "airflow_mps" else [1.0, 2.0])
            for k in BRIDGED_FEATURE_NAMES
        }
        resolved = {k: 1.5 for k in BRIDGED_FEATURE_NAMES}
        resolved["airflow_mps"] = 1.0
        frame = self.service.normalize_resolved_values("T-1", "tieguanyin", resolved, stats)
        self.assertEqual(frame.zero_var_features, ("airflow_mps",))
        self.assertEqual(len(frame.ordered_tuple()), len(BRIDGED_FEATURE_NAMES))

    def test_non_finite_value_rejected(self) -> None:
        with self.assertRaises(ValueError):
            self.service.accumulate_series("trough_temp_c", [24.0, float("inf")])


if __name__ == "__main__":
    unittest.main()
