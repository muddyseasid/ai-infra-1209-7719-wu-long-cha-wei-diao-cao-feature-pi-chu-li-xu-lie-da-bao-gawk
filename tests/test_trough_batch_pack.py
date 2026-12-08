import math
import unittest
from pathlib import Path

from tea_wither_feats.dewpoint_welford_stat import DewpointWelfordStatService
from tea_wither_feats.probe_outage_mux.contracts import FALLBACK_L1_LIVE, ResolvedTroughSensors
from tea_wither_feats.tea_feat_vault.contracts import WitherFeatureContract
from tea_wither_feats.trough_batch_pack import TroughBatchPackService


def _sensor(tid: str, cultivar: str, mlr: float, temp: float) -> ResolvedTroughSensors:
    return ResolvedTroughSensors(
        trough_id=tid,
        room_id="ROOM-1",
        cultivar=cultivar,
        source_schema="v2",
        event_utc="2026-05-12T10:20:00Z",
        resolved_values={
            "trough_temp_c": temp,
            "rel_humidity_pct": 71.0,
            "airflow_mps": 1.2,
            "leaf_bed_cm": 6.5,
            "moisture_loss_rate": mlr,
            "dewpoint_spread_c": 5.4,
        },
        fallback_levels={"trough_temp_c": FALLBACK_L1_LIVE},
        highest_fallback_tier=FALLBACK_L1_LIVE,
        probe_confidence=0.92,
        ood_probe_alert=False,
        moisture_bin_index=2,
        quality_target=1,
    )


def _contract() -> WitherFeatureContract:
    return WitherFeatureContract(
        contract_id="c1",
        revision=1,
        schema_generation="v2",
        moisture_loss_bins=(0.0, 0.06, 0.12, 0.18, 0.28),
        temp_bounds_c=(14.0, 38.0),
        humidity_bounds_pct=(45.0, 95.0),
        airflow_bounds_mps=(0.1, 3.5),
        probe_ood_z_limit=3.5,
        probe_confidence_temp=1.25,
        welford_eps=1e-8,
    )


class TestTroughBatchPack(unittest.TestCase):
    def setUp(self) -> None:
        seed_path = Path(__file__).resolve().parents[1] / "configs" / "wither_seed.json"
        self.book = DewpointWelfordStatService.load_cultivar_book(seed_path)
        self.packer = TroughBatchPackService()
        self.contract = _contract()

    def test_single_vs_mixed_batch_invariant(self) -> None:
        target = _sensor("TGT", "tieguanyin", 0.128, 24.1)
        others = [
            _sensor("O1", "dahongpao", 0.19, 29.0),
            _sensor("O2", "shuixian", 0.05, 19.0),
            _sensor("O3", "tieguanyin", 0.22, 31.0),
            _sensor("O4", "dahongpao", 0.09, 21.0),
            _sensor("O5", "shuixian", 0.16, 26.5),
        ]
        solo = self.packer.pack_batch("b1", [target], self.contract, self.book, "h1")
        mixed = self.packer.pack_batch("b6", [target] + others, self.contract, self.book, "h1")
        self.assertTrue(mixed.invariant_verified)
        f_solo = solo.frames[0]
        f_mixed = mixed.frames[0]
        for k, v in f_solo.normalized_vector.items():
            self.assertLess(abs(v - f_mixed.normalized_vector[k]), 1e-6)
        self.assertLess(abs(f_solo.wither_drive_index - f_mixed.wither_drive_index), 1e-6)

    def test_wither_drive_index_bounded_in_tanh_range(self) -> None:
        extreme = _sensor("EXT", "tieguanyin", 0.55, 36.0)
        bundle = self.packer.pack_batch("b-ext", [extreme], self.contract, self.book, "h1")
        idx = bundle.frames[0].wither_drive_index
        self.assertTrue(-1.0 < idx < 1.0)
        self.assertTrue(math.isfinite(idx))

    def test_empty_sensors_packs_empty_bundle(self) -> None:
        bundle = self.packer.pack_batch("b-empty", [], self.contract, self.book, "h1")
        self.assertEqual(len(bundle.frames), 0)
        self.assertTrue(bundle.invariant_verified)

    def test_zero_variance_baseline_triggers_diagnostic_code(self) -> None:
        welford = DewpointWelfordStatService()
        stats = {
            k: welford.accumulate_series(k, [24.0, 24.0, 24.0])
            for k in (
                "trough_temp_c",
                "rel_humidity_pct",
                "airflow_mps",
                "leaf_bed_cm",
                "moisture_loss_rate",
                "dewpoint_spread_c",
            )
        }
        from tea_wither_feats.dewpoint_welford_stat.contracts import CultivarBaselineBook

        const_book = CultivarBaselineBook(by_cultivar={"tieguanyin": stats})
        frame = self.packer.pack_single_frame(
            _sensor("Z1", "tieguanyin", 0.12, 24.0),
            self.contract,
            const_book,
            "h1",
        )
        self.assertIn("ZERO_VARIANCE_PROTECTED", frame.diagnostic_codes)

    def test_frame_carries_contract_revision_and_hash(self) -> None:
        frame = self.packer.pack_single_frame(
            _sensor("R1", "shuixian", 0.13, 24.5),
            self.contract,
            self.book,
            "cfg-abc123",
        )
        self.assertEqual(frame.contract_revision, 1)
        self.assertEqual(frame.config_hash, "cfg-abc123")

    def test_to_dict_serializes_cleanly(self) -> None:
        frame = self.packer.pack_single_frame(
            _sensor("S1", "dahongpao", 0.14, 25.0),
            self.contract,
            self.book,
            "cfg-xyz",
        )
        as_dict = frame.to_dict()
        self.assertEqual(as_dict["trough_id"], "S1")
        self.assertIn("wither_drive_index", as_dict)


if __name__ == "__main__":
    unittest.main()
