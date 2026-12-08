import tempfile
import unittest
from pathlib import Path

from tea_wither_feats.dewpoint_welford_stat import DewpointWelfordStatService
from tea_wither_feats.leaf_schema_bridge.contracts import BridgedTroughRecord
from tea_wither_feats.probe_outage_mux import (
    FALLBACK_L1_LIVE,
    FALLBACK_L2_NEIGHBOR,
    FALLBACK_L3_BASELINE,
    ProbeOutageMuxService,
)
from tea_wither_feats.tea_feat_vault import TeaFeatVaultService
from tea_wither_feats.wither_journal_db import WitherJournalDB


def _bridged(tid: str, room: str, cultivar: str, vals: dict) -> BridgedTroughRecord:
    return BridgedTroughRecord(
        trough_id=tid,
        room_id=room,
        cultivar=cultivar,
        source_schema="v2",
        target_schema="v2",
        event_utc="2026-05-12T10:25:00Z",
        sensor_values=vals,
        moisture_bin_index=1,
        quality_target=1,
    )


class TestProbeOutageMux(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db = WitherJournalDB(Path(self.tmpdir.name) / "mux.sqlite")
        self.vault = TeaFeatVaultService(self.db)
        pol_path = Path(__file__).resolve().parents[1] / "configs" / "wither_policy.json"
        self.rev = self.vault.ensure_initialized(pol_path)
        seed_path = Path(__file__).resolve().parents[1] / "configs" / "wither_seed.json"
        self.book = DewpointWelfordStatService.load_cultivar_book(seed_path)
        self.mux = ProbeOutageMuxService(self.db)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_l1_live_probes_preserved(self) -> None:
        rec = _bridged(
            "T1",
            "ROOM-E",
            "tieguanyin",
            {
                "trough_temp_c": 24.0,
                "rel_humidity_pct": 72.0,
                "airflow_mps": 1.2,
                "leaf_bed_cm": 6.5,
                "moisture_loss_rate": 0.12,
                "dewpoint_spread_c": 5.3,
            },
        )
        res = self.mux.resolve_batch([rec], self.rev.contract, self.book, self.rev.config_hash)
        self.assertEqual(res.items[0].highest_fallback_tier, FALLBACK_L1_LIVE)
        self.assertFalse(res.items[0].ood_probe_alert)

    def test_l2_neighbor_interpolation_on_single_outage(self) -> None:
        live = _bridged(
            "T-LIVE",
            "ROOM-E",
            "tieguanyin",
            {
                "trough_temp_c": 24.6,
                "rel_humidity_pct": 71.0,
                "airflow_mps": 1.2,
                "leaf_bed_cm": 6.5,
                "moisture_loss_rate": 0.12,
                "dewpoint_spread_c": 5.5,
            },
        )
        broken = _bridged(
            "T-BROKEN",
            "ROOM-E",
            "tieguanyin",
            {
                "trough_temp_c": None,
                "rel_humidity_pct": None,
                "airflow_mps": 1.15,
                "leaf_bed_cm": 6.4,
                "moisture_loss_rate": 0.11,
                "dewpoint_spread_c": None,
            },
        )
        res = self.mux.resolve_batch([live, broken], self.rev.contract, self.book, self.rev.config_hash)
        fixed = next(it for it in res.items if it.trough_id == "T-BROKEN")
        self.assertEqual(fixed.highest_fallback_tier, FALLBACK_L2_NEIGHBOR)
        self.assertAlmostEqual(fixed.resolved_values["trough_temp_c"], 24.6, places=5)
        self.assertAlmostEqual(fixed.resolved_values["rel_humidity_pct"], 71.0, places=5)

    def test_l3_cultivar_baseline_when_room_dark(self) -> None:
        dark = _bridged(
            "T-DARK",
            "ROOM-ISOLATED",
            "dahongpao",
            {
                "trough_temp_c": None,
                "rel_humidity_pct": None,
                "airflow_mps": None,
                "leaf_bed_cm": None,
                "moisture_loss_rate": None,
                "dewpoint_spread_c": None,
            },
        )
        res = self.mux.resolve_batch([dark], self.rev.contract, self.book, self.rev.config_hash)
        item = res.items[0]
        self.assertEqual(item.highest_fallback_tier, FALLBACK_L3_BASELINE)
        self.assertAlmostEqual(item.resolved_values["trough_temp_c"], 25.0, places=5)

    def test_ood_probe_drift_triggers_fallback(self) -> None:
        drift = _bridged(
            "T-DRIFT",
            "ROOM-NORTH",
            "dahongpao",
            {
                "trough_temp_c": 85.0,
                "rel_humidity_pct": 8.0,
                "airflow_mps": 1.3,
                "leaf_bed_cm": 7.0,
                "moisture_loss_rate": 0.13,
                "dewpoint_spread_c": None,
            },
        )
        res = self.mux.resolve_batch([drift], self.rev.contract, self.book, self.rev.config_hash)
        item = res.items[0]
        self.assertTrue(item.ood_probe_alert)
        self.assertIn("OOD_PROBE_ALERT", item.diagnostic_codes)
        self.assertLessEqual(item.probe_confidence, 0.25)
        self.assertEqual(item.highest_fallback_tier, FALLBACK_L3_BASELINE)

    def test_cache_invalidated_when_bounds_tightened(self) -> None:
        rec = _bridged(
            "T-BND",
            "ROOM-E",
            "tieguanyin",
            {
                "trough_temp_c": 36.0,
                "rel_humidity_pct": 72.0,
                "airflow_mps": 1.2,
                "leaf_bed_cm": 6.5,
                "moisture_loss_rate": 0.12,
                "dewpoint_spread_c": 6.0,
            },
        )
        r1 = self.mux.resolve_batch([rec], self.rev.contract, self.book, self.rev.config_hash)
        self.assertTrue(r1.recomputed)
        r2 = self.mux.resolve_batch([rec], self.rev.contract, self.book, self.rev.config_hash)
        self.assertFalse(r2.recomputed)

        up = self.rev.contract.to_dict()
        up["temp_bounds_c"] = [15.0, 34.0]
        rev2 = self.vault.upgrade_contract(up, expected_revision=1)
        r3 = self.mux.resolve_batch([rec], rev2.contract, self.book, rev2.config_hash)
        self.assertTrue(r3.recomputed)
        self.assertTrue(r3.items[0].ood_probe_alert)

    def test_empty_records_returns_zero_counts(self) -> None:
        res = self.mux.resolve_batch([], self.rev.contract, self.book, self.rev.config_hash)
        self.assertEqual(len(res.items), 0)
        self.assertEqual(res.outage_count, 0)


if __name__ == "__main__":
    unittest.main()
