import tempfile
import unittest
from pathlib import Path

from tea_wither_feats.leaf_schema_bridge import LeafSchemaBridgeService
from tea_wither_feats.tea_feat_vault import TeaFeatVaultService
from tea_wither_feats.wither_journal_db import WitherJournalDB
from tea_wither_feats.wither_stream_guard.contracts import GuardedTroughEvent


def _contract_payload() -> dict:
    return {
        "contract_id": "oolong_wither_contract",
        "schema_generation": "v2",
        "moisture_loss_bins": [0.0, 0.06, 0.12, 0.18, 0.28],
        "temp_bounds_c": [14.0, 38.0],
        "humidity_bounds_pct": [45.0, 95.0],
        "airflow_bounds_mps": [0.1, 3.5],
        "probe_ood_z_limit": 3.5,
        "probe_confidence_temp": 1.25,
        "welford_eps": 1e-8,
        "feature_dag": {"trough_temp_c": []},
    }


class TestLeafSchemaBridge(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db = WitherJournalDB(Path(self.tmpdir.name) / "bridge.sqlite")
        self.vault = TeaFeatVaultService(self.db)
        self.rev = self.vault.upgrade_contract(_contract_payload(), expected_revision=0)
        self.bridge = LeafSchemaBridgeService(self.db)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_v1_aliases_and_weight_loss_bridged(self) -> None:
        ev = GuardedTroughEvent(
            trough_id="T-V1",
            room_id="ROOM-E",
            cultivar="tieguanyin",
            schema_version="v1",
            event_utc="2026-05-12T10:00:00Z",
            event_epoch=1778580000,
            raw_fields={
                "temp_c": 24.0,
                "humidity_pct": 70.0,
                "fan_mps": 1.2,
                "leaf_depth_cm": 6.5,
                "initial_weight_kg": 100.0,
                "current_weight_kg": 86.0,
            },
            quality_target=1,
        )
        batch = self.bridge.bridge_batch([ev], self.rev.contract, self.rev.config_hash)
        rec = batch.records[0]
        self.assertEqual(rec.sensor_values["trough_temp_c"], 24.0)
        self.assertEqual(rec.sensor_values["rel_humidity_pct"], 70.0)
        self.assertAlmostEqual(rec.sensor_values["moisture_loss_rate"], 0.14, places=6)
        self.assertEqual(rec.moisture_bin_index, 2)
        self.assertIn("SCHEMA_V1_BRIDGED", rec.bridge_notes)
        self.assertIsNotNone(rec.sensor_values["dewpoint_spread_c"])

    def test_sentinel_sensor_converted_to_none(self) -> None:
        ev = GuardedTroughEvent(
            trough_id="T-NA",
            room_id="ROOM-E",
            cultivar="dahongpao",
            schema_version="v2",
            event_utc="2026-05-12T10:00:00Z",
            event_epoch=1778580000,
            raw_fields={"trough_temp_c": -999, "rel_humidity_pct": None},
            quality_target=0,
        )
        rec = self.bridge.bridge_single_event(ev, self.rev.contract)
        self.assertIsNone(rec.sensor_values["trough_temp_c"])
        self.assertIsNone(rec.sensor_values["rel_humidity_pct"])
        self.assertIsNone(rec.sensor_values["dewpoint_spread_c"])

    def test_dewpoint_spread_magnus_accuracy(self) -> None:
        # 25°C, 70% RH 时露点约 19.16°C，露点差约 5.84°C
        dp = self.bridge.compute_dewpoint_spread(25.0, 70.0)
        self.assertIsNotNone(dp)
        self.assertTrue(5.5 < dp < 6.2)

    def test_moisture_bin_boundaries(self) -> None:
        bins = (0.0, 0.06, 0.12, 0.18, 0.28)
        self.assertEqual(self.bridge.assign_moisture_bin(0.0, bins), 0)
        self.assertEqual(self.bridge.assign_moisture_bin(0.06, bins), 1)
        self.assertEqual(self.bridge.assign_moisture_bin(0.28, bins), 3)

    def test_cache_invalidated_when_bins_upgraded(self) -> None:
        ev = GuardedTroughEvent(
            trough_id="T-C",
            room_id="ROOM-E",
            cultivar="tieguanyin",
            schema_version="v2",
            event_utc="2026-05-12T10:00:00Z",
            event_epoch=1778580000,
            raw_fields={"trough_temp_c": 24.0, "rel_humidity_pct": 70.0, "moisture_loss_rate": 0.08},
            quality_target=1,
        )
        b1 = self.bridge.bridge_batch([ev], self.rev.contract, self.rev.config_hash)
        self.assertTrue(b1.recomputed)
        self.assertEqual(b1.records[0].moisture_bin_index, 1)

        b2 = self.bridge.bridge_batch([ev], self.rev.contract, self.rev.config_hash)
        self.assertFalse(b2.recomputed)

        up_spec = _contract_payload()
        up_spec["schema_generation"] = "v3"
        up_spec["moisture_loss_bins"] = [0.0, 0.04, 0.07, 0.12, 0.25]
        rev2 = self.vault.upgrade_contract(up_spec, expected_revision=1)
        b3 = self.bridge.bridge_batch([ev], rev2.contract, rev2.config_hash)
        self.assertTrue(b3.recomputed)
        self.assertEqual(b3.records[0].moisture_bin_index, 2)

    def test_stripped_future_fields_noted(self) -> None:
        ev = GuardedTroughEvent(
            trough_id="T-F",
            room_id="ROOM-E",
            cultivar="shuixian",
            schema_version="v2",
            event_utc="2026-05-12T10:00:00Z",
            event_epoch=1778580000,
            raw_fields={"trough_temp_c": 24.0},
            quality_target=1,
            stripped_future_fields=("post_ferment_score",),
        )
        rec = self.bridge.bridge_single_event(ev, self.rev.contract)
        self.assertIn("FUTURE_LEAK_STRIPPED", rec.bridge_notes)


if __name__ == "__main__":
    unittest.main()
