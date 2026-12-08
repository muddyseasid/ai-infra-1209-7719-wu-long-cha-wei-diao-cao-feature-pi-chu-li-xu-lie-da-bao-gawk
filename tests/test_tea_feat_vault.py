import tempfile
import unittest
from pathlib import Path

from tea_wither_feats.tea_feat_vault import (
    ContractCycleError,
    ContractSpecError,
    TeaFeatVaultService,
)
from tea_wither_feats.wither_journal_db import RevisionConflictError, WitherJournalDB


def _base_contract() -> dict:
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
        "feature_dag": {
            "trough_temp_c": [],
            "rel_humidity_pct": [],
            "dewpoint_spread_c": ["trough_temp_c", "rel_humidity_pct"],
            "moisture_loss_rate": ["dewpoint_spread_c", "airflow_mps"],
            "airflow_mps": [],
        },
    }


class TestTeaFeatVault(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db = WitherJournalDB(Path(self.tmpdir.name) / "vault.sqlite")
        self.vault = TeaFeatVaultService(self.db)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_cyclic_feature_dag_rejected(self) -> None:
        bad = _base_contract()
        bad["feature_dag"] = {
            "a_feat": ["b_feat"],
            "b_feat": ["c_feat"],
            "c_feat": ["a_feat"],
        }
        with self.assertRaises(ContractCycleError) as ctx:
            self.vault.upgrade_contract(bad, expected_revision=0)
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 3)

    def test_self_referential_feature_rejected(self) -> None:
        bad = _base_contract()
        bad["feature_dag"] = {"moisture_loss_rate": ["moisture_loss_rate"]}
        with self.assertRaises(ContractCycleError) as ctx:
            self.vault.upgrade_contract(bad, expected_revision=0)
        self.assertEqual(ctx.exception.cycle_path, ("moisture_loss_rate", "moisture_loss_rate"))

    def test_stale_revision_conflict_rejected(self) -> None:
        r1 = self.vault.upgrade_contract(_base_contract(), expected_revision=0)
        self.assertEqual(r1.contract.revision, 1)
        v2 = _base_contract()
        v2["schema_generation"] = "v3"
        r2 = self.vault.upgrade_contract(v2, expected_revision=1)
        self.assertEqual(r2.contract.revision, 2)

        with self.assertRaises(RevisionConflictError):
            self.vault.upgrade_contract(v2, expected_revision=1)

    def test_non_monotonic_bins_rejected(self) -> None:
        bad = _base_contract()
        bad["moisture_loss_bins"] = [0.0, 0.15, 0.12, 0.28]
        with self.assertRaises(ContractSpecError):
            self.vault.upgrade_contract(bad, expected_revision=0)

    def test_upgrade_invalidates_downstream_stages(self) -> None:
        r1 = self.vault.upgrade_contract(_base_contract(), expected_revision=0)
        self.db.store_stage_cache("leaf_schema_bridge", r1.config_hash, {"cached": 1})
        self.db.store_stage_cache("probe_outage_mux", r1.config_hash, {"cached": 1})
        self.db.store_stage_cache("oolong_feat_audit", r1.config_hash, {"cached": 1})

        v2 = _base_contract()
        v2["probe_ood_z_limit"] = 2.8
        r2 = self.vault.upgrade_contract(v2, expected_revision=1)
        self.assertEqual(
            set(r2.invalidated_stages),
            {"leaf_schema_bridge", "probe_outage_mux", "oolong_feat_audit"},
        )
        self.assertIsNone(self.db.fetch_fresh_stage_cache("leaf_schema_bridge", r1.config_hash))
        self.assertIsNone(self.db.fetch_fresh_stage_cache("probe_outage_mux", r1.config_hash))

    def test_topological_order_respects_dependencies(self) -> None:
        r1 = self.vault.upgrade_contract(_base_contract(), expected_revision=0)
        order = r1.contract.topo_order
        self.assertLess(order.index("trough_temp_c"), order.index("dewpoint_spread_c"))
        self.assertLess(order.index("dewpoint_spread_c"), order.index("moisture_loss_rate"))


if __name__ == "__main__":
    unittest.main()
