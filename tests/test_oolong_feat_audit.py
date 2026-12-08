import json
import tempfile
import unittest
from pathlib import Path

from tea_wither_feats.oolong_feat_audit import OolongFeatAuditService
from tea_wither_feats.tea_feat_vault import TeaFeatVaultService
from tea_wither_feats.trough_batch_pack.contracts import PackedFeatureFrame, TroughFeatureBundle
from tea_wither_feats.wither_journal_db import WitherJournalDB


def _sample_contract() -> dict:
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


def _bundle(batch_id: str, cfg_hash: str) -> TroughFeatureBundle:
    frame = PackedFeatureFrame(
        trough_id="T1",
        room_id="R1",
        cultivar="tieguanyin",
        event_utc="2026-05-12T10:25:00Z",
        contract_revision=1,
        config_hash=cfg_hash,
        normalized_vector={"trough_temp_c": 0.1},
        wither_drive_index=0.25,
        moisture_bin_index=1,
        highest_fallback_tier="L1_PRIMARY_LIVE",
        probe_confidence=0.95,
        ood_probe_alert=False,
        quality_target=1,
    )
    return TroughFeatureBundle(batch_id=batch_id, config_hash=cfg_hash, frames=(frame,))


class TestOolongFeatAudit(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tmpdir.name)
        self.db = WitherJournalDB(self.root / "audit.sqlite")
        self.vault = TeaFeatVaultService(self.db)
        self.rev = self.vault.upgrade_contract(_sample_contract(), expected_revision=0)
        self.audit = OolongFeatAuditService(self.db)

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_record_and_query_audit_entry(self) -> None:
        entry = self.audit.record_feature_batch(
            bundle=_bundle("B-01", self.rev.config_hash),
            contract_rev=self.rev,
            future_blocked_count=0,
            outage_count=0,
            ood_alert_count=0,
        )
        self.assertEqual(entry.storage_backend, "sqlite_wal")
        snap = self.audit.build_ledger_snapshot(self.rev)
        self.assertEqual(snap.ledger_total, 1)
        self.assertEqual(snap.stale_ledger_count, 0)

    def test_contract_upgrade_marks_audit_stale(self) -> None:
        self.audit.record_feature_batch(
            bundle=_bundle("B-OLD", self.rev.config_hash),
            contract_rev=self.rev,
            future_blocked_count=0,
            outage_count=0,
            ood_alert_count=0,
        )
        self.assertTrue(self.audit.is_audit_stage_fresh(self.rev.config_hash))

        up = _sample_contract()
        up["schema_generation"] = "v3"
        rev2 = self.vault.upgrade_contract(up, expected_revision=1)
        self.assertFalse(self.audit.is_audit_stage_fresh(self.rev.config_hash))
        snap = self.audit.build_ledger_snapshot(rev2)
        self.assertEqual(snap.stale_ledger_count, 1)

    def test_atomic_export_audit_bundle(self) -> None:
        self.audit.record_feature_batch(
            bundle=_bundle("B-EXP", self.rev.config_hash),
            contract_rev=self.rev,
            future_blocked_count=1,
            outage_count=1,
            ood_alert_count=1,
        )
        out_path = self.root / "exports" / "wither_audit.json"
        res = self.audit.export_audit_bundle(out_path, self.rev)
        self.assertTrue(res.exported)
        loaded = json.loads(out_path.read_text(encoding="utf-8"))
        self.assertEqual(loaded["active_config_hash"], self.rev.config_hash)

    def test_unwritable_parent_file_degrades_cleanly(self) -> None:
        blocker = self.root / "occupied_file"
        blocker.write_text("file-blocker", encoding="utf-8")
        mem_db = WitherJournalDB(blocker / "wither.sqlite")
        self.assertTrue(mem_db.degraded_to_memory)

        mem_vault = TeaFeatVaultService(mem_db)
        mem_rev = mem_vault.upgrade_contract(_sample_contract(), expected_revision=0)
        mem_audit = OolongFeatAuditService(mem_db)
        entry = mem_audit.record_feature_batch(
            bundle=_bundle("B-MEM", mem_rev.config_hash),
            contract_rev=mem_rev,
            future_blocked_count=0,
            outage_count=0,
            ood_alert_count=0,
        )
        self.assertEqual(entry.storage_backend, "memory")
        self.assertIn("STORAGE_MEMORY_FALLBACK", entry.audit_codes)

        export_res = mem_audit.export_audit_bundle(blocker / "audit.json", mem_rev)
        self.assertFalse(export_res.exported)
        self.assertEqual(export_res.reason_code, "STORAGE_MEMORY_FALLBACK")

    def test_audit_codes_reflect_anomalies(self) -> None:
        entry = self.audit.record_feature_batch(
            bundle=_bundle("B-ANOM", self.rev.config_hash),
            contract_rev=self.rev,
            future_blocked_count=2,
            outage_count=1,
            ood_alert_count=1,
        )
        self.assertIn("FUTURE_LEAK_STRIPPED", entry.audit_codes)
        self.assertIn("PROBE_FALLBACK_ACTIVE", entry.audit_codes)
        self.assertIn("OOD_PROBE_ALERT", entry.audit_codes)

    def test_hash_mismatch_flagged(self) -> None:
        entry = self.audit.record_feature_batch(
            bundle=_bundle("B-MIS", "wrong-hash-999"),
            contract_rev=self.rev,
            future_blocked_count=0,
            outage_count=0,
            ood_alert_count=0,
        )
        self.assertIn("CONTRACT_HASH_MISMATCH", entry.audit_codes)


if __name__ == "__main__":
    unittest.main()
