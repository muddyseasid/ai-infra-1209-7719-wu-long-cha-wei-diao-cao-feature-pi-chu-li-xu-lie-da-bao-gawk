import json
import tempfile
import unittest
from pathlib import Path

from tea_wither_feats.cli import main as cli_main
from tea_wither_feats.pipeline import TeaWitherFeaturePipeline
from tea_wither_feats.server import create_app


class TestTeaWitherE2E(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_file = Path(self.tmpdir.name) / "e2e_wither.sqlite"
        self.project_root = Path(__file__).resolve().parents[1]

    def tearDown(self) -> None:
        self.tmpdir.cleanup()

    def test_mixed_v1_v2_sample_pipeline(self) -> None:
        pipe = TeaWitherFeaturePipeline(db_file=self.db_file)
        out = pipe.run_sample_json("wither_stream_mixed.json")
        self.assertEqual(out["contract_revision"], 1)
        self.assertTrue(out["invariant_verified"])
        self.assertEqual(len(out["frames"]), 4)
        v1_frame = next(f for f in out["frames"] if f["trough_id"] == "TRG-E02")
        self.assertIn("SCHEMA_V1_BRIDGED", v1_frame["diagnostic_codes"])

    def test_degraded_outage_and_future_leak_blocked(self) -> None:
        pipe = TeaWitherFeaturePipeline(db_file=self.db_file)
        out = pipe.run_sample_json("probe_outage_and_leak.json")
        frame_ids = {f["trough_id"] for f in out["frames"]}
        self.assertNotIn("TRG-FUTURE-LEAK", frame_ids)
        self.assertEqual([b["trough_id"] for b in out["future_blocked"]], ["TRG-FUTURE-LEAK"])

        e03 = next(f for f in out["frames"] if f["trough_id"] == "TRG-E03-OUTAGE")
        self.assertEqual(e03["highest_fallback_tier"], "L2_NEIGHBOR_INTERP")

        north_ood = next(f for f in out["frames"] if f["trough_id"] == "TRG-NORTH-OOD")
        self.assertTrue(north_ood["ood_probe_alert"])
        self.assertEqual(north_ood["highest_fallback_tier"], "L3_CULTIVAR_BASELINE")

    def test_contract_upgrade_invalidates_caches(self) -> None:
        pipe = TeaWitherFeaturePipeline(db_file=self.db_file)
        run1 = pipe.run_sample_json("wither_stream_mixed.json")
        self.assertTrue(run1["stage_recomputed"]["leaf_schema_bridge"])
        run2 = pipe.run_sample_json("wither_stream_mixed.json")
        self.assertFalse(run2["stage_recomputed"]["leaf_schema_bridge"])
        self.assertFalse(run2["stage_recomputed"]["probe_outage_mux"])

        up_spec = json.loads(
            (self.project_root / "sample_data" / "contract_upgrade_v3.json").read_text(encoding="utf-8")
        )
        upgraded = pipe.upgrade_contract(up_spec)
        self.assertEqual(upgraded["revision"], 2)
        self.assertEqual(
            set(upgraded["invalidated_stages"]),
            {"leaf_schema_bridge", "probe_outage_mux", "oolong_feat_audit"},
        )

        run3 = pipe.run_sample_json("wither_stream_mixed.json")
        self.assertTrue(run3["stage_recomputed"]["leaf_schema_bridge"])
        self.assertTrue(run3["stage_recomputed"]["probe_outage_mux"])

    def test_modifying_future_records_keeps_historical_frames_identical(self) -> None:
        pipe = TeaWitherFeaturePipeline(db_file=self.db_file)
        base_raw = json.loads(
            (self.project_root / "sample_data" / "probe_outage_and_leak.json").read_text(encoding="utf-8")
        )
        pert_raw = json.loads(json.dumps(base_raw))
        pert_raw["records"][0]["post_ferment_score"] = 11.0
        pert_raw["records"][3]["trough_temp_c"] = 99.0
        pert_raw["records"][3]["post_ferment_score"] = 5.0

        res_base = pipe.build_feature_frames(base_raw)
        res_pert = pipe.build_feature_frames(pert_raw)
        self.assertEqual(res_base["frames"], res_pert["frames"])

    def test_http_api_routes_and_cycle_rejection(self) -> None:
        router = create_app(db_file=self.db_file)
        code, health = router("GET", "/healthz", None)
        self.assertEqual(code, 200)
        self.assertEqual(health["service"], "tea_wither_feats")

        code, routes = router("GET", "/routes", None)
        self.assertEqual(code, 200)
        self.assertGreaterEqual(len(routes["routes"]), 8)

        bad_dag_spec = json.loads(
            (self.project_root / "configs" / "wither_policy.json").read_text(encoding="utf-8")
        )
        bad_dag_spec["expected_revision"] = 1
        bad_dag_spec["feature_dag"] = {"a": ["b"], "b": ["a"]}
        code, err = router("POST", "/api/contract/upgrade", bad_dag_spec)
        self.assertEqual(code, 422)
        self.assertEqual(err["error"], "CYCLIC_FEATURE_DAG")

    def test_cli_demo_degraded_and_inspect(self) -> None:
        self.assertEqual(cli_main(["--db", str(self.db_file), "demo"]), 0)
        self.assertEqual(cli_main(["--db", str(self.db_file), "degraded"]), 0)
        self.assertEqual(cli_main(["--db", str(self.db_file), "inspect"]), 0)


if __name__ == "__main__":
    unittest.main()
