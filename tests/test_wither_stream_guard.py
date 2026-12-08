import unittest

from tea_wither_feats.wither_stream_guard import (
    FUTURE_LABEL_FIELDS,
    WitherStreamGuardService,
)


class TestWitherStreamGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.guard = WitherStreamGuardService()

    def test_future_cupping_score_never_leaks(self) -> None:
        base_payload = {
            "batch_id": "b-leak",
            "cutoff_utc": "2026-05-12T10:30:00Z",
            "records": [
                {
                    "trough_id": "T1",
                    "room_id": "R1",
                    "cultivar": "tieguanyin",
                    "event_utc": "2026-05-12T10:25:00Z",
                    "trough_temp_c": 24.0,
                    "post_ferment_score": 88.0,
                },
                {
                    "trough_id": "T-FUTURE",
                    "room_id": "R1",
                    "cultivar": "tieguanyin",
                    "event_utc": "2026-05-12T13:00:00Z",
                    "trough_temp_c": 32.0,
                    "post_ferment_score": 99.0,
                },
            ],
        }
        perturbed_payload = {
            "batch_id": "b-leak",
            "cutoff_utc": "2026-05-12T10:30:00Z",
            "records": [
                {
                    "trough_id": "T1",
                    "room_id": "R1",
                    "cultivar": "tieguanyin",
                    "event_utc": "2026-05-12T10:25:00Z",
                    "trough_temp_c": 24.0,
                    "post_ferment_score": 12.0,
                    "cupping_aroma_label": "burnt",
                },
                {
                    "trough_id": "T-FUTURE",
                    "room_id": "R1",
                    "cultivar": "tieguanyin",
                    "event_utc": "2026-05-12T18:00:00Z",
                    "trough_temp_c": 50.0,
                    "post_ferment_score": 10.0,
                },
            ],
        }
        r1 = self.guard.guard_stream(base_payload)
        r2 = self.guard.guard_stream(perturbed_payload)
        self.assertEqual(len(r1.admitted), 1)
        self.assertEqual(len(r1.blocked_future), 1)
        self.assertEqual(r1.admitted[0].raw_fields, r2.admitted[0].raw_fields)
        for col in FUTURE_LABEL_FIELDS:
            self.assertNotIn(col, r1.admitted[0].raw_fields)
            self.assertNotIn(col, r2.admitted[0].raw_fields)

    def test_exact_cutoff_timestamp_is_admitted(self) -> None:
        payload = {
            "batch_id": "b-edge",
            "cutoff_utc": "2026-05-12T10:30:00Z",
            "records": [
                {
                    "trough_id": "T-AT-CUTOFF",
                    "event_utc": "2026-05-12T10:30:00Z",
                    "trough_temp_c": 24.2,
                },
                {
                    "trough_id": "T-PLUS-1S",
                    "event_utc": "2026-05-12T10:30:01Z",
                    "trough_temp_c": 24.2,
                },
            ],
        }
        res = self.guard.guard_stream(payload)
        self.assertEqual([e.trough_id for e in res.admitted], ["T-AT-CUTOFF"])
        self.assertEqual([b.trough_id for b in res.blocked_future], ["T-PLUS-1S"])

    def test_timezone_offsets_compared_in_utc(self) -> None:
        payload = {
            "batch_id": "b-tz",
            "cutoff_utc": "2026-05-12T10:30:00Z",
            "records": [
                {
                    "trough_id": "T-CST-OK",
                    "event_utc": "2026-05-12T18:20:00+08:00",
                    "trough_temp_c": 24.0,
                },
                {
                    "trough_id": "T-CST-LATE",
                    "event_utc": "2026-05-12T18:35:00+08:00",
                    "trough_temp_c": 24.0,
                },
            ],
        }
        res = self.guard.guard_stream(payload)
        self.assertEqual([e.trough_id for e in res.admitted], ["T-CST-OK"])
        self.assertEqual([b.trough_id for b in res.blocked_future], ["T-CST-LATE"])

    def test_lineage_cycle_detection_raises(self) -> None:
        with self.assertRaises(ValueError):
            self.guard.verify_lineage_acyclic({"x": ["y"], "y": ["x"]})

    def test_oof_target_rate_excludes_self(self) -> None:
        payload = {
            "batch_id": "b-oof",
            "cutoff_utc": "2026-05-12T12:00:00Z",
            "records": [
                {"trough_id": "A1", "cultivar": "shuixian", "event_utc": "2026-05-12T10:00:00Z", "quality_target": 1},
                {"trough_id": "A2", "cultivar": "shuixian", "event_utc": "2026-05-12T10:05:00Z", "quality_target": 0},
                {"trough_id": "A3", "cultivar": "shuixian", "event_utc": "2026-05-12T10:10:00Z", "quality_target": 0},
            ],
        }
        res = self.guard.guard_stream(payload)
        oof = self.guard.compute_oof_cultivar_target_rate(res.admitted, smoothing=0.0, prior=0.5)
        # 剔除自身后 A1 看到 (0+0)/2=0.0，A2 看到 (1+0)/2=0.5
        self.assertAlmostEqual(oof["A1"], 0.0, places=6)
        self.assertAlmostEqual(oof["A2"], 0.5, places=6)

    def test_stripped_future_fields_recorded(self) -> None:
        payload = {
            "batch_id": "b-rec",
            "cutoff_utc": "2026-05-12T12:00:00Z",
            "records": [
                {
                    "trough_id": "X1",
                    "event_utc": "2026-05-12T11:00:00Z",
                    "finished_tea_grade": "A",
                    "final_roast_score": 91.0,
                }
            ],
        }
        res = self.guard.guard_stream(payload)
        self.assertEqual(
            res.admitted[0].stripped_future_fields,
            ("final_roast_score", "finished_tea_grade"),
        )


if __name__ == "__main__":
    unittest.main()
