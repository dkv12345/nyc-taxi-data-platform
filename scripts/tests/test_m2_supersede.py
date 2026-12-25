import unittest
from datetime import datetime, timezone

from scripts.m2_supersede import build_supersession_record, expected_daily_ids


class M2SupersessionTests(unittest.TestCase):
    def _daily_docs(self):
        return [
            {
                "key": f"m2/batch_id=daily_2025-05-{day:02d}/M2_silver_manifest.json",
                "manifest": {
                    "status": "SUCCESS",
                    "batch_id": f"daily_2025-05-{day:02d}",
                    "source_sha256": "A" * 64,
                    "raw_all_count": 10,
                    "reconciliation_variance": {
                        "raw_minus_clean_and_disposition": 0,
                        "in_scope_minus_clean_and_dq_quarantine": 0,
                    },
                },
            }
            for day in range(1, 32)
        ]

    def test_daily_plan_has_exactly_31_stable_ids(self):
        ids = expected_daily_ids("2025-05")
        self.assertEqual(len(ids), 31)
        self.assertEqual(ids[0], "daily_2025-05-01")
        self.assertEqual(ids[-1], "daily_2025-05-31")

    def test_supersession_requires_successful_daily_reconciliations_and_same_source(self):
        old = {
            "key": "m2/batch_id=hist_2025-05/old/M2_silver_manifest.json",
            "manifest": {
                "status": "SUCCESS",
                "batch_id": "hist_2025-05",
                "source_sha256": "A" * 64,
                "raw_all_count": 310,
            },
        }
        record = build_supersession_record(
            old, self._daily_docs(), datetime(2026, 12, 24, tzinfo=timezone.utc)
        )
        self.assertEqual(record["status"], "SUPERSEDED")
        self.assertEqual(record["replacement_batch_count"], 31)

        with self.assertRaises(RuntimeError):
            build_supersession_record(old, self._daily_docs()[:-1], datetime.now(timezone.utc))

        bad = self._daily_docs()
        bad[0]["manifest"]["source_sha256"] = "B" * 64
        with self.assertRaises(RuntimeError):
            build_supersession_record(old, bad, datetime.now(timezone.utc))

    def test_supersession_requires_month_total_to_match(self):
        old = {
            "key": "old",
            "manifest": {
                "status": "SUCCESS",
                "batch_id": "hist_2025-05",
                "source_sha256": "A" * 64,
                "raw_all_count": 311,
            },
        }
        with self.assertRaises(RuntimeError):
            build_supersession_record(old, self._daily_docs(), datetime.now(timezone.utc))


if __name__ == "__main__":
    unittest.main()
