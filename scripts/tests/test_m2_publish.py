import unittest

from scripts.m2_publish import int_value, quote_identifier, resolve_batch_scope


class M2PublishTests(unittest.TestCase):
    def test_quote_identifier_accepts_simple_glue_names(self):
        self.assertEqual(quote_identifier("nyc_taxi_sandbox"), '"nyc_taxi_sandbox"')

    def test_quote_identifier_rejects_sql_fragments(self):
        with self.assertRaises(ValueError):
            quote_identifier('silver"; drop table raw;--')

    def test_int_value_requires_a_numeric_athena_cell(self):
        self.assertEqual(int_value("42", "count"), 42)
        with self.assertRaises(RuntimeError):
            int_value(None, "count")

    def test_resolve_batch_scope_accepts_monthly_and_daily_batches(self):
        march = resolve_batch_scope("hist_2025-03", "2025-03")
        self.assertEqual(march["start"], "2025-03-01")
        self.assertEqual(march["end"], "2025-04-01")
        self.assertFalse(march["include_unassigned"])

        day_two = resolve_batch_scope("daily_2025-05-02", "2025-05")
        self.assertEqual(day_two["start"], "2025-05-02")
        self.assertEqual(day_two["end"], "2025-05-03")
        self.assertFalse(day_two["include_unassigned"])

    def test_first_may_daily_batch_includes_unassigned_source_rows(self):
        scope = resolve_batch_scope("daily_2025-05-01", "2025-05")
        self.assertTrue(scope["include_unassigned"])
        self.assertEqual(
            scope["policy"], "pickup_date_with_unassigned_source_month_rows"
        )

    def test_resolve_batch_scope_rejects_invalid_date_and_month_mismatch(self):
        with self.assertRaises(ValueError):
            resolve_batch_scope("daily_2025-02-31", "2025-02")
        with self.assertRaises(ValueError):
            resolve_batch_scope("daily_2025-05-01", "2025-04")


if __name__ == "__main__":
    unittest.main()
