import unittest
from datetime import datetime, timezone

from scripts.m1_inventory import (
    batch_scope,
    build_manifest,
    build_batch_scope_count_query,
    build_trip_count_query,
    build_zone_profile_query,
    canonical_schema_fingerprint,
    validate_batch_id,
    validate_config,
)


class M1InventoryTests(unittest.TestCase):
    def test_schema_fingerprint_is_stable_across_column_order_and_case(self):
        first = [
            {"Name": "VendorID", "Type": "INT"},
            {"Name": "pickup_datetime", "Type": "timestamp"},
        ]
        second = [
            {"Name": "pickup_datetime", "Type": "TIMESTAMP"},
            {"Name": "vendorid", "Type": "int"},
        ]
        self.assertEqual(
            canonical_schema_fingerprint(first),
            canonical_schema_fingerprint(second),
        )

    def test_schema_fingerprint_matches_current_athena_ddl_baselines(self):
        yellow_columns = [
            {"Name": "vendorid", "Type": "int"},
            {"Name": "tpep_pickup_datetime", "Type": "timestamp"},
            {"Name": "tpep_dropoff_datetime", "Type": "timestamp"},
            {"Name": "passenger_count", "Type": "bigint"},
            {"Name": "trip_distance", "Type": "double"},
            {"Name": "ratecodeid", "Type": "bigint"},
            {"Name": "store_and_fwd_flag", "Type": "string"},
            {"Name": "pulocationid", "Type": "int"},
            {"Name": "dolocationid", "Type": "int"},
            {"Name": "payment_type", "Type": "bigint"},
            {"Name": "fare_amount", "Type": "double"},
            {"Name": "extra", "Type": "double"},
            {"Name": "mta_tax", "Type": "double"},
            {"Name": "tip_amount", "Type": "double"},
            {"Name": "tolls_amount", "Type": "double"},
            {"Name": "improvement_surcharge", "Type": "double"},
            {"Name": "total_amount", "Type": "double"},
            {"Name": "congestion_surcharge", "Type": "double"},
            {"Name": "airport_fee", "Type": "double"},
            {"Name": "cbd_congestion_fee", "Type": "double"},
        ]
        zone_columns = [
            {"Name": "locationid", "Type": "string"},
            {"Name": "borough", "Type": "string"},
            {"Name": "zone", "Type": "string"},
            {"Name": "service_zone", "Type": "string"},
        ]
        self.assertEqual(
            canonical_schema_fingerprint(yellow_columns),
            "B13199FBF2D7C1F147ED020561FDF79AA902E3BAC1DC13D86CA14AFAD147BC72",
        )
        self.assertEqual(
            canonical_schema_fingerprint(zone_columns),
            "A808FC790DB990899CEAB79B237F91A1A0A5F45FCB4F48A6BD46C361776E1711",
        )

    def test_batch_id_month_must_match_source_month(self):
        validate_batch_id("hist_2025-03", "2025-03")
        validate_batch_id("daily_2025-05-01", "2025-05")
        with self.assertRaises(ValueError):
            validate_batch_id("hist_2025-04", "2025-03")
        with self.assertRaises(ValueError):
            validate_batch_id("daily_2025-02-31", "2025-02")

    def test_daily_batch_scope_keeps_unassigned_may_rows_in_first_batch(self):
        scope = batch_scope("daily_2025-05-01", "2025-05")
        self.assertEqual(scope["start"], "2025-05-01")
        self.assertEqual(scope["end"], "2025-05-02")
        self.assertTrue(scope["include_unassigned"])
        self.assertEqual(
            scope["policy"], "pickup_date_with_unassigned_source_month_rows"
        )

        query = build_batch_scope_count_query(
            "AwsDataCatalog",
            "nyc_taxi_raw",
            "yellow_taxi_raw",
            "s3://bucket/raw/yellow_taxi/yellow_tripdata_2025-05.parquet",
            "2025-05",
            "daily_2025-05-01",
        )
        self.assertIn("tpep_pickup_datetime IS NULL", query)
        self.assertIn("<> '2025-05'", query)
        self.assertIn("2025-05-01 00:00:00", query)
        self.assertIn("2025-05-02 00:00:00", query)

    def test_later_daily_batch_does_not_include_unassigned_rows(self):
        scope = batch_scope("daily_2025-05-02", "2025-05")
        self.assertFalse(scope["include_unassigned"])
        self.assertEqual(scope["start"], "2025-05-02")
        self.assertEqual(scope["end"], "2025-05-03")

    def test_trip_query_filters_to_exact_s3_object(self):
        query = build_trip_count_query(
            "AwsDataCatalog",
            "nyc_taxi_raw",
            "yellow_taxi_raw",
            "s3://bucket/raw/yellow_taxi/yellow_tripdata_2025-03.parquet",
        )
        self.assertIn('FROM "AwsDataCatalog"."nyc_taxi_raw"."yellow_taxi_raw"', query)
        self.assertIn('WHERE "$path" =', query)
        self.assertIn("yellow_tripdata_2025-03.parquet", query)

    def test_sql_identifiers_reject_injection_syntax(self):
        with self.assertRaises(ValueError):
            build_zone_profile_query(
                "AwsDataCatalog",
                "nyc_taxi_raw",
                "taxi_zone_lookup; DROP TABLE users",
                "locationid",
            )

    def test_config_requires_results_inside_the_user_sandbox(self):
        config = {
            "aws": {
                "region": "ap-southeast-1",
                "expected_account_id": "123456789012",
            },
            "s3": {
                "bucket": "nyc-taxi-data-platform-central-2026",
                "sandbox_prefix": "sandbox/nhat-huy",
                "athena_results_location": (
                    "s3://nyc-taxi-data-platform-central-2026/"
                    "sandbox/nhat-huy/artifacts/athena-results/"
                ),
            },
            "athena": {
                "catalog": "AwsDataCatalog",
                "raw_database": "nyc_taxi_raw",
                "workgroup": "phase3_dev",
                "yellow_trips_table": "yellow_taxi_raw",
                "zone_lookup_table": "taxi_zone_lookup",
                "zone_id_column": "locationid",
            },
            "versions": {
                "schema_version": "DEV_RAW_CATALOG_V1",
                "dq_rule_version": "DQ_RULE_CATALOG_V1.1",
            },
            "expected_schema_fingerprints": {
                "yellow_taxi_raw": "A" * 64,
                "taxi_zone_lookup": "B" * 64,
            },
        }
        normalized = validate_config(config)
        self.assertEqual(normalized["sandbox_prefix"], "sandbox/nhat-huy")

        config["s3"]["sandbox_prefix"] = "artifacts"
        with self.assertRaises(ValueError):
            validate_config(config)

        config["athena"]["workgroup"] = "primary"
        with self.assertRaises(ValueError):
            validate_config(config)

        config["s3"]["sandbox_prefix"] = "sandbox/nhat-huy"
        config["s3"]["athena_results_location"] = (
            "s3://nyc-taxi-data-platform-central-2026/athena-results/nhat-huy/"
        )
        with self.assertRaises(ValueError):
            validate_config(config)

    def test_manifest_builds_with_query_evidence_and_blocks_bad_zone_keys(self):
        config = {
            "bucket": "nyc-taxi-data-platform-central-2026",
            "schema_version": "DEV_RAW_CATALOG_V1",
            "dq_rule_version": "DQ_RULE_CATALOG_V1.1",
        }
        trip_object = {
            "key": "raw/yellow_taxi/yellow_tripdata_2025-03.parquet",
            "size_bytes": 100,
            "source_sha256": "A" * 64,
            "schema_fingerprint": "B" * 64,
        }
        zone_object = {
            "key": "raw/zone_lookup/taxi_zone_lookup.csv",
            "size_bytes": 20,
            "source_sha256": "C" * 64,
            "schema_fingerprint": "D" * 64,
        }
        trip_query = {
            "values": ["4145257"],
            "query_id": "trip-query-id",
            "data_scanned_bytes": 0,
        }
        zone_query = {
            "values": ["265", "265", "0"],
            "query_id": "zone-query-id",
            "data_scanned_bytes": 12329,
        }
        manifest = build_manifest(
            config,
            "hist_2025-03",
            "2025-03",
            trip_object,
            zone_object,
            trip_query,
            zone_query,
            datetime(2026, 12, 23, tzinfo=timezone.utc),
            "commit-sha",
            True,
        )
        self.assertEqual(manifest["status"], "SUCCESS")
        self.assertEqual(manifest["objects"][0]["query_id"], "trip-query-id")
        self.assertEqual(manifest["objects"][1]["distinct_location_ids"], 265)

        zone_query["values"] = ["265", "264", "0"]
        with self.assertRaises(RuntimeError):
            build_manifest(
                config,
                "hist_2025-03",
                "2025-03",
                trip_object,
                zone_object,
                trip_query,
                zone_query,
                datetime(2026, 12, 23, tzinfo=timezone.utc),
                "commit-sha",
                True,
            )

    def test_empty_daily_batch_scope_fails_fast(self):
        config = {
            "bucket": "nyc-taxi-data-platform-central-2026",
            "schema_version": "DEV_RAW_CATALOG_V1",
            "dq_rule_version": "DQ_RULE_CATALOG_V1.1",
        }
        trip_object = {
            "key": "raw/yellow_taxi/yellow_tripdata_2025-05.parquet",
            "size_bytes": 100,
            "source_sha256": "A" * 64,
            "schema_fingerprint": "B" * 64,
        }
        zone_object = {
            "key": "raw/zone_lookup/taxi_zone_lookup.csv",
            "size_bytes": 20,
            "source_sha256": "C" * 64,
            "schema_fingerprint": "D" * 64,
        }
        trip_query = {
            "values": ["4000000"],
            "query_id": "trip-query-id",
            "data_scanned_bytes": 0,
        }
        batch_scope_query = {
            "values": ["0"],
            "query_id": "scope-query-id",
            "data_scanned_bytes": 0,
        }
        zone_query = {
            "values": ["265", "265", "0"],
            "query_id": "zone-query-id",
            "data_scanned_bytes": 12329,
        }
        with self.assertRaisesRegex(RuntimeError, "COM-SCHEMA-01"):
            build_manifest(
                config,
                "daily_2025-05-26",
                "2025-05",
                trip_object,
                zone_object,
                trip_query,
                zone_query,
                datetime(2026, 12, 23, tzinfo=timezone.utc),
                "commit-sha",
                True,
                batch_scope_query=batch_scope_query,
            )


if __name__ == "__main__":
    unittest.main()
