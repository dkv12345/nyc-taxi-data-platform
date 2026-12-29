from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

try:
    from scripts.m1_inventory import load_config
except ModuleNotFoundError:
    from m1_inventory import load_config


REPO_ROOT = Path(__file__).resolve().parents[1]
IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
MONTH_RE = re.compile(r"^20\d{2}-(0[1-9]|1[0-2])$")
BATCH_ID_RE = re.compile(
    r"^(?:hist_20\d{2}-(?:0[1-9]|1[0-2])|"
    r"daily_20\d{2}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01]))$"
)
AWS_CLIENT_CONFIG = Config(
    connect_timeout=10,
    read_timeout=120,
    retries={"mode": "standard", "total_max_attempts": 10},
)


def quote_identifier(value: str) -> str:
    if not IDENTIFIER_RE.fullmatch(value):
        raise ValueError(f"Invalid SQL identifier: {value!r}")
    return f'"{value}"'


def execute_query(
    athena: Any,
    query: str,
    config: dict[str, Any],
    timeout_seconds: int = 600,
) -> tuple[list[list[str | None]], str]:
    started = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={
            "Catalog": config["catalog"],
            "Database": "nyc_taxi_sandbox",
        },
        ResultConfiguration={"OutputLocation": config["athena_results_location"]},
        WorkGroup=config["workgroup"],
    )
    query_id = started["QueryExecutionId"]
    deadline = time.monotonic() + timeout_seconds
    while True:
        execution = athena.get_query_execution(QueryExecutionId=query_id)[
            "QueryExecution"
        ]
        status = execution["Status"]
        state = status["State"]
        if state == "SUCCEEDED":
            break
        if state in {"FAILED", "CANCELLED"}:
            raise RuntimeError(
                f"Athena query {query_id} {state}: "
                f"{status.get('StateChangeReason', 'No reason provided')}"
            )
        if time.monotonic() >= deadline:
            athena.stop_query_execution(QueryExecutionId=query_id)
            raise TimeoutError(f"Athena query {query_id} timed out")
        time.sleep(2)

    rows: list[list[str | None]] = []
    token: str | None = None
    while True:
        args: dict[str, Any] = {"QueryExecutionId": query_id, "MaxResults": 1000}
        if token:
            args["NextToken"] = token
        page = athena.get_query_results(**args)
        page_rows = page.get("ResultSet", {}).get("Rows", [])
        if not rows and page_rows:
            page_rows = page_rows[1:]  # remove column-name header
        for row in page_rows:
            rows.append(
                [cell.get("VarCharValue") for cell in row.get("Data", [])]
            )
        token = page.get("NextToken")
        if not token:
            break
    return rows, query_id


def int_value(value: str | None, field: str) -> int:
    if value is None:
        raise RuntimeError(f"Athena returned NULL for {field}")
    return int(value)


def resolve_batch_scope(batch_id: str, source_month: str) -> dict[str, Any]:
    if not BATCH_ID_RE.fullmatch(batch_id):
        raise ValueError("batch_id must use hist_YYYY-MM or daily_YYYY-MM-DD")
    if batch_id.split("_", 1)[1][:7] != source_month:
        raise ValueError("batch_id month must match source_month")
    if batch_id.startswith("hist_"):
        start = datetime.strptime(f"{source_month}-01", "%Y-%m-%d")
        end = start.replace(year=start.year + (start.month == 12), month=start.month % 12 + 1)
        return {
            "start": start.strftime("%Y-%m-%d"),
            "end": end.strftime("%Y-%m-%d"),
            "policy": "source_file_month_all_rows",
            "include_unassigned": False,
        }

    try:
        start = datetime.strptime(batch_id.removeprefix("daily_"), "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError("daily batch_id must contain a valid calendar date") from exc
    include_unassigned = batch_id == "daily_2025-05-01"
    return {
        "start": start.strftime("%Y-%m-%d"),
        "end": (start + timedelta(days=1)).strftime("%Y-%m-%d"),
        "policy": (
            "pickup_date_with_unassigned_source_month_rows"
            if include_unassigned
            else "pickup_date"
        ),
        "include_unassigned": include_unassigned,
    }


def failed_manifest(
    config: dict[str, Any],
    batch_id: str,
    source_month: str,
    source_checksum: str,
    zone_checksum: str,
    dbt_run_id: str,
    failure_reason: str,
    airflow_run_id: str | None = None,
    candidate_run_id: str | None = None,
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    batch_mode = "daily" if batch_id.startswith("daily_") else "monthly"
    return {
        "manifest_type": "M2_SILVER_EXECUTION",
        "manifest_version": "1.0",
        "batch_id": batch_id,
        "batch_mode": batch_mode,
        "candidate_run_id": candidate_run_id or batch_id,
        "source_month": source_month,
        "aws_account_id": config["expected_account_id"],
        "aws_region": config["region"],
        "athena_workgroup": config["workgroup"],
        "pipeline_run_id": dbt_run_id,
        "airflow_run_id": airflow_run_id,
        "dq_rule_version": config["dq_rule_version"],
        "schema_version": config["schema_version"],
        "source_sha256": source_checksum.upper(),
        "zone_lookup_sha256": zone_checksum.upper(),
        "gate_status": "NOT_EVALUATED",
        "query_ids": [],
        "reconciliation_variance": {},
        "failure_reason": failure_reason,
        "status": "FAILED",
        "created_at_utc": now.isoformat().replace("+00:00", "Z"),
        "manifest_key": (
            f"{config['sandbox_prefix']}/artifacts/manifests/m2/"
            f"batch_id={batch_id}/run_id={dbt_run_id}/M2_silver_manifest.json"
        ),
    }


def collect_m2(
    config: dict[str, Any],
    source_month: str,
    batch_id: str,
    source_checksum: str,
    zone_checksum: str,
    dbt_test_results_path: Path,
    dbt_run_id: str,
    query_timeout_seconds: int,
    failure_reason: str | None,
    airflow_run_id: str | None = None,
    candidate_run_id: str | None = None,
) -> dict[str, Any]:
    if not MONTH_RE.fullmatch(source_month):
        raise ValueError("source_month must use YYYY-MM format")
    scope = resolve_batch_scope(batch_id, source_month)
    for name, value in (
        ("source_checksum", source_checksum),
        ("zone_checksum", zone_checksum),
    ):
        if not re.fullmatch(r"[A-Fa-f0-9]{64}", value):
            raise ValueError(f"{name} must be a 64-character SHA-256")

    test_results = json.loads(dbt_test_results_path.read_text(encoding="utf-8"))
    statuses = [item.get("status") for item in test_results.get("results", [])]
    tests_passed = bool(statuses) and all(status == "pass" for status in statuses)
    git_commit: str | None = os.environ.get("CODE_COMMIT")
    git_dirty: bool | None = None
    try:
        commit_result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=REPO_ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
        if commit_result.returncode == 0:
            git_commit = commit_result.stdout.strip()
            status_result = subprocess.run(
                ["git", "status", "--porcelain"],
                cwd=REPO_ROOT,
                check=False,
                capture_output=True,
                text=True,
            )
            git_dirty = bool(status_result.stdout.strip())
    except OSError:
        # Git metadata is optional in the Airflow image; a configured CODE_COMMIT
        # still records the deployed revision when the runtime has no Git checkout.
        pass

    session = boto3.Session(region_name=config["region"])
    sts = session.client("sts", config=AWS_CLIENT_CONFIG)
    identity = sts.get_caller_identity()
    if identity["Account"] != config["expected_account_id"]:
        raise RuntimeError("AWS account does not match the M1 config")
    athena = session.client("athena", config=AWS_CLIENT_CONFIG)
    glue = session.client("glue", config=AWS_CLIENT_CONFIG)
    database = "nyc_taxi_sandbox"
    source_table = f"{quote_identifier(config['catalog'])}.{quote_identifier(database)}.{quote_identifier('nhat_huy__int_trips_dq')}"
    gate_table = f"{quote_identifier(config['catalog'])}.{quote_identifier(database)}.{quote_identifier('nhat_huy__int_publish_gate')}"
    clean_table_name = "nhat_huy__silver_candidate_trips"
    disposition_table_name = "nhat_huy__silver_candidate_trips_quarantine"
    clean_table = f"{quote_identifier(config['catalog'])}.{quote_identifier(database)}.{quote_identifier(clean_table_name)}"
    disposition_table = f"{quote_identifier(config['catalog'])}.{quote_identifier(database)}.{quote_identifier(disposition_table_name)}"
    escaped_batch = batch_id.replace("'", "''")
    resolved_candidate_run_id = (candidate_run_id or batch_id).replace("'", "''")
    clean_start = scope["start"]
    clean_end = scope["end"]

    count_sql = f"""
    with source_counts as (
        select
            count(*) as raw_all_count,
            count_if(is_dq_evaluation_row) as in_scope_raw_count,
            count_if(dq_status = 'SCOPE_EXCLUDED') as out_of_scope_count,
            count_if(is_source_month_mismatch) as source_month_mismatch_count,
            count_if(dq_status = 'QUARANTINE') as dq_quarantine_unique_count
        from {source_table}
    ),
    clean_counts as (
        select count(*) as silver_clean_count
        from {clean_table}
        where batch_id = '{escaped_batch}'
          and pipeline_run_id = '{resolved_candidate_run_id}'
          and pickup_date >= date '{clean_start}'
          and pickup_date < date '{clean_end}'
    ),
    disposition_counts as (
        select count(*) as quarantine_table_count
        from {disposition_table}
        where batch_id = '{escaped_batch}'
          and pipeline_run_id = '{resolved_candidate_run_id}'
          and source_file_month = '{source_month}'
    ),
    gate as (
        select
            gate_status,
            quarantine_rate_pct,
            batch_mode,
            core_null_fk_bad_rows,
            core_null_fk_rate_pct,
            pu_null_count,
            do_null_count,
            dist_null_count,
            loc_invalid_count
        from {gate_table}
    )
    select raw_all_count, in_scope_raw_count, out_of_scope_count,
           source_month_mismatch_count, dq_quarantine_unique_count,
           silver_clean_count, quarantine_table_count,
           gate_status, quarantine_rate_pct,
           batch_mode, core_null_fk_bad_rows, core_null_fk_rate_pct,
           pu_null_count, do_null_count, dist_null_count, loc_invalid_count
    from source_counts cross join clean_counts
    cross join disposition_counts cross join gate
    """
    count_rows, count_query_id = execute_query(
        athena, count_sql, config, timeout_seconds=query_timeout_seconds
    )
    if len(count_rows) != 1 or len(count_rows[0]) < 16:
        raise RuntimeError("M2 count query did not return one complete row")
    values = count_rows[0]
    raw_all = int_value(values[0], "raw_all_count")
    in_scope = int_value(values[1], "in_scope_raw_count")
    out_scope = int_value(values[2], "out_of_scope_count")
    month_mismatch = int_value(values[3], "source_month_mismatch_count")
    dq_quarantine = int_value(values[4], "dq_quarantine_unique_count")
    clean = int_value(values[5], "silver_clean_count")
    disposition = int_value(values[6], "quarantine_table_count")
    gate_status = values[7]
    quarantine_rate = float(values[8]) if values[8] is not None else None
    batch_mode = values[9] or ("daily" if batch_id.startswith("daily_") else "monthly")
    core_null_fk_bad_rows = int_value(values[10], "core_null_fk_bad_rows")
    core_null_fk_rate_pct = float(values[11]) if values[11] is not None else 0.0
    pu_null_count = int_value(values[12], "pu_null_count")
    do_null_count = int_value(values[13], "do_null_count")
    dist_null_count = int_value(values[14], "dist_null_count")
    loc_invalid_count = int_value(values[15], "loc_invalid_count")

    rule_sql = f"""
    select rule_id, count(*) as violation_count
    from {source_table}
    cross join unnest(dq_rule_ids) as rule_rows(rule_id)
    where dq_status = 'QUARANTINE'
    group by rule_id
    order by rule_id
    """
    rule_rows, rule_query_id = execute_query(
        athena, rule_sql, config, timeout_seconds=query_timeout_seconds
    )
    rule_counts = {
        row[0]: int_value(row[1], f"rule count {row[0]}")
        for row in rule_rows
        if len(row) >= 2 and row[0] is not None
    }

    candidate_clean_glue = glue.get_table(DatabaseName=database, Name=clean_table_name)["Table"]
    candidate_disposition_glue = glue.get_table(DatabaseName=database, Name=disposition_table_name)["Table"]
    candidate_clean_location = candidate_clean_glue["StorageDescriptor"]["Location"]
    candidate_disposition_location = candidate_disposition_glue["StorageDescriptor"]["Location"]
    expected_candidate_clean_location = (
        "s3://nyc-taxi-data-platform-central-2026/"
        "sandbox/nhat-huy/silver/candidates/silver_trips/data/"
    )
    expected_candidate_disposition_location = (
        "s3://nyc-taxi-data-platform-central-2026/"
        "sandbox/nhat-huy/silver/candidates/quarantine/silver_trips_quarantine/data/"
    )
    candidate_clean_partition_keys = [
        item["Name"] for item in candidate_clean_glue.get("PartitionKeys", [])
    ]
    candidate_disposition_partition_keys = [
        item["Name"] for item in candidate_disposition_glue.get("PartitionKeys", [])
    ]
    locations_match = (
        candidate_clean_location.rstrip("/")
        == expected_candidate_clean_location.rstrip("/")
        and candidate_disposition_location.rstrip("/")
        == expected_candidate_disposition_location.rstrip("/")
        and candidate_clean_partition_keys == ["pipeline_run_id", "pickup_date"]
        and candidate_disposition_partition_keys == ["pipeline_run_id", "source_file_month"]
    )
    total_variance = raw_all - clean - disposition
    in_scope_variance = in_scope - clean - dq_quarantine
    now = datetime.now(timezone.utc)
    m1_path = (
        REPO_ROOT
        / "dbt_project"
        / "target"
        / "m1"
        / f"batch_id={batch_id}"
        / "M1_landing_manifest.json"
    )
    m1 = json.loads(m1_path.read_text(encoding="utf-8"))
    if (
        m1.get("status") != "SUCCESS"
        or m1.get("batch_id") != batch_id
        or m1.get("source_month") != source_month
    ):
        raise RuntimeError("M2 requires the matching successful M1 manifest")
    m1_source = next(
        item
        for item in m1["objects"]
        if item["key"].endswith(f"yellow_tripdata_{source_month}.parquet")
    )
    m1_zone = next(
        item
        for item in m1["objects"]
        if item["key"] == "raw/zone_lookup/taxi_zone_lookup.csv"
    )
    if m1_source["source_sha256"].upper() != source_checksum.upper():
        raise RuntimeError("M2 source checksum does not match the local M1 manifest")
    if m1_zone["source_sha256"].upper() != zone_checksum.upper():
        raise RuntimeError("M2 zone checksum does not match the local M1 manifest")
    m1_batch_scope = m1.get("batch_scope", {})
    m1_batch_scope_count = int(
        m1_batch_scope.get("row_count", m1_source["row_count"])
    )
    m1_row_count_match = m1_batch_scope_count == raw_all
    status = (
        "SUCCESS"
        if tests_passed
        and failure_reason is None
        and gate_status in {"PASS", "WARNING"}
        and total_variance == 0
        and in_scope_variance == 0
        and locations_match
        and m1_row_count_match
        else "FAILED"
    )

    return {
        "manifest_type": "M2_SILVER_EXECUTION",
        "manifest_version": "1.0",
        "batch_id": batch_id,
        "batch_mode": batch_mode,
        "candidate_run_id": candidate_run_id or batch_id,
        "source_month": source_month,
        "batch_start": scope["start"],
        "batch_end": scope["end"],
        "batch_scope_policy": scope["policy"],
        "batch_scope_includes_unassigned": scope["include_unassigned"],
        "aws_account_id": config["expected_account_id"],
        "aws_region": config["region"],
        "athena_workgroup": config["workgroup"],
        "code_commit": git_commit,
        "working_tree_dirty": git_dirty,
        "pipeline_run_id": dbt_run_id,
        "airflow_run_id": airflow_run_id,
        "dbt_test_invocation_id": test_results.get("metadata", {}).get("invocation_id"),
        "dq_rule_version": config["dq_rule_version"],
        "schema_version": config["schema_version"],
        "source_sha256": source_checksum.upper(),
        "zone_lookup_sha256": zone_checksum.upper(),
        "source_schema_fingerprint": m1_source["schema_fingerprint"],
        "zone_lookup_schema_fingerprint": m1_zone["schema_fingerprint"],
        "raw_all_count": raw_all,
        "raw_batch_count": raw_all,
        "m1_source_row_count": int(m1_source["row_count"]),
        "m1_batch_scope_row_count": m1_batch_scope_count,
        "m1_row_count_match": m1_row_count_match,
        "in_scope_raw_count": in_scope,
        "out_of_scope_count": out_scope,
        "source_month_mismatch_count": month_mismatch,
        "silver_clean_count": clean,
        "quarantine_table_count": disposition,
        "dq_quarantine_unique_count": dq_quarantine,
        "core_null_fk_bad_rows": core_null_fk_bad_rows,
        "core_null_fk_rate_pct": core_null_fk_rate_pct,
        "core_null_fk_reason_counts": {
            "PU_NULL": pu_null_count,
            "DO_NULL": do_null_count,
            "DIST_NULL": dist_null_count,
            "LOC_INVALID": loc_invalid_count,
        },
        "rule_violation_counts": rule_counts,
        "quarantine_rate_pct": quarantine_rate,
        "gate_status": gate_status,
        "reconciliation_variance": {
            "raw_minus_clean_and_disposition": total_variance,
            "in_scope_minus_clean_and_dq_quarantine": in_scope_variance,
        },
        "candidate_locations": {
            "silver_candidate_trips": candidate_clean_location,
            "silver_candidate_trips_quarantine": candidate_disposition_location,
        },
        "table_locations": {
            "silver_trips": "nyc_taxi_sandbox.nhat_huy__silver_trips (view)",
            "silver_trips_quarantine": "nyc_taxi_sandbox.nhat_huy__silver_trips_quarantine (view)",
            "published_snapshot_table": "nyc_taxi_sandbox.nhat_huy__silver_published_snapshot",
            "silver_candidate_trips_partition_keys": candidate_clean_partition_keys,
            "silver_candidate_trips_quarantine_partition_keys": candidate_disposition_partition_keys,
            "match_expected": locations_match,
        },
        "dbt_test_status": "PASS" if tests_passed else "FAILED",
        "dbt_test_statuses": statuses,
        "failure_reason": failure_reason,
        "query_ids": [count_query_id, rule_query_id],
        "manifest_key": (
            f"{config['sandbox_prefix']}/artifacts/manifests/m2/"
            f"batch_id={batch_id}/run_id={dbt_run_id}/M2_silver_manifest.json"
        ),
        "status": status,
        "created_at_utc": now.isoformat().replace("+00:00", "Z"),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Create and publish a reconciled Phase 3 M2 manifest."
    )
    parser.add_argument("--config", type=Path, default=REPO_ROOT / "configs" / "phase3_m1.yaml")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--source-month", required=True)
    parser.add_argument("--source-checksum", required=True)
    parser.add_argument("--zone-checksum", required=True)
    parser.add_argument("--dbt-run-id", required=True)
    parser.add_argument("--candidate-run-id")
    parser.add_argument("--airflow-run-id")
    parser.add_argument("--failure-reason")
    parser.add_argument("--dbt-test-results", type=Path, default=REPO_ROOT / "dbt_project" / "target" / "run_results.json")
    parser.add_argument("--query-timeout-seconds", type=int, default=600)
    args = parser.parse_args(argv)

    config = load_config(args.config)
    if not MONTH_RE.fullmatch(args.source_month):
        raise ValueError("source_month must use YYYY-MM format")
    resolve_batch_scope(args.batch_id, args.source_month)
    if not re.fullmatch(r"[A-Fa-f0-9]{64}", args.source_checksum):
        raise ValueError("source_checksum must be a 64-character SHA-256")
    if not re.fullmatch(r"[A-Fa-f0-9]{64}", args.zone_checksum):
        raise ValueError("zone_checksum must be a 64-character SHA-256")
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", args.dbt_run_id):
        raise ValueError("dbt_run_id contains unsupported characters")
    m1_path = (
        REPO_ROOT
        / "dbt_project"
        / "target"
        / "m1"
        / f"batch_id={args.batch_id}"
        / "M1_landing_manifest.json"
    )
    m1 = json.loads(m1_path.read_text(encoding="utf-8"))
    m1_source = next(
        item
        for item in m1["objects"]
        if item["key"].endswith(f"yellow_tripdata_{args.source_month}.parquet")
    )
    m1_zone = next(
        item
        for item in m1["objects"]
        if item["key"] == "raw/zone_lookup/taxi_zone_lookup.csv"
    )
    if (
        m1.get("status") != "SUCCESS"
        or m1.get("batch_id") != args.batch_id
        or m1.get("source_month") != args.source_month
        or m1_source["source_sha256"].upper() != args.source_checksum.upper()
        or m1_zone["source_sha256"].upper() != args.zone_checksum.upper()
    ):
        raise RuntimeError("M2 inputs do not match the successful local M1 manifest")
    try:
        manifest = collect_m2(
            config,
            args.source_month,
            args.batch_id,
            args.source_checksum,
            args.zone_checksum,
            args.dbt_test_results,
            args.dbt_run_id,
            args.query_timeout_seconds,
            args.failure_reason,
            args.airflow_run_id,
            args.candidate_run_id,
        )
    except Exception as exc:
        reason = args.failure_reason or "m2_reconciliation_failed"
        manifest = failed_manifest(
            config,
            args.batch_id,
            args.source_month,
            args.source_checksum,
            args.zone_checksum,
            args.dbt_run_id,
            f"{reason}: {exc}",
            args.airflow_run_id,
            args.candidate_run_id,
        )
    local_path = (
        REPO_ROOT
        / "dbt_project"
        / "target"
        / "m2"
        / f"batch_id={args.batch_id}"
        / f"run_id={args.dbt_run_id}"
        / "M2_silver_manifest.json"
    )
    local_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(manifest, indent=2, ensure_ascii=False) + "\n"
    local_path.write_text(payload, encoding="utf-8")
    print(f"M2 manifest generated locally: {local_path}")
    print(f"M2 status: {manifest['status']}")
    s3 = boto3.Session(region_name=config["region"]).client(
        "s3", config=AWS_CLIENT_CONFIG
    )
    key = manifest["manifest_key"]
    try:
        existing = s3.get_object(Bucket=config["bucket"], Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        if code not in {"NoSuchKey", "404", "NotFound"}:
            raise RuntimeError(
                f"Could not check M2 manifest at s3://{config['bucket']}/{key}"
            ) from exc
        try:
            s3.put_object(
                Bucket=config["bucket"],
                Key=key,
                Body=payload.encode("utf-8"),
                ContentType="application/json",
            )
        except ClientError as put_error:
            raise RuntimeError(
                f"Could not publish M2 manifest to s3://{config['bucket']}/{key}"
            ) from put_error
        print(f"M2 manifest published: s3://{config['bucket']}/{key}")
    else:
        existing_manifest = json.loads(existing["Body"].read().decode("utf-8"))
        immutable_fields = (
            "manifest_type",
            "batch_id",
            "source_month",
            "pipeline_run_id",
            "source_sha256",
            "zone_lookup_sha256",
            "status",
        )
        if any(
            existing_manifest.get(field) != manifest.get(field)
            for field in immutable_fields
        ):
            raise RuntimeError(
                f"Existing M2 manifest conflicts with this run: s3://{config['bucket']}/{key}"
            )
        print(f"Matching M2 manifest already published: s3://{config['bucket']}/{key}")
    if manifest["status"] == "SUCCESS" or args.failure_reason is not None:
        return 0
    return 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001 - CLI must report actionable failure
        print(f"M2 publish failed: {exc}", file=sys.stderr)
        raise SystemExit(1)
