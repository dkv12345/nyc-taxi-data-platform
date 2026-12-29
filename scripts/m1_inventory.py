from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import boto3
import yaml
from botocore.config import Config
from botocore.exceptions import ClientError


REPO_ROOT = Path(__file__).resolve().parents[1]
MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
ACCOUNT_ID_RE = re.compile(r"^\d{12}$")
OWNER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
CHUNK_SIZE = 8 * 1024 * 1024
AWS_CLIENT_CONFIG = Config(
    connect_timeout=10,
    read_timeout=120,
    retries={"mode": "standard", "total_max_attempts": 10},
)


def _require_mapping(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"Configuration section '{name}' must be a mapping")
    return value


def _require_identifier(value: Any, name: str) -> str:
    if not isinstance(value, str) or not IDENTIFIER_RE.fullmatch(value):
        raise ValueError(f"'{name}' must be a simple SQL identifier")
    return value


def validate_month(source_month: str) -> None:
    if not MONTH_RE.fullmatch(source_month):
        raise ValueError("source_month must use YYYY-MM format")


def validate_batch_id(batch_id: str, source_month: str) -> None:
    validate_month(source_month)
    if not re.fullmatch(
        r"(?:hist_\d{4}-(?:0[1-9]|1[0-2])|"
        r"daily_\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01]))",
        batch_id,
    ):
        raise ValueError("batch_id must be hist_YYYY-MM or daily_YYYY-MM-DD")
    if batch_id.split("_", 1)[1][:7] != source_month:
        raise ValueError("batch_id month must match source_month")
    if batch_id.startswith("daily_"):
        try:
            datetime.strptime(batch_id.removeprefix("daily_"), "%Y-%m-%d")
        except ValueError as exc:
            raise ValueError("daily batch_id must contain a valid calendar date") from exc


def batch_scope(batch_id: str, source_month: str) -> dict[str, Any]:
    validate_batch_id(batch_id, source_month)
    if batch_id.startswith("hist_"):
        start = datetime.strptime(f"{source_month}-01", "%Y-%m-%d")
        if start.month == 12:
            end = start.replace(year=start.year + 1, month=1)
        else:
            end = start.replace(month=start.month + 1)
        return {
            "start": start.strftime("%Y-%m-%d"),
            "end": end.strftime("%Y-%m-%d"),
            "policy": "source_file_month_all_rows",
            "include_unassigned": False,
        }

    start = datetime.strptime(batch_id.removeprefix("daily_"), "%Y-%m-%d")
    return {
        "start": start.strftime("%Y-%m-%d"),
        "end": (start + timedelta(days=1)).strftime("%Y-%m-%d"),
        "policy": (
            "pickup_date_with_unassigned_source_month_rows"
            if batch_id == "daily_2025-05-01"
            else "pickup_date"
        ),
        "include_unassigned": batch_id == "daily_2025-05-01",
    }


def validate_config(config: Any) -> dict[str, Any]:
    root = _require_mapping(config, "root")
    aws = _require_mapping(root.get("aws"), "aws")
    s3 = _require_mapping(root.get("s3"), "s3")
    athena = _require_mapping(root.get("athena"), "athena")
    versions = _require_mapping(root.get("versions"), "versions")
    expected_fingerprints = _require_mapping(
        root.get("expected_schema_fingerprints"),
        "expected_schema_fingerprints",
    )

    region = aws.get("region")
    account_id = aws.get("expected_account_id")
    bucket = s3.get("bucket")
    sandbox_prefix = s3.get("sandbox_prefix")
    results_location = s3.get("athena_results_location")

    if not isinstance(region, str) or not region:
        raise ValueError("'aws.region' is required")
    if not isinstance(account_id, str) or not ACCOUNT_ID_RE.fullmatch(account_id):
        raise ValueError("'aws.expected_account_id' must be a 12-digit AWS account ID")
    if not isinstance(bucket, str) or not bucket:
        raise ValueError("'s3.bucket' is required")
    if not isinstance(sandbox_prefix, str):
        raise ValueError("'s3.sandbox_prefix' is required")

    sandbox_parts = sandbox_prefix.strip("/").split("/")
    if (
        len(sandbox_parts) != 2
        or sandbox_parts[0] != "sandbox"
        or not OWNER_RE.fullmatch(sandbox_parts[1])
        or ".." in sandbox_prefix
        or "\\" in sandbox_prefix
    ):
        raise ValueError("'s3.sandbox_prefix' must be sandbox/<user>")

    if not isinstance(results_location, str):
        raise ValueError("'s3.athena_results_location' is required")
    parsed_results = urlparse(results_location)
    expected_results_prefix = (
        f"/{sandbox_parts[0]}/{sandbox_parts[1]}/artifacts/athena-results/"
    )
    if (
        parsed_results.scheme != "s3"
        or parsed_results.netloc != bucket
        or not parsed_results.path.startswith(expected_results_prefix)
        or not results_location.endswith("/")
        or ".." in parsed_results.path
    ):
        raise ValueError(
            "'s3.athena_results_location' must be under the configured "
            "sandbox/<user>/artifacts/athena-results/ prefix"
        )

    catalog = _require_identifier(athena.get("catalog"), "athena.catalog")
    raw_database = _require_identifier(
        athena.get("raw_database"), "athena.raw_database"
    )
    workgroup = athena.get("workgroup")
    if workgroup != "phase3_dev":
        raise ValueError("'athena.workgroup' must be phase3_dev for sandbox runs")

    yellow_table = _require_identifier(
        athena.get("yellow_trips_table"), "athena.yellow_trips_table"
    )
    zone_table = _require_identifier(
        athena.get("zone_lookup_table"), "athena.zone_lookup_table"
    )
    zone_id_column = _require_identifier(
        athena.get("zone_id_column"), "athena.zone_id_column"
    )

    schema_version = versions.get("schema_version")
    dq_rule_version = versions.get("dq_rule_version")
    if not isinstance(schema_version, str) or not schema_version:
        raise ValueError("'versions.schema_version' is required")
    if not isinstance(dq_rule_version, str) or not dq_rule_version:
        raise ValueError("'versions.dq_rule_version' is required")
    fingerprint_values = {}
    for table_name in (yellow_table, zone_table):
        fingerprint = expected_fingerprints.get(table_name)
        if not isinstance(fingerprint, str) or not re.fullmatch(
            r"[A-Fa-f0-9]{64}", fingerprint
        ):
            raise ValueError(
                f"Expected 64-character SHA-256 fingerprint for '{table_name}'"
            )
        fingerprint_values[table_name] = fingerprint.upper()

    return {
        "region": region,
        "expected_account_id": account_id,
        "bucket": bucket,
        "sandbox_prefix": sandbox_parts[0] + "/" + sandbox_parts[1],
        "athena_results_location": results_location,
        "catalog": catalog,
        "raw_database": raw_database,
        "workgroup": workgroup,
        "yellow_trips_table": yellow_table,
        "zone_lookup_table": zone_table,
        "zone_id_column": zone_id_column,
        "schema_version": schema_version,
        "dq_rule_version": dq_rule_version,
        "expected_schema_fingerprints": fingerprint_values,
    }


def load_config(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        return validate_config(yaml.safe_load(handle))


def canonical_schema_fingerprint(columns: list[dict[str, Any]]) -> str:
    if not columns:
        raise ValueError("Glue table schema contains no columns")

    canonical_columns = []
    seen_names = set()
    for column in columns:
        name = str(column.get("Name", "")).strip().lower()
        data_type = str(column.get("Type", "")).strip().lower()
        if not name or not data_type:
            raise ValueError("Glue schema columns must have a name and type")
        if name in seen_names:
            raise ValueError(f"Glue schema contains duplicate column '{name}'")
        seen_names.add(name)
        canonical_columns.append(f"{name}:{data_type}")

    canonical = "\n".join(sorted(canonical_columns)) + "\n"
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest().upper()


def schema_fingerprint(glue: Any, database: str, table_name: str) -> str:
    table = glue.get_table(DatabaseName=database, Name=table_name)["Table"]
    storage_columns = table.get("StorageDescriptor", {}).get("Columns", [])
    partition_columns = table.get("PartitionKeys", [])
    return canonical_schema_fingerprint(storage_columns + partition_columns)


def object_sha256(s3: Any, bucket: str, key: str) -> tuple[str, int, str | None]:
    response = s3.get_object(Bucket=bucket, Key=key)
    digest = hashlib.sha256()
    bytes_read = 0
    body = response["Body"]
    try:
        while True:
            chunk = body.read(CHUNK_SIZE)
            if not chunk:
                break
            digest.update(chunk)
            bytes_read += len(chunk)
    finally:
        body.close()

    expected_size = response["ContentLength"]
    if bytes_read != expected_size:
        raise RuntimeError(
            f"S3 size mismatch for s3://{bucket}/{key}: "
            f"read {bytes_read}, expected {expected_size}"
        )
    return digest.hexdigest().upper(), bytes_read, response.get("ETag")


def _quote_identifier(identifier: str) -> str:
    return f'"{_require_identifier(identifier, "SQL identifier")}"'


def build_trip_count_query(
    catalog: str, database: str, table: str, source_uri: str
) -> str:
    relation = ".".join(
        _quote_identifier(value) for value in (catalog, database, table)
    )
    escaped_uri = source_uri.replace("'", "''")
    return (
        f'SELECT count(*) AS row_count FROM {relation} '
        f'WHERE "$path" = \'{escaped_uri}\''
    )


def build_batch_scope_count_query(
    catalog: str,
    database: str,
    table: str,
    source_uri: str,
    source_month: str,
    batch_id: str,
) -> str:
    scope = batch_scope(batch_id, source_month)
    relation = ".".join(
        _quote_identifier(value) for value in (catalog, database, table)
    )
    escaped_uri = source_uri.replace("'", "''")
    predicates = [
        f'"$path" = \'{escaped_uri}\'',
        f'tpep_pickup_datetime >= TIMESTAMP \'{scope["start"]} 00:00:00\'',
        f'tpep_pickup_datetime < TIMESTAMP \'{scope["end"]} 00:00:00\'',
    ]
    if scope["include_unassigned"]:
        predicates = [
            f'"$path" = \'{escaped_uri}\'',
            "("
            + " OR ".join(
                [
                    "(tpep_pickup_datetime >= "
                    f"TIMESTAMP '{scope['start']} 00:00:00' AND "
                    "tpep_pickup_datetime < "
                    f"TIMESTAMP '{scope['end']} 00:00:00')",
                    "tpep_pickup_datetime IS NULL",
                    "date_format(tpep_pickup_datetime, '%Y-%m') "
                    f"<> '{source_month}'",
                ]
            )
            + ")",
        ]
    return (
        f'SELECT count(*) AS row_count FROM {relation} '
        f"WHERE {' AND '.join(predicates)}"
    )


def build_zone_profile_query(
    catalog: str, database: str, table: str, zone_id_column: str
) -> str:
    relation = ".".join(
        _quote_identifier(value) for value in (catalog, database, table)
    )
    zone_id = _quote_identifier(zone_id_column)
    return (
        f"SELECT count(*) AS rows, "
        f"count(DISTINCT cast({zone_id} AS integer)) AS distinct_ids, "
        f"count_if({zone_id} IS NULL) AS null_ids FROM {relation}"
    )


def execute_athena_query(
    athena: Any,
    query: str,
    catalog: str,
    database: str,
    workgroup: str,
    output_location: str,
    timeout_seconds: int,
) -> dict[str, Any]:
    started = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Catalog": catalog, "Database": database},
        ResultConfiguration={"OutputLocation": output_location},
        WorkGroup=workgroup,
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
            reason = status.get("StateChangeReason", "No reason provided")
            raise RuntimeError(f"Athena query {query_id} {state}: {reason}")
        if time.monotonic() >= deadline:
            athena.stop_query_execution(QueryExecutionId=query_id)
            raise TimeoutError(f"Athena query {query_id} exceeded its timeout")
        time.sleep(2)

    result = athena.get_query_results(QueryExecutionId=query_id, MaxResults=10)
    rows = result.get("ResultSet", {}).get("Rows", [])
    if len(rows) < 2:
        raise RuntimeError(f"Athena query {query_id} returned no aggregate row")

    values = [
        cell.get("VarCharValue")
        for cell in rows[1].get("Data", [])
    ]
    statistics = execution.get("Statistics", {})
    return {
        "query_id": query_id,
        "values": values,
        "data_scanned_bytes": statistics.get("DataScannedInBytes", 0),
    }


def _git_state() -> tuple[str | None, bool | None]:
    """Return Git metadata when available; minimal runtime images may omit Git."""
    configured_commit = os.environ.get("CODE_COMMIT")
    try:
        commit_result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=REPO_ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
        if commit_result.returncode == 0:
            status_result = subprocess.run(
                ["git", "status", "--porcelain"],
                cwd=REPO_ROOT,
                check=False,
                capture_output=True,
                text=True,
            )
            return commit_result.stdout.strip(), bool(status_result.stdout.strip())
    except OSError:
        pass
    return configured_commit, None


def _parse_integer(value: str | None, field_name: str) -> int:
    if value is None:
        raise RuntimeError(f"Athena returned NULL for {field_name}")
    try:
        return int(value)
    except ValueError as exc:
        raise RuntimeError(
            f"Athena returned a non-integer for {field_name}: {value!r}"
        ) from exc


def build_manifest(
    config: dict[str, Any],
    batch_id: str,
    source_month: str,
    trip_object: dict[str, Any],
    zone_object: dict[str, Any],
    trip_query: dict[str, Any],
    zone_query: dict[str, Any],
    created_at: datetime,
    code_commit: str | None,
    working_tree_dirty: bool | None,
    batch_scope_query: dict[str, Any] | None = None,
    airflow_run_id: str | None = None,
) -> dict[str, Any]:
    trip_values = trip_query["values"]
    zone_values = zone_query["values"]
    trip_row_count = _parse_integer(trip_values[0], "trip row_count")
    zone_row_count = _parse_integer(zone_values[0], "zone rows")
    distinct_ids = _parse_integer(zone_values[1], "distinct_ids")
    null_ids = _parse_integer(zone_values[2], "null_ids")
    scope = batch_scope(batch_id, source_month)
    scope_values = (
        batch_scope_query["values"] if batch_scope_query else trip_values
    )
    batch_scope_row_count = _parse_integer(scope_values[0], "batch scope row_count")

    if trip_row_count <= 0:
        raise RuntimeError("COM-SCHEMA-01: Trip source row_count must be greater than zero")
    if batch_scope_row_count <= 0:
        raise RuntimeError(
            "COM-SCHEMA-01: batch_scope_row_count must be greater than zero "
            f"(empty batch scope for {batch_id})"
        )
    if zone_row_count != 265 or null_ids != 0 or distinct_ids != 265:
        raise RuntimeError(
            "Zone lookup gate failed: require exactly 265 rows, "
            "265 distinct IDs, and no null IDs"
        )

    timestamp = created_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    run_stamp = created_at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    return {
        "manifest_type": "M1_LANDING",
        "manifest_version": "1.0",
        "batch_id": batch_id,
        "batch_mode": "daily" if batch_id.startswith("daily_") else "monthly",
        "pipeline_run_id": f"m1_{batch_id}_{run_stamp}",
        "airflow_run_id": airflow_run_id,
        "source_month": source_month,
        "batch_scope": {
            "start": scope["start"],
            "end": scope["end"],
            "policy": scope["policy"],
            "include_unassigned": scope["include_unassigned"],
            "row_count": batch_scope_row_count,
            "is_valid_nonempty": True,
            "query_id": (
                batch_scope_query["query_id"] if batch_scope_query else trip_query["query_id"]
            ),
            "query_data_scanned_bytes": (
                batch_scope_query["data_scanned_bytes"]
                if batch_scope_query
                else trip_query["data_scanned_bytes"]
            ),
        },
        "schema_version": config["schema_version"],
        "dq_rule_version": config["dq_rule_version"],
        "code_commit": code_commit,
        "working_tree_dirty": working_tree_dirty,
        "created_at_utc": timestamp,
        "approval_status": "DEV_BASELINE_ONLY",
        "objects": [
            {
                "bucket": config["bucket"],
                "key": trip_object["key"],
                "size_bytes": trip_object["size_bytes"],
                "source_sha256": trip_object["source_sha256"],
                "row_count": trip_row_count,
                "schema_fingerprint": trip_object["schema_fingerprint"],
                "schema_fingerprint_source": (
                    "AWS Glue catalog columns; sorted lowercase column:type lines"
                ),
                "query_id": trip_query["query_id"],
                "query_data_scanned_bytes": trip_query["data_scanned_bytes"],
            },
            {
                "bucket": config["bucket"],
                "key": zone_object["key"],
                "size_bytes": zone_object["size_bytes"],
                "source_sha256": zone_object["source_sha256"],
                "row_count": zone_row_count,
                "distinct_location_ids": distinct_ids,
                "null_location_ids": null_ids,
                "schema_fingerprint": zone_object["schema_fingerprint"],
                "schema_fingerprint_source": (
                    "AWS Glue catalog columns; sorted lowercase column:type lines"
                ),
                "query_id": zone_query["query_id"],
                "query_data_scanned_bytes": zone_query["data_scanned_bytes"],
            },
        ],
        "status": "SUCCESS",
    }


def _source_object(
    s3: Any,
    glue: Any,
    bucket: str,
    key: str,
    database: str,
    table: str,
) -> dict[str, Any]:
    sha256, size_bytes, etag = object_sha256(s3, bucket, key)
    return {
        "key": key,
        "size_bytes": size_bytes,
        "source_sha256": sha256,
        "etag_reference_only": etag,
        "schema_fingerprint": schema_fingerprint(glue, database, table),
    }


def _manifest_s3_key(sandbox_prefix: str, batch_id: str) -> str:
    return (
        f"{sandbox_prefix}/artifacts/manifests/m1/"
        f"batch_id={batch_id}/M1_landing_manifest.json"
    )


def run_inventory(args: argparse.Namespace) -> Path:
    config = load_config(args.config)
    validate_batch_id(args.batch_id, args.source_month)

    session = boto3.Session(region_name=config["region"])
    sts = session.client("sts", config=AWS_CLIENT_CONFIG)
    identity = sts.get_caller_identity()
    if identity["Account"] != config["expected_account_id"]:
        raise RuntimeError(
            "AWS account mismatch: configured account does not match caller identity"
        )

    s3 = session.client("s3", config=AWS_CLIENT_CONFIG)
    glue = session.client("glue", config=AWS_CLIENT_CONFIG)
    athena = session.client("athena", config=AWS_CLIENT_CONFIG)
    bucket = config["bucket"]
    trip_key = f"raw/yellow_taxi/yellow_tripdata_{args.source_month}.parquet"
    zone_key = "raw/zone_lookup/taxi_zone_lookup.csv"
    trip_uri = f"s3://{bucket}/{trip_key}"

    trip_object = _source_object(
        s3,
        glue,
        bucket,
        trip_key,
        config["raw_database"],
        config["yellow_trips_table"],
    )
    zone_object = _source_object(
        s3,
        glue,
        bucket,
        zone_key,
        config["raw_database"],
        config["zone_lookup_table"],
    )
    for table_name, source_object in (
        (config["yellow_trips_table"], trip_object),
        (config["zone_lookup_table"], zone_object),
    ):
        expected = config["expected_schema_fingerprints"][table_name]
        if source_object["schema_fingerprint"] != expected:
            raise RuntimeError(
                f"Glue schema fingerprint changed for {table_name}; "
                "review the source contract before updating the expected fingerprint"
            )

    trip_sql = build_trip_count_query(
        config["catalog"],
        config["raw_database"],
        config["yellow_trips_table"],
        trip_uri,
    )
    zone_sql = build_zone_profile_query(
        config["catalog"],
        config["raw_database"],
        config["zone_lookup_table"],
        config["zone_id_column"],
    )
    query_args = {
        "catalog": config["catalog"],
        "database": config["raw_database"],
        "workgroup": config["workgroup"],
        "output_location": config["athena_results_location"],
        "timeout_seconds": args.query_timeout_seconds,
    }
    trip_query = execute_athena_query(athena, trip_sql, **query_args)
    batch_scope_query = None
    if args.batch_id.startswith("daily_"):
        batch_scope_sql = build_batch_scope_count_query(
            config["catalog"],
            config["raw_database"],
            config["yellow_trips_table"],
            trip_uri,
            args.source_month,
            args.batch_id,
        )
        batch_scope_query = execute_athena_query(athena, batch_scope_sql, **query_args)
    zone_query = execute_athena_query(athena, zone_sql, **query_args)
    code_commit, working_tree_dirty = _git_state()
    created_at = datetime.now(timezone.utc)
    manifest = build_manifest(
        config=config,
        batch_id=args.batch_id,
        source_month=args.source_month,
        trip_object=trip_object,
        zone_object=zone_object,
        trip_query=trip_query,
        zone_query=zone_query,
        created_at=created_at,
        code_commit=code_commit,
        working_tree_dirty=working_tree_dirty,
        batch_scope_query=batch_scope_query,
        airflow_run_id=getattr(args, "airflow_run_id", None),
    )

    local_path = (
        REPO_ROOT
        / "dbt_project"
        / "target"
        / "m1"
        / f"batch_id={args.batch_id}"
        / "M1_landing_manifest.json"
    )
    local_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(manifest, indent=2, ensure_ascii=False) + "\n"
    local_path.write_text(payload, encoding="utf-8")
    print(f"M1 manifest generated locally: {local_path}")
    print(
        json.dumps(
            {
                "trip_row_count": manifest["objects"][0]["row_count"],
                "batch_scope_row_count": manifest["batch_scope"]["row_count"],
                "batch_scope_policy": manifest["batch_scope"]["policy"],
                "zone_row_count": manifest["objects"][1]["row_count"],
                "trip_query_id": trip_query["query_id"],
                "zone_query_id": zone_query["query_id"],
                "status": manifest["status"],
            },
            indent=2,
        )
    )

    if args.publish:
        key = _manifest_s3_key(config["sandbox_prefix"], args.batch_id)
        existing = s3.list_objects_v2(
            Bucket=bucket,
            Prefix=key,
            MaxKeys=1,
        ).get("Contents", [])
        if any(item["Key"] == key for item in existing):
            raise FileExistsError(
                f"Refusing to overwrite existing M1 manifest: s3://{bucket}/{key}"
            )
        try:
            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=payload.encode("utf-8"),
                ContentType="application/json",
            )
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code in {"PreconditionFailed", "ConditionalRequestConflict"}:
                raise FileExistsError(
                    f"An M1 manifest already exists at s3://{bucket}/{key}"
                ) from exc
            raise
        print(f"M1 manifest published: s3://{bucket}/{key}")

    return local_path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Inventory a single NYC Taxi source month and build an M1 manifest."
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=REPO_ROOT / "configs" / "phase3_m1.yaml",
    )
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--source-month", required=True)
    parser.add_argument("--airflow-run-id")
    parser.add_argument("--query-timeout-seconds", type=int, default=600)
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Upload the generated manifest under the configured personal sandbox prefix.",
    )
    args = parser.parse_args(argv)
    if args.query_timeout_seconds <= 0:
        parser.error("--query-timeout-seconds must be greater than zero")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        run_inventory(args)
    except (ClientError, FileExistsError, OSError, RuntimeError, TimeoutError, ValueError) as exc:
        print(f"M1 inventory failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
