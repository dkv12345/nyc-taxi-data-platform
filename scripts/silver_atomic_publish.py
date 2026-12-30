from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

try:
    from scripts.m1_inventory import load_config
    from scripts.m2_publish import quote_identifier
except ModuleNotFoundError:
    from m1_inventory import load_config
    from m2_publish import quote_identifier


REPO_ROOT = Path(__file__).resolve().parents[1]
DATABASE = "nyc_taxi_sandbox"
POINTER_TABLE = "nhat_huy__silver_published_snapshot"
AWS_CLIENT_CONFIG = Config(
    connect_timeout=10,
    read_timeout=120,
    retries={"mode": "standard", "total_max_attempts": 10},
)


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def varchar_type(type_name: str) -> bool:
    return type_name.lower() == "string" or bool(
        re.fullmatch(r"varchar(?:\(\d+\))?", type_name.lower())
    )


def varchar_capacity(type_name: str) -> int | None:
    """Return the declared varchar limit, or None for an unbounded string."""
    match = re.fullmatch(r"(?:string|varchar)(?:\((\d+)\))?", type_name.strip().lower())
    if match is None:
        raise ValueError(f"Not a varchar/string type: {type_name}")
    return int(match.group(1)) if match.group(1) else None


def array_type(type_name: str) -> bool:
    return type_name.strip().lower().startswith("array<") and type_name.strip().endswith(">")


INTEGER_TYPE_RANK = {
    "tinyint": 0,
    "smallint": 1,
    "int": 2,
    "integer": 2,
    "bigint": 3,
}
FLOAT_TYPE_RANK = {"real": 0, "float": 0, "double": 1}


def merged_type(left: str, right: str) -> str | None:
    left_lower = left.strip().lower()
    right_lower = right.strip().lower()
    if left_lower == right_lower:
        return left
    if varchar_type(left) or varchar_type(right):
        return "string" if varchar_type(left) and varchar_type(right) else None
    if left_lower in INTEGER_TYPE_RANK and right_lower in INTEGER_TYPE_RANK:
        rank = max(INTEGER_TYPE_RANK[left_lower], INTEGER_TYPE_RANK[right_lower])
        return ("tinyint", "smallint", "integer", "bigint")[rank]
    if left_lower in FLOAT_TYPE_RANK and right_lower in FLOAT_TYPE_RANK:
        return "double" if max(FLOAT_TYPE_RANK[left_lower], FLOAT_TYPE_RANK[right_lower]) else "real"
    decimal_pattern = r"decimal\((\d+)\s*,\s*(\d+)\)"
    left_decimal = re.fullmatch(decimal_pattern, left_lower)
    right_decimal = re.fullmatch(decimal_pattern, right_lower)
    if left_decimal and right_decimal:
        left_precision, left_scale = map(int, left_decimal.groups())
        right_precision, right_scale = map(int, right_decimal.groups())
        scale = max(left_scale, right_scale)
        integer_digits = max(left_precision - left_scale, right_precision - right_scale)
        precision = integer_digits + scale
        if precision <= 38:
            return f"decimal({precision},{scale})"
    return None


def can_cast_to_widened_type(source_type: str, target_type: str) -> bool:
    if varchar_type(source_type) and varchar_type(target_type):
        source_capacity = varchar_capacity(source_type)
        target_capacity = varchar_capacity(target_type)
        return target_capacity is None or (
            source_capacity is not None and source_capacity <= target_capacity
        )
    merged = merged_type(source_type, target_type)
    return merged is not None and merged.lower() == target_type.strip().lower()


def merged_column_type(name: str, left: str, right: str) -> str | None:
    # BRD v1.1 defines dq_reason_codes as a pipe-delimited string. Candidate
    # Glue tables created by an earlier run can retain an array-typed column.
    if name == "dq_reason_codes" and (
        (varchar_type(left) and array_type(right))
        or (array_type(left) and varchar_type(right))
    ):
        return "string"
    return merged_type(left, right)


def athena_type(type_name: str) -> str:
    value = type_name.strip()
    lowered = value.lower()
    if lowered == "string":
        return "varchar"
    if lowered.startswith("array<") and value.endswith(">"):
        return f"array({athena_type(value[6:-1])})"
    if lowered.startswith("map<") and value.endswith(">"):
        inner = value[4:-1]
        depth = 0
        for index, char in enumerate(inner):
            depth += char == "<"
            depth -= char == ">"
            if char == "," and depth == 0:
                return f"map({athena_type(inner[:index])}, {athena_type(inner[index + 1:])})"
    return value


def table_schema(glue: Any, name: str) -> tuple[dict[str, str], dict[str, Any]]:
    table = glue.get_table(DatabaseName=DATABASE, Name=name)["Table"]
    schema: dict[str, str] = {}
    descriptor = table.get("StorageDescriptor", {})
    for column in descriptor.get("Columns", []):
        schema[column["Name"].lower()] = column["Type"]
    for column in table.get("PartitionKeys", []):
        schema[column["Name"].lower()] = column["Type"]
    if not schema:
        raise RuntimeError(f"Glue table {name} has no columns")
    return schema, table


def select_projection(
    source_schema: dict[str, str],
    target_schema: dict[str, str],
    alias: str,
    disposition: str | None = None,
) -> str:
    expressions: list[str] = []
    for name, target_type in target_schema.items():
        quoted = quote_identifier(name)
        if name == "publication_disposition" and disposition is not None:
            expressions.append(f"{sql_literal(disposition)} as {quoted}")
            continue
        source_type = source_schema.get(name)
        if source_type is None:
            expressions.append(f"cast(null as {athena_type(target_type)}) as {quoted}")
        elif name == "dq_reason_codes" and array_type(source_type) and varchar_type(target_type):
            expressions.append(f"array_join({alias}.{quoted}, '|') as {quoted}")
        elif source_type.lower() != target_type.lower() and can_cast_to_widened_type(source_type, target_type):
            expressions.append(f"cast({alias}.{quoted} as {athena_type(target_type)}) as {quoted}")
        elif source_type.lower() != target_type.lower():
            raise RuntimeError(
                f"Published schema conflict for {name}: {source_type} vs {target_type}"
            )
        else:
            expressions.append(f"{alias}.{quoted}")
    return ",\n                ".join(expressions)


def execute(athena: Any, sql: str, config: dict[str, Any], timeout: int = 1800) -> str:
    response = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Catalog": config["catalog"], "Database": DATABASE},
        ResultConfiguration={"OutputLocation": config["athena_results_location"]},
        WorkGroup=config["workgroup"],
    )
    query_id = response["QueryExecutionId"]
    deadline = time.monotonic() + timeout
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if status["State"] == "SUCCEEDED":
            return query_id
        if status["State"] in {"FAILED", "CANCELLED"}:
            raise RuntimeError(
                f"Athena {query_id} {status['State']}: "
                f"{status.get('StateChangeReason', 'no reason provided')}"
            )
        if time.monotonic() >= deadline:
            athena.stop_query_execution(QueryExecutionId=query_id)
            raise TimeoutError(f"Athena query timed out: {query_id}")
        time.sleep(2)


def scalar(athena: Any, sql: str, config: dict[str, Any]) -> int:
    query_id = execute(athena, sql, config)
    rows = athena.get_query_results(QueryExecutionId=query_id, MaxResults=2)["ResultSet"]["Rows"]
    if len(rows) < 2:
        raise RuntimeError("Athena scalar query returned no value")
    return int(rows[1]["Data"][0]["VarCharValue"])


def optional_table(glue: Any, name: str) -> dict[str, Any] | None:
    try:
        return glue.get_table(DatabaseName=DATABASE, Name=name)["Table"]
    except glue.exceptions.EntityNotFoundException:
        return None


def retire_legacy_aliases(glue: Any) -> None:
    # The pointer snapshot already contains these rows. Removing only Glue
    # entries leaves their old S3 files untouched and makes room for dbt views.
    for name in ("nhat_huy__silver_trips", "nhat_huy__silver_trips_quarantine"):
        table = optional_table(glue, name)
        if table and table.get("TableType") != "VIRTUAL_VIEW":
            glue.delete_table(DatabaseName=DATABASE, Name=name)


def _atomic_publish_locked(
    m2_path: Path, m3_path: Path, airflow_run_id: str, config_path: Path
) -> dict[str, Any]:
    m2 = json.loads(m2_path.read_text(encoding="utf-8"))
    m3 = json.loads(m3_path.read_text(encoding="utf-8"))
    batch_id = str(m2["batch_id"])
    candidate_run_id = str(m2["candidate_run_id"])
    pipeline_run_id = str(m2["pipeline_run_id"])
    if (
        m2.get("status") != "SUCCESS"
        or m2.get("gate_status") not in {"PASS", "WARNING"}
        or m2.get("reconciliation_variance", {}).get("raw_minus_clean_and_disposition") != 0
        or m3.get("status") != "VALIDATED"
        or m3.get("candidate_isolated") is not True
        or m3.get("batch_id") != batch_id
        or m3.get("run_id") != pipeline_run_id
        or m3.get("candidate_run_id") != candidate_run_id
        or m3.get("candidate_locations") != m2.get("candidate_locations")
        or m3.get("airflow_run_id") != airflow_run_id
    ):
        raise ValueError("Atomic publish requires matching successful M2/M3 evidence and zero reconciliation diff")

    config = load_config(config_path)
    session = boto3.Session(region_name=config["region"])
    glue = session.client("glue", config=AWS_CLIENT_CONFIG)
    athena = session.client("athena", config=AWS_CLIENT_CONFIG)
    clean_name = "nhat_huy__silver_candidate_trips"
    quarantine_name = "nhat_huy__silver_candidate_trips_quarantine"
    clean_schema, _ = table_schema(glue, clean_name)
    quarantine_schema, _ = table_schema(glue, quarantine_name)
    pointer_exists = True
    try:
        old_schema, old_table = table_schema(glue, POINTER_TABLE)
    except glue.exceptions.EntityNotFoundException:
        pointer_exists, old_schema, old_table = False, {}, None

    legacy_clean = optional_table(glue, "nhat_huy__silver_trips") if not pointer_exists else None
    legacy_quarantine = (
        optional_table(glue, "nhat_huy__silver_trips_quarantine") if not pointer_exists else None
    )
    if bool(legacy_clean) != bool(legacy_quarantine):
        raise RuntimeError("Legacy Silver migration requires both Clean and Quarantine Glue tables")
    legacy_clean_schema: dict[str, str] = {}
    legacy_quarantine_schema: dict[str, str] = {}
    if legacy_clean and legacy_quarantine:
        for label, table in (("Clean", legacy_clean), ("Quarantine", legacy_quarantine)):
            if table.get("TableType") == "VIRTUAL_VIEW":
                raise RuntimeError(
                    f"Published pointer table is missing but legacy {label} object is a view; "
                    "repair Glue catalog bootstrap before publishing."
                )
        legacy_clean_schema = {
            col["Name"].lower(): col["Type"]
            for col in legacy_clean.get("StorageDescriptor", {}).get("Columns", [])
        }
        legacy_clean_schema.update(
            {col["Name"].lower(): col["Type"] for col in legacy_clean.get("PartitionKeys", [])}
        )
        legacy_quarantine_schema = {
            col["Name"].lower(): col["Type"]
            for col in legacy_quarantine.get("StorageDescriptor", {}).get("Columns", [])
        }
        legacy_quarantine_schema.update(
            {col["Name"].lower(): col["Type"] for col in legacy_quarantine.get("PartitionKeys", [])}
        )
        if not legacy_clean_schema or not legacy_quarantine_schema:
            raise RuntimeError("Legacy Silver tables have no schema; refusing a lossy migration")

    if pointer_exists:
        pointer_relation = (
            f"{quote_identifier(config['catalog'])}.{quote_identifier(DATABASE)}."
            f"{quote_identifier(POINTER_TABLE)}"
        )
        already_published = scalar(
            athena,
            f"select count(*) from {pointer_relation} "
            f"where batch_id = {sql_literal(batch_id)} "
            f"and pipeline_run_id = {sql_literal(candidate_run_id)}",
            config,
        )
        candidate_total = int(m2["silver_clean_count"]) + int(m2["quarantine_table_count"])
        if already_published == candidate_total:
            retire_legacy_aliases(glue)
            current_location = old_table["StorageDescriptor"]["Location"]
            result = {
                "publication_mode": "single_glue_pointer_swap",
                "atomic_pointer_swap": True,
                "safe_atomic_publish_achieved": True,
                "pointer_table": POINTER_TABLE,
                "snapshot_location": current_location,
                "snapshot_row_count": scalar(
                    athena, f"select count(*) from {pointer_relation}", config
                ),
                "snapshot_query_id": "ALREADY_COMMITTED",
                "batch_id": batch_id,
                "candidate_run_id": candidate_run_id,
                "pipeline_run_id": pipeline_run_id,
                "previous_snapshot_location": current_location,
            }
            local_path = (
                REPO_ROOT / "dbt_project" / "target" / "atomic_publish"
                / f"batch_id={batch_id}" / f"run_id={pipeline_run_id}" / "silver_atomic_publish.json"
            )
            local_path.parent.mkdir(parents=True, exist_ok=True)
            local_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
            return {**result, "manifest_path": str(local_path)}
        if already_published:
            raise RuntimeError(
                "The current candidate run is only partially visible in the published snapshot; "
                "refusing to rebuild or switch the pointer. Start a new approved run."
            )

    target_schema = dict(old_schema)
    source_schemas = [clean_schema, quarantine_schema]
    if legacy_clean_schema:
        source_schemas.extend((legacy_clean_schema, legacy_quarantine_schema))
    for source_schema in source_schemas:
        for name, type_name in source_schema.items():
            if name not in target_schema:
                target_schema[name] = type_name
            elif target_schema[name].lower() != type_name.lower():
                widened = merged_column_type(name, target_schema[name], type_name)
                if widened is None:
                    raise RuntimeError(
                        f"Schema change for {name} needs an approved migration: "
                        f"{target_schema[name]} vs {type_name}"
                    )
                target_schema[name] = widened
    if array_type(target_schema.get("dq_reason_codes", "")):
        target_schema["dq_reason_codes"] = "string"
    target_schema.setdefault("quarantine_record_id", "varchar")
    target_schema.setdefault("dq_scope_reason", "varchar")
    target_schema["publication_disposition"] = "varchar"
    if not {"batch_id", "pipeline_run_id"}.issubset(target_schema):
        raise RuntimeError("Candidate schema lacks batch and pipeline lineage fields")

    catalog = quote_identifier(config["catalog"])
    db = quote_identifier(DATABASE)
    clean_relation = f"{catalog}.{db}.{quote_identifier(clean_name)}"
    quarantine_relation = f"{catalog}.{db}.{quote_identifier(quarantine_name)}"
    batch_lit = sql_literal(batch_id)
    candidate_lit = sql_literal(candidate_run_id)
    branches: list[str] = []
    old_count = 0
    old_batch_count = 0
    if pointer_exists:
        pointer_relation = f"{catalog}.{db}.{quote_identifier(POINTER_TABLE)}"
        branches.append(
            "select\n                " + select_projection(old_schema, target_schema, "p")
            + f"\n            from {pointer_relation} p where p.batch_id <> {batch_lit}"
        )
        old_count = scalar(athena, f"select count(*) from {pointer_relation}", config)
        old_batch_count = scalar(
            athena, f"select count(*) from {pointer_relation} where batch_id = {batch_lit}", config
        )
    elif legacy_clean and legacy_quarantine:
        legacy_clean_relation = f"{catalog}.{db}.{quote_identifier('nhat_huy__silver_trips')}"
        legacy_quarantine_relation = f"{catalog}.{db}.{quote_identifier('nhat_huy__silver_trips_quarantine')}"
        branches.extend(
            [
                "select\n                "
                + select_projection(legacy_clean_schema, target_schema, "lc", "CLEAN")
                + f"\n            from {legacy_clean_relation} lc where lc.batch_id <> {batch_lit}",
                "select\n                "
                + select_projection(legacy_quarantine_schema, target_schema, "lq", "QUARANTINE")
                + f"\n            from {legacy_quarantine_relation} lq where lq.batch_id <> {batch_lit}",
            ]
        )
        old_count = scalar(
            athena,
            f"select (select count(*) from {legacy_clean_relation}) + "
            f"(select count(*) from {legacy_quarantine_relation})",
            config,
        )
        old_batch_count = scalar(
            athena,
            f"select (select count(*) from {legacy_clean_relation} where batch_id = {batch_lit}) + "
            f"(select count(*) from {legacy_quarantine_relation} where batch_id = {batch_lit})",
            config,
        )
    branches.extend(
        [
            "select\n                " + select_projection(clean_schema, target_schema, "c", "CLEAN")
            + f"\n            from {clean_relation} c where c.batch_id = {batch_lit} and c.pipeline_run_id = {candidate_lit}",
            "select\n                " + select_projection(quarantine_schema, target_schema, "q", "QUARANTINE")
            + f"\n            from {quarantine_relation} q where q.batch_id = {batch_lit} and q.pipeline_run_id = {candidate_lit}",
        ]
    )
    run_component = re.sub(r"[^A-Za-z0-9_]", "_", pipeline_run_id)[:32]
    temp_name = f"nhat_huy__silver_snapshot_{run_component}_{uuid4().hex[:8]}".lower()
    snapshot_location = (
        f"s3://{config['bucket']}/{config['sandbox_prefix']}/silver/published_snapshots/"
        f"run_id={candidate_run_id}/snapshot_id={uuid4().hex}/"
    )
    create_sql = (
        f"CREATE TABLE {catalog}.{db}.{quote_identifier(temp_name)} "
        f"WITH (format='PARQUET', external_location={sql_literal(snapshot_location)}) AS\n"
        + "\nUNION ALL\n".join(branches)
    )
    query_id = execute(athena, create_sql, config)
    temp_schema, temp_table = table_schema(glue, temp_name)
    expected_count = (
        old_count - old_batch_count
        + int(m2["silver_clean_count"])
        + int(m2["quarantine_table_count"])
    )
    temp_relation = f"{catalog}.{db}.{quote_identifier(temp_name)}"
    actual_count = scalar(athena, f"select count(*) from {temp_relation}", config)
    if actual_count != expected_count:
        raise RuntimeError(
            f"Snapshot count mismatch before pointer swap: expected {expected_count}, got {actual_count}"
        )
    descriptor = temp_table["StorageDescriptor"]
    table_input = {
        "Name": POINTER_TABLE,
        "Description": "Atomic pointer to the complete published Silver snapshot (Clean + Quarantine).",
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {**temp_table.get("Parameters", {}), "EXTERNAL": "TRUE"},
        "PartitionKeys": [],
        "StorageDescriptor": {
            "Columns": descriptor["Columns"],
            "Location": snapshot_location,
            "InputFormat": descriptor.get("InputFormat"),
            "OutputFormat": descriptor.get("OutputFormat"),
            "SerdeInfo": descriptor.get("SerdeInfo", {}),
            "Compressed": descriptor.get("Compressed", False),
            "StoredAsSubDirectories": False,
        },
    }
    if pointer_exists:
        glue.update_table(DatabaseName=DATABASE, TableInput=table_input)
    else:
        glue.create_table(DatabaseName=DATABASE, TableInput=table_input)
    current = glue.get_table(DatabaseName=DATABASE, Name=POINTER_TABLE)["Table"]
    if current.get("StorageDescriptor", {}).get("Location", "").rstrip("/") != snapshot_location.rstrip("/"):
        raise RuntimeError("Glue published pointer did not resolve to the new snapshot")
    try:
        glue.delete_table(DatabaseName=DATABASE, Name=temp_name)
    except Exception as exc:  # noqa: BLE001 - committed pointer is already authoritative
        print(f"Warning: could not remove temporary snapshot Glue entry {temp_name}: {exc}", file=sys.stderr)
    retire_legacy_aliases(glue)

    result = {
        "publication_mode": "single_glue_pointer_swap",
        "atomic_pointer_swap": True,
        "safe_atomic_publish_achieved": True,
        "pointer_table": POINTER_TABLE,
        "snapshot_location": snapshot_location,
        "snapshot_row_count": actual_count,
        "snapshot_query_id": query_id,
        "batch_id": batch_id,
        "candidate_run_id": candidate_run_id,
        "pipeline_run_id": pipeline_run_id,
        "previous_snapshot_location": (
            old_table.get("StorageDescriptor", {}).get("Location") if old_table else None
        ),
    }
    local_path = (
        REPO_ROOT / "dbt_project" / "target" / "atomic_publish"
        / f"batch_id={batch_id}" / f"run_id={pipeline_run_id}" / "silver_atomic_publish.json"
    )
    local_path.parent.mkdir(parents=True, exist_ok=True)
    local_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return {**result, "manifest_path": str(local_path)}


def atomic_publish(m2_path: Path, m3_path: Path, airflow_run_id: str, config_path: Path) -> dict[str, Any]:
    config = load_config(config_path)
    s3 = boto3.Session(region_name=config["region"]).client("s3", config=AWS_CLIENT_CONFIG)
    lock_key = f"{config['sandbox_prefix']}/artifacts/locks/silver-atomic-publish.lock"
    owner = f"{airflow_run_id}:{uuid4().hex}"
    expires = datetime.now(timezone.utc) + timedelta(hours=5)
    body = json.dumps({"owner": owner, "expires_at_utc": expires.isoformat()}).encode("utf-8")
    try:
        response = s3.put_object(
            Bucket=config["bucket"], Key=lock_key, Body=body,
            ContentType="application/json", IfNoneMatch="*",
        )
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        if code not in {"PreconditionFailed", "ConditionalRequestConflict", "412", "409"}:
            raise
        current = s3.get_object(Bucket=config["bucket"], Key=lock_key)
        current_lock = json.loads(current["Body"].read().decode("utf-8"))
        current_expiry = datetime.fromisoformat(current_lock["expires_at_utc"])
        if current_expiry > datetime.now(timezone.utc):
            raise RuntimeError(
                "Another batch is constructing or swapping the Silver publication pointer: "
                f"owner={current_lock.get('owner')} expires={current_lock.get('expires_at_utc')}"
            ) from exc
        response = s3.put_object(
            Bucket=config["bucket"], Key=lock_key, Body=body,
            ContentType="application/json", IfMatch=current["ETag"],
        )
    lock_etag = response.get("ETag")
    try:
        return _atomic_publish_locked(m2_path, m3_path, airflow_run_id, config_path)
    finally:
        try:
            s3.delete_object(Bucket=config["bucket"], Key=lock_key, IfMatch=lock_etag)
        except ClientError as exc:
            print(f"Warning: could not release Silver publication lease: {exc}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish a complete Silver snapshot with one Glue pointer update.")
    parser.add_argument("--m2-manifest", type=Path, required=True)
    parser.add_argument("--m3-manifest", type=Path, required=True)
    parser.add_argument("--airflow-run-id", required=True)
    parser.add_argument("--config", type=Path, default=REPO_ROOT / "configs" / "phase3_m1.yaml")
    args = parser.parse_args(argv)
    try:
        result = atomic_publish(args.m2_manifest, args.m3_manifest, args.airflow_run_id, args.config)
    except Exception as exc:  # noqa: BLE001 - CLI boundary
        print(f"Atomic Silver publish failed: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
