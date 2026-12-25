from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

import boto3

try:
    from scripts.m1_inventory import load_config
except ModuleNotFoundError:
    from m1_inventory import load_config


DATABASE = "nyc_taxi_sandbox"
TABLES = {
    "nhat_huy__silver_trips": (
        "s3://nyc-taxi-data-platform-central-2026/"
        "sandbox/nhat-huy/silver/silver_trips/data/"
    ),
    "nhat_huy__silver_trips_quarantine": (
        "s3://nyc-taxi-data-platform-central-2026/"
        "sandbox/nhat-huy/silver/quarantine/silver_trips_quarantine/data/"
    ),
}
TARGET_TYPE = "varchar(16)"
MAY_PARTITION_VALUES = {
    "nhat_huy__silver_trips": lambda values: len(values) == 1
    and values[0].startswith("2025-05-"),
    "nhat_huy__silver_trips_quarantine": lambda values: values == ["2025-05"],
}


def table_input_without_read_only_fields(table: dict[str, Any]) -> dict[str, Any]:
    fields = (
        "Name",
        "Description",
        "Owner",
        "LastAccessTime",
        "LastAnalyzedTime",
        "Retention",
        "StorageDescriptor",
        "PartitionKeys",
        "ViewOriginalText",
        "ViewExpandedText",
        "TableType",
        "Parameters",
        "TargetTable",
    )
    return {field: table[field] for field in fields if field in table}


def ensure_table_schema(glue: Any, table_name: str) -> str:
    table = glue.get_table(DatabaseName=DATABASE, Name=table_name)["Table"]
    expected_location = TABLES[table_name]
    actual_location = table.get("StorageDescriptor", {}).get("Location", "")
    if actual_location.rstrip("/") != expected_location.rstrip("/"):
        raise RuntimeError(
            f"Refusing to modify {table_name}: Glue location is {actual_location!r}, "
            f"expected {expected_location!r}"
        )
    columns = table.get("StorageDescriptor", {}).get("Columns", [])
    matches = [column for column in columns if column.get("Name", "").lower() == "batch_id"]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one batch_id column in {table_name}")
    current_type = matches[0].get("Type", "").lower()
    if current_type == TARGET_TYPE:
        return f"{table_name}: already {TARGET_TYPE}"
    if current_type != "varchar(12)":
        raise RuntimeError(
            f"Refusing to change {table_name}.batch_id from unexpected type {current_type!r}"
        )
    matches[0]["Type"] = TARGET_TYPE
    glue.update_table(
        DatabaseName=DATABASE,
        TableInput=table_input_without_read_only_fields(table),
    )
    updated = glue.get_table(DatabaseName=DATABASE, Name=table_name)["Table"]
    updated_columns = updated.get("StorageDescriptor", {}).get("Columns", [])
    updated_types = [
        column.get("Type", "").lower()
        for column in updated_columns
        if column.get("Name", "").lower() == "batch_id"
    ]
    if updated_types != [TARGET_TYPE]:
        raise RuntimeError(
            f"Glue schema verification failed for {table_name}: {updated_types}"
        )
    return f"{table_name}: widened varchar(12) -> {TARGET_TYPE}"


def ensure_may_partition_schemas(glue: Any, table_name: str) -> str:
    predicate = MAY_PARTITION_VALUES[table_name]
    paginator = glue.get_paginator("get_partitions")
    updated_count = 0
    inspected_count = 0
    for page in paginator.paginate(DatabaseName=DATABASE, TableName=table_name):
        for partition in page.get("Partitions", []):
            values = partition.get("Values", [])
            if not predicate(values):
                continue
            inspected_count += 1
            partition_input = {
                field: partition[field]
                for field in (
                    "Values",
                    "LastAccessTime",
                    "StorageDescriptor",
                    "Parameters",
                    "LastAnalyzedTime",
                )
                if field in partition
            }
            columns = partition_input.get("StorageDescriptor", {}).get("Columns", [])
            matches = [column for column in columns if column.get("Name", "").lower() == "batch_id"]
            if len(matches) != 1:
                raise RuntimeError(
                    f"Expected one batch_id column in May partition {values} of {table_name}"
                )
            current_type = matches[0].get("Type", "").lower()
            if current_type == TARGET_TYPE:
                continue
            if current_type != "varchar(12)":
                raise RuntimeError(
                    f"Refusing to change May partition {values} of {table_name} from "
                    f"unexpected batch_id type {current_type!r}"
                )
            matches[0]["Type"] = TARGET_TYPE
            glue.update_partition(
                DatabaseName=DATABASE,
                TableName=table_name,
                PartitionValueList=values,
                PartitionInput=partition_input,
            )
            verified = glue.get_partition(
                DatabaseName=DATABASE,
                TableName=table_name,
                PartitionValues=values,
            )["Partition"]
            verified_types = [
                column.get("Type", "").lower()
                for column in verified.get("StorageDescriptor", {}).get("Columns", [])
                if column.get("Name", "").lower() == "batch_id"
            ]
            if verified_types != [TARGET_TYPE]:
                raise RuntimeError(
                    f"Glue May partition schema verification failed for {table_name} "
                    f"{values}: {verified_types}"
                )
            updated_count += 1
    return (
        f"{table_name}: May partitions inspected={inspected_count}, "
        f"widened={updated_count}, verified as {TARGET_TYPE}"
    )


def run(config_path: Path) -> None:
    config = load_config(config_path)
    session = boto3.Session(region_name=config["region"])
    identity = session.client("sts").get_caller_identity()
    if identity["Account"] != config["expected_account_id"]:
        raise RuntimeError("AWS account does not match the M1 config")
    glue = session.client("glue")
    for name in TABLES:
        print(ensure_table_schema(glue, name))
        print(ensure_may_partition_schemas(glue, name))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Widen only batch_id Glue metadata from varchar(12) to varchar(16) "
            "for the two configured Phase 3 Hive Silver tables."
        )
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=Path(__file__).resolve().parents[1] / "configs" / "phase3_m1.yaml",
    )
    args = parser.parse_args(argv)
    try:
        run(args.config)
    except Exception as exc:  # noqa: BLE001 - CLI diagnostic
        print(f"Silver Glue schema update stopped: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
