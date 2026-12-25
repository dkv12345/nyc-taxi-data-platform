from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
from botocore.exceptions import ClientError

try:
    from scripts.m1_inventory import load_config
except ModuleNotFoundError:
    from m1_inventory import load_config


def expected_daily_ids(source_month: str) -> list[str]:
    if source_month != "2025-05":
        raise ValueError("The BRD 33-batch replacement currently supports 2025-05 only")
    return [f"daily_{source_month}-{day:02d}" for day in range(1, 32)]


def successful_m2_documents(
    s3: Any,
    bucket: str,
    sandbox_prefix: str,
    batch_id: str,
) -> list[dict[str, Any]]:
    prefix = f"{sandbox_prefix}/artifacts/manifests/m2/batch_id={batch_id}/"
    paginator = s3.get_paginator("list_objects_v2")
    documents = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            key = item["Key"]
            if not key.endswith("/M2_silver_manifest.json"):
                continue
            response = s3.get_object(Bucket=bucket, Key=key)
            manifest = json.loads(response["Body"].read().decode("utf-8"))
            if (
                manifest.get("status") == "SUCCESS"
                and manifest.get("batch_id") == batch_id
            ):
                documents.append({"key": key, "manifest": manifest})
    return documents


def build_supersession_record(
    old_m2: dict[str, Any], replacements: list[dict[str, Any]], created_at: datetime
) -> dict[str, Any]:
    old_manifest = old_m2.get("manifest", old_m2)
    expected = set(expected_daily_ids("2025-05"))
    actual = {item["manifest"].get("batch_id") for item in replacements}
    if actual != expected or len(replacements) != len(expected):
        missing = sorted(expected - actual)
        duplicate_or_unexpected = sorted(actual - expected)
        raise RuntimeError(
            "Cannot supersede hist_2025-05 until exactly 31 successful daily M2 "
            f"manifests exist (missing={missing}, unexpected={duplicate_or_unexpected})"
        )
    if (
        old_manifest.get("status") != "SUCCESS"
        or old_manifest.get("batch_id") != "hist_2025-05"
    ):
        raise RuntimeError("The old hist_2025-05 M2 must be a successful manifest")
    source_checksums = {
        item["manifest"].get("source_sha256") for item in replacements
    }
    if len(source_checksums) != 1 or None in source_checksums:
        raise RuntimeError("Daily M2 manifests do not share one source checksum")
    if old_manifest.get("source_sha256") not in source_checksums:
        raise RuntimeError("Daily M2 source checksum differs from the superseded batch")
    for item in replacements:
        variance = item["manifest"].get("reconciliation_variance", {})
        if (
            item["manifest"].get("raw_all_count") is None
            or variance.get("raw_minus_clean_and_disposition") != 0
            or variance.get("in_scope_minus_clean_and_dq_quarantine") != 0
        ):
            raise RuntimeError(
                f"Daily M2 {item['manifest'].get('batch_id')} has incomplete counts "
                "or a nonzero reconciliation variance"
            )
    replacement_raw = sum(item["manifest"]["raw_all_count"] for item in replacements)
    old_raw = old_manifest.get("raw_all_count")
    if old_raw is not None and replacement_raw != old_raw:
        raise RuntimeError(
            f"Daily raw counts sum to {replacement_raw}, but hist_2025-05 has {old_raw}"
        )

    return {
        "manifest_type": "M2_SUPERSESSION_RECORD",
        "manifest_version": "1.0",
        "superseded_batch_id": "hist_2025-05",
        "superseded_m2_manifest_key": old_m2.get("key", old_manifest.get("manifest_key")),
        "replacement_source_month": "2025-05",
        "replacement_batch_count": len(replacements),
        "replacement_m2_manifests": sorted(
            [
                {
                    "batch_id": item["manifest"]["batch_id"],
                    "manifest_key": item["key"],
                    "source_sha256": item["manifest"].get("source_sha256"),
                    "raw_all_count": item["manifest"].get("raw_all_count"),
                    "reconciliation_variance": item["manifest"].get(
                        "reconciliation_variance"
                    ),
                }
                for item in replacements
            ],
            key=lambda entry: entry["batch_id"],
        ),
        "status": "SUPERSEDED",
        "created_at_utc": created_at.astimezone(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z"),
    }


def run(config_path: str) -> str:
    config = load_config(Path(config_path))
    session = boto3.Session(region_name=config["region"])
    identity = session.client("sts").get_caller_identity()
    if identity["Account"] != config["expected_account_id"]:
        raise RuntimeError("AWS account does not match the M1 config")
    s3 = session.client("s3")

    old_docs = successful_m2_documents(
        s3, config["bucket"], config["sandbox_prefix"], "hist_2025-05"
    )
    if not old_docs:
        raise RuntimeError("No successful hist_2025-05 M2 was found in S3")
    old_doc = sorted(old_docs, key=lambda item: item["key"])[-1]
    replacement_docs = []
    for batch_id in expected_daily_ids("2025-05"):
        matches = successful_m2_documents(
            s3, config["bucket"], config["sandbox_prefix"], batch_id
        )
        if not matches:
            raise RuntimeError(f"No successful M2 manifest found for {batch_id}")
        replacement_docs.append(sorted(matches, key=lambda item: item["key"])[-1])

    record = build_supersession_record(old_doc, replacement_docs, datetime.now(timezone.utc))
    key = (
        f"{config['sandbox_prefix']}/artifacts/manifests/m2/"
        "batch_id=hist_2025-05/M2_supersession_manifest.json"
    )
    record["manifest_key"] = key
    payload = json.dumps(record, indent=2, ensure_ascii=False) + "\n"
    try:
        s3.head_object(Bucket=config["bucket"], Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        if code not in {"NoSuchKey", "404", "NotFound"}:
            raise RuntimeError(
                f"Could not check supersession record at s3://{config['bucket']}/{key}"
            ) from exc
    else:
        raise FileExistsError(
            f"Refusing to overwrite existing supersession record at s3://{config['bucket']}/{key}"
        )
    try:
        s3.put_object(
            Bucket=config["bucket"],
            Key=key,
            Body=payload.encode("utf-8"),
            ContentType="application/json",
        )
    except ClientError as exc:
        raise RuntimeError(
            f"Could not create supersession record at s3://{config['bucket']}/{key}; "
            "it may already exist"
        ) from exc
    return f"s3://{config['bucket']}/{key}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Record hist_2025-05 as superseded after all 31 daily M2s succeed."
    )
    parser.add_argument(
        "--config",
        default="configs/phase3_m1.yaml",
        help="M1/AWS config path relative to the repository root.",
    )
    args = parser.parse_args(argv)
    try:
        config_path = Path(args.config)
        if not config_path.is_absolute():
            config_path = Path(__file__).resolve().parents[1] / config_path
        location = run(str(config_path))
    except Exception as exc:  # noqa: BLE001 - command line diagnostic
        print(f"M2 supersession failed: {exc}", file=sys.stderr)
        return 1
    print(f"hist_2025-05 marked SUPERSEDED: {location}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
