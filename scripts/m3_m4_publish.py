from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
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
AWS_CLIENT_CONFIG = Config(
    connect_timeout=10,
    read_timeout=120,
    retries={"mode": "standard", "total_max_attempts": 10},
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def validate_m2(manifest: dict[str, Any]) -> None:
    if manifest.get("manifest_type") != "M2_SILVER_EXECUTION":
        raise ValueError("Input is not an M2 Silver execution manifest")
    if manifest.get("status") != "SUCCESS":
        raise ValueError("M3/M4 require a successful M2 manifest")
    if manifest.get("gate_status") not in {"PASS", "WARNING"}:
        raise ValueError("M3/M4 require a PASS or WARNING publish gate under DEV policy")
    if manifest.get("dbt_test_status") != "PASS":
        raise ValueError("M3/M4 require passing dbt tests")
    statuses = manifest.get("dbt_test_statuses", [])
    if len(statuses) != 31 or any(status != "pass" for status in statuses):
        raise ValueError("M3/M4 require exactly 31 passing dbt tests")
    variance = manifest.get("reconciliation_variance", {})
    if (
        variance.get("raw_minus_clean_and_disposition") != 0
        or variance.get("in_scope_minus_clean_and_dq_quarantine") != 0
    ):
        raise ValueError("M3/M4 require zero reconciliation variance")
    if manifest.get("table_locations", {}).get("match_expected") is not True:
        raise ValueError("M3/M4 require canonical Silver table locations")


def put_immutable(
    s3: Any, bucket: str, key: str, payload: dict[str, Any]
) -> str:
    encoded = (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    try:
        existing = s3.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        if code not in {"NoSuchKey", "404", "NotFound"}:
            raise
        s3.put_object(Bucket=bucket, Key=key, Body=encoded, ContentType="application/json")
    else:
        old = json.loads(existing["Body"].read().decode("utf-8"))
        identity_fields = (
            "manifest_type",
            "batch_id",
            "run_id",
            "source_version",
            "rules_version",
            "status",
        )
        if any(old.get(name) != payload.get(name) for name in identity_fields):
            raise RuntimeError(f"Existing manifest conflicts with this run: s3://{bucket}/{key}")
    return f"s3://{bucket}/{key}"


def publish_m3(m2_path: Path, airflow_run_id: str, config_path: Path) -> dict[str, str]:
    m2 = json.loads(m2_path.read_text(encoding="utf-8"))
    validate_m2(m2)
    batch_id = str(m2["batch_id"])
    run_id = str(m2["pipeline_run_id"])
    source_month = str(m2["source_month"])
    config = load_config(config_path)
    s3 = boto3.Session(region_name=config["region"]).client(
        "s3", config=AWS_CLIENT_CONFIG
    )
    root = f"{config['sandbox_prefix']}/artifacts/manifests"
    m3_key = f"{root}/m3/batch_id={batch_id}/run_id={run_id}/M3_candidate_validation_manifest.json"
    m3_path = (
        REPO_ROOT
        / "dbt_project"
        / "target"
        / "m3"
        / f"batch_id={batch_id}"
        / f"run_id={run_id}"
        / "M3_candidate_validation_manifest.json"
    )
    created_at = utc_now()
    tables = m2["table_locations"]
    candidate_tables = m2.get("candidate_locations")
    if (
        not isinstance(candidate_tables, dict)
        or not candidate_tables.get("silver_candidate_trips")
        or not candidate_tables.get("silver_candidate_trips_quarantine")
        or not m2.get("candidate_run_id")
    ):
        raise ValueError(
            "M3 requires isolated candidate_locations and candidate_run_id in the M2 manifest"
        )

    m3 = {
        "manifest_type": "M3_CANDIDATE_VALIDATION",
        "manifest_version": "1.0",
        "dataset_id": "tlc_yellow",
        "logical_batch_id": batch_id,
        "batch_id": batch_id,
        "candidate_run_id": m2.get("candidate_run_id", batch_id),
        "source_month": source_month,
        "run_id": run_id,
        "airflow_run_id": airflow_run_id,
        "source_version": m2["source_sha256"],
        "rules_version": m2["dq_rule_version"],
        "m1_manifest_key": (
            f"{config['sandbox_prefix']}/artifacts/manifests/m1/"
            f"batch_id={batch_id}/M1_landing_manifest.json"
        ),
        "m2_manifest_key": m2["manifest_key"],
        "gate_status": m2["gate_status"],
        "dbt_test_status": m2["dbt_test_status"],
        "dbt_test_count": len(m2["dbt_test_statuses"]),
        "reconciliation_variance": m2["reconciliation_variance"],
        "candidate_locations": candidate_tables,
        "candidate_isolated": True,
        "status": "VALIDATED",
        "created_at_utc": created_at,
        "manifest_key": m3_key,
    }
    m3_uri = put_immutable(s3, config["bucket"], m3_key, m3)

    local_m3 = json.dumps(m3, indent=2, ensure_ascii=False) + "\n"
    m3_path.parent.mkdir(parents=True, exist_ok=True)
    if not m3_path.exists():
        m3_path.write_text(local_m3, encoding="utf-8")
    return {"m3_uri": m3_uri, "m3_path": str(m3_path), "run_id": run_id}


def publish_m4(
    m2_path: Path,
    m3_path: Path,
    snapshot_path: Path,
    airflow_run_id: str,
    config_path: Path,
) -> dict[str, str]:
    m2 = json.loads(m2_path.read_text(encoding="utf-8"))
    m3 = json.loads(m3_path.read_text(encoding="utf-8"))
    snapshot = json.loads(snapshot_path.read_text(encoding="utf-8"))
    validate_m2(m2)
    if (
        m3.get("manifest_type") != "M3_CANDIDATE_VALIDATION"
        or m3.get("status") != "VALIDATED"
        or m3.get("candidate_isolated") is not True
        or m3.get("batch_id") != m2.get("batch_id")
        or m3.get("run_id") != m2.get("pipeline_run_id")
        or m3.get("candidate_run_id") != m2.get("candidate_run_id")
        or m3.get("candidate_locations") != m2.get("candidate_locations")
        or m3.get("airflow_run_id") != airflow_run_id
        or snapshot.get("atomic_pointer_swap") is not True
        or snapshot.get("safe_atomic_publish_achieved") is not True
        or snapshot.get("batch_id") != m2.get("batch_id")
        or snapshot.get("candidate_run_id") != m2.get("candidate_run_id")
        or snapshot.get("pipeline_run_id") != m2.get("pipeline_run_id")
        or not snapshot.get("snapshot_location")
    ):
        raise ValueError("M4 requires matching M2/M3 evidence and a verified atomic snapshot pointer")
    batch_id = str(m2["batch_id"])
    run_id = str(m2["pipeline_run_id"])
    source_month = str(m2["source_month"])
    config = load_config(config_path)
    s3 = boto3.Session(region_name=config["region"]).client(
        "s3", config=AWS_CLIENT_CONFIG
    )
    root = f"{config['sandbox_prefix']}/artifacts/manifests"
    m3_key = f"{root}/m3/batch_id={batch_id}/run_id={run_id}/M3_candidate_validation_manifest.json"
    m4_key = f"{root}/m4/batch_id={batch_id}/run_id={run_id}/M4_publication_manifest.json"
    tables = m2["table_locations"]
    m4 = {
        "manifest_type": "M4_PUBLICATION_RECORD",
        "manifest_version": "1.0",
        "dataset_id": "tlc_yellow",
        "logical_batch_id": batch_id,
        "batch_id": batch_id,
        "source_month": source_month,
        "run_id": run_id,
        "airflow_run_id": airflow_run_id,
        "source_version": m2["source_sha256"],
        "rules_version": m2["dq_rule_version"],
        "m2_manifest_key": m2["manifest_key"],
        "m3_manifest_key": m3_key,
        "snapshot_pointer_table": snapshot["pointer_table"],
        "snapshot_location": snapshot["snapshot_location"],
        "snapshot_row_count": snapshot["snapshot_row_count"],
        "published_locations": {
            "silver_trips": tables["silver_trips"],
            "silver_trips_quarantine": tables["silver_trips_quarantine"],
            "snapshot_pointer": snapshot["pointer_table"],
        },
        "status": "PUBLISHED",
        "publication_mode": snapshot["publication_mode"],
        "atomic_pointer_swap": True,
        "safe_atomic_publish_achieved": True,
        "published_at_utc": utc_now(),
        "note": (
            "Clean and Quarantine were written into one immutable snapshot; one Glue "
            "catalog pointer update committed both dispositions together."
        ),
        "manifest_key": m4_key,
    }
    m4_uri = put_immutable(s3, config["bucket"], m4_key, m4)
    m4_path = (
        REPO_ROOT
        / "dbt_project"
        / "target"
        / "m4"
        / f"batch_id={batch_id}"
        / f"run_id={run_id}"
        / "M4_publication_manifest.json"
    )
    m4_path.parent.mkdir(parents=True, exist_ok=True)
    if not m4_path.exists():
        m4_path.write_text(json.dumps(m4, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return {"m3_uri": f"s3://{config['bucket']}/{m3_key}", "m4_uri": m4_uri, "m4_path": str(m4_path), "run_id": run_id}


def publish_m3_m4(m2_path: Path, airflow_run_id: str, config_path: Path) -> dict[str, str]:
    """Publish M3, atomically switch the snapshot pointer, then write M4."""
    m3 = publish_m3(m2_path, airflow_run_id, config_path)
    try:
        from scripts.silver_atomic_publish import atomic_publish
    except ModuleNotFoundError:
        from silver_atomic_publish import atomic_publish

    snapshot = atomic_publish(m2_path, Path(m3["m3_path"]), airflow_run_id, config_path)
    return publish_m4(
        m2_path,
        Path(m3["m3_path"]),
        Path(snapshot["manifest_path"]),
        airflow_run_id,
        config_path,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Publish M3 validation evidence and/or M4 publication record."
    )
    parser.add_argument("--m2-manifest", type=Path, required=True)
    parser.add_argument("--m3-manifest", type=Path)
    parser.add_argument("--snapshot-manifest", type=Path)
    parser.add_argument("--airflow-run-id", required=True)
    parser.add_argument(
        "--stage",
        choices=("both", "m3", "m4"),
        default="both",
        help="Publish only M3, only M4 (requires --m3-manifest), or both.",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=REPO_ROOT / "configs" / "phase3_m1.yaml",
    )
    args = parser.parse_args(argv)
    try:
        if args.stage == "m3":
            result = publish_m3(args.m2_manifest, args.airflow_run_id, args.config)
            print(f"M3 candidate validation manifest: {result['m3_uri']}")
        elif args.stage == "m4":
            if not args.m3_manifest or not args.snapshot_manifest:
                raise ValueError("--m3-manifest and --snapshot-manifest are required for M4")
            result = publish_m4(
                args.m2_manifest,
                args.m3_manifest,
                args.snapshot_manifest,
                args.airflow_run_id,
                args.config,
            )
            print(f"M4 publication record: {result['m4_uri']}")
        else:
            result = publish_m3_m4(args.m2_manifest, args.airflow_run_id, args.config)
            print(f"M3 candidate validation manifest: {result['m3_uri']}")
            print(f"M4 publication record: {result['m4_uri']}")
    except Exception as exc:  # noqa: BLE001 - CLI diagnostic
        print(f"M3/M4 publication failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
