from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from uuid import uuid4
from pathlib import Path
from typing import Any

import yaml

try:
    from scripts.m1_inventory import batch_scope, load_config, validate_batch_id
    from scripts.m3_m4_publish import publish_m3_m4
except ModuleNotFoundError:
    from m1_inventory import batch_scope, load_config, validate_batch_id
    from m3_m4_publish import publish_m3_m4


REPO_ROOT = Path(__file__).resolve().parents[1]
DBT_PROJECT = REPO_ROOT / "dbt_project"
DBT_LOG_PATH = Path(os.environ.get("DBT_LOG_PATH", "/tmp/phase3-dbt-logs"))
M1_SCRIPT = REPO_ROOT / "scripts" / "m1_inventory.py"
M2_SCRIPT = REPO_ROOT / "scripts" / "m2_publish.py"
M2_FAILURE_RE = re.compile(r"^[a-z0-9_]{1,128}$")


def log_event(
    *,
    environment: str,
    batch_id: str,
    airflow_run_id: str,
    stage: str,
    result: str,
    **details: Any,
) -> None:
    now_utc = datetime.now(timezone.utc)
    now_local = now_utc.astimezone(timezone(timedelta(hours=7)))
    event_type = "SUCCEEDED" if result == "SUCCESS" else "FAILED" if result == "FAILED" else result
    event = {
        "log_schema_version": "1.0.0",
        "event_id": str(uuid4()),
        "event_type": event_type,
        "event_time_utc": now_utc.isoformat().replace("+00:00", "Z"),
        "event_time_local": now_local.isoformat(),
        "timezone": "Asia/Bangkok",
        "environment": environment,
        "dag_id": details.pop("dag_id", "phase3_silver_batch"),
        "dag_run_id": airflow_run_id,
        "task_id": details.pop("task_id", stage),
        "task_attempt": details.pop("task_attempt", 1),
        "job_name": details.pop("job_name", stage),
        "job_run_id": details.pop("job_run_id", None),
        "executor": details.pop("executor", "airflow"),
        "dataset_id": "tlc_yellow",
        "logical_batch_id": batch_id,
        "source_month": details.pop("source_month", batch_id.split("_", 1)[1][:7] if "_" in batch_id else None),
        "batch_mode": "daily" if batch_id.startswith("daily_") else "monthly",
        "window_start": details.pop("window_start", None),
        "window_end": details.pop("window_end", None),
        "airflow_run_id": airflow_run_id,
        "stage": stage,
        "status": event_type,
        "result": result,
        "source_sha256": details.pop("source_sha256", None),
        "zone_lookup_sha256": details.pop("zone_lookup_sha256", None),
        "code_commit": details.pop("code_commit", os.environ.get("CODE_COMMIT")),
        "artifact_version": details.pop("artifact_version", "1.0.0"),
        "schema_version": details.pop("schema_version", None),
        "rules_version": details.pop("rules_version", None),
        "config_version": details.pop("config_version", "1.0.0"),
        "manifest_uri": details.pop("manifest_uri", None),
        "duration_ms": details.pop("duration_ms", None),
        "input_count": details.pop("input_count", None),
        "output_count": details.pop("output_count", None),
        "clean_count": details.pop("clean_count", None),
        "quarantine_count": details.pop("quarantine_count", None),
        "scope_excluded_count": details.pop("scope_excluded_count", None),
        "reconciliation_diff": details.pop("reconciliation_diff", None),
        "error_code": details.pop("error_code", None),
        "reason_codes": details.pop("reason_codes", []),
        "error_message_safe": details.pop("error_message_safe", None),
        "retryable": details.pop("retryable", False),
        "attempt": details.pop("attempt", 1),
        "max_attempts": details.pop("max_attempts", 1),
        "rollback_unit": details.pop("rollback_unit", "candidate_run"),
        "rollback_target_version": details.pop("rollback_target_version", None),
        "rollback_status": details.pop("rollback_status", None),
        "failed_table": details.pop("failed_table", None),
        "failed_dimension": None,
        "owner": details.pop("owner", "data-engineering-oncall"),
        "reviewer": details.pop("reviewer", None),
        "alert_recipients": details.pop("alert_recipients", []),
        **details,
    }
    encoded = json.dumps(event, sort_keys=True, default=str)
    print(encoded, flush=True)
    event_log_path = Path(
        os.environ.get(
            "PHASE3_EVENT_LOG_PATH",
            str(DBT_PROJECT / "target" / "logs" / "phase3_events.jsonl"),
        )
    )
    try:
        event_log_path.parent.mkdir(parents=True, exist_ok=True)
        with event_log_path.open("a", encoding="utf-8") as handle:
            handle.write(encoded + "\n")
    except OSError as exc:
        print(
            f"Warning: could not append secondary JSONL event log ({event_log_path}): {exc}",
            file=sys.stderr,
            flush=True,
        )


def send_telegram_alert(message: str) -> None:
    """Send a safe alert summary to Telegram when configured; never raise on failure."""
    import urllib.error
    import urllib.request

    token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.environ.get("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = json.dumps({"chat_id": chat_id, "text": message[:3800]}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10):
            pass
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        print(f"Telegram alert delivery failed (non-fatal): {exc}", file=sys.stderr, flush=True)


def run_command(args: list[str], stage: str, batch_id: str, airflow_run_id: str) -> None:
    started = time.monotonic()
    print(
        json.dumps(
            {
                "stage": stage,
                "logical_batch_id": batch_id,
                "airflow_run_id": airflow_run_id,
                "event": "command_start",
                "command": args,
            }
        ),
        flush=True,
    )
    # Stream both dbt output and child-script errors into the Airflow task log.
    # Merging the pipes avoids a deadlock if a child writes heavily to stderr.
    process = subprocess.Popen(
        args,
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    if process.stdout is None:
        raise RuntimeError(f"Could not capture output for {stage}")
    for line in process.stdout:
        print(line.rstrip(), flush=True)
    exit_code = process.wait()
    print(
        json.dumps(
            {
                "stage": stage,
                "logical_batch_id": batch_id,
                "airflow_run_id": airflow_run_id,
                "event": "command_complete",
                "result": "SUCCESS" if exit_code == 0 else "FAILED",
                "duration_seconds": round(time.monotonic() - started, 3),
                "exit_code": exit_code,
            }
        ),
        flush=True,
    )
    if exit_code != 0:
        if args and Path(args[0]).name == "dbt":
            dbt_log = DBT_LOG_PATH / "dbt.log"
            if dbt_log.is_file():
                recent_lines = dbt_log.read_text(encoding="utf-8", errors="replace").splitlines()[-160:]
                print(
                    f"Recent dbt log output from {dbt_log}:\n" + "\n".join(recent_lines),
                    file=sys.stderr,
                    flush=True,
                )
        raise RuntimeError(f"{stage} failed with exit code {exit_code}")


def dbt_command() -> str:
    return os.environ.get("DBT_BIN", "dbt")


def dbt_common_arguments(vars_yaml: str) -> list[str]:
    profiles_dir = os.environ.get("DBT_PROFILES_DIR", str(DBT_PROJECT))
    target = os.environ.get("DBT_TARGET", "dev")
    return [
        "--project-dir",
        str(DBT_PROJECT),
        "--profiles-dir",
        profiles_dir,
        "--target",
        target,
        "--threads",
        os.environ.get("DBT_THREADS", "2"),
        "--vars",
        vars_yaml,
    ]


def read_successful_m1(batch_id: str, source_month: str) -> dict[str, Any]:
    path = DBT_PROJECT / "target" / "m1" / f"batch_id={batch_id}" / "M1_landing_manifest.json"
    if not path.is_file():
        raise FileNotFoundError(f"M1 manifest does not exist: {path}")
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if (
        manifest.get("status") != "SUCCESS"
        or manifest.get("batch_id") != batch_id
        or manifest.get("source_month") != source_month
    ):
        raise ValueError(f"M1 manifest is not a successful match for {batch_id}")
    return manifest


def manifest_checksums(manifest: dict[str, Any], source_month: str) -> tuple[str, str]:
    source = [
        item
        for item in manifest.get("objects", [])
        if item.get("key", "").endswith(f"yellow_tripdata_{source_month}.parquet")
    ]
    zones = [
        item
        for item in manifest.get("objects", [])
        if item.get("key") == "raw/zone_lookup/taxi_zone_lookup.csv"
    ]
    if len(source) != 1 or len(zones) != 1:
        raise ValueError("M1 must contain one taxi source and one zone lookup object")
    return str(source[0]["source_sha256"]), str(zones[0]["source_sha256"])


def publish_failed_m2(
    *,
    batch_id: str,
    source_month: str,
    source_checksum: str,
    zone_checksum: str,
    run_id: str,
    airflow_run_id: str,
    failure_reason: str,
    config_path: Path,
) -> None:
    reason = failure_reason if M2_FAILURE_RE.fullmatch(failure_reason) else "phase3_batch_failed"
    run_command(
        [
            sys.executable,
            str(M2_SCRIPT),
            "--config",
            str(config_path),
            "--batch-id",
            batch_id,
            "--source-month",
            source_month,
            "--source-checksum",
            source_checksum,
            "--zone-checksum",
            zone_checksum,
            "--dbt-run-id",
            run_id,
            "--airflow-run-id",
            airflow_run_id,
            "--failure-reason",
            reason,
        ],
        "m2_failure_evidence",
        batch_id,
        run_id,
    )


def run_batch(
    *,
    batch_id: str,
    source_month: str,
    airflow_run_id: str,
    config_path: Path | None = None,
) -> dict[str, str]:
    validate_batch_id(batch_id, source_month)
    config_path = config_path or Path(
        os.environ.get(
            "PHASE3_CONFIG_PATH", str(REPO_ROOT / "configs" / "phase3_m1.yaml")
        )
    )
    config_path = config_path.resolve()
    config = load_config(config_path)
    environment = os.environ.get("ENVIRONMENT", "dev")
    started = time.monotonic()
    scope = batch_scope(batch_id, source_month)
    log_event(
        environment=environment,
        batch_id=batch_id,
        airflow_run_id=airflow_run_id,
        stage="batch_start",
        result="STARTED",
        source_month=source_month,
        source_version="pending_m1",
        rules_version=config["dq_rule_version"],
    )

    m1_path = DBT_PROJECT / "target" / "m1" / f"batch_id={batch_id}" / "M1_landing_manifest.json"
    if not m1_path.is_file():
        run_command(
            [
                sys.executable,
                str(M1_SCRIPT),
                "--config",
                str(config_path),
                "--batch-id",
                batch_id,
                "--source-month",
                source_month,
                "--airflow-run-id",
                airflow_run_id,
                "--publish",
            ],
            "m1_inventory",
            batch_id,
            airflow_run_id,
        )
    m1 = read_successful_m1(batch_id, source_month)
    source_checksum, zone_checksum = manifest_checksums(m1, source_month)
    candidate_run_id = re.sub(r"[^A-Za-z0-9._-]", "_", airflow_run_id)[:120]
    vars_dict: dict[str, Any] = {
        "source_month": source_month,
        "batch_id": batch_id,
        "batch_mode": "daily" if batch_id.startswith("daily_") else "monthly",
        "candidate_run_id": candidate_run_id,
        "source_checksum": source_checksum,
        "zone_lookup_checksum": zone_checksum,
    }
    if batch_id.startswith("daily_"):
        vars_dict.update(
            {
                "batch_start": f"{scope['start']} 00:00:00",
                "batch_end": f"{scope['end']} 00:00:00",
                "include_unassigned_records": bool(scope["include_unassigned"]),
            }
        )
    vars_yaml = yaml.safe_dump(vars_dict, default_flow_style=True, sort_keys=False).strip()
    dbt = dbt_command()
    common = dbt_common_arguments(vars_yaml)
    stage = "dq_and_gate_build"
    dbt_run_id: str | None = None
    m2_attempted = False
    try:
        run_command(
            [dbt, "run", *common, "--select", "int_trips_dq", "int_publish_gate"],
            stage,
            batch_id,
            airflow_run_id,
        )
        stage = "publish_gate_test"
        run_command(
            [dbt, "test", *common, "--select", "int_publish_gate_no_block"],
            stage,
            batch_id,
            airflow_run_id,
        )
        stage = "silver_candidate_build"
        run_command(
            [
                dbt,
                "run",
                *common,
                "--select",
                "silver_candidate_trips",
                "silver_candidate_trips_quarantine",
            ],
            stage,
            batch_id,
            airflow_run_id,
        )
        run_results_path = DBT_PROJECT / "target" / "run_results.json"
        run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
        dbt_run_id = str(run_results.get("metadata", {}).get("invocation_id", ""))
        if not dbt_run_id:
            raise RuntimeError("dbt run_results.json has no invocation_id")

        stage = "silver_tests"
        test_selection = [
            "source:raw",
            "bronze_yellow_trips",
            "bronze_taxi_zones",
            "int_trips_dq_contract",
            "int_publish_gate_no_block",
            "silver_trips",
            "silver_trips_quarantine",
            "silver_batch_reconciliation",
            "silver_disposition_contract",
            "silver_manifest_metadata",
            "silver_trip_id_unique",
        ]
        run_command(
            [
                dbt,
                "test",
                *common,
                "--select",
                *test_selection,
                "--exclude",
                "phase3_daily_may_superseded_batch_absent",
            ],
            stage,
            batch_id,
            airflow_run_id,
        )
        run_results = json.loads(run_results_path.read_text(encoding="utf-8"))
        statuses = [item.get("status") for item in run_results.get("results", [])]
        if len(statuses) != 31 or any(status != "pass" for status in statuses):
            raise RuntimeError(
                f"Expected 31 passing dbt tests, got {len(statuses)} results"
            )

        stage = "m2_reconciliation"
        m2_attempted = True
        run_command(
            [
                sys.executable,
                str(M2_SCRIPT),
                "--config",
                str(config_path),
                "--batch-id",
                batch_id,
                "--source-month",
                source_month,
                "--source-checksum",
                source_checksum,
                "--zone-checksum",
                zone_checksum,
                "--dbt-run-id",
                dbt_run_id,
                "--candidate-run-id",
                candidate_run_id,
                "--airflow-run-id",
                airflow_run_id,
            ],
            stage,
            batch_id,
            airflow_run_id,
        )
        m2_path = (
            DBT_PROJECT
            / "target"
            / "m2"
            / f"batch_id={batch_id}"
            / f"run_id={dbt_run_id}"
            / "M2_silver_manifest.json"
        )
        from scripts.m3_m4_publish import publish_m3, publish_m4
        from scripts.silver_atomic_publish import atomic_publish

        stage = "m3_candidate_validation"
        m3_res = publish_m3(m2_path, airflow_run_id, config_path)
        stage = "silver_atomic_pointer_swap"
        snapshot_res = atomic_publish(
            m2_path, Path(m3_res["m3_path"]), airflow_run_id, config_path
        )
        stage = "silver_compatibility_views"
        run_command(
            [dbt, "run", *common, "--select", "silver_trips", "silver_trips_quarantine"],
            stage,
            batch_id,
            airflow_run_id,
        )
        stage = "m4_publication_record"
        m4_res = publish_m4(
            m2_path,
            Path(m3_res["m3_path"]),
            Path(snapshot_res["manifest_path"]),
            airflow_run_id,
            config_path,
        )
        m2_data = json.loads(m2_path.read_text(encoding="utf-8"))
        result = {**m3_res, **m4_res}
        result["source_version"] = source_checksum
        result["rules_version"] = config["dq_rule_version"]
        log_event(
            environment=environment,
            batch_id=batch_id,
            airflow_run_id=airflow_run_id,
            stage="batch_complete",
            result="SUCCESS",
            source_month=source_month,
            window_start=scope["start"],
            window_end=scope["end"],
            source_sha256=source_checksum,
            zone_lookup_sha256=zone_checksum,
            code_commit=m2_data.get("code_commit"),
            schema_version=m2_data.get("schema_version"),
            rules_version=config["dq_rule_version"],
            manifest_uri=result["m4_uri"],
            input_count=m2_data.get("raw_batch_count"),
            output_count=(m2_data.get("silver_clean_count", 0) + m2_data.get("quarantine_table_count", 0)),
            clean_count=m2_data.get("silver_clean_count"),
            quarantine_count=m2_data.get("quarantine_table_count"),
            scope_excluded_count=m2_data.get("out_of_scope_count"),
            reconciliation_diff=m2_data.get("reconciliation_variance", {}).get("raw_minus_clean_and_disposition"),
            duration_ms=int((time.monotonic() - started) * 1000),
            run_id=dbt_run_id,
            m3_uri=result["m3_uri"],
            m4_uri=result["m4_uri"],
            atomic_pointer_swap=True,
        )
        return result
    except Exception:
        if dbt_run_id is None:
            dbt_run_id = str(uuid4())
        if dbt_run_id and not m2_attempted:
            try:
                publish_failed_m2(
                    batch_id=batch_id,
                    source_month=source_month,
                    source_checksum=source_checksum,
                    zone_checksum=zone_checksum,
                    run_id=dbt_run_id,
                    airflow_run_id=airflow_run_id,
                    failure_reason=stage,
                    config_path=config_path,
                )
            except Exception as publish_error:  # noqa: BLE001 - keep original stage failure
                print(f"FAILED M2 diagnostic could not be published: {publish_error}", file=sys.stderr)
        log_event(
            environment=environment,
            batch_id=batch_id,
            airflow_run_id=airflow_run_id,
            stage=stage,
            result="FAILED",
            source_version=source_checksum,
            rules_version=config["dq_rule_version"],
            error_code=stage,
            duration_seconds=round(time.monotonic() - started, 3),
        )
        raise


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Run one Phase 3 Silver batch from Airflow.")
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--source-month", required=True)
    parser.add_argument("--airflow-run-id", required=True)
    parser.add_argument("--config", type=Path)
    args = parser.parse_args(argv)
    run_batch(
        batch_id=args.batch_id,
        source_month=args.source_month,
        airflow_run_id=args.airflow_run_id,
        config_path=args.config,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
