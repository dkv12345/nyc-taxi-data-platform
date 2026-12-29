from __future__ import annotations

import json
import os
import re
import shutil
import sys
from datetime import timedelta
from pathlib import Path
from typing import Any

import boto3
import pendulum
import yaml
from botocore.exceptions import ClientError
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from phase3_batch_runner import (
    DBT_LOG_PATH,
    DBT_PROJECT,
    M1_SCRIPT,
    M2_SCRIPT,
    dbt_command,
    dbt_common_arguments,
    log_event,
    manifest_checksums,
    read_successful_m1,
    REPO_ROOT,
    run_command,
    send_telegram_alert,
)
from phase3_state_store import Phase3StateStore
from m1_inventory import batch_scope, load_config, validate_batch_id
from m3_m4_publish import publish_m3, publish_m4
from silver_atomic_publish import atomic_publish


TEST_GROUPS = {
    "source_and_bronze_contracts": [
        "source:raw",
        "bronze_yellow_trips",
        "bronze_taxi_zones",
    ],
    "dq_and_gate_contracts": [
        "int_trips_dq_contract",
        "int_publish_gate_no_block",
    ],
    "silver_and_reconciliation_contracts": [
        "silver_candidate_trips",
        "silver_candidate_trips_quarantine",
        "silver_trips",
        "silver_trips_quarantine",
        "silver_batch_reconciliation",
        "silver_disposition_contract",
        "silver_manifest_metadata",
        "silver_trip_id_unique",
    ],
}


def _context() -> dict[str, Any]:
    from airflow.operators.python import get_current_context

    return get_current_context()


def _params() -> dict[str, str]:
    params = _context()["params"]
    return {
        "dataset_id": str(params.get("dataset_id", "tlc_yellow")),
        "batch_id": str(params["batch_id"]),
        "source_month": str(params["source_month"]),
        "airflow_run_id": str(_context()["run_id"]),
    }


def _config_path() -> Path:
    return Path(
        os.environ.get(
            "PHASE3_CONFIG_PATH",
            str(REPO_ROOT / "configs" / "phase3_m1.yaml"),
        )
    ).resolve()


def _manifest_path(batch_id: str) -> Path:
    return DBT_PROJECT / "target" / "m1" / f"batch_id={batch_id}" / "M1_landing_manifest.json"


def _metadata() -> dict[str, Any]:
    return _context()["ti"].xcom_pull(task_ids="validate_batch_request")


def _prepared() -> dict[str, Any]:
    return _context()["ti"].xcom_pull(task_ids="validate_m1_and_resolve_checksums")


def _dbt_common() -> list[str]:
    return dbt_common_arguments(_prepared()["vars_yaml"])


def _dbt_invocation(subcommand: str) -> list[str]:
    return [dbt_command(), "--log-path", str(DBT_LOG_PATH), subcommand, *_dbt_common()]


def _safe_run_folder(run_id: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", run_id)[:180]


def notify_failure(context: dict[str, Any]) -> None:
    topic_arn = os.environ.get("PHASE3_ALERT_TOPIC_ARN")
    params = context.get("params", {})
    batch_id = str(params.get("batch_id", "unknown"))
    dataset_id = str(params.get("dataset_id", "tlc_yellow"))
    airflow_run_id = str(context.get("run_id", "unknown"))
    task_id = str(context.get("task_instance").task_id if context.get("task_instance") else "unknown")
    post_promote_tasks = {
        "promote_silver_candidate",
        "publish_m4_publication_record",
        "advance_batch_checkpoint",
    }
    rollback_status = (
        "REQUIRES_REVIEW_PROMOTE_MAY_HAVE_STARTED"
        if task_id in post_promote_tasks
        else "NOT_REQUIRED_PUBLISHED_POINTER_UNCHANGED"
    )
    dag_id = str(context.get("dag").dag_id if context.get("dag") else "unknown")
    error_safe = str(context.get("exception", "task failed"))[:500]
    event = {
        "environment": os.environ.get("ENVIRONMENT", "dev"),
        "dataset_id": dataset_id,
        "logical_batch_id": batch_id,
        "airflow_run_id": airflow_run_id,
        "dag_id": dag_id,
        "task_id": task_id,
        "result": "FAILED",
        "rollback_status": rollback_status,
        "error": error_safe,
    }
    log_event(
        environment=event["environment"],
        batch_id=batch_id,
        airflow_run_id=airflow_run_id,
        stage=task_id,
        result="FAILED",
        dag_id=dag_id,
        task_id=task_id,
        source_month=params.get("source_month"),
        error_code=f"{task_id.upper()}_FAILED",
        reason_codes=[f"{task_id.upper()}_FAILED"],
        error_message_safe=error_safe,
        rollback_status=rollback_status,
    )
    # Each failed task releases only its own run's lock. The update is harmless
    # when lock acquisition failed or a later retry already completed the batch.
    try:
        store = Phase3StateStore(os.environ["PHASE3_STATE_DB_CONN"])
        try:
            store.release_failed(dataset_id, batch_id, airflow_run_id, event["error"])
        finally:
            store.close()
    except Exception as release_error:  # noqa: BLE001 - preserve original task failure
        print(f"Could not release Phase 3 batch lock: {release_error}", flush=True)
    if topic_arn:
        boto3.client("sns", region_name=os.environ.get("AWS_DEFAULT_REGION", "ap-southeast-1")).publish(
            TopicArn=topic_arn,
            Subject=f"Phase 3 failed: {batch_id}",
            Message=json.dumps(event, sort_keys=True),
        )
    send_telegram_alert(
        f"[Phase 3 FAILED] env={event['environment']} dag={event['dag_id']} "
        f"task={event['task_id']} batch={batch_id} run={airflow_run_id} "
        f"rollback_status={rollback_status}"
    )


def validate_batch_request(**_: Any) -> dict[str, Any]:
    values = _params()
    validate_batch_id(values["batch_id"], values["source_month"])
    scope = batch_scope(values["batch_id"], values["source_month"])
    config_path = _config_path()
    if not config_path.is_file():
        raise FileNotFoundError(f"Phase 3 config is missing: {config_path}")
    config = load_config(config_path)
    result = {**values, "scope": scope, "config_path": str(config_path)}
    log_event(
        environment=os.environ.get("ENVIRONMENT", "dev"),
        batch_id=values["batch_id"],
        airflow_run_id=values["airflow_run_id"],
        stage="validate_batch_request",
        result="SUCCESS",
        source_month=values["source_month"],
        rules_version=config["dq_rule_version"],
        batch_start=scope["start"],
        batch_end=scope["end"],
    )
    return result


def acquire_batch_lock(**_: Any) -> dict[str, Any]:
    values = _metadata()
    store = Phase3StateStore(os.environ["PHASE3_STATE_DB_CONN"])
    try:
        checkpoint = store.acquire(
            values["dataset_id"], values["batch_id"], values["airflow_run_id"]
        )
    finally:
        store.close()
    print(json.dumps({"stage": "acquire_batch_lock", "result": "SUCCESS", **checkpoint}, sort_keys=True))
    return checkpoint


def ensure_m1_inventory(**_: Any) -> dict[str, str]:
    values = _metadata()
    manifest_path = _manifest_path(values["batch_id"])
    if manifest_path.is_file():
        print(f"M1 manifest already exists; inventory step is idempotently skipped: {manifest_path}")
        return {"manifest_path": str(manifest_path), "action": "reused_existing"}

    config = load_config(Path(values["config_path"]))
    manifest_key = (
        f"{config['sandbox_prefix']}/artifacts/manifests/m1/"
        f"batch_id={values['batch_id']}/M1_landing_manifest.json"
    )
    s3 = boto3.Session(region_name=config["region"]).client("s3")
    try:
        existing = s3.get_object(Bucket=config["bucket"], Key=manifest_key)
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")
        if error_code not in {"NoSuchKey", "404", "NotFound"}:
            raise
    else:
        manifest_path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path.write_bytes(existing["Body"].read())
        print(
            "Reused the already-published M1 manifest from "
            f"s3://{config['bucket']}/{manifest_key}"
        )
        return {"manifest_path": str(manifest_path), "action": "downloaded_published"}

    run_command(
        [
            sys.executable,
            str(M1_SCRIPT),
            "--config",
            values["config_path"],
            "--batch-id",
            values["batch_id"],
            "--source-month",
            values["source_month"],
            "--airflow-run-id",
            values["airflow_run_id"],
            "--publish",
        ],
        "m1_inventory",
        values["batch_id"],
        values["airflow_run_id"],
    )
    if not manifest_path.is_file():
        raise FileNotFoundError(f"M1 completed without creating {manifest_path}")
    return {"manifest_path": str(manifest_path), "action": "created"}


def validate_m1_and_resolve_checksums(**_: Any) -> dict[str, Any]:
    values = _metadata()
    manifest = read_successful_m1(values["batch_id"], values["source_month"])
    source_checksum, zone_checksum = manifest_checksums(manifest, values["source_month"])
    scope = values["scope"]
    vars_dict: dict[str, Any] = {
        "source_month": values["source_month"],
        "batch_id": values["batch_id"],
        "batch_mode": "daily" if values["batch_id"].startswith("daily_") else "monthly",
        "candidate_run_id": _safe_run_folder(values["airflow_run_id"]),
        "source_checksum": source_checksum,
        "zone_lookup_checksum": zone_checksum,
    }
    if values["batch_id"].startswith("daily_"):
        vars_dict.update(
            {
                "batch_start": f"{scope['start']} 00:00:00",
                "batch_end": f"{scope['end']} 00:00:00",
                "include_unassigned_records": bool(scope["include_unassigned"]),
            }
        )
    return {
        "source_checksum": source_checksum,
        "zone_checksum": zone_checksum,
        "vars_yaml": yaml.safe_dump(vars_dict, default_flow_style=True, sort_keys=False).strip(),
        "rules_version": load_config(Path(values["config_path"]))["dq_rule_version"],
    }


def build_dq_and_publish_gate(**_: Any) -> None:
    values = _metadata()
    run_command(
        [*_dbt_invocation("run"), "--select", "int_trips_dq", "int_publish_gate"],
        "dq_and_gate_build",
        values["batch_id"],
        values["airflow_run_id"],
    )


def test_publish_gate(**_: Any) -> None:
    values = _metadata()
    run_command(
        [*_dbt_invocation("test"), "--select", "int_publish_gate_no_block"],
        "publish_gate_test",
        values["batch_id"],
        values["airflow_run_id"],
    )


def build_silver_candidate(**_: Any) -> dict[str, str]:
    values = _metadata()
    run_command(
        [
            *_dbt_invocation("run"),
            "--select",
            "silver_candidate_trips",
            "silver_candidate_trips_quarantine",
        ],
        "silver_candidate_build",
        values["batch_id"],
        values["airflow_run_id"],
    )
    results_path = DBT_PROJECT / "target" / "run_results.json"
    results = json.loads(results_path.read_text(encoding="utf-8"))
    dbt_run_id = str(results.get("metadata", {}).get("invocation_id", ""))
    if not dbt_run_id:
        raise RuntimeError("Silver candidate dbt run_results.json has no invocation_id")
    return {
        "dbt_run_id": dbt_run_id,
        "candidate_run_id": _safe_run_folder(values["airflow_run_id"]),
    }


def promote_silver_candidate(**_: Any) -> dict[str, str]:
    values = _metadata()
    m2 = _context()["ti"].xcom_pull(task_ids="publish_m2_reconciliation")
    m3 = _context()["ti"].xcom_pull(task_ids="publish_m3_validation")
    snapshot = atomic_publish(
        Path(m2["m2_path"]),
        Path(m3["m3_path"]),
        values["airflow_run_id"],
        Path(values["config_path"]),
    )
    run_command(
        [*_dbt_invocation("run"), "--select", "silver_trips", "silver_trips_quarantine"],
        "silver_compatibility_views",
        values["batch_id"],
        values["airflow_run_id"],
    )
    return {
        "status": "PROMOTED",
        "candidate_run_id": _safe_run_folder(values["airflow_run_id"]),
        "snapshot_manifest_path": snapshot["manifest_path"],
    }


def run_dbt_test_group(group_name: str, selectors: list[str]) -> dict[str, str]:
    values = _metadata()
    run_command(
        [
            *_dbt_invocation("test"),
            "--select",
            *selectors,
            "--exclude",
            "phase3_daily_may_superseded_batch_absent",
        ],
        f"dbt_tests_{group_name}",
        values["batch_id"],
        values["airflow_run_id"],
    )
    source_path = DBT_PROJECT / "target" / "run_results.json"
    run_folder = DBT_PROJECT / "target" / "airflow_test_results" / _safe_run_folder(values["airflow_run_id"])
    run_folder.mkdir(parents=True, exist_ok=True)
    result_path = run_folder / f"{group_name}.json"
    shutil.copyfile(source_path, result_path)
    return {"result_path": str(result_path), "group_name": group_name}


def test_source_and_bronze_contracts(**_: Any) -> dict[str, str]:
    return run_dbt_test_group("source_and_bronze_contracts", TEST_GROUPS["source_and_bronze_contracts"])


def test_dq_and_gate_contracts(**_: Any) -> dict[str, str]:
    return run_dbt_test_group("dq_and_gate_contracts", TEST_GROUPS["dq_and_gate_contracts"])


def test_silver_and_reconciliation_contracts(**_: Any) -> dict[str, str]:
    return run_dbt_test_group(
        "silver_and_reconciliation_contracts",
        TEST_GROUPS["silver_and_reconciliation_contracts"],
    )


def aggregate_and_validate_dbt_tests(**_: Any) -> dict[str, str]:
    ti = _context()["ti"]
    group_task_ids = [
        "test_source_and_bronze_contracts",
        "test_dq_and_gate_contracts",
        "test_silver_and_reconciliation_contracts",
    ]
    results: list[dict[str, Any]] = []
    last_metadata: dict[str, Any] = {}
    for task_id in group_task_ids:
        payload = ti.xcom_pull(task_ids=task_id)
        if not payload:
            raise RuntimeError(f"No dbt test result recorded for {task_id}")
        document = json.loads(Path(payload["result_path"]).read_text(encoding="utf-8"))
        results.extend(document.get("results", []))
        last_metadata = document.get("metadata", {})
    statuses = [item.get("status") for item in results]
    if len(statuses) != 31 or any(status != "pass" for status in statuses):
        raise RuntimeError(f"Expected 31 passing dbt tests, got {len(statuses)} results: {statuses}")
    combined_path = (
        DBT_PROJECT
        / "target"
        / "airflow_test_results"
        / _safe_run_folder(_metadata()["airflow_run_id"])
        / "combined_run_results.json"
    )
    combined_path.write_text(
        json.dumps({"metadata": last_metadata, "results": results}, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"Validated and combined {len(statuses)} passing tests: {combined_path}")
    return {"combined_results_path": str(combined_path), "test_count": str(len(statuses))}


def publish_m2_reconciliation(**_: Any) -> dict[str, str]:
    values = _metadata()
    prepared = _prepared()
    silver = _context()["ti"].xcom_pull(task_ids="build_silver_candidate")
    tests = _context()["ti"].xcom_pull(task_ids="aggregate_and_validate_dbt_tests")
    run_command(
        [
            sys.executable,
            str(M2_SCRIPT),
            "--config",
            values["config_path"],
            "--batch-id",
            values["batch_id"],
            "--source-month",
            values["source_month"],
            "--source-checksum",
            prepared["source_checksum"],
            "--zone-checksum",
            prepared["zone_checksum"],
            "--dbt-run-id",
            silver["dbt_run_id"],
            "--candidate-run-id",
            silver["candidate_run_id"],
            "--airflow-run-id",
            values["airflow_run_id"],
            "--dbt-test-results",
            tests["combined_results_path"],
        ],
        "m2_reconciliation",
        values["batch_id"],
        values["airflow_run_id"],
    )
    m2_path = (
        DBT_PROJECT
        / "target"
        / "m2"
        / f"batch_id={values['batch_id']}"
        / f"run_id={silver['dbt_run_id']}"
        / "M2_silver_manifest.json"
    )
    m2 = json.loads(m2_path.read_text(encoding="utf-8"))
    log_event(
        environment=os.environ.get("ENVIRONMENT", "dev"),
        batch_id=values["batch_id"],
        airflow_run_id=values["airflow_run_id"],
        stage="publish_m2_reconciliation",
        result=str(m2.get("status", "UNKNOWN")),
        source_month=values["source_month"],
        source_sha256=prepared["source_checksum"],
        zone_lookup_sha256=prepared["zone_checksum"],
        code_commit=m2.get("code_commit"),
        schema_version=m2.get("schema_version"),
        rules_version=m2.get("dq_rule_version"),
        manifest_uri=m2.get("manifest_key"),
        input_count=m2.get("raw_batch_count"),
        clean_count=m2.get("silver_clean_count"),
        quarantine_count=m2.get("quarantine_table_count"),
        scope_excluded_count=m2.get("out_of_scope_count"),
        reconciliation_diff=m2.get("reconciliation_variance", {}).get("raw_minus_clean_and_disposition"),
    )
    if m2.get("status") != "SUCCESS":
        raise RuntimeError(f"M2 did not report SUCCESS: {m2.get('status')}")
    return {"m2_path": str(m2_path), "dbt_run_id": silver["dbt_run_id"]}


def publish_m3_validation(**_: Any) -> dict[str, str]:
    values = _metadata()
    m2 = _context()["ti"].xcom_pull(task_ids="publish_m2_reconciliation")
    result = publish_m3(Path(m2["m2_path"]), values["airflow_run_id"], Path(values["config_path"]))
    return {"m3_uri": result["m3_uri"], "m3_path": result["m3_path"]}


def publish_m4_publication_record(**_: Any) -> dict[str, str]:
    values = _metadata()
    m2 = _context()["ti"].xcom_pull(task_ids="publish_m2_reconciliation")
    m3 = _context()["ti"].xcom_pull(task_ids="publish_m3_validation")
    snapshot = _context()["ti"].xcom_pull(task_ids="promote_silver_candidate")
    return publish_m4(
        Path(m2["m2_path"]),
        Path(m3["m3_path"]),
        Path(snapshot["snapshot_manifest_path"]),
        values["airflow_run_id"],
        Path(values["config_path"]),
    )


def advance_batch_checkpoint(**_: Any) -> dict[str, str]:
    values = _metadata()
    prepared = _prepared()
    m4 = _context()["ti"].xcom_pull(task_ids="publish_m4_publication_record")
    store = Phase3StateStore(os.environ["PHASE3_STATE_DB_CONN"])
    try:
        store.mark_published(
            dataset_id=values["dataset_id"],
            logical_batch_id=values["batch_id"],
            owner=values["airflow_run_id"],
            source_version=prepared["source_checksum"],
            rules_version=prepared["rules_version"],
            run_id=m4["run_id"],
        )
    finally:
        store.close()
    return {"status": "PUBLISHED", "run_id": m4["run_id"]}


with DAG(
    dag_id="phase3_silver_batch",
    description=(
        "Detailed Phase 3 DEV workflow: validate, inventory, build/test Silver, "
        "reconcile, publish M1-M4 evidence, then advance the checkpoint."
    ),
    start_date=pendulum.datetime(2025, 3, 1, tz="America/New_York"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=4),
        "on_failure_callback": notify_failure,
    },
    params={
        "dataset_id": Param("tlc_yellow", type="string", minLength=1, maxLength=64),
        "batch_id": Param(
            "hist_2025-03",
            type="string",
            pattern=r"^(hist_20\d{2}-(0[1-9]|1[0-2])|daily_20\d{2}-(0[1-9]|1[0-2])-(0[1-9]|[12]\d|3[01]))$",
        ),
        "source_month": Param(
            "2025-03", type="string", pattern=r"^20\d{2}-(0[1-9]|1[0-2])$"
        ),
    },
    tags=["phase3", "silver", "dev"],
) as dag:
    validate = PythonOperator(task_id="validate_batch_request", python_callable=validate_batch_request)
    lock = PythonOperator(task_id="acquire_batch_lock", python_callable=acquire_batch_lock)
    inventory = PythonOperator(task_id="ensure_m1_inventory", python_callable=ensure_m1_inventory)
    m1_checks = PythonOperator(
        task_id="validate_m1_and_resolve_checksums",
        python_callable=validate_m1_and_resolve_checksums,
    )
    dq_build = PythonOperator(task_id="build_dq_and_publish_gate", python_callable=build_dq_and_publish_gate)
    gate_test = PythonOperator(task_id="test_publish_gate", python_callable=test_publish_gate)
    silver_candidate_build = PythonOperator(
        task_id="build_silver_candidate", python_callable=build_silver_candidate
    )
    source_bronze_tests = PythonOperator(
        task_id="test_source_and_bronze_contracts", python_callable=test_source_and_bronze_contracts
    )
    dq_tests = PythonOperator(task_id="test_dq_and_gate_contracts", python_callable=test_dq_and_gate_contracts)
    silver_tests = PythonOperator(
        task_id="test_silver_and_reconciliation_contracts",
        python_callable=test_silver_and_reconciliation_contracts,
    )
    test_aggregate = PythonOperator(
        task_id="aggregate_and_validate_dbt_tests", python_callable=aggregate_and_validate_dbt_tests
    )
    m2 = PythonOperator(task_id="publish_m2_reconciliation", python_callable=publish_m2_reconciliation)
    m3 = PythonOperator(task_id="publish_m3_validation", python_callable=publish_m3_validation)
    silver_promote = PythonOperator(
        task_id="promote_silver_candidate", python_callable=promote_silver_candidate
    )
    m4 = PythonOperator(
        task_id="publish_m4_publication_record", python_callable=publish_m4_publication_record
    )
    checkpoint = PythonOperator(
        task_id="advance_batch_checkpoint", python_callable=advance_batch_checkpoint
    )

    validate >> lock >> inventory >> m1_checks >> dq_build >> gate_test >> silver_candidate_build
    # Keep dbt test invocations sequential because they share target/run_results.json.
    silver_candidate_build >> source_bronze_tests >> dq_tests >> silver_tests >> test_aggregate
    test_aggregate >> m2 >> m3 >> silver_promote >> m4 >> checkpoint
