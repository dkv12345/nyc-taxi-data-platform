from __future__ import annotations

import os
import json
from datetime import timedelta

import boto3
import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from phase3_batch_runner import run_batch
from phase3_state_store import Phase3StateStore


def notify_failure(context):
    topic_arn = os.environ.get("PHASE3_ALERT_TOPIC_ARN")
    event = {
        "environment": os.environ.get("ENVIRONMENT", "dev"),
        "dataset_id": str(context.get("params", {}).get("dataset_id", "tlc_yellow")),
        "logical_batch_id": str(context.get("params", {}).get("batch_id", "unknown")),
        "airflow_run_id": str(context.get("run_id", "unknown")),
        "dag_id": str(context.get("dag", {}).dag_id if context.get("dag") else "unknown"),
        "task_id": str(context.get("task_instance").task_id if context.get("task_instance") else "unknown"),
        "result": "FAILED",
        "error": str(context.get("exception", "task failed"))[:2000],
    }
    print(json.dumps(event, sort_keys=True), flush=True)
    if topic_arn:
        boto3.client("sns", region_name=os.environ.get("AWS_DEFAULT_REGION", "ap-southeast-1")).publish(
            TopicArn=topic_arn,
            Subject=f"Phase 3 failed: {event['logical_batch_id']}",
            Message=json.dumps(event, sort_keys=True),
        )


def execute_phase3_batch(**context):
    params = context["params"]
    batch_id = str(params["batch_id"])
    source_month = str(params["source_month"])
    dataset_id = str(params.get("dataset_id", "tlc_yellow"))
    airflow_run_id = str(context["run_id"])
    store = Phase3StateStore(os.environ["PHASE3_STATE_DB_CONN"])
    lock_acquired = False
    try:
        store.acquire(dataset_id, batch_id, airflow_run_id)
        lock_acquired = True
        result = run_batch(
            batch_id=batch_id,
            source_month=source_month,
            airflow_run_id=airflow_run_id,
        )
        store.mark_published(
            dataset_id=dataset_id,
            logical_batch_id=batch_id,
            owner=airflow_run_id,
            source_version=result["source_version"],
            rules_version=result["rules_version"],
            run_id=result["run_id"],
        )
        return result
    except Exception as exc:
        if lock_acquired:
            store.release_failed(dataset_id, batch_id, airflow_run_id, str(exc))
        raise
    finally:
        store.close()


with DAG(
    dag_id="phase3_silver_batch",
    description=(
        "Run one historical or daily-simulation Silver batch. DEV Hive output is "
        "validated and recorded, but candidate publication is not an atomic pointer swap."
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
    run_silver = PythonOperator(
        task_id="run_batch_and_publish_evidence",
        python_callable=execute_phase3_batch,
        retries=2,
    )
