from __future__ import annotations

import os
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.models.baseoperator import chain
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from sqlalchemy import text

from phase3_state_store import Phase3StateStore


def require_daily_may_01_published() -> None:
    store = Phase3StateStore(os.environ["PHASE3_STATE_DB_CONN"])
    try:
        with store.engine.connect() as connection:
            status = connection.execute(
                text(
                    "SELECT status FROM phase3_batch_state "
                    "WHERE dataset_id = :dataset_id "
                    "AND logical_batch_id = :batch_id"
                ),
                {
                    "dataset_id": "tlc_yellow",
                    "batch_id": "daily_2025-05-01",
                },
            ).scalar_one_or_none()
    finally:
        store.close()

    if status != "PUBLISHED":
        raise RuntimeError(
            "daily_2025-05-01 must be PUBLISHED before the May backfill can start; "
            f"current state is {status or 'MISSING'}"
        )


def choose_daily_batch_path(day: int, **_: object) -> str:
    batch_id = f"daily_2025-05-{day:02d}"
    store = Phase3StateStore(os.environ["PHASE3_STATE_DB_CONN"])
    try:
        with store.engine.connect() as connection:
            status = connection.execute(
                text(
                    "SELECT status FROM phase3_batch_state "
                    "WHERE dataset_id = :dataset_id "
                    "AND logical_batch_id = :batch_id"
                ),
                {"dataset_id": "tlc_yellow", "batch_id": batch_id},
            ).scalar_one_or_none()
    finally:
        store.close()

    if status == "PUBLISHED":
        return f"batch_{day:02d}_join"
    return f"trigger_batch_{day:02d}"


with DAG(
    dag_id="phase3_may_daily_backfill",
    description=(
        "Run daily_2025-05-02 through daily_2025-05-31 sequentially, "
        "waiting for each detailed Silver batch DAG to finish successfully."
    ),
    start_date=pendulum.datetime(2025, 5, 1, tz="America/New_York"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        "owner": "data-engineering",
        "depends_on_past": False,
        "retries": 0,
    },
    tags=["phase3", "silver", "dev", "may-daily-backfill"],
) as dag:
    preflight = BashOperator(
        task_id="preflight_hist_2025_05_retired",
        bash_command=(
            "log_dir=/tmp/phase3-may-preflight-{{ ts_nodash }}; "
            "mkdir -p \"$log_dir\"; "
            "dbt --debug --log-path \"$log_dir\" test "
            "--project-dir /opt/airflow/dbt_project "
            "--profiles-dir /opt/airflow/dbt_project "
            "--target dev --threads 1 "
            "--select phase3_daily_may_superseded_batch_absent; "
            "rc=$?; "
            "if [ \"$rc\" -ne 0 ]; then "
            "echo 'dbt preflight failed; recent dbt log follows'; "
            "tail -n 120 \"$log_dir/dbt.log\"; "
            "fi; "
            "exit \"$rc\""
        ),
        execution_timeout=timedelta(minutes=30),
    )

    day_01_checkpoint = PythonOperator(
        task_id="require_daily_01_published",
        python_callable=require_daily_may_01_published,
    )

    ordered_batch_tasks: list[EmptyOperator | BranchPythonOperator] = []
    for day in range(2, 32):
        branch = BranchPythonOperator(
            task_id=f"check_batch_{day:02d}",
            python_callable=choose_daily_batch_path,
            op_kwargs={"day": day},
        )
        trigger = TriggerDagRunOperator(
            task_id=f"trigger_batch_{day:02d}",
            trigger_dag_id="phase3_silver_batch",
            trigger_run_id=(
                f"may_2025_05_{day:02d}__"
                "{{ ts_nodash }}__try_{{ ti.try_number }}"
            ),
            conf={
                "dataset_id": "tlc_yellow",
                "batch_id": f"daily_2025-05-{day:02d}",
                "source_month": "2025-05",
            },
            wait_for_completion=True,
            poke_interval=10,
            allowed_states=["success"],
            failed_states=["failed"],
            deferrable=False,
            retries=0,
        )
        join = EmptyOperator(
            task_id=f"batch_{day:02d}_join",
            trigger_rule="none_failed_min_one_success",
        )

        branch >> [trigger, join]
        trigger >> join
        ordered_batch_tasks.extend([branch, join])

    preflight >> day_01_checkpoint
    chain(day_01_checkpoint, *ordered_batch_tasks)

