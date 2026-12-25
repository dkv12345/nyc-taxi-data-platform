# Phase 3 Airflow runtime (DEV)

The `phase3_silver_batch` DAG is a manual DEV entry point for one historical or daily batch. Trigger it with matching `batch_id` and `source_month` values, for example:

- `hist_2025-03` with `2025-03`
- `hist_2025-04` with `2025-04`
- `daily_2025-05-04` with `2025-05`

The DAG exposes the work as separate Airflow tasks so each phase has its own status and log:

1. `validate_batch_request` validates the batch ID, month, scope, and runtime config.
2. `acquire_batch_lock` takes the PostgreSQL lock for this dataset and logical batch.
3. `ensure_m1_inventory` reuses an existing local M1 manifest or runs M1 inventory and publishes it.
4. `validate_m1_and_resolve_checksums` checks M1 identity/status and gets the source and zone checksums.
5. `build_dq_and_publish_gate` builds `int_trips_dq` and `int_publish_gate`.
6. `test_publish_gate` checks the publish gate before Silver writes.
7. `build_silver_models` builds `silver_trips` and `silver_trips_quarantine`.
8. `test_source_and_bronze_contracts`, `test_dq_and_gate_contracts`, and `test_silver_and_reconciliation_contracts` run the dbt test groups in sequence.
9. `aggregate_and_validate_dbt_tests` combines the three dbt result files and requires exactly 31 passing tests.
10. `publish_m2_reconciliation` checks counts and reconciliation in Athena, then publishes M2.
11. `publish_m3_validation` publishes M3 validation evidence.
12. `publish_m4_publication_record` publishes the M4 record.
13. `advance_batch_checkpoint` records the successful source/rules versions and releases the lock.

Each task retries up to two times. A task failure callback releases the lock for that Airflow run; the checkpoint only advances after M4 succeeds. dbt test tasks run sequentially because dbt writes to a shared `target/run_results.json` path. dbt batch idempotency checks include source checksum, zone checksum, DQ rule version, and schema version.

## Lock and checkpoint

The DAG stores one row per `(dataset_id, logical_batch_id)` in the Airflow PostgreSQL database's `phase3_batch_state` table. Lock acquisition is an atomic PostgreSQL upsert with a five-hour lease. It can reclaim a lock when the owning Airflow DAG run is terminal (`failed` or `success`) or when the owner run and its active task records no longer exist; it never takes a lock from a run still marked active. The Airflow task has a four-hour timeout. A failed task releases its lock and leaves the last successful checkpoint unchanged. A successful M4 write is followed by an atomic checkpoint update containing source version, rules version, and run ID.

This DEV implementation shares Airflow's metadata PostgreSQL service. Production should decide whether orchestration state belongs in a separate database or DynamoDB and should add lease renewal if task duration can exceed the configured lease.

The existing PowerShell batch runner also emits M3/M4, but it does not use this Airflow state store; its run marker is `powershell_<dbt-run-id>`.

## M3/M4 semantics and current limitation

M3 records a `PASS` or policy-allowed `WARNING` gate under the DEV thresholds, 31 passing tests, zero reconciliation variance, source/rules versions, and canonical Silver locations. A `BLOCK` or `INVALID_INPUT` gate cannot publish M3/M4. M4 records that those validated rows are present in the canonical Hive tables and then the DAG advances the checkpoint.

The current dbt Hive models append directly to canonical table locations before post-write tests run. `candidate_isolated` and `atomic_pointer_swap` are therefore explicitly false in M3/M4. These manifests are truthful DEV validation/publication evidence; they do not provide the candidate isolation or atomic publish pointer described as a target in TR-014. BI can observe rows before M2/M3 validation finishes. Closing that TR-014 requirement needs a separate storage and consumer design decision.

## Runtime configuration

`infra/docker-compose.yml` mounts `scripts/`, `dbt_project/`, and `configs/`. The Airflow container expects `configs/phase3_m1.yaml` at `/opt/airflow/configs/phase3_m1.yaml`, `dbt_project/profiles.yml` at `/opt/airflow/dbt_project/profiles.yml`, and AWS credentials from the runtime credential chain. On EC2, use the instance profile; do not put AWS access keys in `.env`.

The DAG is manual (`schedule=None`) to avoid replaying this historical DEV dataset on a timer. A future daily schedule should supply a New York-local logical date and derive the half-open batch window from that date. Failure callback logs a structured event; it sends an SNS message only when `PHASE3_ALERT_TOPIC_ARN` is configured and the runtime role is allowed to publish to that topic.

## Sequential May daily backfill

The `phase3_may_daily_backfill` DAG is a resumable coordinator for `daily_2025-05-02` through `daily_2025-05-31`. It first runs the test that requires the old `hist_2025-05` batch to be absent from both Silver tables, then checks that `daily_2025-05-01` is `PUBLISHED` in `phase3_batch_state`.

Each day has a `check_batch_DD` branch and a `trigger_batch_DD` task. The trigger task starts `phase3_silver_batch` with that day's batch ID and waits for its DAG run to finish, polling every 10 seconds. It succeeds only when the child DAG run succeeds. The next day is downstream of the current day's join, so one failure stops later batches. A day already marked `PUBLISHED` is skipped, which allows a new coordinator run to resume after completed days.

Trigger the coordinator once from Airflow UI with no configuration, or use:

```bash
sudo docker compose exec -T airflow-scheduler airflow dags unpause phase3_may_daily_backfill
sudo docker compose exec -T airflow-scheduler airflow dags trigger phase3_may_daily_backfill
```

Monitor the parent run in the DAG Graph view. The per-day `trigger_batch_DD` task stays running while its child batch runs and becomes success only after the child succeeds. CLI status is available with:

```bash
sudo docker compose exec -T airflow-scheduler airflow dags list-runs -d phase3_may_daily_backfill
```

The parent run survives an SSM terminal disconnect because the scheduler owns execution. If a daily child fails, inspect that child's DAG run and logs before triggering a fresh coordinator run; published days are skipped automatically.
