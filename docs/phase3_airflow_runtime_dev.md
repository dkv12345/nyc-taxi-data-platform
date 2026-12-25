# Phase 3 Airflow runtime (DEV)

The `phase3_silver_batch` DAG is a manual DEV entry point for one historical or daily batch. Trigger it with matching `batch_id` and `source_month` values, for example:

- `hist_2025-03` with `2025-03`
- `hist_2025-04` with `2025-04`
- `daily_2025-05-04` with `2025-05`

The task runs M1 inventory when its local manifest is missing, builds the DQ views and publish gate, runs Silver, requires all 31 dbt tests to pass, publishes M2, then writes M3 and M4 evidence. Airflow retries the batch task up to two times. dbt batch idempotency checks include source checksum, zone checksum, DQ rule version, and schema version.

## Lock and checkpoint

The DAG stores one row per `(dataset_id, logical_batch_id)` in the Airflow PostgreSQL database's `phase3_batch_state` table. Lock acquisition is an atomic PostgreSQL upsert with a five-hour lease. The Airflow task has a four-hour timeout. A failed task releases its lock and leaves the last successful checkpoint unchanged. A successful M4 write is followed by an atomic checkpoint update containing source version, rules version, and run ID.

This DEV implementation shares Airflow's metadata PostgreSQL service. Production should decide whether orchestration state belongs in a separate database or DynamoDB and should add lease renewal if task duration can exceed the configured lease.

The existing PowerShell batch runner also emits M3/M4, but it does not use this Airflow state store; its run marker is `powershell_<dbt-run-id>`.

## M3/M4 semantics and current limitation

M3 records passing gate, 31 passing tests, zero reconciliation variance, source/rules versions, and canonical Silver locations. M4 records that those validated rows are present in the canonical Hive tables and then the DAG advances the checkpoint.

The current dbt Hive models append directly to canonical table locations before post-write tests run. `candidate_isolated` and `atomic_pointer_swap` are therefore explicitly false in M3/M4. These manifests are truthful DEV validation/publication evidence; they do not provide the candidate isolation or atomic publish pointer described as a target in TR-014. BI can observe rows before M2/M3 validation finishes. Closing that TR-014 requirement needs a separate storage and consumer design decision.

## Runtime configuration

`infra/docker-compose.yml` mounts `scripts/`, `dbt_project/`, and `configs/`. The Airflow container expects `configs/phase3_m1.yaml` at `/opt/airflow/configs/phase3_m1.yaml`, `dbt_project/profiles.yml` at `/opt/airflow/dbt_project/profiles.yml`, and AWS credentials from the runtime credential chain. On EC2, use the instance profile; do not put AWS access keys in `.env`.

The DAG is manual (`schedule=None`) to avoid replaying this historical DEV dataset on a timer. A future daily schedule should supply a New York-local logical date and derive the half-open batch window from that date. Failure callback logs a structured event; it sends an SNS message only when `PHASE3_ALERT_TOPIC_ARN` is configured and the runtime role is allowed to publish to that topic.
