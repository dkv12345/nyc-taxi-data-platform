from __future__ import annotations

from typing import Any

from sqlalchemy import create_engine, text


class BatchLockUnavailable(RuntimeError):
    pass


class Phase3StateStore:
    """Small Postgres-backed lock/checkpoint store for the Airflow DEV runtime."""

    def __init__(self, connection_uri: str):
        if not connection_uri:
            raise ValueError("PHASE3_STATE_DB_CONN is required")
        self.engine = create_engine(connection_uri, pool_pre_ping=True, future=True)

    def ensure_schema(self) -> None:
        statement = text(
            """
            CREATE TABLE IF NOT EXISTS phase3_batch_state (
                dataset_id TEXT NOT NULL,
                logical_batch_id TEXT NOT NULL,
                lock_owner TEXT,
                lock_expires_at TIMESTAMPTZ,
                status TEXT NOT NULL DEFAULT 'NEW',
                checkpoint_source_version TEXT,
                checkpoint_rules_version TEXT,
                last_published_run_id TEXT,
                last_failure_reason TEXT,
                checkpoint_updated_at TIMESTAMPTZ,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (dataset_id, logical_batch_id)
            )
            """
        )
        with self.engine.begin() as connection:
            connection.execute(statement)
            connection.execute(
                text(
                    "ALTER TABLE phase3_batch_state "
                    "ADD COLUMN IF NOT EXISTS last_failure_reason TEXT"
                )
            )

    def acquire(
        self,
        dataset_id: str,
        logical_batch_id: str,
        owner: str,
        lease_seconds: int = 18_000,
    ) -> dict[str, Any]:
        self.ensure_schema()
        statement = text(
            """
            INSERT INTO phase3_batch_state (
                dataset_id, logical_batch_id, lock_owner, lock_expires_at,
                status, updated_at
            )
            VALUES (
                :dataset_id, :logical_batch_id, :owner,
                CURRENT_TIMESTAMP + (:lease_seconds * INTERVAL '1 second'),
                'RUNNING', CURRENT_TIMESTAMP
            )
            ON CONFLICT (dataset_id, logical_batch_id) DO UPDATE SET
                lock_owner = EXCLUDED.lock_owner,
                lock_expires_at = EXCLUDED.lock_expires_at,
                status = 'RUNNING',
                updated_at = CURRENT_TIMESTAMP
            WHERE phase3_batch_state.lock_owner IS NULL
               OR phase3_batch_state.lock_expires_at < CURRENT_TIMESTAMP
               OR phase3_batch_state.lock_owner = EXCLUDED.lock_owner
               OR EXISTS (
                    SELECT 1
                    FROM dag_run AS owner_run
                    WHERE owner_run.dag_id = 'phase3_silver_batch'
                      AND owner_run.run_id = phase3_batch_state.lock_owner
                      AND owner_run.state IN ('failed', 'success')
               )
               OR (
                    phase3_batch_state.lock_owner IS NOT NULL
                    AND NOT EXISTS (
                        SELECT 1
                        FROM dag_run AS owner_run
                        WHERE owner_run.dag_id = 'phase3_silver_batch'
                          AND owner_run.run_id = phase3_batch_state.lock_owner
                    )
                    AND NOT EXISTS (
                        SELECT 1
                        FROM task_instance AS owner_task
                        WHERE owner_task.dag_id = 'phase3_silver_batch'
                          AND owner_task.run_id = phase3_batch_state.lock_owner
                          AND owner_task.state IN (
                              'queued', 'scheduled', 'running', 'up_for_retry',
                              'up_for_reschedule', 'deferred', 'restarting'
                          )
                    )
               )
            RETURNING checkpoint_source_version,
                      checkpoint_rules_version,
                      last_published_run_id
            """
        )
        with self.engine.begin() as connection:
            row = connection.execute(
                statement,
                {
                    "dataset_id": dataset_id,
                    "logical_batch_id": logical_batch_id,
                    "owner": owner,
                    "lease_seconds": lease_seconds,
                },
            ).mappings().first()
        if row is None:
            with self.engine.connect() as connection:
                current_lock = connection.execute(
                    text(
                        "SELECT lock_owner, lock_expires_at, status "
                        "FROM phase3_batch_state "
                        "WHERE dataset_id = :dataset_id "
                        "AND logical_batch_id = :logical_batch_id"
                    ),
                    {
                        "dataset_id": dataset_id,
                        "logical_batch_id": logical_batch_id,
                    },
                ).mappings().first()
            raise BatchLockUnavailable(
                f"Another active run holds the lock for {dataset_id}/{logical_batch_id}: "
                f"owner={current_lock['lock_owner'] if current_lock else 'unknown'}, "
                f"expires_at={current_lock['lock_expires_at'] if current_lock else 'unknown'}, "
                f"status={current_lock['status'] if current_lock else 'unknown'}"
            )
        return dict(row)

    def mark_published(
        self,
        dataset_id: str,
        logical_batch_id: str,
        owner: str,
        source_version: str,
        rules_version: str,
        run_id: str,
    ) -> None:
        statement = text(
            """
            UPDATE phase3_batch_state
            SET status = 'PUBLISHED',
                checkpoint_source_version = :source_version,
                checkpoint_rules_version = :rules_version,
                last_published_run_id = :run_id,
                last_failure_reason = NULL,
                checkpoint_updated_at = CURRENT_TIMESTAMP,
                lock_owner = NULL,
                lock_expires_at = NULL,
                updated_at = CURRENT_TIMESTAMP
            WHERE dataset_id = :dataset_id
              AND logical_batch_id = :logical_batch_id
              AND lock_owner = :owner
            """
        )
        with self.engine.begin() as connection:
            result = connection.execute(
                statement,
                {
                    "dataset_id": dataset_id,
                    "logical_batch_id": logical_batch_id,
                    "owner": owner,
                    "source_version": source_version,
                    "rules_version": rules_version,
                    "run_id": run_id,
                },
            )
        if result.rowcount != 1:
            raise RuntimeError(
                f"Could not advance checkpoint for {dataset_id}/{logical_batch_id}; lock owner changed"
            )

    def release_failed(
        self, dataset_id: str, logical_batch_id: str, owner: str, reason: str
    ) -> None:
        statement = text(
            """
            UPDATE phase3_batch_state
            SET status = 'FAILED',
                last_failure_reason = :reason,
                lock_owner = NULL,
                lock_expires_at = NULL,
                updated_at = CURRENT_TIMESTAMP
            WHERE dataset_id = :dataset_id
              AND logical_batch_id = :logical_batch_id
              AND lock_owner = :owner
            """
        )
        with self.engine.begin() as connection:
            connection.execute(
                statement,
                {
                    "dataset_id": dataset_id,
                    "logical_batch_id": logical_batch_id,
                    "owner": owner,
                    "reason": reason[:1000],
                },
            )

    def close(self) -> None:
        self.engine.dispose()
