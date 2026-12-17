## Summary
<!-- Briefly describe what this PR implements and reference the Phase / Decision / TR ID (e.g., Phase 3, DEC-01..DEC-10, TR-007). -->

## Related Branch / Component
- [ ] `feat/infra-airflow` (Infrastructure, Docker/EC2, Airflow DAGs)
- [ ] `feat/dq-glue-etl` (AWS Glue PySpark ETL, DQ Rules, Manifests)
- [ ] `feat/dbt-modeling` (dbt-athena Staging & Gold Marts)
- [ ] `configs` / `docs` (Central configuration or ADR documentation)

## Security & Secret Hygiene Checklist (Mandatory)
- [ ] **No raw data committed:** Verified zero `*.csv` or `*.parquet` files are tracked in Git.
- [ ] **No credentials committed:** Verified zero `.env`, `profiles.yml`, `*.pem`, `*.key`, or AWS access keys are included.
- [ ] **Single Source of Truth respected:** No hardcoded S3 bucket names or AWS Account IDs outside `configs/project_config.yaml` (or templated examples).

## Validation & Testing Checklist
- [ ] All YAML configuration files under `configs/` pass syntax validation (`make lint`).
- [ ] Tested end-to-end against isolated development schema `nyc_taxi_sandbox` (`s3://nyc-taxi-data-platform-central-2026/sandbox/`) before targeting `nyc_taxi_gold`.
- [ ] Athena / dbt / Glue execution logs or query validation evidence attached below.

## Evidence / Verification Notes
<!-- Paste CLI output, dbt test results, or Athena reconciliation query summary here. -->
