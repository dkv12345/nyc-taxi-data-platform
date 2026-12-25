## Summary
<!-- Briefly describe what this PR implements and reference the Phase / Decision / TR ID (e.g., Phase 3, DEC-01..DEC-10, TR-007). -->

## Related Branch / Component
- [ ] `feat/infra-airflow` (Infrastructure, Docker/EC2, Airflow DAGs)
- [ ] `feat/phase3-ingestion-silver` (dbt/Athena Bronze, DQ Gate, Silver, Quarantine)
- [ ] `configs` / `docs` (Central configuration or ADR documentation)

## Security & Secret Hygiene Checklist (Mandatory)
- [ ] **No raw data committed:** Verified zero `*.csv` or `*.parquet` files are tracked in Git.
- [ ] **No credentials committed:** Verified zero `.env`, `profiles.yml`, `*.pem`, `*.key`, or AWS access keys are included.
- [ ] **Single Source of Truth respected:** No hardcoded S3 bucket names or AWS Account IDs outside `configs/project_config.yaml` (or templated examples).

## Validation & Testing Checklist
- [ ] All YAML configuration files under `configs/` pass syntax validation (`make lint`).
- [ ] If AWS was used, confirmed `phase3_dev`, `nyc_taxi_sandbox`, and the personal `sandbox/nhat-huy/` output prefix; Raw was read-only.
- [ ] Athena / dbt / Glue execution logs or query validation evidence attached below.

## Evidence / Verification Notes
<!-- Paste CLI output, dbt test results, or Athena reconciliation query summary here. -->
