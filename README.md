# NYC Taxi Data Platform

DEV implementation of an AWS batch Lakehouse for **NYC TLC Yellow Taxi** records (`2025-03`–`2025-05`). Raw is read-only; Bronze/DQ/Silver use dbt + Athena and publish only to `nyc_taxi_sandbox` and the personal S3 sandbox. Gold and Airflow orchestration remain later phases.

---

## 1. Architecture & configuration map

[`configs/project_config.yaml`](configs/project_config.yaml) is a human-reviewed reference for the approved AWS, S3, Glue, and Athena values; dbt does **not** load it automatically. The live dbt connection is configured in the local, gitignored `dbt_project/profiles.yml`; global defaults are in `dbt_project/dbt_project.yml`; Hive Parquet locations are in the Silver model `config()` blocks. Keep these values aligned when changing an environment or output prefix.

| Parameter | Value |
| :--- | :--- |
| **AWS Account ID** | `539524425313` |
| **AWS Region** | `ap-southeast-1` |
| **Central S3 Bucket** | `nyc-taxi-data-platform-central-2026` |
| **Athena Workgroup** | `phase3_dev` (`s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/artifacts/athena-results/`) |
| **Orchestration IAM Role** | `EC2-Airflow-DataPlatform-Role` |
| **Initial Batch Scope** | `["2025-03", "2025-04", "2025-05"]` |

### Medallion Layers & AWS Glue Data Catalog

1. **Raw Layer (`nyc_taxi_raw`)**
   - Immutable landing zone on S3 (`raw/yellow_taxi/`, `raw/zone_lookup/`).
   - Catalog tables: `yellow_taxi_raw`, `taxi_zone_lookup`.
2. **Bronze/DQ/Silver DEV (`nyc_taxi_sandbox`)**
   - dbt + Athena Bronze views read `nyc_taxi_raw` without copying or modifying Raw.
   - `int_trips_dq` classifies core DQ, scope, finance, mobility and performance flags; a publish gate enforces the DEV quarantine-rate thresholds.
   - Incremental Hive Parquet tables `nhat_huy__silver_trips` and `nhat_huy__silver_trips_quarantine` use date/source-month partitions, row-level lineage, and M1 checksums. Matching batch/checksum reruns do not append duplicates; changed checksums require an explicit backfill.
   - All outputs are restricted to `sandbox/nhat-huy/`; this DEV implementation is not a production release.
3. **Gold & Airflow**
   - Gold marts and Airflow orchestration are not part of the current Bronze/Silver completion.

---

## 2. Repository Directory Structure

```text
nyc-taxi-data-platform/
├── .github/
│   ├── workflows/ci_quality_gate.yml   # Secret hygiene & YAML syntax CI check
│   └── pull_request_template.md        # Mandatory security & sandbox test checklist
├── infra/
│   └── .env.example                    # Safe environment variable template for EC2/Airflow
├── configs/
│   ├── project_config.yaml             # Human-reviewed reference; not auto-loaded by dbt
│   ├── core_dq_rules.yaml              # DQ catalog cross-checked against executable SQL
│   └── domain_rules/                   # Domain rule catalogs cross-checked by tests
├── glue_jobs/
│   ├── jobs/                           # PySpark ETL entrypoints
│   ├── utils/                          # Shared DQ evaluation & manifest writers
│   ├── manifests/                      # JSON schemas & sample run manifests
│   └── tests/                          # PySpark unit tests
├── dbt_project/
│   ├── profiles.yml                    # local/gitignored; phase3_dev sandbox target
│   ├── macros/generate_schema_name.sql # Enforces prod -> nyc_taxi_gold, dev -> nyc_taxi_sandbox
│   ├── models/staging/                 # DQ work view and publish gate
│   ├── models/silver/                  # Incremental Hive Parquet clean/quarantine
│   ├── models/marts/                   # core, mobility, finance, performance marts
│   └── tests/                          # Singular & reconciliation dbt tests
├── airflow/
│   ├── dags/                           # End-to-end monthly batch orchestration DAGs
│   └── plugins/                        # Custom Airflow operators/sensors
├── docs/
│   ├── adr/                            # Architecture Decision Records (DEC-01..DEC-10)
│   ├── architecture/                   # System diagrams & technical specs (TR-007..TR-009)
│   └── huong_dan_su_dung_dbt_phase3_vi.md # Step-by-step Bronze -> Silver guide
├── .gitignore
├── Makefile
└── README.md
```

---

## 3. Git Branching Strategy

`main` holds validated, deployable code protected by CI quality gates. Feature development is isolated by workstream:

- `main`: Protected integration & release baseline.
- `feat/phase3-ingestion-silver`: dbt/Athena Bronze, DQ gate, Silver and Quarantine DEV models.
- Airflow and Gold work remain deferred until Phase 3 data validation is complete.

All pull requests into `main` must pass `.github/workflows/ci_quality_gate.yml` and confirm testing on `nyc_taxi_sandbox`.

---

## 4. Quickstart Commands

```bash
# Run from PowerShell at repository root; profile is local and gitignored.
.\.venv\Scripts\python.exe -m pytest -q .\dbt_project\tests .\scripts\tests
Set-Location .\dbt_project
..\.venv\Scripts\dbt.exe parse --profiles-dir . --target dev
..\.venv\Scripts\dbt.exe debug --profiles-dir . --target dev
```

Do not use `make sync-artifacts` or generic targets that write to shared/root S3 prefixes. For a batch, generate/review its M1 manifest, run the DQ publish gate, then run Silver and all dbt tests with the matching M1 checksums.

For the beginner-friendly command-by-command workflow, YAML responsibilities, and Athena-generated Parquet filenames, see [`docs/huong_dan_su_dung_dbt_phase3_vi.md`](docs/huong_dan_su_dbt_phase3_vi.md).
