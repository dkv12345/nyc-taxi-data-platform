# NYC Taxi Data Platform

Production-grade batch Lakehouse data platform on AWS processing **NYC TLC Yellow Taxi** trip records (`2025-03`, `2025-04`, `2025-05`) through a governed **Medallion Architecture** (`Raw -> Silver -> Gold`) with automated Data Quality (DQ) gatekeeping, quarantine routing, reconciliation auditing, and domain marts.

---

## 1. Architecture & AWS Foundation (Single Source of Truth)

All runtime infrastructure parameters are centrally defined in [`configs/project_config.yaml`](configs/project_config.yaml):

| Parameter | Value |
| :--- | :--- |
| **AWS Account ID** | `539524425313` |
| **AWS Region** | `ap-southeast-1` |
| **Central S3 Bucket** | `nyc-taxi-data-platform-central-2026` |
| **Athena Workgroup** | `primary` (`s3://nyc-taxi-data-platform-central-2026/athena-results/`) |
| **Orchestration IAM Role** | `EC2-Airflow-DataPlatform-Role` |
| **Initial Batch Scope** | `["2025-03", "2025-04", "2025-05"]` |

### Medallion Layers & AWS Glue Data Catalog

1. **Raw Layer (`nyc_taxi_raw`)**
   - Immutable landing zone on S3 (`raw/yellow_taxi/`, `raw/zone_lookup/`).
   - Catalog tables: `yellow_taxi_raw`, `taxi_zone_lookup`.
2. **Silver Layer (`nyc_taxi_silver`)**
   - AWS Glue PySpark ETL enforces core DQ rules (`configs/core_dq_rules.yaml`) and writes execution manifests (`artifacts/manifests/`).
   - Valid records land in `silver/` (`fact_trips_clean`); rejected records with reason codes route to `silver/quarantine/` (`quarantine_trips`).
3. **Gold Layer (`nyc_taxi_gold`) & Dev Sandbox (`nyc_taxi_sandbox`)**
   - Modeled via **dbt-athena** with dimensional core & domain marts (`Mobility`, `Finance`, `Performance`).
   - Target tables: `fct_trips_gold`, `dim_zones`, `dim_datetime`, `dim_payment_type`, `audit_reconciliation_log`.
   - Non-production runs (`--target dev`) are strictly isolated in `nyc_taxi_sandbox` (`s3://nyc-taxi-data-platform-central-2026/sandbox/`) via `generate_schema_name.sql`.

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
│   ├── project_config.yaml             # Single Source of Truth for AWS, S3, Glue, Athena
│   ├── core_dq_rules.yaml              # Raw -> Silver gatekeeper DQ rules (Phase 3)
│   └── domain_rules/                   # Gold domain assertions (mobility, finance, performance)
├── glue_jobs/
│   ├── jobs/                           # PySpark ETL entrypoints
│   ├── utils/                          # Shared DQ evaluation & manifest writers
│   ├── manifests/                      # JSON schemas & sample run manifests
│   └── tests/                          # PySpark unit tests
├── dbt_project/
│   ├── profiles.yml.example            # dbt-athena dev (sandbox) & prod (gold) template
│   ├── macros/generate_schema_name.sql # Enforces prod -> nyc_taxi_gold, dev -> nyc_taxi_sandbox
│   ├── models/staging/                 # Silver source views
│   ├── models/marts/                   # core, mobility, finance, performance marts
│   └── tests/                          # Singular & reconciliation dbt tests
├── airflow/
│   ├── dags/                           # End-to-end monthly batch orchestration DAGs
│   └── plugins/                        # Custom Airflow operators/sensors
├── docs/
│   ├── adr/                            # Architecture Decision Records (DEC-01..DEC-10)
│   └── architecture/                   # System diagrams & technical specs (TR-007..TR-009)
├── .gitignore
├── Makefile
└── README.md
```

---

## 3. Git Branching Strategy

`main` holds validated, deployable code protected by CI quality gates. Feature development is isolated across three workstream branches:

- `main`: Protected integration & release baseline.
- `feat/infra-airflow`: EC2 Docker Compose setup, IAM integration, and Apache Airflow orchestration DAGs.
- `feat/dq-glue-etl`: AWS Glue PySpark jobs, declarative DQ engine (`DEC-01`..`DEC-10`), quarantine routing, and run manifests.
- `feat/dbt-modeling`: `dbt-athena` staging models, star-schema core dimensions/facts, domain marts, and reconciliation audits.

All pull requests into `main` must pass `.github/workflows/ci_quality_gate.yml` and confirm testing on `nyc_taxi_sandbox`.

---

## 4. Quickstart Commands

```bash
# 1. Configure local environment & dbt profile from safe templates (never committed)
cp infra/.env.example infra/.env
cp dbt_project/profiles.yml.example dbt_project/profiles.yml

# 2. Validate YAML configurations & verify no forbidden files are tracked
make lint

# 3. Sync configs, Glue scripts, and manifest schemas to central S3 artifacts prefixes
make sync-artifacts

# 4. Run dbt models & tests safely in the isolated dev sandbox (nyc_taxi_sandbox)
make dbt-dev

# 5. Clean local caches and dbt build artifacts
make clean
```
