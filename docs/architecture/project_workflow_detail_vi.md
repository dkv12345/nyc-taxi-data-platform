# Tài liệu Chi tiết Workflow Dự án — NYC Taxi Data Platform (Phase 1 – Phase 3)

**Cập nhật theo mã nguồn thực tế trên nhánh:** `feat/phase3-ingestion-silver`  
**Phạm vi đã triển khai:** Cloud Foundation (Phase 1), Hạ tầng EC2/Docker/Airflow (Phase 2), và Pipeline Ingestion → DQ Gate → Silver Hive Parquet + M1–M4 Evidence (Phase 3 DEV).

---

## 1. Tổng quan Kiến trúc & Thông số Hạ tầng (AWS)

Toàn bộ cấu hình tham chiếu trung tâm được lưu tại [`configs/project_config.yaml`](../../configs/project_config.yaml) và cấu hình runtime Phase 3 tại [`configs/phase3_m1.yaml`](../../configs/phase3_m1.yaml).

| Thành phần | Giá trị thực tế trong Repo |
| :--- | :--- |
| **AWS Account ID** | `539524425313` |
| **AWS Region** | `ap-southeast-1` |
| **Central S3 Bucket** | `nyc-taxi-data-platform-central-2026` |
| **IAM Instance Role (EC2)** | `EC2-Airflow-DataPlatform-Role` (không dùng Access Key tĩnh trên EC2) |
| **Athena Catalog & Workgroup** | `AwsDataCatalog` / Workgroup: `phase3_dev` |
| **Athena Query Results** | `s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/artifacts/athena-results/` |
| **Glue DB — Raw** | `nyc_taxi_raw` (`yellow_taxi_raw`, `taxi_zone_lookup`) |
| **Glue DB — DEV Sandbox** | `nyc_taxi_sandbox` (toàn bộ Bronze/Staging/Silver DEV của Phase 3) |
| **Glue DB — Gold (Phase 4)** | `nyc_taxi_gold` (được route tự động khi chạy dbt `--target prod`) |
| **Phạm vi dữ liệu nguồn** | NYC TLC Yellow Taxi `2025-03`, `2025-04`, `2025-05` + `taxi_zone_lookup.csv` |

---

## 2. Cấu trúc Mã nguồn trong Repository

```text
nyc-taxi-data-platform/
├── airflow/dags/
│   ├── phase3_silver_batch.py          # DAG chính chạy chi tiết 1 batch (monthly hoặc daily)
│   └── phase3_may_daily_backfill.py    # DAG điều phối chạy tuần tự daily_2025-05-01 -> 31
├── configs/
│   ├── project_config.yaml             # Single Source of Truth (AWS, S3, Glue, Athena)
│   ├── phase3_m1.yaml                  # Config runtime cho M1/M2/M3/M4 & expected schema fingerprints
│   ├── core_dq_rules.yaml              # Danh mục rule DQ Tier-1 (DEC-01..DEC-10)
│   └── domain_rules/                   # Rule Tier-2: finance.yaml, mobility.yaml, performance.yaml
├── dbt_project/
│   ├── dbt_project.yml                 # Config dbt: bronze=view, silver=incremental hive parquet
│   ├── macros/generate_schema_name.sql # Route: dev -> nyc_taxi_sandbox | prod -> nyc_taxi_gold
│   ├── models/sources.yml              # Khai báo source nyc_taxi_raw
│   ├── models/bronze/                  # bronze_yellow_trips.sql, bronze_taxi_zones.sql
│   ├── models/staging/                 # int_trips_dq.sql, int_publish_gate.sql
│   ├── models/silver/                  # silver_trips.sql, silver_trips_quarantine.sql
│   ├── models/marts/                   # (Thư mục chờ Phase 4: core, finance, mobility, performance)
│   └── tests/                          # Singular & contract tests (tổng 31 dbt tests cho Phase 3)
├── infra/
│   ├── Dockerfile                      # Image nyc-taxi-airflow:local (Airflow 2.9.3 + dbt 1.8.7)
│   ├── docker-compose.yml              # 4 services: postgres, airflow-init, webserver, scheduler
│   └── .env.example                    # Template biến môi trường cho EC2
├── scripts/
│   ├── m1_inventory.py                 # Quét S3 Raw, tính SHA-256 checksum, xuất M1 manifest
│   ├── m2_publish.py                   # Đối soát số dòng Athena & xuất M2 Silver manifest
│   ├── m3_m4_publish.py                # Đóng gói M3 Validation & M4 Publication manifest lên S3
│   ├── phase3_batch_runner.py          # Helper chạy dbt/scripts và structured JSON logging
│   └── phase3_state_store.py           # Postgres lock & checkpoint store (bảng phase3_batch_state)
└── ssm-port-8080.json                  # Cấu hình Port Forwarding SSM mở Airflow UI (port 8080)
```

---

## 3. Chi tiết Môi trường Runtime (EC2 & Docker Compose)

Môi trường chạy Airflow + dbt được đóng gói trong [`infra/Dockerfile`](../../infra/Dockerfile) và [`infra/docker-compose.yml`](../../infra/docker-compose.yml):
- **Base Image:** `apache/airflow:2.9.3-python3.11` (build thành `nyc-taxi-airflow:local`).
- **Tách môi trường dbt:** `dbt-core==1.8.7` và `dbt-athena-community==1.8.4` được cài trong virtualenv riêng `/opt/dbt_venv` và symlink ra `/usr/local/bin/dbt` để tránh xung đột thư viện với Airflow.
- **4 Containers:**
  1. `postgres` (`postgres:15-alpine`): Lưu metadata của Airflow **và** bảng trạng thái `phase3_batch_state` (`PHASE3_STATE_DB_CONN`).
  2. `airflow-init`: Chạy `airflow db migrate` và tạo user Admin từ biến `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` trong `infra/.env`.
  3. `airflow-webserver`: Mở cổng `8080`, cấu hình `AIRFLOW__WEBSERVER__WORKERS: "1"`.
  4. `airflow-scheduler`: Cấu hình tối ưu cho EC2 `t3.micro` (`PARSING_PROCESSES=1`, `PARALLELISM=2`, `MAX_ACTIVE_TASKS_PER_DAG=2`, `LOAD_EXAMPLES=False`).
- **Volumes mount trực tiếp từ Repo:** `airflow/dags`, `airflow/plugins`, `dbt_project`, `configs`, `scripts` được mount thẳng vào `/opt/airflow/...` nên chỉ cần `git pull` là container nhận code mới ngay.

---

## 4. Chi tiết Luồng Xử lý Dữ liệu (Medallion Workflow Phase 3)

### 4.1 Tầng Raw → Bronze (`nyc_taxi_raw` → `nyc_taxi_sandbox`)
- **Raw:** Dữ liệu gốc nằm bất biến tại `s3://nyc-taxi-data-platform-central-2026/raw/yellow_taxi/` và `raw/zone_lookup/`.
- **Bronze Views:**
  - `nhat_huy__bronze_yellow_trips` ([`bronze_yellow_trips.sql`](../../dbt_project/models/bronze/bronze_yellow_trips.sql)): Ép kiểu chuẩn 20 cột từ `yellow_taxi_raw`, trích xuất `source_file` và `source_file_month` từ metadata `$path`.
  - `nhat_huy__bronze_taxi_zones` ([`bronze_taxi_zones.sql`](../../dbt_project/models/bronze/bronze_taxi_zones.sql)): Chuẩn hóa `location_id`, `borough`, `zone`, `service_zone` từ `taxi_zone_lookup`.

### 4.2 Tầng Staging / DQ Gate
- **`int_trips_dq`** ([`int_trips_dq.sql`](../../dbt_project/models/staging/int_trips_dq.sql)): Đánh giá từng dòng dữ liệu theo các rule trong `core_dq_rules.yaml` và `domain_rules/`:
  - Phân loại mỗi bản ghi thành 1 trong 3 trạng thái `dq_status`:
    - `CORE_CLEAN`: Đạt chuẩn, đi tiếp vào Silver Clean.
    - `QUARANTINE`: Vi phạm rule DQ hoặc bản ghi trùng lặp dư thừa (`trip_id_rank > 1`).
    - `SCOPE_EXCLUDED`: Nằm ngoài phạm vi thời gian batch (không tính vào tử số/mẫu số của tỷ lệ quarantine).
  - Gắn thêm các cờ nghiệp vụ (như financial eligibility, special zone `264/265`, performance outliers) để tầng Gold Phase 4 sử dụng.
- **`nhat_huy__int_publish_gate`** ([`int_publish_gate.sql`](../../dbt_project/models/staging/int_publish_gate.sql)): Tính `quarantine_rate_pct = 100.0 * dq_quarantine_unique_count / in_scope_raw_count`:
  - `in_scope_raw_count = 0` → `INVALID_INPUT`
  - `quarantine_rate_pct >= 10%` → `BLOCK` (dừng pipeline)
  - `5% < quarantine_rate_pct < 10%` → `WARNING` (được phép đi tiếp ở môi trường DEV theo cấu hình `m3_m4_publish.py`)
  - `<= 5%` → `PASS`

### 4.3 Tầng Silver Hive Parquet & Idempotency
- **Bảng sạch (`silver_trips.sql` → `nyc_taxi_sandbox.nhat_huy__silver_trips`):**
  - Location: `s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/silver/silver_trips/data/`
  - Định dạng: Hive Parquet, `incremental_strategy='append'`, `partitioned_by=['pickup_date']`, `on_schema_change='append_new_columns'`.
  - Lưu kèm metadata lineage: `batch_id`, `schema_version`, `source_checksum`, `zone_lookup_checksum`, `pipeline_run_id`, `loaded_at`.
- **Bảng cách ly (`silver_trips_quarantine.sql` → `nyc_taxi_sandbox.nhat_huy__silver_trips_quarantine`):**
  - Location: `s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/silver/quarantine/silver_trips_quarantine/data/`
  - Định dạng: Hive Parquet, `partitioned_by=['source_file_month']`, sinh khóa duy nhất `quarantine_record_id` bằng `SHA-256`.
- **Chống ghi trùng (Idempotency Guard):** Cả 2 model đều gọi macro `phase3_batch_already_loaded(...)`. Nếu `batch_id`, `source_month`, `source_checksum`, `zone_lookup_checksum`, `dq_rule_version`, `schema_version` đã tồn tại trong bảng Silver, câu lệnh `SELECT` sẽ trả về rỗng (`and false`) để không append trùng lặp.

---

## 5. Chi tiết Orchestration trên Apache Airflow

### 5.1 DAG `phase3_silver_batch` ([`phase3_silver_batch.py`](../../airflow/dags/phase3_silver_batch.py))
Nhận đầu vào `params`: `dataset_id` (mặc định `tlc_yellow`), `batch_id` (dạng `hist_YYYY-MM` hoặc `daily_YYYY-MM-DD`), `source_month` (`YYYY-MM`). Chạy tuần tự **15 tasks**:

1. `validate_batch_request`: Kiểm tra định dạng `batch_id`, `source_month`, tính phạm vi ngày (`batch_start`, `batch_end`) và đọc `configs/phase3_m1.yaml`.
2. `acquire_batch_lock`: Chiếm lock trong bảng Postgres `phase3_batch_state` (lease 5 giờ, tự động thu hồi lock nếu `dag_run` giữ lock trước đó đã `failed` hoặc `success`).
3. `ensure_m1_inventory`: Kiểm tra `M1_landing_manifest.json` ở local hoặc S3 (`artifacts/manifests/m1/...`). Nếu chưa có mới chạy `scripts/m1_inventory.py --publish` để quét S3 Raw và tính SHA-256.
4. `validate_m1_and_resolve_checksums`: Đọc M1 manifest thành công, trích xuất `source_checksum` và `zone_lookup_checksum`, build biến `vars_yaml` truyền cho dbt.
5. `build_dq_and_publish_gate`: Chạy `dbt run --select int_trips_dq int_publish_gate`.
6. `test_publish_gate`: Chạy `dbt test --select int_publish_gate_no_block` (chặn nếu `BLOCK` hoặc `INVALID_INPUT`).
7. `build_silver_models`: Chạy `dbt run --select silver_trips silver_trips_quarantine`, lấy `invocation_id` làm `dbt_run_id`.
8. `test_source_and_bronze_contracts`: Chạy dbt test nhóm 1 (`source:raw`, `bronze_yellow_trips`, `bronze_taxi_zones`).
9. `test_dq_and_gate_contracts`: Chạy dbt test nhóm 2 (`int_trips_dq_contract`, `int_publish_gate_no_block`).
10. `test_silver_and_reconciliation_contracts`: Chạy dbt test nhóm 3 (`silver_trips`, `silver_trips_quarantine`, `silver_batch_reconciliation`, `silver_disposition_contract`, `silver_manifest_metadata`, `silver_trip_id_unique`).
    *(Lưu ý: 3 task test chạy tuần tự để tránh ghi đè `target/run_results.json` của dbt).*
11. `aggregate_and_validate_dbt_tests`: Gom kết quả 3 nhóm, xác nhận **đủ đúng 31/31 tests `pass`**.
12. `publish_m2_reconciliation`: Chạy `scripts/m2_publish.py` để đối soát số dòng Raw = Clean + Quarantine + Scope Excluded trên Athena và xuất `M2_silver_manifest.json`.
13. `publish_m3_validation`: Chạy `scripts/m3_m4_publish.py` (`publish_m3`) xác thực M2 + 31 tests PASS + variance = 0.
14. `publish_m4_publication_record`: Chạy `publish_m4` ghi nhận bằng chứng phát hành (M4 Manifest) lên S3.
15. `advance_batch_checkpoint`: Cập nhật trạng thái `PUBLISHED` vào bảng `phase3_batch_state` trong Postgres.

*Xử lý lỗi:* Mọi task đều gắn `on_failure_callback: notify_failure` để tự động nhả lock (`release_failed`), ghi log JSON và gửi cảnh báo SNS nếu có `PHASE3_ALERT_TOPIC_ARN`.

### 5.2 DAG `phase3_may_daily_backfill` ([`phase3_may_daily_backfill.py`](../../airflow/dags/phase3_may_daily_backfill.py))
- Dùng để chạy tuần tự toàn bộ tháng 05/2025 (`daily_2025-05-01` đến `daily_2025-05-31`) sau khi `hist_2025-05` đã được retire:
  1. `preflight_hist_2025_05_retired`: Chạy `dbt test --select phase3_daily_may_superseded_batch_absent` đảm bảo không còn dữ liệu `hist_2025-05` trong Silver.
  2. Vòng lặp tuần tự từ ngày `01` đến `31`: Dùng `BranchPythonOperator` kiểm tra trạng thái trong `phase3_batch_state` — nếu batch đã `PUBLISHED` thì bỏ qua, nếu chưa thì dùng `TriggerDagRunOperator` gọi `phase3_silver_batch` và chờ chạy xong (`wait_for_completion=True`). Không cần batch ngày 01 hoặc ngày nào khác phải `PUBLISHED` trước khi trigger DAG.
