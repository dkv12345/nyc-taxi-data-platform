# Tài liệu Bàn giao Phase 4 — Dimensional Modeling, Gold Marts & Financial Reconciliation

**Đối tượng nhận bàn giao:** Team / Kỹ sư phụ trách **Phase 4**  
**Nhánh Git hiện tại:** `feat/phase3-ingestion-silver` (đã có đầy đủ hạ tầng Phase 1–2 và toàn bộ pipeline Silver Phase 3)  
**Mục tiêu:** Hướng dẫn cách truy cập Airflow qua AWS SSM, cách tận dụng toàn bộ code/hạ tầng Phase 3 trên GitHub mà **không cần setup hay code lại từ đầu**, và danh sách công việc cần thực hiện cho Phase 4.

---

## 1. Cách mở Airflow UI qua AWS SSM (Systems Manager)

Cổng `8080` của Airflow trên EC2 được truy cập an toàn thông qua **AWS SSM Session Manager Port Forwarding** (file cấu hình cổng đã được tạo sẵn trong repo tại [`ssm-port-8080.json`](../ssm-port-8080.json)).

### Bước 1: Kiểm tra trạng thái EC2 & Docker trên AWS Console
1. Đăng nhập **AWS Management Console**, chọn đúng Region: **`ap-southeast-1`** (Singapore).
2. Vào dịch vụ **EC2** → **Instances**:
   - Kiểm tra xem EC2 instance của dự án đang ở trạng thái **Running** chưa. Nếu đang **Stopped** (để tiết kiệm chi phí), chọn instance → bấm **Instance state** → **Start instance** và đợi 1–2 phút cho đến khi **Status check** chuyển xanh (`2/2 checks passed`).
   - Ghi lại **Instance ID** (dạng `i-0xxxxxxxxxxxxxxx`).
3. Mở **AWS Systems Manager (SSM)** trên AWS Console (thanh tìm kiếm trên cùng gõ `Systems Manager`):
   - Ở menu bên trái, kéo xuống mục **Node Management** → bấm **Session Manager** (hoặc **Fleet Manager**).
   - Bấm nút **Start session** → chọn đúng **EC2 Instance** của dự án → bấm **Start session** để mở terminal trực tiếp trên EC2 ngay trên trình duyệt.
4. Trong cửa sổ terminal SSM vừa mở trên trình duyệt, kiểm tra các container Airflow đã chạy chưa:
   ```bash
   cd ~/nyc-taxi-data-platform   # (hoặc đường dẫn thư mục repo trên EC2)
   docker compose -f infra/docker-compose.yml ps
   ```
   - Nếu thấy `postgres`, `airflow-webserver`, `airflow-scheduler` đều đang `Up` (và `postgres` là `healthy`) thì đã sẵn sàng.
   - Nếu chưa chạy, khởi động cụm container bằng lệnh:
     ```bash
     docker compose -f infra/docker-compose.yml up -d
     ```

### Bước 2: Mở Port Forwarding từ máy cá nhân để truy cập Airflow UI
Để mở giao diện web Airflow (`localhost:8080`) trên trình duyệt máy cá nhân, chạy lệnh sau trên **PowerShell / Terminal máy cá nhân** (yêu cầu máy đã cài `aws` CLI + `session-manager-plugin` và đã cấu hình credential IAM user của bạn):

```powershell
# Chạy tại thư mục gốc của repo (nơi có sẵn file ssm-port-8080.json)
aws ssm start-session `
  --target <EC2_INSTANCE_ID> `
  --region ap-southeast-1 `
  --document-name AWS-StartPortForwardingSession `
  --parameters file://ssm-port-8080.json
```

*(Nội dung file [`ssm-port-8080.json`](../ssm-port-8080.json) đã khai báo sẵn `{"portNumber":["8080"],"localPortNumber":["8080"]}`).*

Khi terminal hiện thông báo `Port 8080 opened for sessionId ... Waiting for connections...`:
- Mở trình duyệt trên máy cá nhân và truy cập: **`http://localhost:8080`**
- Đăng nhập bằng tài khoản Airflow Admin (lưu trong `infra/.env` trên EC2).

---

## 2. Cách chạy hoàn toàn trên Phase 3 mà không cần setup lại

Mọi thành phần hạ tầng, Docker image, dbt adapter và DAGs đều **đã có sẵn trên GitHub**. Bạn không cần cài đặt lại môi trường từ đầu.

### 2.1 Khi pull code mới lên EC2
Trên EC2 (qua terminal SSM), chỉ cần đồng bộ code từ GitHub:
```bash
git fetch origin
git checkout feat/phase3-ingestion-silver   # hoặc main sau khi merge PR
git pull
```
Vì `infra/docker-compose.yml` đã mount trực tiếp các thư mục `airflow/dags`, `dbt_project`, `configs`, `scripts` vào trong container `/opt/airflow/...`, nên sau khi `git pull`, **Airflow tự động nhận code mới** (không cần `docker compose build` lại trừ khi sửa `infra/Dockerfile`).

### 2.2 Hai file cấu hình cục bộ (không commit lên Git)
Nếu bạn chạy trên một môi trường mới hoặc kiểm tra lại trên EC2, chỉ cần đảm bảo 2 file gitignored sau đã tồn tại:
1. **`infra/.env`** (tạo từ `infra/.env.example`): Chứa `POSTGRES_PASSWORD`, `_AIRFLOW_WWW_USER_PASSWORD`, `AIRFLOW__CORE__FERNET_KEY`, `AIRFLOW__WEBSERVER__SECRET_KEY`.
2. **`dbt_project/profiles.yml`**: Cấu hình kết nối `dbt-athena-community` với `region_name: ap-southeast-1`, `s3_staging_dir: s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/artifacts/athena-results/`, `work_group: phase3_dev`, `schema: nyc_taxi_sandbox` (cho `target: dev`) và `nyc_taxi_gold` (cho `target: prod`).

### 2.3 Cách sử dụng / chạy lại dữ liệu Phase 3
- **Trường hợp 1 (Khuyên dùng — dùng luôn dữ liệu Silver đã chạy):**  
  Nếu Phase 3 đã chạy xong và dữ liệu đã có trong Athena, bạn **không cần chạy lại Phase 3**. Các model Phase 4 chỉ cần đọc trực tiếp từ `{{ ref('silver_trips') }}` (tức bảng `nyc_taxi_sandbox.nhat_huy__silver_trips`).
- **Trường hợp 2 (Cần chạy lại một batch bất kỳ trên Airflow UI):**
  1. Mở Airflow UI (`http://localhost:8080`).
  2. Bật (Unpause) DAG **`phase3_silver_batch`** → bấm **Trigger DAG w/ config** và truyền tham số JSON:
     ```json
     {
       "dataset_id": "tlc_yellow",
       "batch_id": "hist_2025-03",
       "source_month": "2025-03"
     }
     ```
     *(Hoặc `hist_2025-04`, hoặc `daily_2025-05-01` với `source_month: "2025-05"`).*
  3. Để chạy toàn bộ tháng 05 (`daily_2025-05-01` → `daily_2025-05-31`), trigger DAG **`phase3_may_daily_backfill`**. DAG tự xử lý ngày 01 trước; không yêu cầu batch ngày nào phải `PUBLISHED` sẵn. Batch đã `PUBLISHED` sẽ được bỏ qua khi chạy tiếp/backfill lại.

---

## 3. Người làm Phase 4 cần làm những gì?

### 3.1 Input đầu vào nhận từ Phase 3
Toàn bộ đầu vào của Phase 4 đã nằm sẵn trong Glue Data Catalog (`AwsDataCatalog` / database `nyc_taxi_sandbox`):

| Bảng / Model | Tên bảng thực tế trên Athena | Ghi chú sử dụng cho Phase 4 |
| :--- | :--- | :--- |
| `silver_trips` | `nyc_taxi_sandbox.nhat_huy__silver_trips` | Bảng dữ liệu sạch chính (Hive Parquet, partition theo `pickup_date`). Chứa đầy đủ các cột đã chuẩn hóa và các cờ DQ/Domain flags (`dq.*`). |
| `silver_trips_quarantine` | `nyc_taxi_sandbox.nhat_huy__silver_trips_quarantine` | Bảng dữ liệu cách ly (partition theo `source_file_month`). Dùng cho **Đối soát tài chính Tier-1** (`Raw = Silver Clean + Quarantine`). |
| `bronze_taxi_zones` | `nyc_taxi_sandbox.nhat_huy__bronze_taxi_zones` | Bảng danh mục vùng (`location_id`, `borough`, `zone`, `service_zone`) để build `dim_zones`. |
| `yellow_taxi_raw` | `nyc_taxi_raw.yellow_taxi_raw` | Chỉ đọc (Read-only) để đối chiếu tổng tiền Raw trong bước đối soát tài chính Tier-1. |

> **Lưu ý nghiệp vụ quan trọng (DEC-03):** Các bản ghi có giá trị tiền bị NULL hoặc âm **không bị đưa vào Quarantine** mà vẫn nằm trong `silver_trips` kèm cờ đánh dấu (eligibility flag). Khi xây dựng **Finance Marts** ở Phase 4, bắt buộc phải lọc theo cờ eligibility này thay vì cộng thẳng toàn bộ bảng Silver.

### 3.2 Danh sách công việc cần triển khai cho Phase 4

1. **Xây dựng Dimensional Star Schema & Domain Marts bằng dbt (`dbt_project/models/marts/`):**
   Hiện trong repo đã tạo sẵn 4 thư mục chờ sẵn là `core/`, `finance/`, `mobility/`, `performance/`:
   - **Dimensions (`marts/core/`):** `dim_zones`, `dim_datetime`, `dim_payment_type`, `dim_vendor`.
   - **Fact chính (`marts/core/`):** `fct_trips_gold`.
   - **3 Domain Marts:**
     - `marts/mobility/`: Nhu cầu di chuyển theo vùng/giờ (`Mobility Demand`).
     - `marts/finance/`: Doanh thu, phụ phí, tiền tip (`Finance & Revenue`).
     - `marts/performance/`: Thời gian chuyến đi, quãng đường, tốc độ (`Operational Performance` — lưu ý lọc performance outliers theo DEC-05).

2. **Viết dbt Schema & Data Tests cho tầng Gold:**
   - Bổ sung `schema.yml` trong `dbt_project/models/marts/` với các test `unique`, `not_null`, `relationships` (FK từ `fct_trips_gold` sang các bảng `dim_*`), và `accepted_values`.
   - Chạy kiểm thử trên sandbox trước bằng lệnh:
     ```bash
     dbt build --project-dir /opt/airflow/dbt_project --profiles-dir /opt/airflow/dbt_project --target dev --select marts
     ```
   - *(Macro `generate_schema_name.sql` đã cấu hình sẵn: `--target dev` sẽ ghi vào `nyc_taxi_sandbox` để test an toàn; chỉ khi chạy `--target prod` mới ghi vào `nyc_taxi_gold`).*

3. **Xây dựng Đối soát Tài chính 2 cấp (Two-Tier Financial Reconciliation):**
   - **Tier-1 (Raw vs. Silver Clean + Quarantine):** Tổng `total_amount`, `fare_amount`, `tip_amount`, `tolls_amount` tại `yellow_taxi_raw` phải khớp tuyệt đối với tổng `silver_trips` + `silver_trips_quarantine` (sai số = `0.00`).
   - **Tier-2 (Silver Clean vs. Gold Marts):** Tổng doanh thu và số lượng chuyến trên `fct_trips_gold` và các bảng tổng hợp phải khớp tuyệt đối với `silver_trips` theo từng tháng và từng ngày.
   - Ghi kết quả kiểm toán vào bảng `audit_reconciliation_log` và chuẩn bị tích hợp vào DAG tổng (Phase 5).

4. **Quy trình kiểm tra & Push code (CI Quality Gate):**
   - Tuyệt đối không commit `.env`, `profiles.yml`, `*.csv`, `*.pem`.
   - Chạy `pytest` và `make lint` trước khi mở Pull Request lên GitHub để pass workflow `.github/workflows/ci_quality_gate.yml`.
