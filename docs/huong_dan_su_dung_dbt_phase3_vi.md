# Hướng dẫn chạy Phase 3: Bronze → DQ → Silver Hive

Tài liệu này mô tả pipeline DEV hiện tại. Bronze là dbt views đọc Raw; DQ phân loại từng record; gate được kiểm tra trước khi Silver ghi; hai bảng Silver là Hive Parquet trong Glue Catalog. Airflow, Gold, daily orchestration và QAS/PRD chưa thuộc lần backfill này.

## 1. S3 và Glue layout

`s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/`

- `silver/silver_trips/data/pickup_date=YYYY-MM-DD/*.parquet`
- `silver/quarantine/silver_trips_quarantine/data/source_file_month=YYYY-MM/*.parquet`
- `artifacts/athena-results/` — Athena query results/staging
- `artifacts/manifests/m1/batch_id=<batch>/M1_landing_manifest.json`
- `artifacts/manifests/m2/batch_id=<batch>/run_id=<dbt-invocation>/M2_silver_manifest.json`

Glue Catalog lưu schema và partition metadata. Hive không cần Iceberg-style `metadata/` directory hay snapshot files. Athena tự sinh tên Parquet object; tên object không phải contract nghiệp vụ và không nên đổi bằng tay. Người đọc nhận biết nội dung qua Glue table và partition folder.

Nếu cần bản export có tên dễ đọc, dùng `scripts/export_silver_monthly.ps1`. Export nằm riêng dưới `silver/exports_by_partition/`; clean giữ partition `pickup_date=YYYY-MM-DD` như bảng Silver, quarantine giữ `source_file_month=YYYY-MM` như bảng quarantine. Tên part chỉ giúp đọc object; export không phải table Glue canonical.

## 2. Trước khi chạy

Chạy từ repo root `nyc-taxi-data-platform` trong PowerShell:

```powershell
aws sts get-caller-identity --region ap-southeast-1
Set-Location .\dbt_project
..\.venv\Scripts\dbt.exe debug --profiles-dir . --target dev
..\.venv\Scripts\dbt.exe parse --profiles-dir . --target dev
Set-Location ..
```

Xác nhận account `539524425313`, region `ap-southeast-1`, schema `nyc_taxi_sandbox`, workgroup `phase3_dev`. Workgroup không được bật `Override client-side settings`, nếu không Athena bỏ qua model `external_location`. Không chạy với target `prod`.

Mỗi batch cần M1 `SUCCESS` ở `dbt_project/target/m1/batch_id=<batch>/M1_landing_manifest.json`. M1 phải khớp source tháng và zone lookup; checksum thay đổi thì dừng để review/backfill.

## 3. Chạy Bronze → gate → Silver → tests → M2

Vì các batch này đã được nạp thành công, lệnh kiểm chứng runner hiện tại là:

```powershell
.\scripts\run_silver_months.ps1 -Months 2025-03,2025-04,2025-05
```

Mỗi tháng được chạy theo thứ tự:

1. Build `int_trips_dq` và `int_publish_gate`.
2. Chạy `int_publish_gate_no_block`. Nếu gate là `BLOCK`/`INVALID_INPUT`, script dừng trước Silver.
3. Ghi clean và quarantine vào Hive Parquet.
4. Chạy Silver metadata, disposition, unique key và reconciliation tests.
5. Đọc kết quả thực tế từ Athena/Glue, đối chiếu M1 checksum/row count và tạo M2. M2 chỉ được publish `SUCCESS` nếu tests pass, table location đúng và variance bằng 0.

Chỉ thêm `-Rebuild` khi bootstrap lần đầu với prefix/table đích đã được kiểm tra trống và được duyệt; cờ này full-refresh tháng đầu (2025-03), rồi append 04/05. Trên dữ liệu hiện tại, không thêm `-Rebuild`: cùng batch/checksum thì append 0 rows; checksum khác thì dbt dừng để yêu cầu backfill được duyệt. Không chạy hai batch đồng thời trên cùng work views.

## 4. Kiểm tra kết quả

Trong S3 Console, mở chính xác các prefix:

```text
sandbox/nhat-huy/silver/silver_trips/data/
sandbox/nhat-huy/silver/quarantine/silver_trips_quarantine/data/
sandbox/nhat-huy/artifacts/manifests/m2/
```

Trong Athena, xác nhận Glue `LOCATION` và row counts:

```sql
SHOW CREATE TABLE nyc_taxi_sandbox.nhat_huy__silver_trips;
SHOW CREATE TABLE nyc_taxi_sandbox.nhat_huy__silver_trips_quarantine;

SELECT batch_id, count(*) AS clean_rows
FROM nyc_taxi_sandbox.nhat_huy__silver_trips
GROUP BY batch_id ORDER BY batch_id;

SELECT batch_id, dq_status, count(*) AS rows
FROM nyc_taxi_sandbox.nhat_huy__silver_trips_quarantine
GROUP BY batch_id, dq_status ORDER BY batch_id, dq_status;
```

M2 có query IDs, dbt invocation ID, Glue locations, gate status, per-rule violation counts, row counts, checksums, test statuses và reconciliation variances. M2 nằm ngoài `data/`; không tạo JSON/CSV trong prefix Parquet table.

## 5. Lỗi thường gặp

| Triệu chứng | Ý nghĩa và hành động |
|---|---|
| Không tìm thấy script | Chạy từ repo root `nyc-taxi-data-platform`, hoặc dùng `.\nyc-taxi-data-platform\scripts\run_silver_months.ps1` từ parent folder. |
| Athena ghi dưới `artifacts/athena-results/tables/<UUID>` | Workgroup vẫn ép query result location; kiểm tra `phase3_dev`, bỏ chọn `Override client-side settings`, sau đó rebuild. |
| Publish gate test fail | Silver không chạy; xem gate counts/rate và DQ rows, không nới threshold tự động. |
| Checksum đã có nhưng khác | Batch source/rule baseline thay đổi; không append. Tạo backfill plan và phê duyệt trước khi rebuild. |
| M2 variance khác 0 hoặc Glue location sai | M2 không publish SUCCESS; dừng và kiểm tra source view, batch counts, partitions và table location. |
| Hai file parquet có tên dài/random | Bình thường do Athena. Dùng partition folder/Glue/M2 để nhận diện, không rename object trong table. |

Không xóa thủ công table data, không dùng `aws s3 sync --delete` và không ghi/xóa `raw/`.
