# Runbook tạo M1 Landing Manifest (DEV)

Runbook này tạo M1 có thể lặp lại và bàn giao được. Script không thay đổi Raw, không tạo dbt models và không tự khởi động Airflow.

## Script đọc và ghi gì?

- Đọc file Yellow Taxi Parquet của tháng được chọn và `taxi_zone_lookup.csv` trong `raw/`.
- Đọc định nghĩa hai bảng từ Glue Data Catalog.
- Chạy truy vấn đếm rows cho đúng S3 object và truy vấn kiểm tra khóa zone trong Athena.
- Ghi kết quả truy vấn Athena vào `sandbox/<user>/artifacts/athena-results/`, theo cấu hình enforced của workgroup `phase3_dev`.
- Ghi manifest local dưới `dbt_project/target/m1/`.
- Chỉ khi có cờ `--publish`, tạo file M1 trong `sandbox/<user>/artifacts/manifests/m1/`.
- Không ghi vào Raw và từ chối ghi đè manifest đã tồn tại.

Trạng thái manifest `SUCCESS` chỉ có nghĩa là các kiểm tra M1 hoàn tất; không phải phê duyệt QAS/PRD. Schema fingerprint được tính từ Glue Catalog DDL, không thay thế kiểm tra Parquet footer vật lý.

## 1. Chuẩn bị cấu hình riêng

Chạy từ repo root trong PowerShell:

```powershell
Copy-Item .\configs\phase3_m1.example.yaml .\configs\phase3_m1.yaml
notepad.exe .\configs\phase3_m1.yaml
```

Điền `expected_account_id`, `sandbox_prefix` và `athena_results_location` theo giá trị đã được duyệt cho người vận hành. Giữ `sandbox_prefix` theo dạng `sandbox/<user>` và Athena results dưới `sandbox/<user>/artifacts/athena-results/` trong cùng bucket; dùng workgroup `phase3_dev`. Các schema fingerprint mẫu khớp DDL đã quan sát ở DEV hiện tại. Chỉ cập nhật fingerprint sau khi review source schema và đồng thời tăng `schema_version`. File cấu hình riêng đã được Git ignore; không lưu hay commit AWS keys/credentials.

AWS authentication dùng default credential provider chain của AWS SDK, ví dụ AWS profile local đã duyệt hoặc EC2 instance role. Script kiểm tra account ID trước khi gọi các API inventory.

## 2. Cài dependency cố định và chạy tests

Dùng `.venv` của repo, không cần activate:

```powershell
.\.venv\Scripts\python.exe -m pip install -r .\requirements-m1.txt
.\.venv\Scripts\python.exe -m unittest discover -s .\scripts\tests -t .
```

## 3. Tạo manifest DEV local

Bắt đầu với một tháng lịch sử:

```powershell
.\.venv\Scripts\python.exe .\scripts\m1_inventory.py `
  --config .\configs\phase3_m1.yaml `
  --batch-id hist_2025-03 `
  --source-month 2025-03
```

Script in row counts và Athena query IDs, rồi ghi:

```text
dbt_project/target/m1/batch_id=hist_2025-03/M1_landing_manifest.json
```

Kiểm tra JSON trước khi publish. Script ghi Git HEAD và trạng thái worktree. Nếu worktree dirty, không mô tả code revision đó là sạch hoặc sẵn sàng release. Schema fingerprint mismatch làm run thất bại; không đổi expected hash chỉ để chạy qua gate.

## 4. Publish manifest M1

Chỉ publish sau khi kiểm tra local JSON, account, workgroup, result prefix, row counts và schema fingerprints:

```powershell
.\.venv\Scripts\python.exe .\scripts\m1_inventory.py `
  --config .\configs\phase3_m1.yaml `
  --batch-id hist_2025-03 `
  --source-month 2025-03 `
  --publish
```

Lệnh này chạy lại source reads và Athena queries để manifest được upload chứa Query IDs của chính lần publish. Script từ chối ghi đè manifest đã có. Nếu batch key đã tồn tại, dừng và làm theo versioning/review process của dự án; không xóa hoặc ghi đè file cũ.

Kiểm tra object đã upload:

```powershell
aws s3 ls s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/artifacts/manifests/m1/ --recursive
```

Người vận hành khác phải dùng bucket và prefixes trong cấu hình riêng của họ; không sao chép nguyên lệnh xác minh có `nhat-huy`.

## 5. Xử lý lỗi

- Sai AWS account, thiếu object/table, Athena lỗi/timeout, zone key không hợp lệ hoặc manifest collision đều trả exit code khác 0; không coi là SUCCESS.
- Manifest collision là lớp bảo vệ có chủ đích. Giữ object cũ và xin convention versioning được duyệt; không xóa để làm script chạy qua.
- Không chạy `dbt run` trong bước M1. Bronze views là bước tiếp sau khi M1 được review và namespace Glue Catalog được duyệt.
