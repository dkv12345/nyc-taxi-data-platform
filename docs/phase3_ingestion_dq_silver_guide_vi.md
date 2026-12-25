# NYC Taxi Phase 3 — Hướng dẫn triển khai chi tiết

**Phạm vi:** Raw/Bronze → DQ Gate → Silver Hive Parquet + Quarantine; dbt + Athena. Airflow chạy bằng Docker trên EC2 là phần sau.  
**Môi trường triển khai:** DEV của `nhat-huy`.  
**Trạng thái tài liệu:** Ba batch tháng 03–05/2025 đã chạy trên AWS DEV theo evidence trước đó. Các bổ sung gate test, M2 và guard rerun trong runner mới cần được chạy lại trên AWS để tạo evidence tương ứng; chưa phải nghiệm thu production hoặc thay thế phê duyệt BA/Lead.

> **Quy tắc không thương lượng:** chỉ đọc `raw/`; mọi bảng và object dữ liệu Phase 3 phải nằm dưới `s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/`. Athena query results dùng `sandbox/nhat-huy/artifacts/athena-results/` trong workgroup `phase3_dev`. Không ghi `silver/`, `gold/`, `artifacts/` ở root bucket và không dùng target `prod`.

## 0. Tóm tắt trạng thái và các điều phải chặn trước khi chạy

### 0.1 Trạng thái triển khai và các phần còn lại

Evidence đã có: ba batch monthly cũ từng chạy thành công; 8 test bổ sung trong bộ 31 test cũng đã PASS. BRD yêu cầu thay batch `hist_2025-05` bằng 31 batch `daily_2025-05-DD`. Code M1/M2/runner hiện hỗ trợ batch daily, đưa 28 dòng không thuộc ngày pickup nào vào `daily_2025-05-01` và giữ nguyên DQ reasons. AWS migration chưa chạy: dữ liệu Silver của `hist_2025-05` còn phải được retire khỏi canonical trước; chưa có xác nhận xóa S3. Sau khi dọn đúng batch cũ và chạy lại, cần lưu M1/M2 cùng log 31/31 test cho cả 33 batch. Airflow/QAS/PRD sign-off vẫn chưa hoàn tất.

Một số cấu hình/README đang theo thiết kế cũ và **không an toàn để chạy lên AWS như hiện tại**:

| Thành phần | Hiện trạng | Hành động trước khi chạy |
|---|---|---|
| [README.md](../README.md) | Mô tả dbt/Athena Bronze/DQ/Silver; Gold và Airflow được để sau. | Giữ nội dung khớp với kết quả DEV và phạm vi chưa làm. |
| [configs/project_config.yaml](../configs/project_config.yaml) | DEV prefixes route vào `sandbox/nhat-huy/`, gồm các model-specific Silver prefixes. | Giữ Raw read-only; không dùng output prefixes cũ ở root bucket. |
| [configs/core_dq_rules.yaml](../configs/core_dq_rules.yaml) | DEC v1.1 và candidate key là baseline triển khai DEV, chưa thay thế BA/Lead sign-off. | Giữ rule catalog đồng bộ với DQ model; QAS/PRD vẫn cần sign-off. |
| `dbt_project/profiles.yml` (local, gitignored) | Đã xác minh `phase3_dev`, schema `nyc_taxi_sandbox`, data/results trong personal sandbox. | Không commit profile hoặc credentials; xác nhận values trước mỗi run. |
| [dbt_project/macros/generate_schema_name.sql](../dbt_project/macros/generate_schema_name.sql) | Non-prod dùng schema `nyc_taxi_sandbox`; model aliases có prefix `nhat_huy__`. | Dùng aliases cá nhân để tránh đè các relation sandbox khác. |
| [Makefile](../Makefile) | `sync-artifacts` ghi vào root `artifacts/` và có `aws s3 sync --delete`. | **Không chạy** target này cho Phase 3; không sync repo lên S3 trong workflow hiện tại. |
| [infra/docker-compose.yml](../infra/docker-compose.yml) | `8080:8080` bind trên mọi interface; init command kết thúc bằng `|| true`. | Bind webserver về `127.0.0.1`, kiểm soát ingress, và không che lỗi khởi tạo Airflow. |
| [infra/Dockerfile](../infra/Dockerfile) | Airflow/dbt core được pin, AWS provider chưa pin. | Pin/test toàn bộ dependency trong một thay đổi riêng; không nâng adapter trong lúc đang xác nhận DQ. |

**Evidence hiện có:** monthly batch cũ đã chạy thành công; 8 test bổ sung PASS; code local cho daily batches đã được kiểm tra. **Còn mở:** retire `hist_2025-05` khỏi hai canonical Silver tables sau khi được xác nhận, chạy đủ 33 batch với đủ 31 tests/batch và M1/M2 evidence, đối soát tổng May bằng 4,591,845 (diff = 0), rồi hoàn thiện artifact/review TR014–TR023. Airflow và QAS/PRD vẫn là sign-off/triển khai tiếp theo.

| Batch | Raw | Clean | DQ quarantine | Scope excluded | Rate | Gate |
|---|---:|---:|---:|---:|---:|---|
| `hist_2025-03` | 4,145,257 | 4,019,982 | 125,244 | 31 | 3.0214% | PASS |
| `hist_2025-04` | 3,970,553 | 3,845,174 | 125,379 | 0 | 3.1577% | PASS |
| `hist_2025-05` | 4,591,845 | 4,387,949 | 203,892 | 4 | 4.4403% | PASS |
| **Tổng** | **12,707,655** | **12,253,105** | **454,515** | **35** | **3.5767%** | **PASS** |

> Counts above are the previous monthly run evidence. `hist_2025-05` is being replaced by the 31 daily batches per BRD; do not treat these old May counts as the new canonical result. The replacement must reconcile to 4,591,845 May source rows before Phase 3 sign-off.

Quarantine table có 454,550 records, gồm 454,515 DQ quarantine và 35 scope exclusions. Vì vậy `clean + DQ quarantine + scope excluded = raw`; scope exclusions không nằm trong quarantine-rate denominator hoặc numerator.

### 0.2 Decision Register đề xuất v1.1

`Pasted text #1` đề xuất cách giải quyết 10 blocker. Guide này cập nhật theo bộ quyết định đó làm **design baseline để phát triển DEV**, nhưng không khẳng định Business Owner/Project Lead đã ký duyệt. QAS/PRD vẫn cần sign-off theo quy trình dự án.

| DEC | Quyết định thiết kế v1.1 | Trạng thái / điều kiện |
|---|---|---|
| DEC-01 | Quarantine rate: `<= 5%` PASS; `> 5%` và `< 10%` WARNING; `>= 10%` BLOCK. Scope exclusions không nằm trong numerator hoặc denominator. | Dùng DEV; QAS/PRD sau DQ Owner + Project Lead phê duyệt. |
| DEC-02 | PU/DO LocationID NULL hoặc không match lookup → quarantine. ID 264/265 là special zone hợp lệ, giữ Silver và gắn cờ riêng. | Áp dụng theo DEV; lookup reference phải có version. |
| DEC-03 | Financial NULL/âm không làm row bị quarantine; giữ Silver, đánh dấu eligibility false theo KPI liên quan. | Rule catalog/KPI cần review TR-008. |
| DEC-04 | Giữ toàn bộ `dq_reason_codes`; chọn `dq_primary_reason` bằng priority mapping deterministic. | Bắt buộc test multi-rule overlap. |
| DEC-05 | Pin version cho DQ catalog, TR-010 profiling và TR-009 performance rules; performance outliers giữ Silver nhưng loại khỏi performance KPI. | Re-profile cùng snapshot trước nghiệm thu. |
| DEC-06 | Baseline Total Raw là `12,707,655`; `12,707,620` là global pickup scope, không phải Total Raw. | Baseline đối chiếu; runtime luôn tính từ dữ liệu. |
| DEC-07 | TR-011 không block Raw/Bronze/Silver/DQ/Quarantine; có thể là prerequisite cho Gold/BI/reporting. | Silver Engineering độc lập; Gold/BI chưa được nghiệm thu nếu yêu cầu reporting chưa chốt. |
| DEC-08 | Business timezone `America/New_York`; Raw không đổi; normalize Silver theo hợp đồng source; reporting date/hour dùng local pickup time. | Xác minh semantics timestamp trước QAS. |
| DEC-09 | Contract-first schema evolution; breaking changes block; lookup PK phải non-null/unique; 265 chỉ là baseline hiện tại. | Có approval workflow, không auto-evolve Silver. |
| DEC-10 | Daily ingestion theo S3 arrival + manifest/ledger + SLA; missing, duplicate và changed-checksum có trạng thái riêng. | Schedule/SLA là đề xuất đến khi Data Owner xác nhận source contract. |

#### DEC-01 — Công thức và ranh giới threshold

```text
quarantine_rate =
  dq_quarantine_unique_rows / in_scope_raw_rows * 100
```

`dq_quarantine_unique_rows` đếm row duy nhất bị quarantine vì DQ; một row vi phạm nhiều rule vẫn tính một lần. Row có pickup NULL không thể chứng minh là intentional scope-out, nên design baseline tính nó là DQ quarantine và giữ trong population đánh giá của các source files đã chọn. Chỉ row có pickup timestamp hợp lệ nhưng nằm ngoài kỳ toàn cục được thống kê là intentional scope exclusion, không làm tăng numerator hoặc denominator. Nếu denominator bằng 0, gate là `INVALID_INPUT`/fail, không chia cho 0 và không báo PASS.

#### DEC-02/03 — Location và Financial

- PU/DO NULL hoặc không tồn tại trong phiên bản lookup → quarantine với `LOC_NULL`/`LOC_UNMATCHED`.
- `264` và `265` không phải unmatched: giữ Silver, gắn `is_special_zone`/`is_special_dropoff_zone` và `special_zone_type` (`UNKNOWN` / `OUTSIDE_NYC`). Giữ trong tổng chuyến; loại khỏi Top-N zone ranking.
- Financial NULL và negative amounts không tự động quarantine. Financial NULL không đổi thành 0; cờ eligibility false theo đúng KPI.
- DEC-03 đề xuất `is_fare_eligible`, `is_revenue_eligible`, `is_tip_eligible`, `is_card_tip_eligible`; xem quy tắc chi tiết ở §8.4.

#### DEC-04/05 — Reason precedence và versioning

Thứ tự chọn `dq_primary_reason` (cao trước): `DQ-SCP-01` → `DQ-SCP-02` → `DQ-TIME-01` → `DQ-DIST-01` → `DQ-LOC-01`. Đây chỉ là nhãn chính; không loại bỏ các lý do còn lại. `sum(rule_violation_counts)` có thể lớn hơn số quarantine rows.

Version đề xuất: `DQ_RULE_CATALOG_V1.1`, `TR010_PROFILE_V1.1`, `TR009_PERFORMANCE_V1.1`. Threshold performance ban đầu: distance `>160 km`, duration `>1,440 phút`, speed `>160 km/h`; các trường hợp này được giữ Silver và loại khỏi performance KPI, không quarantine. Baseline profiling cũ (distance `865`, duration `48`, speed `3,145`) chỉ là tham chiếu; chạy lại trên cùng snapshot/rule version trước nghiệm thu. Mỗi thay đổi rule/threshold phải bump version và lưu lý do.

Baseline profiling cũ `454,545 / 12,707,655` không phải acceptance rate. Runtime DEV đã tách scope exclusions và tính unique DQ-quarantine rows trên in-scope denominator; kết quả thực tế được ghi ở bảng §0.1.

#### DEC-06/07/08/09/10 — Baseline, scope và vận hành

- Baseline snapshot đã chạy: Total Raw `12,707,655`; pickup ngoài global scope `35`; in-scope `12,707,620`; Silver Clean `12,253,105`; DQ Quarantine `454,515`; disposition table `454,550` (gồm 35 scope exclusions). Đây là đối chiếu snapshot/rule version này, không hard-code thành invariant cho các batch mới.
- TR-011 là reference cho đến khi được duyệt; Workstream A (Raw/Bronze/Silver/DQ/Quarantine/reconciliation/performance) không phụ thuộc TR-011. Workstream B (Gold/BI/KPI reporting acceptance) cần TR-011 hoặc tài liệu thay thế được duyệt.
- Không dùng UTC-5/UTC-4 cố định. Timestamp source phải được xác minh; spring DST hour không tồn tại phải được giữ lineage, flag và xử lý theo rule thời gian đã duyệt; giờ fall bị lặp không được tự đoán offset.
- Schema: thêm nullable column là compatible sau review; thay precision/nullability/widening cần DE/Architect review; drop/đổi type không tương thích/đổi meaning là breaking và block đến khi phê duyệt. Lookup LocationID null/duplicate block; count `265` chỉ là baseline, không phải hard-coded gate vĩnh viễn.
- Daily SLA đề xuất: kiểm tra file lúc 07:00 ICT, retry kiểm tra mỗi 30 phút trong cửa sổ SLA. Không file → `WAITING_FOR_FILE`, quá SLA → `FAILED` + `MISSING_FILE` alert; checksum trùng → `SKIPPED_DUPLICATE`; cùng tên nhưng checksum khác → `BLOCKED`; schema mismatch → `BLOCKED`; file corrupt → `FAILED`. Thời gian trên cần Data Owner xác nhận.

## 1. Mục tiêu, kiến trúc và ranh giới dữ liệu

### 1.1 Luồng mục tiêu

```text
S3 raw/ (read-only, shared)
      │
      ├── M1: inventory + size + SHA-256 + row count + schema fingerprint
      ├── Schema gate: raw table + source file + zone lookup
      ├── dbt Bronze: views/renames/casts/lineage, không lọc nghiệp vụ
      ├── dbt DQ classify: batch-local work relation + rule results
      ├── Publish gate: duplicate, row counts, approved quarantine threshold
      ├── dbt Silver + Quarantine: Hive Parquet, batch-keyed append with checksum guard
      └── Reconcile + M2: chỉ SUCCESS khi commit, tests, variance đều đạt

Airflow (Docker on EC2) điều phối; Athena thực thi SQL; Glue Data Catalog
lưu metadata; S3 giữ nguồn và kết quả trong sandbox cá nhân.
```

### 1.2 Đích S3 bắt buộc cho DEV

```text
s3://nyc-taxi-data-platform-central-2026/
├── raw/                                      # read-only
│   ├── yellow_taxi/yellow_tripdata_2025-03.parquet
│   ├── yellow_taxi/yellow_tripdata_2025-04.parquet
│   ├── yellow_taxi/yellow_tripdata_2025-05.parquet
│   └── zone_lookup/taxi_zone_lookup.csv
├── sandbox/nhat-huy/
│   ├── bronze/                               # views/catalog; không copy raw
│   ├── silver/
│   │   ├── silver_trips/data/                # Hive Parquet; pickup_date=YYYY-MM-DD/
│   │   └── quarantine/
│   │       └── silver_trips_quarantine/data/  # Hive Parquet; source_file_month=YYYY-MM/
│   ├── artifacts/
│   │   ├── work/int_trips_dq/<batch-or-run-id>/
│   │   ├── manifests/m1/batch_id=<id>/
│   │   ├── manifests/m2/batch_id=<id>/
│   │   └── logs/batch_id=<id>/
│   ├── gold/                                 # chưa thuộc Phase 3
│   └── artifacts/athena-results/             # Athena output của workgroup phase3_dev
```

Hai model dbt đặt `external_location` riêng cho Hive: `sandbox/nhat-huy/silver/silver_trips/data/` và `sandbox/nhat-huy/silver/quarantine/silver_trips_quarantine/data/`. Glue Catalog trỏ vào hai prefix `data/`; partition folder chứa business key. Athena tự đặt tên Parquet objects, vì vậy không đổi tên thủ công. Không cần metadata file trong `data/`: Glue giữ table/partition metadata. M1/M2 và logs nằm ngoài data dưới `sandbox/nhat-huy/artifacts/`. Tuyệt đối không ghi vào Raw. Export có tên dễ đọc là bản sao phụ dưới `silver/exports_by_partition/`, không phải Glue Silver canonical: clean phải giữ `pickup_date=YYYY-MM-DD`, quarantine giữ `source_file_month=YYYY-MM`. Partition folder phải thể hiện partition key của chính dataset.

### 1.3 Batch và phạm vi lịch sử

Theo tài liệu Phase 3, 33 batch lịch sử được dự kiến:

| Loại | Batch ID mẫu | Khoảng ngày |
|---|---|---|
| Nạp tháng 03 | `hist_2025-03` | `[2025-03-01, 2025-04-01)` |
| Nạp tháng 04 | `hist_2025-04` | `[2025-04-01, 2025-05-01)` |
| Nạp từng ngày tháng 05 | `daily_2025-05-01` … `daily_2025-05-31` | `[ngày, ngày kế tiếp)` |

Khoảng thời gian luôn là **start-inclusive, end-exclusive**. Mỗi batch có M1/M2 riêng; batch ngày tháng 05 đọc file tháng 05 nhưng chỉ xử lý pickup date của ngày đó. Xác nhận các object trên thực sự tồn tại trong `raw/` trước khi chạy; không upload/ghi đè Raw.

## 2. Liên kết backlog TR001–TR050 với Phase 3

Backlog chính thức vẫn là nguồn kiểm soát trạng thái. Bảng dưới đây chỉ xác định ranh giới; không tự đánh dấu requirement Done. Tài liệu nguồn xác định TR014–TR027 là cụm thiết kế/build Phase 3. Theo summary backlog, TR028–030 thuộc Gold và TR031–050 chủ yếu CI/CD, BI, UAT, release, vận hành tiếp theo.

| Nhóm TR | Cách Phase 3 xử lý | Bằng chứng nghiệm thu |
|---|---|---|
| TR001–TR005 | Tiền đề/dataset, phân tích nghiệp vụ và scope. Dùng Raw files, grain một row mỗi trip, kỳ `[2025-03-01, 2025-06-01)` theo thời gian đã thống nhất. Không thay schema nghiệp vụ tùy tiện. | M1 cho từng nguồn; source mapping; file/month counts; quyết định timezone/scope. |
| TR006 | Hạ tầng/chi phí theo backlog: cập nhật phương án EC2 (không dùng giả định Fargate cũ), lịch uptime, EBS, Athena scans, ngân sách và cảnh báo. | Bảng assumptions, estimate bằng AWS Pricing Calculator hiện hành, Cost Budget alarm, log EC2 sizing. |
| TR007 | Quy tắc scope và DEC register; design v1.1 dùng `12,707,655` làm Total Raw, tách `12,707,620` global pickup scope và 35 ngoài scope. | Cập nhật TR-007; mỗi metric có population definition; SQL scope reconciliation. |
| TR008 | Catalog KPI tài chính; chỉ Silver Core Clean eligible rows được xét theo từng eligibility flag. | KPI definitions, 5 sample cases, `is_*_eligible` tests và finance aggregate reconciliation. |
| TR009 | Performance/quality flags (distance, duration, speed, suspected duplicates); không tự loại outlier nếu rule nói là flag. | Rule thresholds/sign-off; counts theo định nghĩa thống nhất; tests cho từng threshold boundary. |
| TR010 | Profiling/DQ catalogue theo `DQ_RULE_CATALOG_V1.1` và `TR010_PROFILE_V1.1` (đề xuất); per-row reasons và overlap counts. | Rule catalogue version/hash; re-profile cùng snapshot; per-rule counts và unique quarantine counts. |
| TR011 | Không block Phase 3 Data Engineering; có thể là prerequisite cho Gold/BI/reporting. | Silver có thể nghiệm thu độc lập; Gold/BI cần TR-011 hoặc yêu cầu thay thế được duyệt. |
| TR012–TR013 | Theo dõi các tài liệu/engine decisions liên quan; TR012 Done không tự xóa mâu thuẫn TR007. Athena engine/workgroup phải được xác minh. | Decision log, `SHOW CREATE TABLE`, Athena engine/workgroup settings. |
| TR014–TR017 | Hạ tầng, environments, sizing/cost, HLD/decision log. Chốt Airflow + Docker + EC2, dbt + Athena. | HLD, security/network diagram, sizing + cost, role/secret/log design. |
| TR018 | Naming/layer contract, S3 root, schema/table names, lifecycle, retention. | Prefix contract; Glue Catalog names; kiểm chứng table locations. |
| TR019 | Grain, PK/candidate key, zone/date/payment relationships và unknown dimension policy. Gold implementation vẫn ngoài Phase 3. | ERD/data dictionary; unique tests; lookup cardinality; unknown handling approved. |
| TR020 | Source-to-target mapping, transformations và DQ classification. | Mapping cho mọi source field; model SQL + tests; không trường nào bị âm thầm bỏ. |
| TR021 | Idempotency, watermark, rerun/backfill. Nguồn là file batch; watermark chỉ dùng tracking, không thay source inventory. | Rerun cùng batch không làm tăng rows; checksum/rule version; test retry/failure recovery. |
| TR022 | Positive/negative tests và reconciliation population. | Test matrix; exact count/sum variances; threshold approved; failure cases. |
| TR023 | Design/security review gate trước build/QAS. | Reviewer sign-off; open blockers hoặc được chấp nhận tường minh; IAM review. |
| TR024 | M1 và source traceability. | M1 cho 3 parquet + lookup CSV; SHA-256, bytes, row count, schema fingerprint, query IDs. |
| TR025 | dbt Bronze trên DEV; yêu cầu dbt + SQL theo quyết định mới nhất. | `dbt debug`, schema test, Athena read test; Bronze không ghi/copy Raw. |
| TR026 | Core DQ, classification, Silver Hive Parquet. | Test từng rule, Silver schema/partition, rerun test, M2 counts. |
| TR027 | Quarantine, publish gate, M2. | Mọi reject có reason/rule/lineage; batch gate fail không publish SUCCESS; variance = 0. |
| TR028–TR030 | Gold/star schema và marts; không triển khai trong Phase 3. Không ghi `gold/`. | Chỉ đảm bảo Silver contract ổn định để Phase 4 tiêu thụ. |
| TR031–TR033 | Các đầu việc sau Phase 3 theo backlog (CI/CD/release hoặc tích hợp tương ứng); không mở rộng code nếu chưa có acceptance criteria. | CI evidence/PR/release artifacts theo backlog chính thức. |
| TR034 | Scheduled pipeline: Airflow DAG chạy lịch chỉ sau khi source arrival contract và start/stop EC2 được chốt. | Scheduled run, heartbeat/scheduler health, missed-run alert, logs/M2. |
| TR035–TR050 | BI/UAT/release/operations và các bước sau Phase 3 theo backlog đã tóm tắt; ngoài phạm vi build Silver ở đây. | Backlog owner xác nhận deliverable; dashboard/UAT/release/ops evidence không được thay bằng test Silver. |

Nếu cần kiểm tra tên/mô tả chính xác cho từng TR ngoài danh sách nêu trên, đối chiếu trực tiếp backlog workbook; không suy luận tiêu đề hay tiêu chí từ ID.

## 3. Preflight trên máy phát triển

### 3.1 Xác nhận branch và trạng thái Git

```powershell
git status --short
git branch --show-current
```

Tạo branch feature cho Phase 3. Không commit `.env`, `profiles.yml`, CSV raw, key PEM, token hoặc AWS credentials. Repo có `.gitignore` chặn một số loại này nhưng vẫn phải kiểm tra `git status` và staged files trước commit.

### 3.2 Xác minh AWS identity và Region

Từ máy dev dùng AWS SSO/credential chain tạm thời; trên EC2 dùng instance profile. Không lưu Access Key trong `.env`, Docker image, user data, Airflow Variable hay Git.

```bash
aws sts get-caller-identity
aws configure get region
aws s3api head-bucket --bucket nyc-taxi-data-platform-central-2026
```

Nếu identity/account/Region không đúng với account dự án và `ap-southeast-1`, dừng. Không thử bằng role khác để “xem có quyền không”.

### 3.3 Kiểm tra object Raw chỉ đọc

```bash
aws s3 ls s3://nyc-taxi-data-platform-central-2026/raw/yellow_taxi/
aws s3 ls s3://nyc-taxi-data-platform-central-2026/raw/zone_lookup/
```

Không dùng `aws s3 cp`, `sync`, `rm`, `mv` vào `raw/`. Kết quả M1 ghi nhận object hiện có; không cần copy Raw vào `bronze/`.

## 4. Chuẩn bị AWS: S3, Glue Catalog và Athena

### 4.1 S3

Trong S3 Console, xác nhận:

1. Bucket đúng Region/account; Block Public Access bật; ACL không dùng để cấp quyền.
2. Encryption at rest bật (SSE-S3 theo dự án, hoặc SSE-KMS nếu owner yêu cầu và policy/key đã sẵn sàng); mọi kết nối dùng TLS.
3. Quyền `raw/` chỉ đọc đối với pipeline. Quyền ghi/xóa được giới hạn vào `sandbox/nhat-huy/*`, không phải toàn bucket.
4. Có thể dùng versioning/audit theo chính sách bucket hiện có; không tự đổi config bucket dùng chung.
5. Bật access logging/CloudTrail data events/CloudWatch metrics theo chính sách tổ chức; log destination cũng phải được mã hóa và tách quyền.
6. Không tạo lifecycle rule xóa trên root `artifacts/` hoặc `athena-results/`. Nếu được duyệt, lifecycle chỉ áp dụng `sandbox/nhat-huy/artifacts/work/` và giữ đủ lâu cho rerun/audit.

**Chi phí S3:** storage bytes, PUT/GET/LIST, Athena reads, lifecycle transitions, KMS requests nếu dùng SSE-KMS, versioning và logs đều có thể phát sinh chi phí. Đừng dùng quy tắc retention cho prefix dùng chung khi chưa có owner đồng ý.

### 4.2 Glue Data Catalog / database

1. Xác nhận database Raw và hai source tables đã tồn tại và location trỏ đúng `raw/`.
2. Lấy DDL/schema thực tế:

```sql
SHOW CREATE TABLE nyc_taxi_raw.yellow_taxi_raw;
SHOW CREATE TABLE nyc_taxi_raw.taxi_zone_lookup;
```

3. Xác nhận tên cột, kiểu dữ liệu, case, timezone, nullability và `$path` bằng Athena. Không dựa vào tên kiểu đoán từ Parquet.
4. DEV output tables/views dùng namespace/tên relation riêng, ví dụ schema `nyc_taxi_sandbox` với alias `nhat_huy__bronze_yellow_trips`; việc schema có dùng chung hay không phải được kiểm tra với Glue Catalog owner. Tên DB là metadata, còn mọi **data location** phải nằm trong personal sandbox.
5. Không cấp quyền xóa/đổi database dùng chung cho role của Airflow/dbt. Không tạo Glue database mới nếu chưa được owner duyệt.

### 4.3 Athena workgroup và query output

Trong Athena Console → Workgroups:

1. Dùng workgroup `phase3_dev`, Region `ap-southeast-1`, Athena engine 3; xác nhận workgroup enabled và client-side settings không bị override.
2. Query result location phải là `s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/artifacts/athena-results/`; không dùng `primary` hoặc root `athena-results/`.
3. Bật encryption cho query results, giới hạn quyền xem results và cấu hình data scanned limit theo budget được phê duyệt.
4. Test một truy vấn đọc nhỏ trên Raw trước khi chạy dbt.
5. Ghi lại WorkGroup, engine, query ID, scan bytes, result path. Profile dbt phải trỏ đúng `phase3_dev`; output table data phải nằm dưới `sandbox/nhat-huy/`.

Athena tính phí theo dữ liệu quét và các mức giá/region có thể thay đổi. Partition/filter đúng, chỉ chọn cột cần dùng, ghi staging tạm vào khu vực cá nhân, đặt scan limit phù hợp và xem lịch sử query trước khi scale. Không dùng con số giá cũ trong guide/doc làm báo giá.

## 5. IAM, EC2, Docker và Airflow

### 5.1 Quyền IAM cần thiết ở mức chức năng

EC2 instance profile của Airflow/dbt cần tối thiểu:

- Đọc object/schema từ `raw/` và đọc lookup; không có quyền ghi/xóa Raw.
- Ghi/đọc object data chỉ dưới `sandbox/nhat-huy/`; xóa chỉ khi quy trình cleanup đã được duyệt và giới hạn đúng object.
- Ghi/đọc Athena query results theo `athena-results/` (ưu tiên user sub-prefix).
- Gọi Athena query API cần thiết và đọc trạng thái/query result; dùng catalog operations chỉ trong schema/database được cấp.
- Quyền KMS tương ứng nếu bucket/workgroup dùng customer-managed key.
- Không cấp `s3:*`, `glue:*`, `athena:*`, `iam:PassRole` rộng hoặc quyền sửa bucket policy. Không tái sử dụng role Glue từ tài liệu cũ vì quyết định mới là dbt + Athena.

Đây là ma trận chức năng, **không phải policy JSON sẵn sàng attach**. IAM owner phải tạo least-privilege policy theo ARN thật, chạy IAM Access Analyzer `validate-policy`, rà soát quyền đặc quyền và xác nhận bucket/resource policies trước khi attach.

### 5.2 Tạo/kiểm tra EC2

1. Chọn Amazon Linux/Ubuntu image còn được hỗ trợ, kiến trúc phù hợp image và Docker packages.
2. Instance profile gắn role đã được duyệt; không đặt secret trong user data.
3. Bắt buộc IMDSv2 (`HttpTokens=required`). Với Docker bridge cần `HttpPutResponseHopLimit=2`, sau đó test credential chain từ bên trong container.
4. EBS mã hóa; dung lượng đủ cho image, Postgres metadata, logs và working space. Không lưu lake data lâu dài ở EBS.
5. Security Group: không mở Airflow 8080 ra Internet; ưu tiên Session Manager để truy cập EC2. Nếu SSH là lựa chọn được duyệt, chỉ mở TCP 22 từ CIDR tối thiểu, không `0.0.0.0/0`.
6. Dùng monitoring/logging/CloudTrail; cảnh báo EC2 health, CPU, memory/disk và scheduler heartbeat.
7. Đo RAM/Docker resource use trước khi quyết định instance size. `t3.micro` có thể thiếu RAM cho Airflow + Postgres + dbt; Athena thực thi truy vấn, nhưng scheduler/container vẫn có overhead. T3 unlimited có thể phát sinh CPU surplus nếu chạy sustained; cân nhắc chế độ credit/instance family dựa trên số đo.

Tắt EC2 khi không cần sẽ giảm compute runtime nhưng **Airflow scheduler cũng ngừng chạy**, nên daily schedule sẽ bị miss. Chọn một trong hai: máy chạy liên tục có cảnh báo chi phí, hoặc thiết kế external start/stop (ví dụ EventBridge Scheduler) có health check và cơ chế chờ Airflow lên sẵn sàng. Đừng coi “Stop EC2” là tương thích với lịch daily.

### 5.3 Docker Compose hardening

Trong [infra/docker-compose.yml](../infra/docker-compose.yml):

- Đổi port publish từ `8080:8080` thành `127.0.0.1:8080:8080`; dùng Session Manager port forwarding hoặc SSH tunnel.
- Không che lỗi `airflow users create` bằng `|| true`; xử lý riêng lỗi user đã tồn tại, nhưng các lỗi khác phải làm init thất bại.
- Giữ metadata DB trên persistent volume; backup theo lịch và kiểm tra restore.
- Pin Airflow image, dbt, adapter, AWS provider, Postgres version; dùng Airflow constraints đúng phiên bản. Build image, test lại DAG import và `dbt debug`.
- Không để secrets trong image/compose labels. `.env` chỉ chứa secret cục bộ/đã được mã hóa ở disk và permission hạn chế; ưu tiên SSM Parameter Store/Secrets Manager cho vận hành.
- Bật Docker log rotation và giới hạn logs; tạo backup/retention có chủ đích. Không mount Docker socket vào Airflow.
- Kiểm tra bind mount paths; project hiện mount dbt vào `/opt/airflow/dbt_project`, nên DAG phải dùng đúng path đó hoặc sửa compose nhất quán.

Airflow UI nên chỉ truy cập qua tunnel. Sau khi mở tunnel:

```bash
ssh -i <approved-key.pem> -N -L 8080:127.0.0.1:8080 <user>@<ec2-host>
```

Không ghi password thật vào tài liệu/log. SSO/MFA và password mạnh; hạn chế quyền Admin.

## 6. Cấu hình dbt an toàn theo sandbox cá nhân

### 6.1 Tạo project skeleton

Tạo và review trong nhánh riêng:

```text
dbt_project/
├── dbt_project.yml
├── profiles.yml                 # local + gitignored; không commit
├── models/
│   ├── sources.yml
│   ├── bronze/
│   │   ├── bronze_yellow_trips.sql
│   │   └── bronze_taxi_zones.sql
│   ├── staging/
│   │   ├── int_trips_dq.sql
│   │   └── int_publish_gate.sql
│   └── silver/
│       ├── silver_trips.sql
│       └── silver_trips_quarantine.sql
├── macros/
│   ├── generate_schema_name.sql
│   └── phase3_manifest.sql
└── tests/
    ├── int_publish_gate_no_block.sql
    ├── int_trips_dq_contract.sql
    ├── silver_batch_reconciliation.sql
    └── silver_disposition_contract.sql
```

Đây là các model đang chạy; không bao gồm các bảng/view legacy hoặc các phần Gold/Airflow chưa thực hiện. Không giải nén artifact ngoài repo hoặc ghi đè file hiện hữu mà chưa xem `git diff`.

### 6.2 Profile DEV

Profile local `dbt_project/profiles.yml` hiện dùng DEV profile riêng để output không thể trỏ ra ngoài sandbox cá nhân:

```yaml
nyc_taxi_data_platform:
  target: dev
  outputs:
    dev:
      type: athena
      region_name: ap-southeast-1
      s3_staging_dir: s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/artifacts/athena-results/
      s3_data_dir: s3://nyc-taxi-data-platform-central-2026/sandbox/nhat-huy/
      s3_data_naming: table_unique
      database: AwsDataCatalog
      schema: nyc_taxi_sandbox
      work_group: phase3_dev
      threads: 1
      num_retries: 3
```

Đây là các giá trị đã xác minh cho profile local hiện tại; không chép vào shared profile hoặc commit credentials. Model Silver dùng external location rõ ràng kết thúc bằng `/data/`; Glue phải trỏ đúng hai Hive data prefixes. Dùng alias có tên user để tránh collision:

```sql
{{ config(alias='nhat_huy__bronze_yellow_trips') }}
```

Không truyền `--target prod`. Profile file `profiles.yml` được gitignore; không đặt access keys trong profile. Trong EC2, AWS SDK/adapter phải nhận temporary credentials qua instance profile.

**Adapter version:** repo pin `dbt-core==1.8.7` và `dbt-athena-community==1.8.4`. Giữ pin này khi làm baseline nếu môi trường hiện dùng đúng; kiểm tra compatibility/known limitations bằng smoke tests. `dbt-athena-community` là package tương thích của adapter upstream; không đổi package/major version đồng thời với DQ implementation nếu chưa chạy parse, compile, Hive CTAS/append và smoke test trên sandbox.

### 6.3 Project config và source declarations

Ví dụ cấu hình project tối thiểu:

```yaml
name: nyc_taxi_phase3
version: "1.0.0"
config-version: 2
profile: nyc_taxi_data_platform
model-paths: ["models"]
macro-paths: ["macros"]
test-paths: ["tests"]
clean-targets: ["target", "dbt_packages"]

models:
  nyc_taxi_phase3:
    bronze:
      +materialized: view
    silver:
      +tags: ["phase3"]
```

Khai báo source theo schema/table đã xác minh bằng `SHOW CREATE TABLE`:

```yaml
version: 2
sources:
  - name: raw
    database: AwsDataCatalog
    schema: nyc_taxi_raw
    tables:
      - name: yellow_taxi_raw
      - name: taxi_zone_lookup
```

View Bronze chỉ rename/cast/thêm lineage; không lọc, không đổi đơn vị, không viết lại file Raw:

```sql
select
    cast(vendorid as integer) as vendor_id,
    cast(tpep_pickup_datetime as timestamp) as pickup_datetime,
    cast(tpep_dropoff_datetime as timestamp) as dropoff_datetime,
    cast(trip_distance as double) as trip_distance_mile,
    cast(pulocationid as integer) as pu_location_id,
    cast(dolocationid as integer) as do_location_id,
    regexp_extract("$path", '[^/]+$') as source_file,
    regexp_extract("$path", 'yellow_tripdata_(\\d{4}-\\d{2})', 1)
        as source_file_month
from {{ source('raw', 'yellow_taxi_raw') }}
```

`$path` là Athena hidden column; kiểm tra trên workgroup hiện tại trước khi đưa vào model. Viết schema/column tests cho mọi trường bắt buộc và kiểm tra source month trích xuất được.

## 7. M1: inventory, fingerprint và schema gate

### 7.1 M1 tối thiểu

M1 cho từng source object gồm: `batch_id`, `pipeline_run_id`, bucket/key, size bytes, source checksum SHA-256, source month/date, Athena row count, expected count (nếu đã được phê duyệt), schema fingerprint, `schema_version`, `dq_rule_version`, query ID, UTC timestamp, code commit và trạng thái. Ghi tại:

```text
sandbox/nhat-huy/artifacts/manifests/m1/batch_id=<id>/M1_landing_manifest.json
```

Không ghi credentials hoặc nội dung nhạy cảm vào manifest. SHA-256 phải đọc object theo stream; không dùng S3 ETag làm SHA-256 hoặc giả định ETag luôn là MD5.

M1 được tạo bằng script bàn giao [m1_inventory.py](../scripts/m1_inventory.py), không nhập JSON thủ công. Cấu hình riêng của người chạy được tạo từ [phase3_m1.example.yaml](../configs/phase3_m1.example.yaml) thành `configs/phase3_m1.yaml`; file riêng này đã được Git ignore. Cách cài, kiểm thử, tạo local manifest và publish có kiểm soát được mô tả trong [M1 manifest runbook](./m1_manifest_runbook.md).

Script chỉ đọc Raw và Glue Catalog, chạy hai truy vấn Athena aggregate, ghi query output vào `sandbox/<user>/artifacts/athena-results/` và lưu local manifest dưới `dbt_project/target/m1/`. Chỉ khi có cờ `--publish`, script mới ghi M1 vào `sandbox/<user>/artifacts/manifests/m1/`. Upload dùng điều kiện không ghi đè manifest đã tồn tại.

### 7.2 Row count và file fingerprint

Đếm rows theo exact S3 path bằng Athena, dùng source table đã kiểm chứng:

```sql
SELECT count(*) AS row_count
FROM nyc_taxi_raw.yellow_taxi_raw
WHERE "$path" =
  's3://nyc-taxi-data-platform-central-2026/raw/yellow_taxi/yellow_tripdata_2025-03.parquet';
```

Schema fingerprint tính từ các Glue Catalog columns/partition keys: `(column_name, normalized_type)` chữ thường, sort theo tên, nối bằng newline rồi SHA-256. Đây là fingerprint Catalog DDL, không thay thế kiểm tra physical Parquet footer. Chỉ count/checksum sau khi xác minh file access và raw table mapping. Nếu schema contract đổi, dừng publish và chuyển review; không tự chấp nhận.

### 7.3 Schema gate

Fail-fast khi thiếu/thừa cột không được phép, kiểu không tương thích, lookup key duplicate/null hoặc join fan-out. Zone lookup có baseline 265 rows theo file hiện tại; pipeline phải tính số thực tế và so với reference version. Nếu count đổi nhưng key vẫn non-null/unique, chuyển qua schema/reference-data review thay vì hard-code 265 làm blocker vĩnh viễn.

```sql
SELECT
  count(*) AS rows,
  count(DISTINCT cast(locationid AS integer)) AS distinct_ids,
  count_if(locationid IS NULL) AS null_ids
FROM nyc_taxi_raw.taxi_zone_lookup;
```

Gate không retry khi schema/config sai. Ghi rõ failure reason và query ID.

## 8. DQ policy, intermediate model và Silver schemas

### 8.1 Tách DQ thành hai tầng

**Structural gate (batch fail):** source missing/incompatible columns; file/schema fingerprint thay đổi chưa duyệt; lookup duplicate key; join fan-out; missing source file; schema assertion fail.

**Core row rules (DEV baseline theo DEC v1.1 đề xuất):** các quyết định dưới đây đã có phương án thiết kế; trạng thái phê duyệt cho QAS/PRD vẫn theo Decision Register.

| Rule candidate | Điều kiện | Hành động dự kiến |
|---|---|---|
| `DQ-SCP-01` | pickup NULL hoặc ngoài global scope | pickup NULL → DQ quarantine; valid pickup ngoài kỳ → scope exclusion riêng, không tính vào quarantine rate |
| `DQ-SCP-02` | pickup month không khớp source file month | quarantine, thuộc DQ rate nếu in-scope |
| `DQ-TIME-01` | dropoff NULL hoặc `<= pickup` | quarantine |
| `DQ-DIST-01` | trip distance NULL hoặc `<= 0` | quarantine |
| `DQ-LOC-01` | PU/DO NULL hoặc không match versioned lookup | quarantine; 264/265 được giữ và flag riêng |
| `DQ-DIST-02` | distance `> 160 km` | giữ Silver; loại khỏi performance KPI |
| `DQ-TIME-02` | duration `> 1,440 min` | giữ Silver; loại khỏi performance KPI |
| `DQ-SPD-01` | speed `> 160 km/h` | giữ Silver; loại khỏi performance KPI |
| `DQ-DUP-01` | `trip_id` trùng trong batch theo 6 trường candidate đã duyệt | giữ bản đầu theo thứ tự ổn định; route các bản ghi trùng dư vào Quarantine, không xóa dữ liệu |
| `DQ-NULL-01` | 5 trường optional đồng thời NULL | giữ NULL và gắn cờ theo TR-010 |
| `DQ-PAY-01`, `DQ-AMT-*` | payment/amount NULL, âm hoặc không đủ điều kiện | giữ Silver; eligibility false theo KPI liên quan |

Một row có thể có nhiều `dq_rule_ids`/`dq_reason_codes`. Tạo một record quarantine duy nhất cho row. `dq_primary_reason` dùng priority ở DEC-04 (§0.2); tất cả lý do vẫn được giữ. Không sum per-rule counts để suy ra quarantine record count.

**Tier-2 domain flags:** performance outliers, unusual passenger/rate code, special location, DST window và finance eligibility chỉ gắn cờ/eligibility. Riêng duplicate dư theo `DQ-DUP-01` được giữ nguyên trong Quarantine; không xóa source row. Performance outliers vẫn ở Silver nhưng không vào performance KPI theo DEC-05.

### 8.2 Units và money

- Giữ timestamp và giá trị source nguyên bản ở Raw/Bronze; Silver lưu timestamp UTC đã normalize theo contract và derives `pickup_date_local`/`pickup_hour_local` theo `America/New_York`. Không bắt đầu normalize cho đến khi xác minh timestamp source là naive local, có offset hay UTC.
- Giữ `trip_distance_mile` nguyên bản; tính `trip_distance_km = mile * 1.609344` một lần trong Silver.
- Duration phút, speed km/h; số thập phân dùng `DECIMAL(12,4)` theo bản mapping cần duyệt.
- Amounts USD; các cột tiền chuẩn hóa `DECIMAL(12,2)` sau khi xác nhận quy tắc rounding.
- 9 amount components so với `total_amount`; giữ `components_complete`, `component_sum`, `recon_delta`, `recon_status`. Không thay NULL bằng 0 trong dữ liệu nghiệp vụ; chỉ `coalesce` cho phép tính variance khi acceptance definition nói rõ.
- Financial NULL/âm không quarantine. Eligibility flags phải theo DEC-03 và TR-008; không suy luận một cờ chung chỉ từ `total_amount`.

### 8.3 Candidate Silver contract

Người dùng xác nhận candidate key SHA-256 cho DEV với grain một source record mỗi Yellow Taxi trip; đây chưa phải BA/Lead sign-off cho QAS/PRD. Key nối theo thứ tự `vendorid`, `tpep_pickup_datetime`, `tpep_dropoff_datetime`, `pulocationid`, `dolocationid`, `total_amount`; integer cast sang VARCHAR, timestamp format `%Y-%m-%d %H:%i:%s`, total làm tròn hai chữ số rồi cast `DECIMAL(10,2)`/VARCHAR, NULL thành chuỗi rỗng, delimiter `|`. `total_amount` được chốt (không dùng `fare_amount`). `silver_trips` giữ một bản cho mỗi `trip_id` trong batch; `DQ-DUP-01` route các duplicate dư vào Quarantine.

`silver_trips` gồm `trip_id`, source fields/timestamps, local pickup date, derived units, DQ flags/reasons, finance/performance flags, source file/month, batch ID, `dq_rule_version`, pipeline run ID và loaded timestamp. Không suy diễn UTC normalization khi source timestamp contract chưa xác minh. `trip_id_rank` chỉ dùng để quyết định duplicate disposition; không dùng làm key nghiệp vụ.

`silver_trips_quarantine` giữ original source values, rule IDs/codes, primary reason, scope reason, batch/source lineage và load timestamp. Mỗi record có `quarantine_record_id` deterministic. Rerun được bảo vệ bằng batch ID và hai checksum M1; không chỉ lưu error text.

Hai model yêu cầu `source_checksum` và `zone_lookup_checksum` là SHA-256 lấy từ M1 manifest; thiếu hoặc sai format thì dbt dừng trước khi tạo SQL publish. M1 vẫn phải được so với manifest đã có; đổi checksum cho cùng source key cần chặn và review, không tự động overwrite.

`silver_zones` chưa được tạo trong scope này; zone lookup được dùng làm reference để kiểm tra location IDs. Nếu TR-018 yêu cầu bảng Silver lookup sau này, cần triển khai/test riêng với unique key `location_id`; không join fan-out.

`models/staging/int_trips_dq.sql` và `int_publish_gate.sql` là Athena views, không copy Raw sang S3. Silver/Quarantine incremental Hive Parquet models đã chạy cho cả ba batch; catalog locations đều nằm dưới personal sandbox. Athena query results dùng `s3_staging_dir` trong profile dbt; workgroup `phase3_dev` không override client-side settings để CTAS nhận model external locations. Không chạy target `prod` hoặc ghi vào root bucket.

Chạy offline trước, không cần AWS credentials:

```powershell
Set-Location .\dbt_project
..\.venv\Scripts\python.exe -m pytest -q .\tests
..\.venv\Scripts\dbt.exe parse --profiles-dir . --target dev
..\.venv\Scripts\dbt.exe ls --select int_trips_dq --output name --profiles-dir . --target dev
```

Chỉ sau khi xác minh credential mới bằng STS đúng account `539524425313` (không dùng key đã lộ/thu hồi) mới chạy Athena. `source_month` chọn batch theo tháng trong tên file:

```powershell
..\.venv\Scripts\dbt.exe run --select int_trips_dq int_publish_gate `
  --vars "{'batch_id': 'hist_2025-03', 'source_month': '2025-03'}" `
  --profiles-dir . --target dev --threads 1
..\.venv\Scripts\dbt.exe show --select int_publish_gate --profiles-dir . --target dev
```

Chỉ publish nếu `gate_status` là `PASS` hoặc `WARNING` theo DEV policy; nếu `BLOCK` thì dừng. Dùng SHA-256 chính xác từ M1 manifest của batch, không copy checksum của tháng khác:

```powershell
..\.venv\Scripts\dbt.exe run --select silver_trips silver_trips_quarantine `
  --vars "{'source_month': '2025-03', 'batch_id': 'hist_2025-03', 'source_checksum': '<M1_YELLOW_SHA256>', 'zone_lookup_checksum': '<M1_ZONE_SHA256>', 'schema_version': 'DEV_RAW_CATALOG_V1'}" `
  --profiles-dir . --target dev --threads 1
..\.venv\Scripts\dbt.exe test `
  --vars "{'source_month': '2025-03', 'batch_id': 'hist_2025-03', 'source_checksum': '<M1_YELLOW_SHA256>', 'zone_lookup_checksum': '<M1_ZONE_SHA256>', 'schema_version': 'DEV_RAW_CATALOG_V1'}" `
  --profiles-dir . --target dev --threads 1
```

Sau đó chạy lại cùng batch/checksum/rule version và so counts trước/sau để xác nhận idempotency. Các lệnh trên chỉ đọc Raw và ghi vào sandbox; không dùng `--target prod`.

### 8.4 Decision v1.1 — reason priority, eligibility, timezone và schema

#### Deterministic reason mapping

| Priority | Rule | `dq_primary_reason` |
|---:|---|---|
| 1 | `DQ-SCP-01` | `PICKUP_NULL` / `SCOPE_OUT` |
| 2 | `DQ-SCP-02` | `SOURCE_MONTH_MISMATCH` |
| 3 | `DQ-TIME-01` | `DROPOFF_NULL` / `DUR_LE_0` |
| 4 | `DQ-DIST-01` | `DIST_NULL` / `DIST_LE_0` |
| 5 | `DQ-LOC-01` | `LOC_NULL` / `LOC_UNMATCHED` |
| 6 | `DQ-DUP-01` | `DUP_CANDIDATE_KEY` |

`dq_reason_codes` lưu mọi reason code, `dq_rule_ids` lưu mọi rule ID. Bổ sung `dq_primary_reason`, `dq_rule_count` (số distinct rule IDs trên row), `dq_status`, `dq_rule_version` vào Silver/Quarantine/audit contract. `dq_status` dùng các giá trị mutually exclusive `CORE_CLEAN`, `QUARANTINE`, `SCOPE_EXCLUDED`; không dùng tên trạng thái ngụ ý BA đã ký duyệt khi chưa có sign-off. Nếu pickup NULL, distance `0` và PU NULL cùng xuất hiện, row có đủ ba codes nhưng primary reason là `PICKUP_NULL`. Rule count per rule có thể overlap; chỉ `quarantine_unique_count` dùng cho record-level rate.

#### Financial eligibility

```text
is_fare_eligible =
    is_common_clean
    and payment_type in (0, 1, 2)
    and fare_amount is not null
    and fare_amount >= 0

is_revenue_eligible =
    is_fare_eligible
    and total_amount is not null
    and total_amount >= 0

is_tip_eligible =
    is_revenue_eligible
    and tip_amount is not null
    and tip_amount >= 0

is_card_tip_eligible =
    is_tip_eligible
    and payment_type = 1
```

Tính theo thứ tự Common Gate → payment → fare → revenue → tip → card tip. Nếu các cột financial đều NULL nhưng row qua Common Gate, vẫn ở Silver Clean và các eligibility flags đều false. Không thay NULL bằng 0. Tạo `has_negative_amount`/column-level reason để điều tra; không quarantine chỉ vì amount âm.

#### Performance và special-zone flags

Tạo `is_distance_outlier`, `is_duration_outlier`, `is_speed_outlier` và `is_performance_eligible` theo versioned thresholds; performance outlier không phải core quarantine. `264` được flag `UNKNOWN`, `265` được flag `OUTSIDE_NYC`; cả hai vẫn nằm trong trip count nhưng không tham gia Top-N zone ranking. PU/DO NULL/unmatched vẫn quarantine.

#### Timezone/DST

| Layer | Timestamp policy |
|---|---|
| Raw | Giữ nguyên object, không sửa timestamp. |
| Bronze | Giữ typed source timestamp và provenance; không suy diễn timezone từ AWS Region. |
| Silver | Chuẩn hóa sang UTC sau khi source contract được xác minh; giữ local reporting date/hour theo `America/New_York`. |
| Gold/reporting | Dùng `pickup_date_local` và `pickup_hour_local`; Gold ngoài phạm vi build Phase 3. |

Dùng IANA timezone database, không cộng/trừ offset thủ công. Ngày 2025-03-09 có giờ local 02:00–02:59 không tồn tại; nếu source chứa timestamp trong khoảng đó, giữ source value, gắn `NONEXISTENT_DST_HOUR` và route theo approved time-error rule; không tạo timestamp giả hoặc tính hourly KPI. Nếu nguồn là local naive timestamp ở DST fall-back, không tự đoán offset cho giờ bị lặp.

Ví dụ Python minh họa timezone (không thay thế source-contract test):

```python
from zoneinfo import ZoneInfo

NY_TZ = ZoneInfo("America/New_York")
```

#### Schema evolution và lookup approval

| Change class | Ví dụ | Hành động |
|---|---|---|
| Compatible | Thêm nullable source column | Data Owner xác nhận; DE review mapping; chấp nhận có version. |
| Conditional | Precision/nullability change hoặc type widening | DE Lead + Data Architect đánh giá; cập nhật contract/model/test trước khi deploy. |
| Breaking | Drop column, incompatible type/meaning change | Block pipeline đến khi Business/Data Owner phê duyệt và contract version mới được phát hành. |

Data Owner sở hữu source change; DE Lead sở hữu impact assessment; Data Architect review type/architecture; Business Owner duyệt semantics; DQ Owner duyệt rule; Project Lead duyệt release. `taxi_zone_lookup` yêu cầu `location_id` non-null/unique. `265` là reference count hiện tại để cảnh báo/đối chiếu; count mới được chấp nhận qua reference-data review, không tự block chỉ vì đổi số lượng. Join không được làm tăng số Fact rows.

### 8.5 SQL mẫu để phân loại

Đây là mẫu minh họa, cần điều chỉnh cột/casing theo source schema đã kiểm chứng và các rule đã duyệt:

```sql
with scoped as (
    select *,
           cast(pickup_datetime as date) as pickup_date,
           cast(trip_distance_mile * 1.609344 as decimal(12, 4))
               as trip_distance_km,
           date_diff('second', pickup_datetime, dropoff_datetime) / 60.0
               as trip_duration_min
    from {{ ref('bronze_yellow_trips') }}
    where source_file_month = '{{ var("source_month") }}'
),
evaluated as (
    select *,
        case
            when pickup_datetime is null then 'SCOPE_NULL'
            when pickup_datetime < timestamp '2025-03-01 00:00:00'
              or pickup_datetime >= timestamp '2025-06-01 00:00:00'
                then 'SCOPE_OUT'
            when trip_distance_mile is null or trip_distance_mile <= 0
                then 'DIST_INVALID'
            when dropoff_datetime is null or dropoff_datetime <= pickup_datetime
                then 'TIME_INVALID'
        end as dq_primary_candidate
    from scoped
)
select *
from evaluated
```

`CASE` trên chỉ minh họa cách viết; nó chưa tính đủ mọi rule và chỉ trả một candidate reason. Model thật cần trả toàn bộ rule IDs/flags theo DEC-04 và dùng explicit start/end variables, không hard-code dates lặp lại. Chỉ triển khai timezone conversion sau khi xác minh semantics/cột source.

### 8.6 Hive dbt model config và incremental behavior

Hai Silver model dùng Hive Parquet, location riêng kết thúc bằng `/data/`, clean partition theo `pickup_date`, quarantine partition theo `source_file_month`. Athena tự sinh tên file trong từng partition; không rename object thủ công. `data/` chỉ chứa Parquet partition data. Table/schema/partition metadata nằm trong Glue Catalog, còn M1/M2 và run evidence nằm ngoài data dưới `artifacts/`.

Ví dụ mục tiêu cho model clean:

```sql
{{ config(
    materialized='incremental',
    external_location='s3://<bucket>/sandbox/<user>/silver/silver_trips/data/',
    table_type='hive',
    format='parquet',
    incremental_strategy='append',
    partitioned_by=['pickup_date'],
    on_schema_change='fail'
) }}

select *
from {{ ref('int_trips_dq') }}
where dq_status = 'CORE_CLEAN'
```

`trip_id` được tạo từ key người dùng xác nhận cho DEV, không từ `row_number()`. `trip_id_rank` dùng toàn bộ remaining source fields làm deterministic tie-breaker. Trước khi chạy, xác nhận Glue `LOCATION` của cả hai model trỏ đúng personal `data/` prefixes, schema là `nyc_taxi_sandbox`, và workgroup là `phase3_dev` với client-side settings không bị override. Runner kiểm tra batch ID và checksums đã tồn tại trước append: cùng checksum thì model phát ra zero rows; checksum khác thì dbt dừng để yêu cầu explicit backfill. Đây là idempotent retry cho cùng source/rule baseline, không phải cơ chế tự thay thế dữ liệu lịch sử khi rule đổi. Không dùng `--full-refresh` trên production.

## 9. Publish gate, rerun và M2 reconciliation

### 9.1 Gate trước khi publish

`publish_gate` phải kiểm tra tối thiểu:

- work relation chỉ chứa đúng batch đang chạy, không có rows của run cũ;
- row count > 0, expected source count/partition range hợp lệ;
- `trip_id` unique; zone joins không tăng row count;
- mọi row thuộc đúng một terminal disposition; không có row bị bỏ im lặng;
- quarantine rate theo DEC-01: denominator là in-scope raw rows; numerator là unique DQ-quarantine rows; scope-out không nằm trong numerator; `<=5%` PASS, `>5% và <10%` WARNING, `>=10%` BLOCK;
- đủ metadata, rule version, source checksum;
- kiểm tra rows/sums trước khi commit.

Ngưỡng `5%/10%` là design baseline của BRD đề xuất v1.1. Dùng để kiểm thử DEV; QAS/PRD phải có DQ Owner + Project Lead sign-off. Khi block, không commit/publish Silver batch và không tạo M2 SUCCESS. WARNING cho phép tiếp tục theo DEV design nhưng phải phát ra alert và lưu metrics.

### 9.2 Idempotency / retry

1. Batch ID ổn định: `hist_2025-03` hoặc `daily_2025-05-01`.
2. `M1` so fingerprint với lần trước. Thay đổi nguồn cùng key nhưng checksum khác phải dừng và yêu cầu xác minh; không tự động `--force`.
3. Mỗi dbt run có invocation ID; data idempotency dựa batch + source checksums. Run ID chỉ phục vụ lineage, không phải khóa chống duplicate.
4. Chạy `max_active_runs=1` cho dataset trong giai đoạn đầu; một work table không được hai batch ghi đồng thời.
5. Retry lỗi transient API/query có giới hạn; không retry lỗi schema, DQ threshold hoặc permission bằng vô hạn.
6. Rerun một batch với checksums giống nhau phải không thêm rows. Runner đối chiếu checksum trên target batch trước khi tạo append.
7. Nếu Silver commit thành công nhưng Quarantine/M2 fail, batch là incomplete. Không báo SUCCESS; sửa state/replay an toàn, không xóa table/prefix rộng.
8. Thay rule/logic làm đổi phân loại phải bump `dq_rule_version`, tạo backfill plan và chạy lại các batch liên quan; không ghi đè lịch sử mà thiếu audit trail.

### 9.3 Reconciliation contract

Thống nhất population trước khi so số. Baseline design v1.1 phân biệt:

```text
total_raw_count = 12,707,655                 # audited M1 snapshot
pickup_outside_global_scope_count = 35
global_pickup_scope_count = 12,707,620
silver_clean_count = 12,253,105              # all three monthly batches
dq_quarantine_unique_count = 454,515
scope_excluded_count = 35
quarantine_table_count = 454,550             # DQ quarantine + scope exclusions
```

Runtime luôn tính metrics từ nguồn. Dùng các population sau:

```text
raw_all_count =
    silver_clean_count
  + quarantine_table_count
  + other_explicit_terminal_count

in_scope_raw_count =
    clean_in_scope_count
  + dq_quarantine_unique_count
  + other_in_scope_terminal_count
```

Nếu scope-out records được lưu trong cùng Quarantine table, chúng vẫn là một terminal disposition nhưng phải được phân loại riêng bằng `dq_scope_reason`; không cộng `scope_out_count` thêm lần nữa vào `raw_all`. Nếu scope-out không nằm trong Quarantine table, thêm `scope_out_count` vào phương trình thay cho phần tương ứng trong `quarantine_table_count`. Cũng kiểm tra riêng global pickup scope và source-month mismatches. Per-batch compare đúng cùng object/window.

Quarantine rate dùng `dq_quarantine_unique_count / in_scope_raw_count`, không dùng tổng `rule_violation_count`; intentional scope exclusions không làm tăng tỷ lệ DQ.

Với các tổng tiền, so sánh cùng population, cùng cột, cùng rounding/null rules. Required variance phải là 0 theo acceptance contract; nếu không thể so sánh vì NULL/missing components thì ghi riêng `components_incomplete`, không biến thành 0 giả.

Ví dụ SQL kiểm tra batch (điều chỉnh table/database theo DEV relation đã xác nhận):

```sql
select
    source_file_month,
    count(*) as rows,
    count_if(is_common_clean) as clean_rows,
    count_if(not is_common_clean) as rejected_rows,
    count_if(dq_rule_ids is null or dq_rule_ids = '') as reject_without_reason
from nyc_taxi_sandbox.nhat_huy__int_trips_dq
where batch_id = 'hist_2025-03'
group by 1;
```

Kiểm tra lookup fan-out:

```sql
select
    (select count(*) from nyc_taxi_sandbox.nhat_huy__int_trips_dq
      where batch_id = 'hist_2025-03') as before_join,
    (select count(*) from nyc_taxi_sandbox.nhat_huy__silver_trips
      where batch_id = 'hist_2025-03') as published_clean;
```

Thêm tests thực sự cho row count disposition, primary reason non-null, duplicate `trip_id`, amounts, partition date và zone join. SQL chỉ là template.

### 9.4 M2 contract

M2 đặt ở:

```text
sandbox/nhat-huy/artifacts/manifests/m2/batch_id=<id>/run_id=<dbt-invocation-id>/M2_silver_manifest.json
```

M2 tối thiểu:

```json
{
  "manifest_type": "M2_SILVER_EXECUTION",
  "manifest_version": "1.0",
  "batch_id": "hist_2025-03",
  "airflow_run_id": null,
  "source_month": "2025-03",
  "dq_rule_version": "DQ_RULE_CATALOG_V1.1",
  "schema_version": "<approved-schema-version>",
  "source_sha256": "<M1-sha256>",
  "raw_all_count": 0,
  "in_scope_raw_count": 0,
  "out_of_scope_count": 0,
  "source_month_mismatch_count": 0,
  "silver_clean_count": 0,
  "quarantine_table_count": 0,
  "dq_quarantine_unique_count": 0,
  "rule_violation_counts": {},
  "quarantine_rate_pct": null,
  "gate_status": "NOT_EVALUATED",
  "other_terminal_count": 0,
  "pipeline_run_id": "<dbt-invocation-id>",
  "query_ids": [],
  "table_locations": {},
  "dbt_test_status": "PASS",
  "reconciliation_variance": {},
  "status": "FAILED",
  "created_at_utc": "<ISO-8601>"
}
```

M2 được tạo bởi `scripts/m2_publish.py` sau khi publish gate test và Silver tests đều pass. Script kiểm tra M1 checksums/row count, gate, clean/quarantine totals, in-scope disposition variance và Glue locations. Chỉ publish `SUCCESS` nếu các check đạt. M2 ghi dbt invocation ID và Athena query IDs; Airflow run ID là null cho tới khi orchestration được triển khai. Mỗi lần chạy ghi một object theo run ID để giữ lịch sử, không ghi đè M2 cũ. M2 lưu tại personal prefix, không nằm trong `data/`.

## 10. Chạy local từng bước (DEV)

### 10.1 Cài và kiểm tra dbt

Không cài vào Python hệ thống. Repo hiện có virtualenv đã cài `dbt-core==1.8.7` và `dbt-athena-community==1.8.4`; `profiles.yml` local đã cấu hình `phase3_dev` và gitignored. Không cần chép profile mẫu hoặc cài lại dependencies:

```powershell
Set-Location .\dbt_project
..\.venv\Scripts\dbt.exe debug --profiles-dir . --target dev
..\.venv\Scripts\dbt.exe parse --profiles-dir . --target dev
..\.venv\Scripts\dbt.exe ls --profiles-dir . --target dev
```

`dbt debug` phải xác nhận account `539524425313`, region `ap-southeast-1`, workgroup `phase3_dev`, schema `nyc_taxi_sandbox` và output trong personal sandbox. Dừng nếu identity/path khác.

### 10.2 Test offline và model validation

```powershell
Set-Location ..
..\.venv\Scripts\python.exe -m pytest -q .\dbt_project\tests .\scripts\tests
```

Các Python tests chạy offline. dbt data tests và Athena queries cần AWS credentials và phải chạy sau khi `dbt debug` xác nhận profile/workgroup/output.

### 10.3 Chạy một batch đầu tiên

Chỉ sau khi M1/schema gate và target path được review:

```powershell
Set-Location .\dbt_project
..\.venv\Scripts\dbt.exe run --select int_trips_dq int_publish_gate `
  --vars "{'batch_id': 'hist_2025-03', 'source_month': '2025-03'}" `
  --profiles-dir . --target dev --threads 1
..\.venv\Scripts\dbt.exe show --select int_publish_gate --profiles-dir . --target dev
# Continue only if the gate allows publishing:
..\.venv\Scripts\dbt.exe run --select silver_trips silver_trips_quarantine `
  --vars "{'source_month': '2025-03', 'batch_id': 'hist_2025-03', 'source_checksum': '<M1_YELLOW_SHA256>', 'zone_lookup_checksum': '<M1_ZONE_SHA256>', 'schema_version': 'DEV_RAW_CATALOG_V1'}" `
  --profiles-dir . --target dev --threads 1
..\.venv\Scripts\dbt.exe test `
  --vars "{'source_month': '2025-03', 'batch_id': 'hist_2025-03', 'source_checksum': '<M1_YELLOW_SHA256>', 'zone_lookup_checksum': '<M1_ZONE_SHA256>', 'schema_version': 'DEV_RAW_CATALOG_V1'}" `
  --profiles-dir . --target dev --threads 1
```

Thay placeholder SHA-256 bằng giá trị chính xác từ M1 cho batch tương ứng. Với DEV đã có dữ liệu, dùng runner tuần tự và bỏ `-Rebuild` để guard idempotency chạy; chỉ dùng `-Rebuild` cho bootstrap được duyệt khi output table/prefix đang trống. Chưa có evidence Airflow trong scope này. Không dùng `make dbt-dev` hoặc `make sync-artifacts` trong workflow Phase 3 này.

## 11. Airflow DAG, Docker và EC2

### 11.1 Task graph

```text
plan_batch
  >> m1_landing
  >> schema_gate
  >> dbt_bronze
  >> dbt_dq_classify
  >> publish_gate
  >> dbt_publish_silver
  >> dbt_test_silver
  >> reconcile_m2
```

Nguyên tắc DAG:

- `schedule=None` khi chạy backfill lịch sử; truyền `dag_run.conf` đã validate.
- DAG id ổn định, `catchup=False`, `max_active_runs=1`; execution timeout và retry rõ ràng.
- Không chạy shell command tạo từ unvalidated user input. Validate `mode`, month/date và khoảng `[start,end)` bằng code.
- Failure tại bất kỳ gate nào làm downstream publish/M2 SUCCESS bị skip.
- Task log gồm batch_id, run_id, query ID, checksum prefix, counts và status; không dump credentials hoặc raw PII.
- Dùng `BashOperator`/PythonOperator phù hợp phiên bản Airflow hiện có; test DAG import trong container.

### 11.2 Trigger backfill bằng Airflow

Trong EC2 project directory:

```bash
cd infra
docker compose config --services
docker compose up -d
docker compose ps
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags list
```

Trigger trước một tháng:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger nyc_taxi_phase3_silver \
  --conf '{"mode":"month","month":"2025-03"}'
```

Trigger daily batch:

```bash
docker compose exec -T airflow-scheduler airflow dags trigger nyc_taxi_phase3_silver \
  --conf '{"mode":"date","date":"2025-05-01"}'
```

Run tháng 03 và review đầy đủ trước 04; sau khi hai tháng đạt, chạy tháng 05 theo 31 ngày có kiểm soát. Không chạy toàn bộ 33 batch song song trên một EC2/DAG dùng work relation chung.

### 11.3 Daily schedule manifest-driven (DEC-10)

Tách **33 historical batches** khỏi **future daily ingestion**. Các file 2025 hiện là lịch sử; không suy luận rằng TLC đang phát file hàng ngày. Raw hiện tại vẫn read-only và theo layout đã chỉ định ở §1.2. Không chuyển hoặc đổi tên Raw. Chỉ khi Data Owner công bố source contract mới thì mới chốt object pattern; một layout `raw/.../daily/year=YYYY/month=MM/day=DD/` hoặc tên `yellow_tripdata_YYYY-MM-DD.parquet` chỉ là đề xuất cho nguồn tương lai, không phải thao tác pipeline và không thay đổi Raw đang dùng.

Manifest/ledger lưu dưới `sandbox/nhat-huy/artifacts/` (M1/M2), không tạo `metadata/` hoặc `control/` ở root bucket. Mỗi file cần track `source_file_name`, `source_file_date`, `ingestion_timestamp`, `file_size`, `row_count`, `source_checksum`, `schema_version`, `pipeline_run_id`, status và lần xử lý gần nhất.

SLA vận hành **đề xuất**: kiểm tra expected file lúc 07:00 ICT; poll/retry mỗi 30 phút trong cửa sổ SLA do Data Owner chốt; process sau khi object sẵn sàng và qua file/schema checks. Gold refresh không thuộc Phase 3.

| Tình huống | Trạng thái / hành động |
|---|---|
| File đến đúng hạn, mới, đọc được | M1 → schema gate → DQ/Silver flow. |
| Chưa có file nhưng còn trong SLA | `WAITING_FOR_FILE`; retry theo lịch, chưa tạo batch SUCCESS. |
| Quá SLA vẫn thiếu | `FAILED` + `MISSING_FILE` alert; không tạo dữ liệu giả. |
| Đã xử lý, checksum không đổi | `SKIPPED_DUPLICATE`; không ghi thêm rows. |
| Cùng tên file nhưng checksum khác | `BLOCKED`; cần xác minh và phê duyệt reprocessing. |
| Schema không tương thích | `BLOCKED`; yêu cầu schema review. |
| File không đọc được/corrupt | `FAILED`; lưu lý do, không publish. |
| File đến trễ | Tiếp tục qua pipeline sau khi xác minh; giữ source date và arrival timestamp. |

Idempotency ledger nằm trong manifest/control artifact dưới sandbox cá nhân:

```text
source_file_name
source_file_date
source_checksum
schema_version
row_count
status
first_ingested_at
last_processed_at
pipeline_run_id
```

File đã xử lý và checksum không đổi thì skip. File cùng tên nhưng checksum mới thì block, không overwrite data đã publish. Reprocessing cần batch/version mới, approval và reconciliation. `TR-034` chỉ hoàn tất sau khi schedule, scheduler heartbeat, missed-run alert, retry, missing-file handling và EC2 start/stop behavior được kiểm chứng.

### 11.4 Quản lý logs/artifacts

Airflow logs nằm trên persistent Docker volume/EBS; đặt log retention/rotation. Copy `run_results.json`, M1/M2 và logs được chọn vào:

```text
sandbox/nhat-huy/artifacts/logs/batch_id=<id>/
```

Ghi thêm Git SHA, dbt invocation ID, Airflow run ID khi có, Athena query IDs và Glue table locations. Không sync repo với `--delete` vào bất kỳ prefix nào. Cleanup chỉ trên exact work batch path, sau khi xác nhận không còn query/task sử dụng.

## 12. Trình tự nghiệm thu và promote

| Gate | Việc chạy | Điều kiện đạt |
|---|---|---|
| G0 — design | Review DEC v1.1 ở §0.2, TR014–023; có thể tiếp tục DEV với baseline được ghi rõ | QAS/PRD cần sign-off threshold, location, finance, timezone/source contract, schema policy, IAM, naming và TR023. |
| G1 — source | list Raw, checksum/row count/schema, lookup gate | M1 đầy đủ; file/schema đúng; Raw không bị ghi. |
| G2 — Bronze | dbt views + schema tests | Cột/kiểu khớp mapping; lineage có; không lọc/đổi units; không S3 data ngoài sandbox. |
| G3 — DQ DEV | unit/offline tests + 1 batch Athena | Mọi rule có test; quarantine reasons; query scans trong limit. |
| G4 — idempotency | chạy lại cùng batch và so kết quả | Không tăng duplicate; counts và sums giống; M1 fingerprint giống; snapshots có audit. |
| G5 — batch coverage | `hist_2025-03`, `hist_2025-04`, then `daily_2025-05-01` through `daily_2025-05-31` (33 total runs). The old `hist_2025-05` batch is superseded after its exact canonical data is retired. | Every batch has M1, 31/31 dbt tests, zero per-batch reconciliation variance and successful M2. Sum of the 31 daily May raw counts equals 4,591,845. |
| G6 — reconciliation | row, monetary sums, rule counts | Variance = 0 theo accepted population; M2 SUCCESS chỉ ở cuối. |
| G7 — operations | Docker restart, task failure, EC2 restart/stop-start, alert | Recovery và daily schedule tested; secrets/logging/network review hoàn tất. |
| G8 — release | PR review, merge, QAS/production path (nếu được duyệt) | Không chạy production từ DEV profile; Data Owner sign-off và immutable evidence. |

M1 và runtime counts được đối chiếu cho cả ba file; combined disposition khớp `12,707,655` raw records. Kết quả chính xác theo batch được ghi tại §0.1. Không hard-code counts vào DAG; nếu dữ liệu/rules thay đổi, phân loại population và rule counts trước, không “sửa cho khớp” bằng filter không có trong spec.

### 12.1 Acceptance Criteria — DEC v1.1

| Test ID | Acceptance criteria | Expected result |
|---|---|---|
| AC-01 | Quarantine rate `<= 5%` | PASS |
| AC-02 | Quarantine rate `> 5%` và `< 10%` | WARNING + alert; DEV design tiếp tục |
| AC-03 | Quarantine rate `>= 10%` | BLOCK; không publish Silver/Gold |
| AC-04 | Pickup/Dropoff LocationID NULL hoặc unmatched lookup | Quarantine, full reason codes |
| AC-05 | LocationID 264/265 | Giữ Silver, special flag/type; loại khỏi Top-N zone ranking |
| AC-06 | Financial NULL | Giữ Silver; KPI eligibility false theo từng metric; NULL không đổi thành 0 |
| AC-07 | Một row vi phạm nhiều core rules | Một unique quarantine row, nhiều reason codes, primary theo priority |
| AC-08 | Rule violation counts | Đếm riêng từng rule; tổng có thể lớn hơn unique quarantine rows |
| AC-09 | Performance outlier | Giữ Silver; loại khỏi performance KPI; không quarantine chỉ vì outlier |
| AC-10 | Raw reconciliation | Total Raw = Clean + toàn bộ terminal quarantine/disposition, không đếm disposition hai lần |
| AC-11 | Timezone/DST | Business date theo `America/New_York`; source semantics đã xác minh; không tự đoán DST offset |
| AC-12 | Breaking schema change | Block pipeline đến khi approval + schema contract version mới |
| AC-13 | Lookup duplicate/null key | Block lookup join; không phát hành Silver |
| AC-14 | Missing daily file | `WAITING_FOR_FILE` trong SLA; sau SLA `MISSING_FILE` alert; không tạo dữ liệu giả |
| AC-15 | Rerun cùng file/checksum | Skip hoặc idempotent update; không nhân đôi rows |

### 12.2 DEV/QAS/PRD readiness

| Workstream | DEV | QAS | PRD |
|---|---|---|---|
| S3 source/M1 | Có, chỉ đọc Raw và ghi artifacts cá nhân | Sau source/schema validation | Sau sign-off |
| Bronze | Có | Sau tests và review | Sau sign-off |
| Silver Common Gate | Có theo DEC v1.1 | Sau DQ approval | Sau DQ approval |
| Quarantine | Có theo policy v1.1 | Sau threshold/location approval | Sau sign-off |
| Financial eligibility | Có | Sau TR-008 review | Sau sign-off |
| Performance flags | Có | Sau TR-009 re-profile/review | Sau sign-off |
| Gold/BI | Interface có thể chuẩn bị; không deploy trong Phase 3 | Cần requirements/reporting sign-off (TR-011 hoặc thay thế) | Cần acceptance |
| Daily ingestion | Có thể mô phỏng manifest | Cần source contract + SLA | Cần source contract + operational sign-off |

Đây là readiness proposal, không thay thế backlog status hoặc reviewer sign-off.

### 12.3 Checklist cập nhật BRD v1.1

`Pasted text #1` đề xuất hợp nhất các quyết định vào một bản BRD v1.1 thay vì sửa rời rạc. BRD gốc không nằm trong repo hiện tại, nên guide này ghi lại các chương cần cập nhật để BA/Project Lead áp dụng vào nguồn chính thức:

1. **Scope & Processing Schedule:** Total Raw vs global pickup scope; lịch historical và future daily.
2. **Business Rules:** common gate, scope exclusions, location handling, financial eligibility, performance outlier policy, reason precedence.
3. **Source-to-Silver Mapping:** source timestamp semantics, units, schema version, lineage.
4. **DQ Rule Catalog & Evidence:** rule IDs, priority, threshold, `dq_rule_version`, profiling snapshot/version.
5. **Gold & Reporting Requirements:** 264/265 handling, Top-N exclusion, KPI-specific eligibility; chỉ hoàn tất sau reporting requirements được chốt.
6. **Testing & Acceptance:** AC-01…AC-15, populations, numerator/denominator và missing/duplicate-file behavior.
7. **Decision Register & Sign-off:** owner, approver, decision date, effective version, DEV/QAS/PRD scope.

Thêm các lineage/control fields vào contract: `dq_rule_version`, `schema_version`, `pipeline_run_id`, `source_checksum`, `dq_primary_reason`, `dq_reason_codes`, `dq_rule_count`, `dq_status`, `is_fare_eligible`, `is_revenue_eligible`, `is_tip_eligible`, `is_card_tip_eligible`, `is_distance_outlier`, `is_duration_outlier`, `is_speed_outlier`, `is_performance_eligible`.

Không coi bản guide hoặc pasted proposal là bản BRD đã ký duyệt. Người có quyền phải cập nhật BRD chính thức và lưu sign-off trước QAS/PRD.

## 13. Chi phí, hiệu năng và vận hành

### 13.1 Các nguồn chi phí cần theo dõi

- **EC2:** instance hours, CPU surplus cho burstable unlimited, EBS, public IPv4 nếu có, snapshots, monitoring. Stop máy giảm compute nhưng scheduler không hoạt động.
- **Athena:** bytes scanned/query; query thử lặp lại và test có thể tốn nhiều hơn production batch. Workgroup scan limit và partition/filter giảm rủi ro.
- **S3:** data storage, requests, lifecycle, versioning, query results, logs, transfer và KMS request.
- **Docker/Airflow:** không có managed-service fee riêng trong mô hình này nhưng tốn EC2/EBS và công vận hành, backups, patching, alerting.

Dùng [AWS Pricing Calculator](https://calculator.aws/) theo Region `ap-southeast-1`, [EC2 pricing](https://aws.amazon.com/ec2/pricing/), [Athena pricing](https://aws.amazon.com/athena/pricing/) và [S3 pricing](https://aws.amazon.com/s3/pricing/) tại thời điểm triển khai. Bật AWS Budget alerts theo TR-006 đã duyệt; không dùng bảng giá bên thứ ba/đơn giá lịch sử làm ngân sách đã xác nhận.

### 13.2 Health checks

- Airflow scheduler heartbeat, DAG import errors, queue/running/failed tasks.
- EC2 status checks, CPU, memory (CloudWatch Agent nếu được duyệt), disk usage, EBS saturation.
- Athena failed queries, bytes scanned, query duration, throttling.
- S3 AccessDenied, object counts/size và write prefixes.
- M1/M2 state; SUCCESS gap; batch stale/late.
- Hive partition count/file count và Glue location; compaction chỉ sau khi có thiết kế và kiểm thử riêng.

### 13.3 Hive maintenance

Hive không có Iceberg snapshot log/metadata directory. Theo dõi số partition và file count theo batch; không tạo metadata file bên trong Parquet table location. Chỉ compact hoặc xóa object theo quy trình riêng sau khi kiểm tra Glue partitions, query đang chạy và M2 evidence.

## 14. Troubleshooting theo triệu chứng

| Triệu chứng | Kiểm tra trước | Hành động an toàn |
|---|---|---|
| `AccessDenied` S3 | `get-caller-identity`, bucket policy, role, prefix ARN, KMS key | Dừng; xác định đúng action/resource thiếu. Không cấp `s3:*`/bucket-wide write để “fix nhanh”. |
| Athena query output AccessDenied | Workgroup result path, `athena-results` ACL/policy/KMS | Dùng prefix được cấp; không đổi workgroup dùng chung tùy tiện. |
| `COLUMN_NOT_FOUND`/`TYPE_MISMATCH` | `SHOW CREATE TABLE`, `SHOW COLUMNS`, Parquet schema, casing | Sửa source mapping sau review; không cast NULL/default để che missing column. |
| Query không thấy `$path` | Athena dialect/hidden column syntax, source relation | Smoke-test query trên workgroup; cập nhật macro/SQL theo adapter. |
| dbt ghi sai location | `SHOW CREATE TABLE`, Glue StorageDescriptor Location, model config, profile, workgroup | Ngừng chạy, không xóa. Chỉ sửa path sau khi chứng minh target sẽ nằm trong personal prefix. |
| Hive append tạo duplicate | Batch ID, checksums, `phase3_batch_already_loaded`, concurrent dbt runs | Dừng concurrent writes; cùng checksum rerun phải no-op; checksum khác cần backfill approval. |
| Duplicate rows sau rerun | batch ID, source checksums, partition filter, concurrent runs | Dừng concurrent writes; xác minh checksum guard; backfill chỉ theo phê duyệt. |
| Schema gate fail | M1 schema fingerprint, columns/types, approved evolution | Dừng publish; mở change review, bump rule/schema version khi được duyệt. |
| Quarantine vượt threshold | Per-rule counts, multi-rule overlap, scope population, source month | Dừng publish; không nới threshold tự động; xác minh BA rule/profile. |
| EC2 Docker không thấy role | IMDSv2 required, hop limit, network metadata, boto3 credential chain | Kiểm tra hop limit 2 và identity bên trong container; không dùng static credentials thay thế. |
| Airflow UI không truy cập | container health, localhost bind, tunnel, SG ingress | Dùng tunnel/SSM; không mở `8080` public. |
| Airflow lịch không chạy | scheduler heartbeat, EC2 state, timezone, DAG pause, start/stop workflow | Khôi phục scheduler; chạy missed batch có batch_id idempotent và M2. |
| EC2 bị OOM | `docker stats`, memory/disk, logs | Giảm concurrency/threads, đo lại hoặc right-size theo TR-016; không chạy dataframe/large data trong RAM EC2. |

## 15. Runbook trước mỗi lần chạy

```text
[ ] Confirm AWS account, Region, caller identity, approved role.
[ ] Confirm DBT_TARGET=dev; never pass --target prod.
[ ] Confirm source keys are under raw/ and task is read-only there.
[ ] Confirm LAKE_ROOT is exactly sandbox/nhat-huy/.
[ ] Confirm Athena result location and workgroup.
[ ] Confirm current batch ID/window and source checksum.
[ ] Confirm no active run writes the same work/table.
[ ] Confirm code SHA, dbt profile/project, schema_version and dq_rule_version.
[ ] Confirm quota/scan limit, EC2 health, Docker services and scheduler.
[ ] After run: tests pass, reconciliation variance zero, M2 state correct.
[ ] Review S3 writes and Athena table LOCATIONs before accepting output.
```

## 16. Tài liệu tham khảo

- [Amazon Athena CTAS considerations](https://docs.aws.amazon.com/athena/latest/ug/ctas-considerations-limitations.html)
- [Amazon Athena Hive tables](https://docs.aws.amazon.com/athena/latest/ug/creating-tables.html)
- [Athena access to S3 permissions](https://docs.aws.amazon.com/athena/latest/ug/s3-permissions.html)
- [dbt Athena setup](https://docs.getdbt.com/docs/core/connect-data-platform/athena-setup)
- [dbt Athena model/table configuration](https://docs.getdbt.com/reference/resource-configs/athena-configs)
- [S3 access control](https://docs.aws.amazon.com/AmazonS3/latest/userguide/access-management.html)
- [S3 monitoring/logging](https://docs.aws.amazon.com/AmazonS3/latest/userguide/monitoring-overview.html)
- [EC2 instance role credentials](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instance-metadata-security-credentials.html)
- [Airflow Docker Compose quick-start](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html) — quick-start is not a production security baseline.




