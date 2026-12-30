# Mô hình dữ liệu mô phỏng (mục 2.1)

Bộ dữ liệu mô phỏng nghiệp vụ tài chính gồm ba nhóm: **khách hàng**, **tài khoản/khoản vay** và **giao dịch**. Dữ liệu không lấy từ khách hàng thật. Các trường định danh (mã khách hàng, mã tài khoản) được dùng làm khóa liên kết xuyên suốt các lớp Bronze, Silver và Gold.

## Sơ đồ quan hệ (ERD)

```mermaid
erDiagram
    CUSTOMER ||--o{ ACCOUNT : "sở hữu"
    ACCOUNT ||--o{ TRANSACTION : "phát sinh"

    CUSTOMER {
        string customer_id PK
        string full_name "PII"
        string national_id "PII - CMND/CCCD"
        date date_of_birth
        string gender
        string phone "PII"
        string address "PII"
        string segment
        timestamp created_at
        timestamp updated_at
        boolean is_deleted
    }
    ACCOUNT {
        string account_id PK
        string customer_id FK
        string account_number "PII"
        string account_type "deposit | loan"
        date open_date
        string status "active | closed"
        decimal principal_amount
        decimal interest_rate
        string currency
        timestamp updated_at
    }
    TRANSACTION {
        string txn_id PK
        string account_id FK
        timestamp txn_ts
        string txn_type
        decimal amount
        string currency
        string channel
        string description
    }
```

## Từ điển dữ liệu

### 1. `customer` (khách hàng)

| Cột | Kiểu | Khóa | Bắt buộc | PII | Mô tả |
|---|---|---|---|---|---|
| `customer_id` | string | PK | có | không | Mã khách hàng mô phỏng, dạng `C` + 8 chữ số |
| `full_name` | string | | có | có | Họ tên |
| `national_id` | string | | có | có | Số CMND/CCCD mô phỏng (9 hoặc 12 chữ số) |
| `date_of_birth` | date | | có | không | Ngày sinh |
| `gender` | string | | không | không | `M`, `F`, `O` |
| `phone` | string | | có | có | Số điện thoại mô phỏng (10 chữ số, bắt đầu bằng 0) |
| `address` | string | | không | có | Địa chỉ |
| `segment` | string | | có | không | `retail`, `sme`, `corporate` |
| `created_at` | timestamp | | có | không | Thời điểm tạo |
| `updated_at` | timestamp | | có | không | Thời điểm cập nhật gần nhất |
| `is_deleted` | boolean | | có | không | Cờ xóa logic, đặt `true` khi có yêu cầu xóa (mục 2.5.4) |

### 2. `account` (tài khoản và khoản vay)

| Cột | Kiểu | Khóa | Bắt buộc | PII | Mô tả |
|---|---|---|---|---|---|
| `account_id` | string | PK | có | không | Mã tài khoản mô phỏng, dạng `A` + 10 chữ số |
| `customer_id` | string | FK → `customer.customer_id` | có | không | Chủ tài khoản |
| `account_number` | string | | có | có | Số tài khoản hiển thị cho người dùng |
| `account_type` | string | | có | không | `deposit` (tiền gửi) hoặc `loan` (khoản vay) |
| `open_date` | date | | có | không | Ngày mở |
| `status` | string | | có | không | `active` hoặc `closed` |
| `principal_amount` | decimal(18,2) | | có | không | Số dư gốc (tiền gửi hoặc dư nợ gốc) |
| `interest_rate` | decimal(7,4) | | có | không | Lãi suất năm, tính bằng tỷ lệ (ví dụ 0,0850 = 8,5%) |
| `currency` | string | | có | không | Mặc định `VND` |
| `updated_at` | timestamp | | có | không | Thời điểm cập nhật gần nhất |

### 3. `transaction` (giao dịch)

| Cột | Kiểu | Khóa | Bắt buộc | PII | Mô tả |
|---|---|---|---|---|---|
| `txn_id` | string | PK | có | không | Mã giao dịch, duy nhất trên toàn bộ dữ liệu |
| `account_id` | string | FK → `account.account_id` | có | không | Tài khoản phát sinh giao dịch |
| `txn_ts` | timestamp | | có | không | Thời điểm giao dịch |
| `txn_type` | string | | có | không | `deposit`, `withdrawal`, `transfer`, `loan_disbursement`, `loan_repayment`, `interest_income`, `interest_expense` |
| `amount` | decimal(18,2) | | có | không | Số tiền, luôn dương; chiều được xác định bởi `txn_type` |
| `currency` | string | | có | không | Mặc định `VND` |
| `channel` | string | | không | không | `branch`, `mobile`, `internet`, `atm` |
| `description` | string | | không | không | Nội dung giao dịch |

## Khóa và quan hệ

- `customer.customer_id` là khóa chính; một khách hàng có nhiều tài khoản (1-n).
- `account.account_id` là khóa chính; mỗi tài khoản thuộc đúng một khách hàng (`customer_id`).
- `transaction.txn_id` là khóa chính; mỗi giao dịch thuộc đúng một tài khoản (`account_id`).
- Khóa liên kết dùng xuyên suốt pipeline: `customer_id` nối khách hàng với tài khoản, `account_id` nối tài khoản với giao dịch.

## Quy tắc chất lượng ở lớp Silver (mục 3.2)

Quy tắc được định nghĩa trong `jobs/silver_rules.py` và áp dụng theo thứ tự:

1. **Loại trùng** theo khóa chính. Bản được giữ: ưu tiên bản **hợp lệ**, sau đó bản có `updated_at` mới nhất (với `transaction` là `ingest_ts`). Các bản còn lại mang mã `duplicate:<khóa>`, kèm lỗi riêng của chính bản đó nếu có. Như vậy Silver nhận phiên bản hợp lệ mới nhất trong batch; khi các bản trùng khác nội dung (một sạch, một lỗi), bản sạch không bị mất (sửa ở mục 5.3).
2. **Bắt buộc:** cột ở cột "Bắt buộc = có" không được rỗng, mã `null:<cột>`.
3. **Định dạng:** kiểm tra bằng regex trước khi ép kiểu, mã `format:<cột>`.
4. **Miền giá trị:** cột liệt kê giá trị phải thuộc tập cho trước, mã `domain:<cột>`.
5. **Khoảng giá trị:** số tiền không âm, lãi suất trong [0, 1], mã `range:<cột>`.

| Bảng | Định dạng | Miền giá trị | Khoảng |
|---|---|---|---|
| customer | `customer_id` = `C`+8 số; `national_id` 9 hoặc 12 số; `phone` 10 số bắt đầu 0; ngày `yyyy-MM-dd`; thời điểm `yyyy-MM-dd HH:mm:ss` | `gender` ∈ {M, F, O}; `segment` ∈ {retail, sme, corporate}; `is_deleted` ∈ {true, false} | |
| account | `account_id` = `A`+10 số; `account_number` 10 số; số thập phân cho `principal_amount`, `interest_rate`; `currency` 3 chữ in hoa | `account_type` ∈ {deposit, loan}; `status` ∈ {active, closed} | `principal_amount` ≥ 0; `interest_rate` ∈ [0, 1] |
| transaction | `txn_id` = `T`+12 số; `txn_ts` = `yyyy-MM-dd HH:mm:ss`; `amount` là số thập phân | `txn_type` ∈ 7 loại ở trên; `channel` ∈ {branch, mobile, internet, atm} | `amount` ≥ 0 |

Dòng vi phạm ít nhất một quy tắc được chuyển vào `silver/<quy mô>/quarantine/<bảng>`, giữ nguyên giá trị gốc dạng chuỗi kèm mảng mã lỗi `dq_reasons`. Mỗi dòng lỗi vào quarantine đúng một lần (`_total_quarantined` đếm theo dòng); một dòng có thể mang nhiều mã lỗi, nên số theo từng mã trong `dq_metrics` là số dòng vi phạm mã đó. Dòng hợp lệ được ép kiểu và ghi vào `silver/<quy mô>/<bảng>`. Số dòng lỗi theo từng quy tắc được ghi vào `silver/<quy mô>/dq_metrics`.

Khi đối chiếu với ground truth của mục 2.3: mã `null` ứng với loại null, `duplicate` với trùng lặp, còn `format`, `domain` và `range` cùng ứng với loại sai kiểu/định dạng.

## Khóa ngoại và bảng liên kết (mục 3.3)

- `account.customer_id` phải tồn tại trong dữ liệu nguồn của `customer`, và `transaction.account_id` phải tồn tại trong dữ liệu nguồn của `account`. Không tồn tại thì dòng con vào quarantine với mã `fk:<cột>`.
- Nếu khóa cha có trong nguồn nhưng bản ghi cha bị quarantine (ví dụ khách hàng thiếu số điện thoại), dòng con **vẫn giữ trong Silver**. Số lượng được ghi vào `dq_metrics` với mã cảnh báo `warn_parent_quarantined:<cột>`. Lý do: loại theo dây chuyền sẽ làm mất tài khoản và giao dịch có thật chỉ vì lỗi thuộc tính của bản ghi cha, làm sai chỉ số ở lớp Gold.
- `silver/<quy mô>/customer_account`: bảng liên kết tài khoản với khách hàng hợp lệ (`account_id`, `customer_id`, `account_type`, `status`, `open_date`, `segment`), mỗi `account_id` xuất hiện đúng một lần.

## Mã hóa dữ liệu cá nhân (mục 3.3)

| Bảng | Cột mã hóa | Cột bổ sung |
|---|---|---|
| customer | `full_name`, `national_id`, `phone`, `address` | `national_id_hash` = SHA-256(salt + `national_id`) |
| account | `account_number` | |

- Thuật toán: AES-256-GCM qua hàm `aes_encrypt` có sẵn của Spark SQL (chạy trong JVM, không cần UDF Python). GCM sinh IV ngẫu nhiên cho từng giá trị, nên cùng một giá trị gốc cho bản mã khác nhau. Bản mã lưu dạng base64, tên cột giữ nguyên.
- `national_id_hash` cho phép tìm kiếm hoặc so khớp khách hàng mà không cần giải mã.
- Áp dụng cho cả bảng Silver và bảng quarantine.
- Khóa 32 byte và salt đọc từ biến môi trường `PII_AES_KEY_B64`, `PII_HASH_SALT`, đặt trong `infra/.env` (không commit; mẫu ở `infra/.env.example`). Mất khóa thì không giải mã được.
- Giới hạn của PoC: khóa được truyền vào biểu thức Spark nên có thể hiện trong kế hoạch truy vấn trên Spark UI. Môi trường thật nên dùng KMS hoặc secret manager. Lớp Bronze vẫn chứa PII dạng rõ, được bảo vệ bằng phân quyền theo lớp ở mục 3.8.
- Đề cương ghi "mã hóa bằng UDF trong Spark"; PoC dùng hàm có sẵn `aes_encrypt` vì cùng thuật toán AES-256 nhưng không phải chuyển dữ liệu qua lại giữa JVM và Python.

## Ghi Silver bằng MERGE (mục 3.4)

`jobs/silver_clean.py` ghi các bảng Silver bằng Delta MERGE theo khóa chính:

| Bảng | Khi khóa đã có | Khi khóa chưa có |
|---|---|---|
| customer | Cập nhật nếu `updated_at` mới hơn và khách hàng chưa bị xóa (`is_deleted = false`) | Thêm mới |
| account | Cập nhật nếu `updated_at` mới hơn; bỏ qua tài khoản của khách hàng đã xóa | Thêm mới (trừ tài khoản của khách hàng đã xóa) |
| transaction | Không làm gì (giao dịch không thay đổi sau khi ghi nhận) | Thêm mới |

- Chạy lại cùng một batch không tạo bản trùng và không cập nhật dòng nào.
- Kiểm tra khóa ngoại chấp nhận khóa cha có trong batch hoặc đã có trong Silver, nên batch sau có thể tham chiếu bản ghi của batch trước.
- Kiểm tra bảo toàn tính theo batch: số dòng của batch = số dòng hợp lệ + số dòng quarantine.
- `--full-refresh`: ghi đè toàn bộ Silver từ một batch Bronze (dựng lại từ đầu).

## Xóa dữ liệu cá nhân theo yêu cầu (mục 3.4)

`jobs/silver_forget.py` (DAG `silver_forget`) nhận danh sách `customer_id`, người yêu cầu và lý do:

1. MERGE vào `silver/<quy mô>/customer`: `is_deleted = true`, đặt `null` cho `full_name`, `national_id`, `phone`, `address`, `national_id_hash`, cập nhật `updated_at`.
2. Đặt `null` cho `account_number` của các tài khoản thuộc khách hàng.
3. Xóa dòng của khách hàng trong `quarantine/customer`, đặt `null` cho `account_number` trong `quarantine/account`.
4. Ghi vào `silver/<quy mô>/erasure_audit`: `request_id`, `customer_id`, `requested_by`, `reason`, `requested_ts`, `executed_ts`, số dòng bị ảnh hưởng, phiên bản Delta trước và sau khi xóa.

- Giao dịch không chứa PII nên được giữ, để chỉ số tổng hợp ở Gold không bị sai.
- `silver_clean` không ghi lại khách hàng đã xóa khi chạy lại từ Bronze.
- Giới hạn của PoC: các phiên bản Delta cũ (Time Travel) vẫn còn PII đã mã hóa, và lớp Bronze vẫn còn PII dạng rõ. Xóa hoàn toàn cần chạy `VACUUM` sau thời gian lưu giữ và xử lý cả Bronze; PoC không làm việc này để giữ khả năng Time Travel cho mục 5.5.

## Lớp Gold: thu nhập lãi thuần (mục 3.5)

`jobs/gold_nii.py` (DAG `gold_nii`) tính từ `silver/<quy mô>/transaction` và `silver/<quy mô>/customer_account`.

| Chỉ tiêu | Cách tính |
|---|---|
| `interest_income` | Tổng `amount` của giao dịch `interest_income` trong ngày |
| `interest_expense` | Tổng `amount` của giao dịch `interest_expense` trong ngày |
| `nii` | `interest_income` − `interest_expense` |
| `nii_mtd` | Tổng `nii` từ ngày đầu tháng đến hết ngày đó |
| `nii_qtd` | Tổng `nii` từ ngày đầu quý đến hết ngày đó |
| `nii_ytd` | Tổng `nii` từ ngày đầu năm đến hết ngày đó |

- Ngày giao dịch lấy theo `txn_ts` ở múi giờ UTC. Lịch được lấp đủ mọi ngày trong khoảng dữ liệu, ngày không có giao dịch có `nii = 0` và lũy kế giữ nguyên.
- Số tiền dùng kiểu `decimal(20,2)` để không sai số làm tròn.
- Bảng `gold/<quy mô>/nii_daily`: toàn ngân hàng, mỗi ngày một dòng; kèm `year`, `quarter`, `month`, `nii_txn_count`, `computed_ts` và `silver_txn_version` (phiên bản Delta của Silver đã dùng, để truy vết).
- Bảng `gold/<quy mô>/nii_daily_by_segment`: thêm cột `segment` (retail, sme, corporate). Giao dịch của tài khoản không gắn được khách hàng hợp lệ trong Silver vào nhóm `unknown`, để tổng các phân khúc luôn bằng tổng toàn ngân hàng.
- Gold được tính lại hoàn toàn từ Silver mỗi lần chạy (ghi đè).
- Job tự kiểm tra: lũy kế ở ngày cuối kỳ bằng tổng `nii` của kỳ; tổng theo phân khúc bằng tổng toàn ngân hàng từng ngày; tổng lãi thu, lãi chi khớp với tổng tính trực tiếp từ Silver. Đối chiếu với một cách tính độc lập trên mẫu là việc của mục 5.4.

## Nhật ký kiểm toán job (mục 3.6)

`jobs/lakehouse_audit.py` bọc ngoài các job `bronze_ingest`, `silver_clean`, `silver_forget`, `gold_nii`. Mỗi lần chạy ghi đúng một dòng vào `s3a://gold/audit_log` (Delta, chỉ thêm), kể cả khi job lỗi giữa chừng.

| Cột | Ý nghĩa |
|---|---|
| `audit_id` | Mã duy nhất của lần chạy |
| `job_name`, `scale`, `batch_id` | Job, quy mô, batch xử lý (với `gold_nii` là phiên bản Silver đã dùng; với `silver_forget` là mã yêu cầu xóa) |
| `status` | `SUCCESS`: đạt; `CHECK_FAILED`: chạy xong nhưng kiểm tra dữ liệu không đạt; `FAILED`: lỗi giữa chừng |
| `started_ts`, `finished_ts`, `duration_sec` | Thời điểm bắt đầu, kết thúc (UTC) và thời lượng |
| `rows_read`, `rows_written` | Số dòng đọc vào và ghi ra |
| `run_by`, `trigger_source` | Người/hệ thống chạy: `airflow` (kèm DAG và run), `jenkins` (kèm `BUILD_TAG`), `manual` (user@máy). Ghi đè được bằng biến `RUN_BY` |
| `airflow_dag_id`, `airflow_run_id`, `airflow_task_id`, `airflow_try_number` | Ngữ cảnh Airflow khi chạy qua DAG |
| `spark_master` | Chế độ Spark (`local[2]`, `spark://...`) |
| `error_message` | Lỗi khi `status = FAILED` |
| `details` | JSON chi tiết riêng của từng job (số dòng theo bảng, số dòng MERGE thêm/cập nhật...) |
| `code_version` | Phiên bản code đã deploy mà job dùng, đọc từ `DEPLOYED_VERSION.txt` lúc job bắt đầu (mục 4.3) |

Số dòng đọc/ghi theo từng job:

| Job | `rows_read` | `rows_written` |
|---|---|---|
| `bronze_ingest` | Số dòng nguồn (3 file) | Số dòng ghi vào Bronze cho batch |
| `silver_clean` | Số dòng của batch Bronze | Số dòng hợp lệ + số dòng quarantine |
| `silver_forget` | Số khách hàng yêu cầu xóa | Số dòng bị cập nhật hoặc xóa |
| `gold_nii` | Số giao dịch trong Silver | Số dòng của hai bảng Gold |

Bảng `erasure_audit` (mục 3.4) ghi chi tiết riêng cho từng yêu cầu xóa; `audit_log` ghi ở mức lần chạy job.

## Phân quyền truy cập theo lớp dữ liệu (mục 3.8)

Mô hình RBAC trên MinIO: mỗi vai trò là một nhóm, gắn một policy IAM (cú pháp S3); user được thêm vào nhóm. Cấu hình ở `infra/minio/iam_config.py`, policy sinh ra ở `infra/minio/policies/`.

| Nhóm (vai trò) | landing | bronze | silver | gold | User mẫu |
|---|---|---|---|---|---|
| data-ingestion | đọc/ghi | đọc/ghi | – | – | `ingest_user` |
| data-governance | đọc | đọc/ghi | đọc | đọc | `gov_user` |
| data-engineer | đọc | đọc | đọc/ghi | đọc | `de_user` |
| data-scientist | – | – | đọc | – | `ds_user` |
| bi-analyst | – | – | – | đọc | `bi_user` |
| risk-analyst | – | – | – | đọc | `risk_user` |
| data-lead | – | – | đọc | đọc/ghi | `lead_user` |
| pipeline-service | đọc/ghi | đọc/ghi | đọc/ghi | đọc/ghi | `pipeline_svc` |

- `infra/minio/setup_iam.py` tạo policy, nhóm, user (chạy lại an toàn). Mật khẩu sinh ngẫu nhiên, lưu ở `infra/.env` (không commit).
- `infra/minio/check_access.py` thử đọc (liệt kê) và ghi (tải lên rồi xóa object thử) của từng user trên từng bucket, so với bảng trên.
- Các job Spark dùng tài khoản `pipeline_svc` thay cho tài khoản root (biến `S3_ACCESS_KEY`, `S3_SECRET_KEY` của Airflow lấy từ `PIPELINE_S3_USER`, `PIPELINE_S3_SECRET`).
- So với đề cương (Apache Ranger, `GRANT SELECT` trên bảng): PoC phân quyền ở mức bucket của object storage, vì MinIO không có catalog bảng. Phân quyền mức bảng/cột cần thêm catalog (Unity Catalog, Ranger + Hive Metastore), là hướng mở rộng.
- Lớp Bronze chứa PII dạng rõ, nên chỉ nhóm ingestion, governance, engineer (chỉ đọc) và pipeline truy cập được; Silver đã mã hóa PII.

## Tóm tắt luồng dữ liệu

| Bước | Job | Đầu vào | Đầu ra |
|---|---|---|---|
| Nạp thô (3.1) | `bronze_ingest.py` | `landing/<quy mô>/*.csv` | `bronze/<quy mô>/<bảng>`: mọi cột dạng chuỗi + `ingest_ts`, `source_file`, `batch_id` |
| Làm sạch (3.2–3.4) | `silver_clean.py` | Một batch Bronze | `silver/<quy mô>/<bảng>` (đã ép kiểu, mã hóa PII, MERGE), `quarantine/*`, `customer_account`, `dq_metrics` |
| Xóa theo yêu cầu (3.4) | `silver_forget.py` | Danh sách `customer_id` | Cập nhật Silver, `erasure_audit` |
| Tổng hợp (3.5) | `gold_nii.py` | Silver | `gold/<quy mô>/nii_daily`, `nii_daily_by_segment` |
| Kiểm toán (3.6) | mọi job trên | | `gold/audit_log` |
| Điều phối (3.7) | DAG `medallion_pipeline` | | Bronze → Silver → Gold |

## Kiểm chứng chất lượng so với ground truth (mục 5.3)

Job `jobs/dq_verify.py` đối chiếu quarantine của một batch Silver với `landing/<quy mô>/ground_truth.csv`. So **theo từng lỗi** ở mức (bảng, khóa, loại lỗi, cột), không chỉ so tổng số lượng: lỗi đúng số lượng nhưng bắt nhầm dòng hoặc nhầm cột vẫn bị phát hiện.

- TP: lỗi có trong ground truth và Silver bắt đúng khóa, đúng loại, đúng cột; FN: bỏ sót; FP: Silver gắn lỗi mà ground truth không có.
- Tỷ lệ phát hiện (recall) = TP / (TP + FN); độ chính xác (precision) = TP / (TP + FP).
- Ánh xạ mã lỗi: `null` → null, `duplicate` → duplicate, `format`/`domain`/`range` → format_type, `fk` → fk (không có trong ground truth, nên mọi dòng fk là FP).
- Kết quả ghi vào `gold/<quy mô>/dq_verification` (Delta) và `results/dq_verification_<quy mô>.csv`. Job ghi audit và ở trạng thái CHECK_FAILED nếu có FN hoặc FP.

```powershell
spark-submit --master local[4] jobs/dq_verify.py --scale 1M --out-csv /results/dq_verification_1M.csv
```

Kết quả bộ 1M (02/12/2026, batch `bench_1M`, sau khi sửa loại trùng; 8.625 lỗi cài, 8.618 dòng quarantine vì 7 dòng mang hai lỗi):

| Bảng | Loại lỗi | Cột | Cài | Silver bắt | TP | FN | FP | Recall | Precision |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| customer | null | phone | 250 | 250 | 250 | 0 | 0 | 100% | 100% |
| customer | duplicate | customer_id | 50 | 50 | 50 | 0 | 0 | 100% | 100% |
| customer | format_type | national_id | 100 | 100 | 100 | 0 | 0 | 100% | 100% |
| account | null | interest_rate | 225 | 225 | 225 | 0 | 0 | 100% | 100% |
| transaction | null | amount | 3.000 | 3.000 | 3.000 | 0 | 0 | 100% | 100% |
| transaction | duplicate | txn_id | 2.000 | 2.000 | 2.000 | 0 | 0 | 100% | 100% |
| transaction | format_type | txn_ts | 2.000 | 2.000 | 2.000 | 0 | 0 | 100% | 100% |
| transaction | format_type | amount | 1.000 | 1.000 | 1.000 | 0 | 0 | 100% | 100% |
| **Tổng** | | | **8.625** | **8.625** | **8.625** | **0** | **0** | **100%** | **100%** |

Theo loại lỗi: null 3.475/3.475, duplicate 2.050/2.050, format_type 3.100/3.100. Không có dòng `fk` nào: không bắt nhầm dòng con nào thành mồ côi.

Kết quả 5M và 10M (30/12/2026, batch `bench_5M` và `bench_10M` của benchmark 5.2, code `f67fe7f`), cùng 8 nhóm (bảng, loại lỗi, cột) như trên, nhóm nào cũng 100%:

| Quy mô | Lỗi cài | Silver bắt | TP | FN | FP | Dòng quarantine | Recall | Precision |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1M | 8.625 | 8.625 | 8.625 | 0 | 0 | 8.618 | 100% | 100% |
| 5M | 43.125 | 43.125 | 43.125 | 0 | 0 | 43.090 | 100% | 100% |
| 10M | 86.250 | 86.250 | 86.250 | 0 | 0 | 86.190 | 100% | 100% |

Số dòng quarantine ít hơn số lỗi vì có dòng mang hai lỗi (vừa trùng vừa lỗi khác). Kết quả chi tiết: `results/dq_verification_5M.csv`, `results/dq_verification_10M.csv`.

Cách hiểu kết quả và giới hạn:

- 100% nghĩa là với **các loại lỗi đã cài**, quy tắc Silver bắt đủ và không bắt nhầm. Quy tắc được viết khi đã biết ba loại lỗi này, nên kết quả chứng minh quy tắc **được cài đặt đúng** trên dữ liệu lớn, không chứng minh bắt được loại lỗi chưa biết trước (ví dụ giá trị đúng định dạng nhưng sai nghiệp vụ, như số tiền bị nhân 10).
- Bộ đối chiếu tự nó đã được kiểm thử (`tests/test_dq_verify.py`): bỏ sót, bắt sai cột hay bắt thừa đều làm recall/precision giảm như mong đợi.
- Lỗi cài vào bản ghi đã bị nhân đôi vẫn khớp: 13 khóa vừa null vừa trùng (cả hai bản đều rỗng: bản giữ lại mang `null`, bản thừa mang `duplicate` + `null`), 7 khóa vừa trùng vừa sai định dạng.
- **Phát hiện và sửa lỗi loại trùng:** ở lần đối chiếu đầu (cùng ngày, trước khi sửa), 7 giao dịch có hai bản cùng khóa nhưng khác nội dung: một bản sạch (bản sao tạo trước khi cài lỗi định dạng) và một bản sai `txn_ts`/`amount`, cùng `ingest_ts`. Quy tắc cũ chỉ sắp theo `ingest_ts` nên chọn bản giữ lại tùy ý; Spark đã giữ bản lỗi, nên bản lỗi vào quarantine vì sai định dạng, còn bản sạch vào quarantine vì trùng: 7 giao dịch có bản hợp lệ nhưng không có trong Silver. Đối chiếu ground truth khi đó vẫn đạt 100% vì cả hai lỗi đều được gắn mã, nên chỉ phát hiện được khi soi riêng các khóa mang hai lỗi và đối chiếu với bảng Silver hợp lệ. Đã sửa: ưu tiên bản hợp lệ khi loại trùng, bản trùng bị loại giữ thêm lỗi riêng của nó (`jobs/silver_rules.py`, test `test_duplicate_prefers_valid_copy_when_contents_differ`). Sau khi sửa: transaction hợp lệ 994.007 (trước 994.000), quarantine 7.993 (trước 8.000); đối chiếu vẫn 8.625/8.625, không FN, không FP; Gold vẫn đạt mọi kiểm tra.

### Ghi chú: số null ở Bronze nhiều hơn ground truth


Ở bộ 1M, Bronze có 3.012 dòng `amount` rỗng và 251 dòng `phone` rỗng, nhiều hơn ground truth (3.000 và 250). Nguyên nhân: script cài lỗi chèn null trước rồi mới nhân bản dòng để tạo dữ liệu trùng, nên 12 giao dịch và 1 khách hàng đã rỗng bị nhân đôi. Sau khi sửa loại trùng (mục 5.3), `dq_metrics` cũng báo 3.012 và 251 dòng vi phạm `null`, vì bản trùng bị loại vẫn mang lỗi riêng; số dòng quarantine không đổi. Ground truth ghi theo khóa (3.000 và 250 khóa), nên khi đối chiếu phải so theo khóa như `dq_verify.py`, không so số đếm thô.

## Kiểm chứng độ chính xác lớp Gold bằng cách tính độc lập (mục 5.4)

Script `bench/gold_reference.py` tính lại NII theo ngày và theo phân khúc bằng một con đường khác hẳn pipeline, rồi so với bảng Gold:

| | Pipeline (Silver + Gold) | Cách tính tham chiếu |
|---|---|---|
| Công cụ | Spark SQL, Delta | Python thuần (module `csv`, `decimal`), không Spark |
| Xác định bản ghi lỗi | Quy tắc regex/miền giá trị của Silver | Ground truth: một bản của khóa là lỗi nếu giá trị cột bị cài lỗi khác giá trị gốc |
| Loại trùng | Window theo khóa, ưu tiên bản hợp lệ | Giữ bản sạch đầu tiên của mỗi khóa |
| Phân khúc | Bảng `customer_account` | Tra trực tiếp giao dịch → tài khoản → khách hàng |
| Lũy kế | Window function | Cộng dồn tuần tự theo lịch, reset đầu tháng/quý/năm |

Mẫu đối chiếu là **toàn bộ** các ngày và mọi phân khúc, trên 7 cột `interest_income`, `interest_expense`, `nii`, `nii_mtd`, `nii_qtd`, `nii_ytd`, `nii_txn_count`; thiếu hoặc thừa dòng cũng tính là lệch.

```powershell
# landing/<quy mô> cần có bản local (tạo lại: python data_gen/build_landing.py --scales 1M --no-upload)
spark-submit --master local[2] bench/gold_reference.py --scale 1M --landing /landing --results /results
```

Kết quả bộ 1M (02/12/2026, Gold tính từ batch `bench_1M` sau khi sửa loại trùng; landing local khớp SHA-256 với bản trên MinIO):

| Chỉ tiêu | Giá trị |
|---|---:|
| Bản ghi sạch tham chiếu: khách hàng / tài khoản / giao dịch | 49.650 / 74.775 / 994.007 (trùng khớp số dòng Silver) |
| Số ngày so sánh | 911 (01/01/2024 – 29/06/2026) |
| Số dòng theo phân khúc | 3.644 (4 phân khúc gồm `unknown`) |
| Số ô so sánh | 31.885 |
| **Số ô lệch** | **0** |
| Tổng lãi thu / lãi chi | 24.828.191.614.348,26 / 19.807.830.922.261,45 |
| NII lũy kế năm tại 29/06/2026 | 976.322.010.238,41 |

Kết quả ghi ở `results/gold_reference_1M_summary.csv`; `results/gold_reference_1M.csv` liệt kê từng ô lệch (hiện chỉ có tiêu đề). Bộ so sánh đã được kiểm thử với dữ liệu nhỏ (`tests/test_gold_reference.py`): lệch 0,01 ở một ô hoặc thiếu một ngày đều bị báo.

Kết quả 5M và 10M (30/12/2026, Gold của batch `bench_5M` và `bench_10M`):

| Chỉ tiêu | 5M | 10M |
|---|---:|---:|
| Bản ghi sạch tham chiếu: khách hàng / tài khoản / giao dịch | 248.250 / 373.875 / 4.970.035 | 496.501 / 747.750 / 9.940.059 |
| Số ô so sánh | 31.885 | 31.885 |
| **Số ô lệch** | **0** | **0** |
| Tổng lãi thu | 124.222.760.498.451,26 | 248.169.844.326.599,88 |
| Tổng lãi chi | 99.367.881.974.251,99 | 198.954.103.640.307,61 |
| NII lũy kế năm tại 29/06/2026 | 4.662.409.952.212,07 | 9.500.020.866.527,78 |

Số bản ghi sạch trùng khớp số dòng Silver hợp lệ ở cả hai quy mô. Để chạy được 10M trên máy 16 GB RAM, giao dịch được đọc và cộng dồn dần (`clean_stream`) thay vì giữ toàn bộ trong bộ nhớ: ở 1M, RAM đỉnh giảm từ khoảng 1.010 MB xuống 247 MB, kết quả không đổi (test `test_clean_records_uses_ground_truth_and_keeps_clean_duplicate` so hai cách).

Giới hạn: cách tính tham chiếu dùng ground truth để biết bản ghi nào lỗi, nên nó kiểm chứng phần tổng hợp Gold và việc Silver giữ đúng tập bản ghi sạch, với giả định dữ liệu nguồn sạch không có lỗi nào ngoài các lỗi đã cài.
