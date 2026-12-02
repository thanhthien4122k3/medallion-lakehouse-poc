# Thử lỗi, retry và Time Travel (mục 5.5)

Thực hiện ngày 02/12/2026 với bộ 1M, giờ UTC. Code deploy vào Airflow: `local-cf2bd1e-dirty-20261202T142854Z`, tức bản có sửa loại trùng của mục 5.3. DAG `medallion_pipeline` cấu hình mỗi task được chạy lại tối đa 2 lần, cách nhau 1 phút.

## 1. Thử lỗi trong một lần chạy pipeline

Script: `bench/fault_injection.sh`. Run `fault_1M_20261202T142958Z`, batch mới cùng tên (mô phỏng nguồn gửi lại file). Hai sự cố được gây ra trong cùng một run:

1. **Mất kho lưu trữ:** dừng container MinIO khi `silver_clean` đang chạy; chỉ bật lại sau khi Airflow đánh dấu lần thử đầu lỗi.
2. **Tiến trình bị giết:** `kill -9` JVM `spark-submit` của `gold_nii` khi job đang chạy, giống driver bị hệ điều hành giết vì hết RAM.

Diễn biến:

```
[14:30:00] kích hoạt DAG
[14:31:03] silver_clean bắt đầu (lần thử 1)
[14:31:53] FAULT_1  dừng MinIO
[14:41:17] Spark: UnknownHostException: minio -> MERGE bị hủy        (log task, lần thử 1)
[14:59:04] Airflow đặt silver_clean = up_for_retry, gửi SIGTERM tới tiến trình
[14:59:19] RECOVER_1 bật lại MinIO, MinIO healthy
[15:00:05] silver_clean bắt đầu lần thử 2 (sau retry_delay 1 phút)
[15:02:27] SILVER_OK ... transaction valid_rows=994007 quarantine_rows=7993
[15:02:40] gold_nii bắt đầu (lần thử 1)
[15:03:00] FAULT_2  kill -9 JVM spark-submit (pid 10632) -> "Command exited with return code -9"
[15:03:03] gold_nii = up_for_retry
[15:04:03] gold_nii bắt đầu lần thử 2
[15:04:49] GOLD_OK days=911, mọi kiểm tra lũy kế đạt
[15:04:55] run kết thúc: success
```

Log của Airflow có đủ từng lần thử: `bronze_ingest/attempt=1`, `silver_clean/attempt=1,2`, `gold_nii/attempt=1,2`.

Bảng `gold/audit_log` của run này:

| Job | Lần thử | Trạng thái | Bắt đầu | Kết thúc | Thời gian (s) |
|---|---|---|---|---|---:|
| bronze_ingest | 1 | SUCCESS | 14:30:04 | 14:30:51 | 47 |
| silver_clean | 2 | SUCCESS | 15:00:09 | 15:02:27 | 138 |
| gold_nii | 2 | SUCCESS | 15:04:03 | 15:04:49 | 46 |

**Kết luận:**
- Cả hai sự cố đều được Airflow tự xử lý, không ai phải can thiệp: task lỗi được chạy lại sau 1 phút, lần thử 2 thành công, cả run kết thúc `success`.
- Dữ liệu sau khi phục hồi đúng:
  - Silver cho cùng số dòng hợp lệ và quarantine như lần chạy bình thường. MERGE không tạo bản trùng dù batch được nạp lại.
  - Gold đạt mọi kiểm tra.
- Kịch bản kill tiến trình được phát hiện **ngay lập tức** (3 giây) và phục hồi trong khoảng 2 phút.

**Phát hiện cần cải tiến:**

- **Mất MinIO được phát hiện chậm, khoảng 27 phút.**
  - Thư viện S3A mặc định tự thử lại rất nhiều lần, nên phải mất khoảng 9,5 phút Spark mới báo lỗi.
  - Sau đó tiến trình không thoát mà treo thêm khoảng 18 phút. Nguyên nhân: khối `audit_run` cố ghi dòng `FAILED` vào `gold/audit_log`, mà bảng này cũng nằm trên MinIO đang tắt, nên bước ghi lại thử kết nối mãi.
  - Lúc 14:59 Airflow đặt task sang `up_for_retry` từ bên ngoài và dừng tiến trình. Log task chỉ ghi "state externally set"; nhiều khả năng đây là cơ chế phát hiện task "zombie" của scheduler, nhưng log scheduler không lưu được đoạn này để xác nhận.
  - Đã sửa, xem mục "Sau khi sửa" bên dưới.
- **`audit_log` không có dòng nào cho các lần thử bị lỗi.**
  - Silver lần 1 không ghi được vì MinIO tắt; Gold lần 1 bị `kill -9` nên không chạy tới bước ghi audit.
  - Vì vậy audit_log chỉ phản ánh các lần chạy kết thúc được. Muốn truy vết đủ mọi lần thử phải xem thêm log của Airflow, vốn lưu ngoài MinIO. Đây là giới hạn của cách ghi audit từ bên trong job.
  - Đã giảm nhẹ: khi không ghi được audit, job in bản audit dạng JSON (`AUDIT_FALLBACK`) vào log task (xem bên dưới). Airflow cũng tự lưu mọi lần thử trong cơ sở dữ liệu metadata (bảng `task_instance`, `task_fail`) trên PostgreSQL, không phụ thuộc MinIO. Lần thử bị `kill -9` thì không job nào kịp ghi gì; khi đó chỉ còn log và metadata của Airflow.

### Sau khi sửa: lỗi lưu trữ được phát hiện trong vòng 2 phút

Ba thay đổi:

| Thay đổi | Ở đâu | Trước | Sau |
|---|---|---|---|
| Số lần thử lại khi lỗi kết nối S3 | `jobs/lakehouse_common.py` (`S3A_FAST_FAIL`) | 20 lần (AWS SDK) × 7 lần (S3A) | 3 × 3, cách nhau 1 giây |
| Thời gian chờ socket / thiết lập kết nối | như trên | 200 s / 5 s | 60 s / 5 s |
| Ghi audit khi job đã lỗi | `jobs/lakehouse_audit.py` | Chờ không giới hạn | Tối đa 60 s (`AUDIT_FAILURE_TIMEOUT_SEC`); không ghi được thì in `AUDIT_FALLBACK` (JSON) ra log và thoát với lỗi gốc |

`execution_timeout` của DAG giữ nguyên (Bronze 30 phút, Silver 45 phút, Gold 30 phút). Các giá trị này được đặt cho quy mô 10M, ước tính gấp khoảng 10 lần thời gian chạy ở 1M, nên phát hiện lỗi nhanh không dựa vào timeout. Các giá trị S3A chỉnh lại được bằng biến môi trường (`S3A_RETRY_LIMIT`, ...). Hiện vẫn giữ vài lần thử lại để chịu được gián đoạn mạng ngắn.

Chạy lại cùng kịch bản (run `fault_1M_20261202T151556Z`, code `local-cf2bd1e-dirty-20261202T151555Z`):

```
[15:16:50] silver_clean bắt đầu (lần thử 1)
[15:17:38] FAULT_1  dừng MinIO
[15:18:11] Spark: UnknownHostException: minio (thử lại theo cấu hình mới)
[15:19:21] AUDIT_FALLBACK {"job_name": "silver_clean", "status": "FAILED", ...}   (ghi audit thất bại sau ~2 s)
[15:19:21] Command exited with return code 1
[15:19:24] silver_clean = up_for_retry
[15:19:36] RECOVER_1 bật lại MinIO
[15:22:18] silver_clean lần thử 2: success
[15:22:41] FAULT_2  kill -9 JVM gold_nii -> up_for_retry sau 2 s
[15:24:35] gold_nii lần thử 2: success
[15:24:38] run kết thúc: success (DEMO_OK)
```

| Chỉ số | Trước khi sửa | Sau khi sửa |
|---|---:|---:|
| Từ lúc mất MinIO đến lúc task báo lỗi | ~27 phút (14:31:53 → 14:59:04) | **1 phút 46 giây** (15:17:38 → 15:19:24) |
| Tiến trình treo sau khi Spark lỗi | ~18 phút | 0 (thoát ngay sau khi in `AUDIT_FALLBACK`) |
| Cả run (kể cả hai sự cố) | 35 phút | 8 phút 39 giây |
| Lần thử bị lỗi có dấu vết audit | Không | Có (dòng `AUDIT_FALLBACK` trong log task) |

Unit test mới trong `tests/test_lakehouse_audit.py`: ghi audit lỗi thì có fallback và vẫn ném lỗi gốc; ghi audit bị treo thì job vẫn thoát trong thời hạn; cấu hình S3A đúng giá trị.

## 2. Time Travel: khôi phục sau khi xóa nhầm

Script: `bench/time_travel_demo.py`, chạy trên bảng `silver/1M/transaction`.

```
[15:06:47] TT_BEFORE   version=19 rows=994007 sum_amount=248441814199560.03 hash=5194309961860687602
[15:07:02] TT_INCIDENT DELETE giao dịch ngày 2026-06-29: version=20 rows=992937 (mất 1070 dòng)
[15:07:07] TT_READ_OLD versionAsOf=19 rows=994007 khớp_trước=True
                       timestampAsOf='2026-12-02 15:06:49' rows=994007 khớp_trước=True
[15:07:20] TT_RESTORE  version=21 rows=994007 sum_amount=248441814199560.03 hash=5194309961860687602
[15:07:21] TT_HISTORY  version=19 WRITE   numOutputRows=994007
[15:07:21] TT_HISTORY  version=20 DELETE  numDeletedRows=1070 numRemovedFiles=16
[15:07:21] TT_HISTORY  version=21 RESTORE numRestoredFiles=16 numRemovedFiles=2
[15:07:21] TT_OK restored_equals_before=True
```

**Kết luận:**
- Sau khi xóa nhầm 1.070 giao dịch của một ngày, vẫn đọc được dữ liệu cũ theo số phiên bản (`versionAsOf`) hoặc theo thời điểm (`timestampAsOf`), mà chưa cần khôi phục.
- `RESTORE` đưa bảng về đúng trạng thái trước sự cố. Ba chỉ số đều trùng khớp với trước sự cố: số dòng, tổng `amount` và tổng hash của `txn_id`. Riêng tổng hash sẽ thay đổi nếu có bất kỳ giao dịch nào bị mất hoặc bị thay thế.
- Lịch sử bảng ghi lại cả thao tác xóa và thao tác khôi phục, nên vẫn truy vết được về sau.
- Khôi phục mất khoảng 13 giây. Thao tác này chỉ trỏ lại các file cũ, không ghi lại dữ liệu.

**Giới hạn:** Time Travel chỉ dùng được khi file của phiên bản cũ còn tồn tại. Chạy `VACUUM` với thời hạn giữ ngắn sẽ xóa các file đó. Thời hạn giữ mặc định của Delta là 7 ngày (`delta.deletedFileRetentionDuration`); với dữ liệu tài chính nên đặt theo chính sách lưu trữ của tổ chức.

## Chạy lại

```powershell
# stack đang bật; code mới nhất đã deploy (ci/deploy_local.ps1 hoặc qua Jenkins)
bash bench/fault_injection.sh 1M 45 20
spark-submit --master local[2] bench/time_travel_demo.py --scale 1M --day 2026-06-29
```

Script thử lỗi tạo thêm một batch trong Bronze, vì Bronze giữ mọi batch. Script Time Travel tạo thêm 2 phiên bản cho bảng Silver nhưng dữ liệu cuối cùng không đổi.
