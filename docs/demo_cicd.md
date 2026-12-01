# Demo cập nhật code qua CI/CD không làm gián đoạn Airflow (mục 4.3)

Minh họa cho mục 3.3 "Vận hành luồng CI/CD" của quyển. Thực hiện ngày 01/12/2026 với bộ dữ liệu 1M, giờ ghi theo UTC.

Hai kịch bản:

1. **Cập nhật code giữa lúc pipeline đang chạy:** deploy phiên bản mới khi task Silver đang chạy; pipeline phải chạy xong, không task nào lỗi hay chạy lại, task chạy sau thời điểm deploy dùng code mới.
2. **Chặn thay đổi lỗi:** một thay đổi có lỗi lint đi qua các bước CI; phải dừng trước bước Deploy và Airflow giữ phiên bản cũ.

Bước Deploy dùng `ci/deploy.sh`, cùng script mà stage Deploy của `Jenkinsfile` gọi. Trong demo, các bước CI (lint, test, kiểm tra DAG) và deploy được chạy thủ công với cùng lệnh như Jenkinsfile, vì thay đổi chưa được push lên GitHub để Jenkins tự kích hoạt (xem mục 4.2).

## Cơ chế giúp không gián đoạn

- Airflow đọc DAG và job từ volume `airflow_dags`, `airflow_jobs`; chỉ bước Deploy ghi vào đó.
- Mỗi file được chép vào tên tạm trong cùng thư mục rồi đổi tên (`mv`, thao tác nguyên tử): scheduler không bao giờ đọc phải file chép dở.
- File không đổi nội dung được bỏ qua, nên Airflow không nạp lại DAG không cần thiết.
- Mỗi task Airflow gọi `spark-submit` một tiến trình riêng: task đang chạy giữ code đã nạp lúc bắt đầu; task bắt đầu sau khi deploy đọc code mới.
- Mỗi dòng `gold/audit_log` có cột `code_version` (đọc từ `DEPLOYED_VERSION.txt` lúc job **bắt đầu**), để kiểm chứng task nào chạy bằng phiên bản nào.

## Kịch bản 1: deploy phiên bản mới khi Silver đang chạy

Thay đổi được deploy (V4): job Gold ghi thêm `nii_mtd_last_day` vào cột `details` của audit. Trước khi deploy, V4 đã qua lint (flake8), 40 unit test và kiểm tra DAG.

Diễn biến (run `demo_hot_deploy_002`):

```
[17:32:09] phiên bản trước demo: version=local-314c9bc-dirty-20261201T173110Z   (V3)
[17:32:12] đã kích hoạt run demo_hot_deploy_002
[17:33:53] trạng thái lúc deploy: bronze_ingest=success silver_clean=running gold_nii=
[17:33:58] DEPLOY dags: added=0 updated=0 unchanged=9 removed=0
[17:33:58] DEPLOY jobs: added=0 updated=1 unchanged=9 removed=0
[17:33:58] DEPLOY_OK version=v4-demo-20261201T173358Z                            (V4)
[17:34:05] sau deploy: import_errors=0 | silver_clean=running
[17:34:56] sau deploy: import_errors=0 | silver_clean=running
[17:37:41] kết thúc run: success
```

Bảng `gold/audit_log` của run này:

| Task | Trạng thái | Lần thử | Bắt đầu | Kết thúc | `code_version` | `nii_mtd_last_day` |
|---|---|---|---|---|---|---|
| bronze_ingest | SUCCESS | 1 | 17:32:17 | 17:33:17 | V3 (`local-314c9bc-dirty-20261201T173110Z`) | – |
| silver_clean | SUCCESS | 1 | 17:33:29 | 17:36:16 | V3 (`local-314c9bc-dirty-20261201T173110Z`) | – |
| gold_nii | SUCCESS | 1 | 17:36:23 | 17:37:31 | V4 (`v4-demo-20261201T173358Z`) | 155096797521.41 |

Kết luận:

- Pipeline chạy xong, cả 3 task đạt ngay lần thử đầu, không có lỗi import DAG trong suốt quá trình.
- Silver bắt đầu trước khi deploy (17:33:29 < 17:33:58) nên chạy trọn bằng V3; Gold bắt đầu sau (17:36:23) nên dùng V4, thể hiện qua trường mới `nii_mtd_last_day`.

**Phát hiện trong lần demo đầu (run `demo_hot_deploy_001`):** khi đó `code_version` được đọc lúc ghi audit (cuối job), nên Silver dù bắt đầu trước deploy vẫn bị ghi phiên bản mới. Đã sửa để đọc phiên bản lúc job bắt đầu và thêm unit test `test_code_version_is_captured_at_job_start`; demo trên là lần chạy lại sau khi sửa.

## Kịch bản 2: thay đổi lỗi bị chặn, không deploy

Cài một lỗi vào bản sao repo trong workspace của Jenkins: thêm `import os` (không dùng) vào cuối `jobs/gold_nii.py`, rồi chạy các stage của Jenkinsfile theo thứ tự, dừng ở stage lỗi đầu tiên.

```
[17:39:30] phiên bản Airflow trước: version=local-314c9bc-dirty-20261201T173928Z
[17:39:31] đã cài lỗi vào jobs/gold_nii.py của workspace CI
[17:39:31] stage Lint
      jobs/gold_nii.py:189:1: F401 'os' imported but unused
      jobs/gold_nii.py:189:1: E402 module level import not at top of file
[17:39:33] KẾT QUẢ: pipeline dừng, các stage sau không chạy, KHÔNG deploy
[17:39:33] phiên bản Airflow sau: version=local-314c9bc-dirty-20261201T173928Z
GATE_OK: Airflow giữ nguyên phiên bản cũ
```

Kết luận: thay đổi lỗi bị chặn ngay ở stage Lint; Unit test, DAG check và Deploy không chạy; Airflow tiếp tục dùng phiên bản cũ.

## Giới hạn

- Jenkins chưa được kích hoạt tự động trong demo vì thay đổi chưa push lên GitHub; khi push, job `medallion-ci` chạy đúng các bước trên (poll SCM mỗi 2 phút).
- Deploy là cập nhật tại chỗ, chưa có cơ chế quay lui tự động (rollback); muốn quay lại thì deploy lại commit cũ.
- Một task đang chạy dở dùng code cũ đến hết; nếu thay đổi làm đổi định dạng dữ liệu giữa các lớp, cần tương thích ngược hoặc chờ pipeline xong rồi mới deploy.
