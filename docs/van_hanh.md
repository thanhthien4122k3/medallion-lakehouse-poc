# Hướng dẫn vận hành

Cách bật, kiểm tra, bảo trì và xử lý sự cố cho hệ thống PoC. Các lệnh chạy từ thư mục gốc của repo, trong PowerShell.

## 1. Bật và tắt

```powershell
# Bật đầy đủ: MinIO, PostgreSQL, Airflow + cụm Spark Standalone + Jenkins
docker compose -f infra/docker-compose.yml --profile standalone --profile ci up -d

# Chỉ phần lõi (đủ để chạy pipeline, nhẹ máy hơn)
docker compose -f infra/docker-compose.yml up -d

# Tắt (giữ nguyên dữ liệu)
docker compose -f infra/docker-compose.yml --profile standalone --profile ci stop
```

- Tất cả container có `restart: unless-stopped`: khởi động lại Docker Desktop thì stack tự chạy lại, trừ container đã bị `stop` bằng tay.
- Healthcheck: MinIO, PostgreSQL, Airflow webserver, scheduler (heartbeat trong metadata DB), Spark master, Jenkins. Xem nhanh: `docker ps` (cột STATUS có `healthy`).
- **Không** dùng `down -v` hoặc `docker volume prune`: lệnh này xóa volume chứa dữ liệu, metadata Airflow và cấu hình Jenkins.

| Giao diện | Địa chỉ | Tài khoản |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 (root) |
| Spark master | http://localhost:8081 | |
| Jenkins | http://localhost:8090 | admin / admin |

Đây là mật khẩu mặc định của PoC chạy trên máy cá nhân, không dùng cho môi trường thật.

## 2. Kiểm tra sức khỏe một lệnh

```powershell
python ci/verify_stack.py            # ~1 phút: container, endpoint, cụm Spark, DAG, phiên bản deploy, dữ liệu, phân quyền, Jenkins
python ci/verify_stack.py --e2e      # thêm: chạy pipeline 1M qua Airflow và chờ kết quả (~5 phút)
```

Kết quả mỗi mục là `PASS`, `WARN` hoặc `FAIL`; dòng cuối `VERIFY_OK` hoặc `VERIFY_FAILED`. Nên chạy trước mỗi buổi demo.

## 3. Chạy pipeline

```powershell
docker exec medallion-airflow-scheduler airflow dags trigger medallion_pipeline -c '{\"scale\": \"1M\"}'
```

Hoặc trên giao diện Airflow: DAG `medallion_pipeline` → Trigger DAG w/ config. Mỗi lần chạy nạp một batch mới vào Bronze; Silver MERGE nên chạy lại không tạo bản trùng.

## 4. Triển khai thay đổi code

- Luồng chính thức: commit và push lên `main`. Jenkins kiểm tra GitHub 2 phút một lần, chạy Lint → Unit test → DAG check → Deploy.
- Khi đang phát triển (bỏ qua lint/test): `powershell -File ci/deploy_local.ps1`.
- Kiểm tra phiên bản Airflow đang chạy: `docker exec medallion-airflow-scheduler cat /opt/airflow/jobs/DEPLOYED_VERSION.txt`.

## 5. Bảo trì tự động

DAG `lakehouse_maintenance` **mặc định tạm dừng**, chỉ chạy khi người vận hành bật trên giao diện Airflow. Khi bật, DAG chạy 02:00 UTC mỗi Chủ nhật:

1. `delta_maintenance`: OPTIMIZE (gộp tệp nhỏ) các bảng Silver/Gold, rồi VACUUM mọi bảng Delta, giữ lại tệp của 7 ngày gần nhất (Time Travel trong 7 ngày vẫn dùng được).
2. `clean_airflow_logs`: xóa log task Airflow cũ hơn 30 ngày.

Có thể bấm chạy tay trên giao diện Airflow khi cần giải phóng dung lượng.

Không có bước bảo trì nào xóa batch cũ trong Bronze: Bronze là bản gốc để xử lý lại. Muốn dọn Bronze thì xóa có chủ đích những batch không cần (`DELETE ... WHERE batch_id = ...`), rồi chờ VACUUM.

## 6. Xử lý sự cố

| Hiện tượng | Nguyên nhân thường gặp | Cách xử lý |
|---|---|---|
| Task Spark lỗi `UnknownHostException: minio` hoặc lỗi kết nối S3 | MinIO dừng hoặc khởi động lại | `docker compose ... up -d minio`; Airflow tự chạy lại task sau 1 phút (tối đa 2 lần). Task báo lỗi trong khoảng 2 phút nhờ cấu hình S3A (mục 5.5) |
| Log task có dòng `AUDIT_FALLBACK {...}` | Job lỗi khi kho lưu trữ hỏng, không ghi được `gold/audit_log` | Bản audit nằm ngay trong log task; không cần xử lý thêm |
| Scheduler `unhealthy`, DAG không chạy | Scheduler mất kết nối PostgreSQL hoặc bị treo | `docker restart medallion-airflow-scheduler` |
| Task bị kill, log có `return code -9` | Hết RAM (Docker được cấp 10 GB) | Chạy ít việc nặng cùng lúc; với 10M dùng `local[4]`/`local[8]`, không chạy song song sinh dữ liệu |
| `silver_clean` lỗi khi mã hóa PII | Thiếu `PII_AES_KEY_B64`/`PII_HASH_SALT` | Kiểm tra `infra/.env` rồi `docker compose ... up -d` để nạp lại biến môi trường |
| Airflow không thấy DAG mới | Chưa deploy | Push lên GitHub hoặc chạy `ci/deploy_local.ps1`; scheduler quét thư mục DAG mỗi 30 giây |
| Spark Standalone không nhận job | Worker chưa đăng ký với master | `docker restart medallion-spark-worker`; kiểm tra http://localhost:8081 có 1 worker |
| Bảng Delta bị xóa nhầm dữ liệu | Thao tác sai | Dùng Time Travel: `RESTORE TABLE delta.\`s3a://...\` TO VERSION AS OF n` (xem `bench/time_travel_demo.py`), trong thời hạn 7 ngày |

## 7. Dựng lại từ đầu

Dữ liệu tái tạo được từ seed, nên có thể dọn máy rồi dựng lại:

```powershell
docker compose -f infra/docker-compose.yml --profile standalone --profile ci up -d   # build image nếu chưa có
python infra/minio/setup_iam.py                                                       # nhóm, policy, user MinIO
python data_gen/build_landing.py --scales 1M                                          # sinh dữ liệu và upload
powershell -File ci/deploy_local.ps1                                                  # đưa DAG/job vào Airflow
python ci/verify_stack.py --e2e
```

**Bắt buộc giữ `infra/.env`** (khóa AES mã hóa PII và mật khẩu các user MinIO). Mất tệp này thì không giải mã được cột PII trong Silver; khi đó phải tạo khóa mới và dựng lại Silver từ Bronze bằng `silver_clean --full-refresh`.
