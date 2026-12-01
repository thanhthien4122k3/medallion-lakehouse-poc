# Môi trường thực nghiệm (mục 1.7)

Số liệu dưới đây được đọc trực tiếp từ máy và từ các container đang chạy ngày 30/11/2026, dùng cho mục 3.1 "Môi trường thực nghiệm" của quyển đề án.

## 1. Máy trạm

| Thành phần | Giá trị |
|---|---|
| CPU | Intel Core i7-1185G7 @ 3.00 GHz (4 nhân, 8 luồng) |
| RAM | 16 GB (15,7 GB khả dụng) |
| Ổ đĩa | SSD Samsung 256 GB (MZVL4256HBJD) |
| Hệ điều hành | Windows 11 Pro (10.0.26300) |
| WSL | 2.7.12.0, kernel 6.18.33.2 |
| Docker Engine | 29.9.3 (Docker Desktop, backend WSL2) |
| Docker Compose | 5.7.0 |

## 2. Tài nguyên cấp cho WSL/Docker

Cấu hình trong `C:\Users\<user>\.wslconfig`:

```ini
[wsl2]
memory=10GB
processors=8
swap=4GB
sparseVhd=true
```

- Docker nhận 8 CPU và khoảng 9,7 GiB RAM.
- `sparseVhd=true` cho phép ổ ảo của WSL tự trả lại dung lượng trống về Windows.
- Phần RAM còn lại (khoảng 6 GB) dành cho Windows. Khi vừa chạy stack Docker vừa chạy script sinh dữ liệu 10M trên Windows, máy từng hết RAM và máy ảo Docker bị khởi động lại. Vì vậy nên chạy hai việc này lần lượt.

## 3. Phiên bản các thành phần

| Thành phần | Phiên bản | Image / nguồn | Ghi chú |
|---|---|---|---|
| MinIO | DEVELOPMENT.2024-06-06 | `bitnamilegacy/minio:2024.6.6` (ghim digest) | Image `minio/minio` không tải được; bản 2025 không còn web console |
| PostgreSQL | 15.20 | `postgres:15` | Metadata database của Airflow |
| Apache Airflow | 2.6.3 | `medallion-airflow:1.3` (build từ `apache/airflow:2.6.3-python3.10`) | LocalExecutor |
| Python | 3.10.12 | trong image Airflow | |
| Java (cho Spark) | OpenJDK 11.0.33 (Temurin) | copy từ `eclipse-temurin:11-jre` | Không dùng apt vì nguồn apt của base image lỗi |
| Apache Spark | 3.4.1 | PySpark 3.4.1 trong image Airflow | Chạy `local[*]` hoặc Standalone |
| Delta Lake | 2.4.0 | `delta-core_2.12-2.4.0.jar`, `delta-storage-2.4.0.jar`, `delta-spark` 2.4.0 | |
| Hadoop S3A | 3.3.4 | `hadoop-aws-3.3.4.jar`, `aws-java-sdk-bundle-1.12.262.jar` | Khớp với Hadoop 3.3.4 đi kèm Spark 3.4.1 |
| Jenkins | 2.541.3 LTS (JDK 17.0.18) | `medallion-jenkins:4.2` (build từ `jenkins/jenkins:2.541.3-lts-jdk17`, thêm Docker CLI 27.3.1) | Plugin hiện hành yêu cầu core >= 2.528.1 |
| Công cụ test | pytest 8.3.3, flake8 7.1.1 | `medallion-test:4.1` (build từ `medallion-airflow:1.3`) | Dùng cho mục 4.1, 4.2 |

## 4. Các dịch vụ và cổng

| Dịch vụ | Container | Cổng trên máy | Profile |
|---|---|---|---|
| MinIO API (S3) | `medallion-minio` | 9000 | mặc định |
| MinIO Console | `medallion-minio` | 9001 | mặc định |
| PostgreSQL | `medallion-postgres` | (chỉ trong mạng Docker) | mặc định |
| Airflow UI | `medallion-airflow-webserver` | 8080 | mặc định |
| Airflow scheduler | `medallion-airflow-scheduler` | | mặc định |
| Spark master UI | `medallion-spark-master` | 8081 (RPC 7077 trong mạng Docker) | `standalone` |
| Spark worker UI | `medallion-spark-worker` | 8082 | `standalone` |
| Jenkins UI | `medallion-jenkins` | 8090 | `ci` |

Lệnh bật:

```powershell
docker compose -f infra/docker-compose.yml up -d                       # MinIO, PostgreSQL, Airflow
docker compose -f infra/docker-compose.yml --profile standalone up -d  # thêm Spark Standalone
docker compose -f infra/docker-compose.yml --profile ci up -d          # thêm Jenkins
```

## 5. Cấu hình Spark

| Chế độ | Cấu hình |
|---|---|
| Local | `--master local[2]` (có thể đổi `local[4]`, `local[8]` cho thực nghiệm 5.2) |
| Standalone | 1 master, 1 worker với 2 core và 2 GB (`SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`); executor 1 GB, `spark.cores.max=2`; driver chạy trong container Airflow (client mode) |

Driver và executor dùng cùng image, nên cùng phiên bản Spark, Python và cùng bộ jar Delta/S3A.

## 6. Khác biệt so với đề cương

| Đề cương ghi | Thực tế | Lý do |
|---|---|---|
| Ubuntu 24.04 (bản PDF cũ) | Windows 11 + WSL2 | Bản đề cương đã sửa (docx) đã đổi sang Windows |
| Docker 24.x | Docker Engine 29.9.3 | Bản Docker Desktop hiện cài trên máy |
| Jenkins 2.4xx | Jenkins 2.541.3 LTS | Plugin hiện hành không cài được trên 2.4xx |
| PostgreSQL làm metadata cho Airflow **và Jenkins** | Chỉ cho Airflow | Jenkins lưu trạng thái trên filesystem (volume `jenkins_home`), không dùng database |
| MinIO (image chính thức) | `bitnamilegacy/minio` 2024.6.6 | Image chính thức không tải được từ Docker Hub |
