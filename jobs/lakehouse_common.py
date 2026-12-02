"""Cấu hình dùng chung cho các Spark job của pipeline Medallion.

- build_spark(): SparkSession có Delta Lake và S3A trỏ tới MinIO.
- Đường dẫn chuẩn cho từng lớp: landing (CSV), bronze/silver/gold (Delta).

Thông tin MinIO đọc từ biến môi trường, mặc định khớp với infra/docker-compose.yml.
"""
import os

from pyspark.sql import SparkSession

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")

TABLES = ("customer", "account", "transaction")
SCALES = ("1M", "5M", "10M")

# Mục 5.5: với cấu hình mặc định của S3A (hadoop-aws 3.3.4), khi MinIO mất kết nối mỗi thao tác
# được thử lại nhiều tầng (SDK 20 lần x S3A 7 lần, timeout socket 200 giây), nên Spark mất khoảng
# 9,5 phút mới báo lỗi. Giảm để job lỗi nhanh rồi để Airflow chạy lại (retry_delay 1 phút).
# Vẫn giữ vài lần thử để chịu được gián đoạn mạng ngắn. Có thể ghi đè bằng biến môi trường.
S3A_FAST_FAIL = {
    "fs.s3a.attempts.maximum": os.getenv("S3A_ATTEMPTS_MAXIMUM", "3"),          # thử lại ở tầng AWS SDK
    "fs.s3a.retry.limit": os.getenv("S3A_RETRY_LIMIT", "3"),                    # thử lại ở tầng S3A
    "fs.s3a.retry.interval": os.getenv("S3A_RETRY_INTERVAL", "1s"),
    "fs.s3a.connection.establish.timeout": os.getenv("S3A_CONNECT_TIMEOUT_MS", "5000"),
    "fs.s3a.connection.timeout": os.getenv("S3A_SOCKET_TIMEOUT_MS", "60000"),   # chờ dữ liệu trên socket
}


def build_spark(app_name: str) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)
    for key, value in S3A_FAST_FAIL.items():
        builder = builder.config(f"spark.hadoop.{key}", value)
    spark = (
        builder
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def landing_path(scale: str, table: str) -> str:
    return f"s3a://landing/{scale}/{table}.csv"


def layer_path(layer: str, scale: str, table: str) -> str:
    """Đường dẫn bảng Delta của một lớp, ví dụ s3a://bronze/1M/customer."""
    return f"s3a://{layer}/{scale}/{table}"
