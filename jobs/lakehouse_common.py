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


def build_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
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
