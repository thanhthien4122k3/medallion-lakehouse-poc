"""Mục 1.4: ghi và đọc lại bảng Delta trên MinIO qua s3a.

Ghi 10.000 dòng vào s3a://landing/_smoke/delta_check, đọc lại và so khớp số dòng
và tổng giá trị. In dòng DELTA_OK nếu khớp, thoát với mã lỗi nếu không.
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin123")
# Đặt ở landing/_smoke để không lẫn với bảng thật của các lớp bronze/silver/gold.
TARGET = os.getenv("DELTA_CHECK_PATH", "s3a://landing/_smoke/delta_check")
N_ROWS = 10_000


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("check_delta_s3")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )


def main() -> int:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    src = spark.range(N_ROWS).select(
        F.col("id"),
        (F.col("id") * 3 % 997).alias("amount"),
    )
    expected_count = src.count()
    expected_sum = src.agg(F.sum("amount")).first()[0]

    src.write.format("delta").mode("overwrite").save(TARGET)

    back = spark.read.format("delta").load(TARGET)
    got_count = back.count()
    got_sum = back.agg(F.sum("amount")).first()[0]

    print(
        f"DELTA_CHECK path={TARGET} "
        f"expected_count={expected_count} got_count={got_count} "
        f"expected_sum={expected_sum} got_sum={got_sum}"
    )
    spark.stop()

    if got_count == expected_count and got_sum == expected_sum:
        print("DELTA_OK")
        return 0
    print("DELTA_MISMATCH")
    return 1


if __name__ == "__main__":
    sys.exit(main())
