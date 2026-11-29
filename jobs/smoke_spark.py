"""Spark job mẫu (mục 1.3): kiểm tra Spark chạy được và in phiên bản.

Chạy thử trong container Airflow:
    spark-submit --master local[2] /opt/airflow/jobs/smoke_spark.py
"""
from pyspark.sql import SparkSession


def main() -> None:
    spark = SparkSession.builder.appName("smoke_spark").getOrCreate()
    count = spark.range(1000).count()
    print(f"SMOKE_OK spark_version={spark.version} rows={count}")
    spark.stop()


if __name__ == "__main__":
    main()
