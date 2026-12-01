"""Cấu hình chung cho kiểm thử (mục 4.1).

SparkSession chạy local, một luồng, không cần MinIO: các test chỉ dùng DataFrame nhỏ tự tạo,
nên chạy được trên máy dev và trong Jenkins mà không cần bật stack.
"""
import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("medallion-unit-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
