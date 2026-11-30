"""DAG mục 3.2: làm sạch Bronze sang Silver, tách dòng lỗi vào quarantine, ghi số liệu DQ.

Chọn quy mô khi trigger (mặc định 1M): airflow dags trigger silver_clean --conf '{"scale": "5M"}'.
Mặc định xử lý batch Bronze mới nhất của quy mô đó.
"""
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="silver_clean",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={"scale": Param("1M", enum=["1M", "5M", "10M"])},
    tags=["medallion", "silver"],
) as dag:
    BashOperator(
        task_id="clean_bronze_to_silver",
        bash_command=(
            "spark-submit --master local[2] --driver-memory 3g "
            "--conf spark.sql.shuffle.partitions=16 "
            "/opt/airflow/jobs/silver_clean.py --scale {{ params.scale }}"
        ),
    )
