"""DAG mục 3.5: tính NII theo ngày và MTD/QTD/YTD ở lớp Gold từ Silver.

Chọn quy mô khi trigger (mặc định 1M): airflow dags trigger gold_nii --conf '{"scale": "5M"}'.
"""
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="gold_nii",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={"scale": Param("1M", enum=["1M", "5M", "10M"])},
    tags=["medallion", "gold"],
) as dag:
    BashOperator(
        task_id="compute_nii_mtd_qtd_ytd",
        bash_command=(
            "spark-submit --master local[2] --driver-memory 2g "
            "--conf spark.sql.shuffle.partitions=16 "
            "/opt/airflow/jobs/gold_nii.py --scale {{ params.scale }}"
        ),
    )
