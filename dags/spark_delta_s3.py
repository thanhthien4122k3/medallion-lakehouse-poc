"""DAG mục 1.4: Spark ghi và đọc lại bảng Delta trên MinIO (s3a)."""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="spark_delta_s3",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["poc", "smoke-test"],
) as dag:
    BashOperator(
        task_id="delta_write_read_minio",
        bash_command=(
            "spark-submit --master local[2] "
            "--conf spark.jars.ivy=/tmp/.ivy2 "
            "/opt/airflow/jobs/check_delta_s3.py"
        ),
    )
