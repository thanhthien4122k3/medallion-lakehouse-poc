"""DAG mẫu (mục 1.3): Airflow gọi spark-submit chạy job jobs/smoke_spark.py."""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="spark_smoke",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["poc", "smoke-test"],
) as dag:
    BashOperator(
        task_id="spark_submit_smoke",
        bash_command="spark-submit --master local[2] /opt/airflow/jobs/smoke_spark.py",
    )
