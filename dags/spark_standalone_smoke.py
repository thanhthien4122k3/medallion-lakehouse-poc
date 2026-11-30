"""DAG mục 1.5: chạy cùng các job ở chế độ local và Spark Standalone.

Cần bật profile standalone trước:
    docker compose -f infra/docker-compose.yml --profile standalone up -d

Driver chạy trong container Airflow (client mode); executor chạy trên spark-worker.
spark.driver.host trỏ về tên container scheduler để executor kết nối ngược lại được.
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

STANDALONE = (
    "spark-submit --master spark://spark-master:7077 "
    "--conf spark.driver.host=medallion-airflow-scheduler "
    "--conf spark.driver.bindAddress=0.0.0.0 "
    "--conf spark.executor.memory=1g "
    "--conf spark.cores.max=2 "
)
LOCAL = "spark-submit --master local[2] "

with DAG(
    dag_id="spark_standalone_smoke",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["poc", "smoke-test", "standalone"],
) as dag:
    smoke_local = BashOperator(
        task_id="smoke_local",
        bash_command=LOCAL + "/opt/airflow/jobs/smoke_spark.py",
    )
    smoke_standalone = BashOperator(
        task_id="smoke_standalone",
        bash_command=STANDALONE + "/opt/airflow/jobs/smoke_spark.py",
    )
    delta_standalone = BashOperator(
        task_id="delta_s3_standalone",
        bash_command=STANDALONE + "/opt/airflow/jobs/check_delta_s3.py",
    )

    smoke_local >> smoke_standalone >> delta_standalone
