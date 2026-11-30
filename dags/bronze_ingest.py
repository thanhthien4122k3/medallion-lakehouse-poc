"""DAG mục 3.1: nạp landing vào Bronze.

Chọn quy mô khi trigger (mặc định 1M), ví dụ trên UI: Trigger DAG w/ config {"scale": "5M"}
hoặc CLI: airflow dags trigger bronze_ingest --conf '{"scale": "5M"}'.
batch_id lấy theo run_id của Airflow, nên chạy lại cùng run thì không nhân đôi dữ liệu.
"""
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="bronze_ingest",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={
        "scale": Param("1M", enum=["1M", "5M", "10M"]),
        # Để trống thì dùng run_id làm batch_id. Điền batch_id cũ để nạp lại đúng batch đó
        # (ghi đè phần của batch, không tạo batch mới làm nhân đôi Bronze).
        "batch_id": Param("", type="string"),
    },
    tags=["medallion", "bronze"],
) as dag:
    BashOperator(
        task_id="ingest_landing_to_bronze",
        bash_command=(
            "spark-submit --master local[2] --driver-memory 2g "
            "/opt/airflow/jobs/bronze_ingest.py "
            "--scale {{ params.scale }} "
            "--batch-id '{{ params.batch_id or (run_id | replace(':', '') | replace('+', '')) }}'"
        ),
    )
