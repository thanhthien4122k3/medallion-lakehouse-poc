"""DAG mẫu để kiểm tra Airflow hoạt động (mục 1.2).

Chạy thủ công từ Airflow UI (http://localhost:8080) với tài khoản admin/admin (chỉ dùng cho PoC local).
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="hello_airflow",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["poc", "smoke-test"],
) as dag:
    BashOperator(
        task_id="say_hello",
        bash_command="echo 'Airflow 2.6 + LocalExecutor hoạt động'",
    )
