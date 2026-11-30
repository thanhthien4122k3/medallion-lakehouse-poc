"""DAG mục 3.4: xóa dữ liệu cá nhân của khách hàng theo yêu cầu.

Trigger với cấu hình, ví dụ:
    airflow dags trigger silver_forget --conf '{"scale": "1M", "customer_id": "C00000004",
        "requested_by": "dpo@example.com", "reason": "Yêu cầu của khách hàng"}'
Mã yêu cầu (request_id) lấy theo run_id của Airflow để truy vết.
"""
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="silver_forget",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    params={
        "scale": Param("1M", enum=["1M", "5M", "10M"]),
        "customer_id": Param("", type="string", description="Một hoặc nhiều customer_id, cách nhau bởi dấu cách"),
        "requested_by": Param("", type="string"),
        "reason": Param("", type="string"),
    },
    tags=["medallion", "silver", "governance"],
) as dag:
    # Tham số tự do (người yêu cầu, lý do) truyền qua biến môi trường để không bị shell
    # diễn giải sai khi có dấu cách, dấu nháy hay tiếng Việt.
    BashOperator(
        task_id="erase_customer_pii",
        env={
            "REQ_CUSTOMER_IDS": "{{ params.customer_id }}",
            "REQ_BY": "{{ params.requested_by }}",
            "REQ_REASON": "{{ params.reason }}",
        },
        append_env=True,
        bash_command=(
            "spark-submit --master local[2] --driver-memory 2g "
            "/opt/airflow/jobs/silver_forget.py --scale {{ params.scale }} "
            "--customer-id $REQ_CUSTOMER_IDS "
            '--requested-by "$REQ_BY" --reason "$REQ_REASON" '
            "--request-id '{{ run_id | replace(':', '') | replace('+', '') }}'"
        ),
    )
