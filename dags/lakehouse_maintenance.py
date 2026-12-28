"""DAG bảo trì hằng tuần để hệ thống chạy lâu dài ổn định.

    delta_maintenance: OPTIMIZE + VACUUM (giữ 7 ngày) mọi bảng Delta đang có
    clean_airflow_logs: xóa log task Airflow cũ hơn 30 ngày

DAG ở trạng thái TẠM DỪNG khi được deploy (is_paused_upon_creation=True): không tự chạy cho tới khi
người vận hành bật trên giao diện Airflow. Khi bật: chạy 02:00 sáng Chủ nhật (UTC), không chạy bù (catchup=False).
VACUUM giữ đủ 7 ngày nên chạy đồng thời với pipeline vẫn an toàn.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="lakehouse_maintenance",
    description="Bảo trì Delta Lake và log Airflow",
    start_date=datetime(2026, 1, 1),
    schedule="0 2 * * 0",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["maintenance"],
) as dag:
    delta = BashOperator(
        task_id="delta_maintenance",
        execution_timeout=timedelta(hours=2),
        bash_command="spark-submit --master local[2] --driver-memory 2g /opt/airflow/jobs/delta_maintenance.py",
    )
    logs = BashOperator(
        task_id="clean_airflow_logs",
        execution_timeout=timedelta(minutes=10),
        bash_command="find /opt/airflow/logs -type f -name '*.log' -mtime +30 -delete; "
                     "find /opt/airflow/logs -mindepth 1 -type d -empty -delete; echo LOGS_CLEANED",
    )
    delta >> logs
