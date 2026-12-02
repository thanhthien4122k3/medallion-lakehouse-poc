"""DAG mục 3.7: pipeline Medallion end-to-end Bronze -> Silver -> Gold.

    bronze_ingest  ->  silver_clean  ->  gold_nii

- Cả ba task dùng chung một batch_id: Silver xử lý đúng batch Bronze vừa nạp.
  Mặc định batch_id lấy theo run_id; điền tham số batch_id để chạy lại một batch cũ
  (Bronze ghi đè phần của batch đó, Silver MERGE nên không tạo bản trùng).
- Retry: mỗi task chạy lại tối đa 2 lần khi lỗi, cách nhau 1 phút; có timeout riêng.
  Timeout đặt theo quy mô lớn nhất (10M, ước tính gấp ~10 lần 1M) nên rộng so với 1M; lỗi lưu trữ
  được phát hiện nhanh nhờ cấu hình S3A trong lakehouse_common (mục 5.5), không dựa vào timeout.
- max_active_runs=1: không cho hai lần chạy song song (tránh hết RAM trên máy PoC).
- Log: log của từng task trên Airflow UI, và mỗi job ghi một dòng vào gold/audit_log
  kèm airflow_run_id để truy vết.
- Chạy thủ công (schedule=None). Có thể đặt lịch khi landing nhận dữ liệu mới định kỳ.

Trigger, ví dụ:
    airflow dags trigger medallion_pipeline --conf '{"scale": "1M"}'
    airflow dags trigger medallion_pipeline --conf '{"scale": "1M", "batch_id": "bronze_1M_run1"}'
"""
import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

log = logging.getLogger(__name__)

BATCH_ID = "{{ params.batch_id or (run_id | replace(':', '') | replace('+', '')) }}"
SPARK = "spark-submit --master local[2] --conf spark.sql.shuffle.partitions=16 "


def log_failure(context):
    ti = context["task_instance"]
    log.error("Task %s của run %s lỗi ở lần thử %s/%s: %s", ti.task_id, context["run_id"],
              ti.try_number, ti.max_tries + 1, context.get("exception"))


def log_retry(context):
    ti = context["task_instance"]
    log.warning("Task %s của run %s sẽ chạy lại (lần thử %s): %s", ti.task_id, context["run_id"],
                ti.try_number, context.get("exception"))


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": log_failure,
    "on_retry_callback": log_retry,
}

with DAG(
    dag_id="medallion_pipeline",
    description="Bronze -> Silver -> Gold cho dữ liệu tài chính mô phỏng",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={
        "scale": Param("1M", enum=["1M", "5M", "10M"]),
        "batch_id": Param("", type="string", description="Để trống: dùng run_id. Điền để chạy lại batch cũ"),
    },
    tags=["medallion", "pipeline"],
) as dag:
    bronze = BashOperator(
        task_id="bronze_ingest",
        execution_timeout=timedelta(minutes=30),
        bash_command=SPARK + "--driver-memory 2g /opt/airflow/jobs/bronze_ingest.py "
                             f"--scale {{{{ params.scale }}}} --batch-id '{BATCH_ID}'",
    )
    silver = BashOperator(
        task_id="silver_clean",
        execution_timeout=timedelta(minutes=45),
        bash_command=SPARK + "--driver-memory 3g /opt/airflow/jobs/silver_clean.py "
                             f"--scale {{{{ params.scale }}}} --batch-id '{BATCH_ID}'",
    )
    gold = BashOperator(
        task_id="gold_nii",
        execution_timeout=timedelta(minutes=30),
        bash_command=SPARK + "--driver-memory 2g /opt/airflow/jobs/gold_nii.py --scale {{ params.scale }}",
    )

    bronze >> silver >> gold
