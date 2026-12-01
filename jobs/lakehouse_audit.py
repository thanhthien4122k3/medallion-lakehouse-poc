"""Mục 3.6: ghi nhật ký kiểm toán cho mỗi lần chạy job vào s3a://gold/audit_log (Delta).

Cách dùng trong job:

    with audit_run("silver_clean", scale="1M") as audit:
        ...
        audit.update(batch_id=b, rows_read=n_in, rows_written=n_out, status="SUCCESS", details={...})
        return 0

- Mỗi lần chạy ghi đúng một dòng khi khối `with` kết thúc, kể cả khi job ném lỗi
  (status = FAILED, kèm error_message). Lỗi vẫn được ném tiếp để job thoát với mã lỗi.
- status: SUCCESS (đạt), CHECK_FAILED (chạy xong nhưng kiểm tra dữ liệu không đạt),
  FAILED (lỗi giữa chừng).
- Người chạy xác định theo nguồn kích hoạt:
    Airflow : biến AIRFLOW_CTX_* do BashOperator truyền vào (DAG, run, task, lần thử)
    Jenkins : biến BUILD_TAG / BUILD_URL
    Chạy tay: user và tên máy (container)
  Có thể ghi đè bằng biến môi trường RUN_BY.
- Khối `with` dừng SparkSession sau khi ghi audit; job không cần gọi spark.stop().
"""
import getpass
import json
import os
import socket
import traceback
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

AUDIT_PATH = os.getenv("AUDIT_LOG_PATH", "s3a://gold/audit_log")

AUDIT_SCHEMA = (
    "audit_id string, job_name string, scale string, batch_id string, status string, "
    "started_ts timestamp, finished_ts timestamp, duration_sec double, "
    "rows_read long, rows_written long, run_by string, trigger_source string, "
    "airflow_dag_id string, airflow_run_id string, airflow_task_id string, airflow_try_number string, "
    "spark_master string, error_message string, details string, code_version string"
)

# Mục 4.3: ci/deploy.sh ghi DEPLOYED_VERSION.txt cạnh các job; đọc lại để mỗi dòng audit
# cho biết job đã chạy bằng phiên bản code nào.
VERSION_FILE = Path(__file__).resolve().parent / "DEPLOYED_VERSION.txt"


def read_code_version(path: Path = None) -> str:
    """Phiên bản code đang chạy (theo lần deploy gần nhất); 'undeployed' nếu không có file."""
    path = path or VERSION_FILE
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.startswith("version="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return "undeployed"


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def detect_runner() -> tuple:
    """Trả về (trigger_source, run_by)."""
    if os.getenv("RUN_BY"):
        return os.getenv("TRIGGER_SOURCE", "custom"), os.environ["RUN_BY"]
    if os.getenv("AIRFLOW_CTX_DAG_ID"):
        dag, run = os.environ["AIRFLOW_CTX_DAG_ID"], os.getenv("AIRFLOW_CTX_DAG_RUN_ID", "")
        owner = os.getenv("AIRFLOW_CTX_DAG_OWNER", "airflow")
        return "airflow", f"airflow:{owner}:{dag}/{run}"
    if os.getenv("BUILD_TAG"):
        return "jenkins", f"jenkins:{os.environ['BUILD_TAG']}"
    try:
        user = getpass.getuser()
    except Exception:  # noqa: BLE001
        user = "unknown"
    return "manual", f"manual:{user}@{socket.gethostname()}"


class JobAudit:
    def __init__(self, job_name: str, scale: str = None):
        self.audit_id = uuid.uuid4().hex
        self.job_name = job_name
        self.scale = scale
        self.batch_id = None
        self.status = None
        self.rows_read = None
        self.rows_written = None
        self.details = {}
        self.error_message = None
        self.started_ts = _now()
        # Đọc phiên bản lúc job BẮT ĐẦU: nếu có deploy mới trong lúc job đang chạy,
        # job vẫn đang dùng code đã nạp từ trước, nên phải ghi phiên bản cũ.
        self.code_version = read_code_version()

    def update(self, **fields) -> None:
        for key, value in fields.items():
            if not hasattr(self, key):
                raise AttributeError(f"JobAudit không có trường {key}")
            setattr(self, key, value)

    def to_row(self, spark: SparkSession) -> tuple:
        finished = _now()
        source, run_by = detect_runner()
        return (
            self.audit_id, self.job_name, self.scale, self.batch_id, self.status,
            self.started_ts, finished, float((finished - self.started_ts).total_seconds()),
            self.rows_read, self.rows_written, run_by, source,
            os.getenv("AIRFLOW_CTX_DAG_ID"), os.getenv("AIRFLOW_CTX_DAG_RUN_ID"),
            os.getenv("AIRFLOW_CTX_TASK_ID"), os.getenv("AIRFLOW_CTX_TRY_NUMBER"),
            spark.sparkContext.master, self.error_message,
            json.dumps(self.details, ensure_ascii=False, default=str),
            self.code_version,
        )


def write_audit(spark: SparkSession, audit: JobAudit) -> None:
    row = audit.to_row(spark)
    # mergeSchema: bảng audit tạo trước mục 4.3 chưa có cột code_version.
    (spark.createDataFrame([row], AUDIT_SCHEMA).write.format("delta").mode("append")
     .option("mergeSchema", "true").save(AUDIT_PATH))
    print(f"AUDIT_WRITTEN audit_id={audit.audit_id} job={audit.job_name} status={audit.status} path={AUDIT_PATH}")


@contextmanager
def audit_run(job_name: str, scale: str = None):
    audit = JobAudit(job_name, scale)
    try:
        yield audit
        if audit.status is None:
            audit.status = "SUCCESS"
    except BaseException as exc:  # gồm cả SystemExit do kiểm tra cấu hình
        if isinstance(exc, SystemExit) and exc.code in (0, None):
            audit.status = audit.status or "SUCCESS"
        else:
            audit.status = "FAILED"
            audit.error_message = "".join(traceback.format_exception_only(type(exc), exc)).strip()[:2000]
        raise
    finally:
        # Dùng lại SparkSession của job nếu còn; không có thì tạo mới để vẫn ghi được audit.
        from lakehouse_common import build_spark

        spark = SparkSession.getActiveSession() or build_spark(f"audit_{job_name}")
        try:
            write_audit(spark, audit)
        finally:
            spark.stop()
