"""Kiểm thử phần xác định người chạy và bản ghi audit (jobs/lakehouse_audit.py)."""
import pytest

import lakehouse_audit
from lakehouse_audit import JobAudit, detect_runner

RUNNER_VARS = ["RUN_BY", "TRIGGER_SOURCE", "AIRFLOW_CTX_DAG_ID", "AIRFLOW_CTX_DAG_RUN_ID",
               "AIRFLOW_CTX_DAG_OWNER", "BUILD_TAG"]


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for var in RUNNER_VARS:
        monkeypatch.delenv(var, raising=False)


def test_airflow_runner(monkeypatch):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "medallion_pipeline")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "manual__2026")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_OWNER", "data-engineering")
    assert detect_runner() == ("airflow", "airflow:data-engineering:medallion_pipeline/manual__2026")


def test_jenkins_runner(monkeypatch):
    monkeypatch.setenv("BUILD_TAG", "jenkins-medallion-ci-12")
    assert detect_runner() == ("jenkins", "jenkins:jenkins-medallion-ci-12")


def test_run_by_overrides_everything(monkeypatch):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "x")
    monkeypatch.setenv("RUN_BY", "dpo@example.com")
    assert detect_runner() == ("custom", "dpo@example.com")


def test_manual_runner_by_default():
    source, run_by = detect_runner()
    assert source == "manual"
    assert run_by.startswith("manual:")


def test_update_rejects_unknown_field():
    audit = JobAudit("job", "1M")
    audit.update(rows_read=10, status="SUCCESS")
    assert audit.rows_read == 10
    with pytest.raises(AttributeError):
        audit.update(rows_readd=1)


def test_audit_written_once_with_failed_status_on_error(monkeypatch):
    written = []

    class FakeSession:
        sparkContext = type("SC", (), {"master": "local[1]"})()

        def stop(self):
            pass

    monkeypatch.setattr(lakehouse_audit.SparkSession, "getActiveSession", staticmethod(lambda: FakeSession()))
    monkeypatch.setattr(lakehouse_audit, "write_audit", lambda spark, audit: written.append(audit))

    with pytest.raises(ValueError):
        with lakehouse_audit.audit_run("job_loi", "1M"):
            raise ValueError("hỏng giữa chừng")
    assert len(written) == 1
    assert written[0].status == "FAILED"
    assert "hỏng giữa chừng" in written[0].error_message

    with lakehouse_audit.audit_run("job_tot", "1M") as audit:
        audit.update(rows_read=5)
    assert len(written) == 2
    assert written[1].status == "SUCCESS"


def test_read_code_version(tmp_path):
    f = tmp_path / "DEPLOYED_VERSION.txt"
    f.write_text("version=abc123\ndeployed_at=2026-12-02T00:00:00Z\n", encoding="utf-8")
    assert lakehouse_audit.read_code_version(f) == "abc123"
    assert lakehouse_audit.read_code_version(tmp_path / "khong_co.txt") == "undeployed"


def test_code_version_is_captured_at_job_start(tmp_path, monkeypatch):
    # Deploy mới trong lúc job đang chạy không được làm đổi phiên bản ghi trong audit.
    f = tmp_path / "DEPLOYED_VERSION.txt"
    f.write_text("version=v1\n", encoding="utf-8")
    monkeypatch.setattr(lakehouse_audit, "VERSION_FILE", f)
    audit = JobAudit("job", "1M")
    f.write_text("version=v2\n", encoding="utf-8")
    assert audit.code_version == "v1"


class _FakeSession:
    sparkContext = type("SC", (), {"master": "local[1]", "cancelAllJobs": lambda self: None})()

    def __init__(self):
        self.stopped = False

    def stop(self):
        self.stopped = True


def test_failed_job_falls_back_to_log_when_audit_write_fails(monkeypatch, capsys):
    # Mục 5.5: MinIO hỏng thì ghi audit cũng lỗi; job phải thoát với lỗi gốc và in AUDIT_FALLBACK.
    session = _FakeSession()
    monkeypatch.setattr(lakehouse_audit.SparkSession, "getActiveSession", staticmethod(lambda: session))

    def broken_write(spark, audit):
        raise OSError("minio: Temporary failure in name resolution")

    monkeypatch.setattr(lakehouse_audit, "write_audit", broken_write)
    with pytest.raises(ValueError, match="lỗi gốc"):
        with lakehouse_audit.audit_run("job_loi", "1M"):
            raise ValueError("lỗi gốc")
    out = capsys.readouterr().out
    assert "AUDIT_FALLBACK" in out and '"status": "FAILED"' in out and "lỗi gốc" in out
    assert "name resolution" in out


def test_failed_job_does_not_hang_when_audit_write_hangs(monkeypatch, capsys):
    import threading
    import time

    release = threading.Event()
    monkeypatch.setattr(lakehouse_audit.SparkSession, "getActiveSession", staticmethod(lambda: _FakeSession()))
    monkeypatch.setattr(lakehouse_audit, "write_audit", lambda spark, audit: release.wait(30))
    monkeypatch.setattr(lakehouse_audit, "AUDIT_FAILURE_TIMEOUT_SEC", 0.5)
    start = time.monotonic()
    with pytest.raises(RuntimeError):
        with lakehouse_audit.audit_run("job_treo", "1M"):
            raise RuntimeError("hỏng")
    assert time.monotonic() - start < 5
    assert "timeout sau 0.5s" in capsys.readouterr().out
    release.set()


def test_build_spark_uses_fast_fail_s3a_settings():
    import lakehouse_common

    assert lakehouse_common.S3A_FAST_FAIL["fs.s3a.attempts.maximum"] == "3"
    assert lakehouse_common.S3A_FAST_FAIL["fs.s3a.retry.limit"] == "3"
