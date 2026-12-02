"""Kiểm thử phần không cần Spark của bench/benchmark.py (mục 5.1)."""
import pytest

import benchmark as bm


def args_for(*extra):
    return bm.parse_args(["--results", "/tmp/r", *extra])


def test_parse_args_splits_lists_and_rejects_bad_values():
    a = args_for("--scales", "1M, 5M", "--modes", "local[2],standalone", "--reps", "3")
    assert a.scales == ["1M", "5M"] and a.modes == ["local[2]", "standalone"] and a.reps == 3
    for bad in (["--scales", "2M"], ["--modes", "local[x]"], ["--modes", "yarn"], ["--reps", "0"]):
        with pytest.raises(SystemExit):
            args_for(*bad)


def test_job_command_matches_pipeline_and_fixes_batch():
    a = args_for()
    local = bm.mode_settings("local[4]", a)
    assert local["cores"] == 4 and local["conf"] == []
    bronze = bm.job_command("bronze_ingest", "1M", local, a, "/tmp/j.zip")
    assert bronze[:3] == ["spark-submit", "--master", "local[4]"]
    assert bronze[-4:] == ["--scale", "1M", "--batch-id", "bench_1M"]
    silver = bm.job_command("silver_clean", "5M", local, a, "/tmp/j.zip")
    assert silver[-3:] == ["--batch-id", "bench_5M", "--full-refresh"]
    assert "--driver-memory" in silver and silver[silver.index("--driver-memory") + 1] == "3g"
    gold = bm.job_command("gold_nii", "1M", local, a, "/tmp/j.zip")
    assert gold[-2:] == ["--scale", "1M"]

    sa = bm.mode_settings("standalone", args_for("--driver-host", "bench", "--standalone-cores", "4"))
    assert sa["master"] == "spark://spark-master:7077" and sa["cores"] == 4
    assert "spark.driver.host=bench" in sa["conf"] and "spark.cores.max=4" in sa["conf"]


def test_parse_audit_takes_last_line():
    out = ("noise\nAUDIT_WRITTEN audit_id=aaa job=gold_nii status=FAILED path=x\n"
           "AUDIT_WRITTEN audit_id=bbb job=gold_nii status=SUCCESS path=s3a://gold/audit_log\n")
    assert bm.parse_audit(out) == ("bbb", "SUCCESS")
    assert bm.parse_audit("no audit here") == ("", "")


def row(run, job, sec, status="SUCCESS", scale="1M", mode="local[2]"):
    return {"run_id": run, "scale": scale, "mode": mode, "job": job, "status": status, "wall_sec": str(sec)}


def test_summarize_stats_total_and_failures():
    rows = [
        row("r1", "bronze_ingest", 10), row("r1", "silver_clean", 20), row("r1", "gold_nii", 30),
        row("r2", "bronze_ingest", 14), row("r2", "silver_clean", 24), row("r2", "gold_nii", 34),
        # r3 lỗi ở Silver: Gold bị bỏ qua, không tính vào pipeline_total
        row("r3", "bronze_ingest", 12), row("r3", "silver_clean", "", "FAILED"), row("r3", "gold_nii", "", "SKIPPED"),
        row("r4", "bronze_ingest", 5, mode="local[8]"),
        row("r5", "bronze_ingest", 7, mode="standalone"),
    ]
    by = {(s["mode"], s["job"]): s for s in bm.summarize(rows)}
    b = by[("local[2]", "bronze_ingest")]
    assert (b["n"], b["mean_sec"], b["min_sec"], b["max_sec"], b["std_sec"]) == (3, 12.0, 10.0, 14.0, 2.0)
    assert by[("local[2]", "silver_clean")]["failed"] == 1 and by[("local[2]", "silver_clean")]["n"] == 2
    gold = by[("local[2]", "gold_nii")]
    assert gold["n"] == 2 and gold["failed"] == 1
    total = by[("local[2]", bm.TOTAL)]
    assert total["n"] == 2 and total["mean_sec"] == 66.0
    assert by[("local[8]", "bronze_ingest")]["std_sec"] == ""  # một lần đo: không có độ lệch chuẩn
    # Thứ tự: local[2] trước local[8], standalone cuối
    modes = [s["mode"] for s in bm.summarize(rows)]
    assert modes.index("local[8]") > modes.index("local[2]") and modes[-1] == "standalone"


def test_results_files_are_appended_and_refreshed(tmp_path):
    runs = tmp_path / "benchmark_runs.csv"
    base = {f: "" for f in bm.RUN_FIELDS}
    bm.append_run(runs, {**base, **row("r1", "bronze_ingest", 10)})
    bm.append_run(runs, {**base, **row("r1", "silver_clean", 20)})
    assert len(bm.load_runs(runs)) == 2
    assert runs.read_text(encoding="utf-8").count("run_id") == 1  # tiêu đề chỉ ghi một lần
    bm.refresh_summary(tmp_path)
    assert "silver_clean" in (tmp_path / "benchmark_summary.csv").read_text(encoding="utf-8")
    assert "| 1M | local[2] | bronze_ingest | 1 | 10.0 |" in (tmp_path / "benchmark_summary.md").read_text(
        encoding="utf-8")


def test_read_code_version(tmp_path):
    assert bm.read_code_version(str(tmp_path)) == "undeployed"
    (tmp_path / "DEPLOYED_VERSION.txt").write_text("version=abc123\ndeployed_at=x\n", encoding="utf-8")
    assert bm.read_code_version(str(tmp_path)) == "abc123"
