"""Mục 5.1: đo thời gian chạy từng job của pipeline Medallion và ghi ra bảng kết quả.

Mỗi lần chạy (một quy mô, một chế độ Spark, một lần lặp) gồm 3 job chạy nối tiếp:

    bronze_ingest  ->  silver_clean (--full-refresh)  ->  gold_nii

- Thời gian đo là wall-clock của cả lệnh spark-submit (gồm khởi động JVM và SparkSession),
  tức thời gian một task Airflow thực sự mất.
- Để các lần lặp làm cùng một khối lượng việc: Bronze dùng batch_id cố định
  bench_<quy mô> (ghi đè đúng batch đó), Silver chạy --full-refresh (dựng lại từ batch đó,
  không MERGE vào dữ liệu lần trước), Gold vốn tính lại toàn bộ.
- Mỗi job vẫn ghi audit_log như bình thường, với run_by = benchmark:<run_id>, nên có thể
  đối chiếu số dòng đọc/ghi và phiên bản code (code_version) của từng lần đo.
- Một job lỗi thì các job sau của lần chạy đó bị bỏ qua (ghi trạng thái SKIPPED).

Kết quả (tự cập nhật sau mỗi job):
    <results>/benchmark_runs.csv      mỗi job một dòng, chỉ ghi thêm, không sửa dòng cũ
    <results>/benchmark_summary.csv   trung bình, độ lệch chuẩn, min, max theo quy mô × chế độ × job
    <results>/benchmark_summary.md    bảng trên dạng Markdown để xem nhanh
    <results>/logs/<run_id>_<job>.log log đầy đủ của từng job

Chế độ Spark:
    local[N]    driver và executor trong cùng một JVM, N luồng
    standalone  executor trên cụm Spark Standalone (cần bật profile standalone)

Chạy trong container (xem bench/run_benchmark.ps1), ví dụ:
    python bench/benchmark.py --scales 1M --modes "local[2]" --reps 1
    python bench/benchmark.py --scales 1M,5M --modes "local[2],local[4],standalone" --reps 3
"""
import argparse
import csv
import os
import re
import socket
import statistics
import subprocess
import sys
import time
import uuid
import zipfile
from datetime import datetime, timezone
from pathlib import Path

SCALES = ("1M", "5M", "10M")
JOBS = ("bronze_ingest", "silver_clean", "gold_nii")
TOTAL = "pipeline_total"

RUN_FIELDS = [
    "run_id", "started_utc", "scale", "mode", "rep", "job", "status", "exit_code", "wall_sec",
    "audit_id", "code_version", "spark_master", "cores", "driver_memory", "executor_memory",
    "shuffle_partitions", "host",
]
SUMMARY_FIELDS = ["scale", "mode", "job", "n", "mean_sec", "std_sec", "min_sec", "max_sec", "failed"]

AUDIT_RE = re.compile(r"AUDIT_WRITTEN audit_id=(\S+) job=(\S+) status=(\S+)")
LOCAL_RE = re.compile(r"^local\[(\d+)\]$")


def now_utc() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def mode_settings(mode: str, args) -> dict:
    """Tham số spark-submit cho một chế độ; báo lỗi nếu tên chế độ không hợp lệ."""
    m = LOCAL_RE.match(mode)
    if m:
        cores = int(m.group(1))
        return {"master": mode, "cores": cores, "executor_memory": "", "conf": []}
    if mode == "standalone":
        return {
            "master": args.standalone_master,
            "cores": args.standalone_cores,
            "executor_memory": args.executor_memory,
            "conf": [
                f"spark.driver.host={args.driver_host}",
                "spark.driver.bindAddress=0.0.0.0",
                f"spark.executor.memory={args.executor_memory}",
                f"spark.cores.max={args.standalone_cores}",
            ],
        }
    raise ValueError(f"Chế độ không hợp lệ: {mode} (dùng local[N] hoặc standalone)")


def job_command(job: str, scale: str, settings: dict, args, py_files: str) -> list:
    """Lệnh spark-submit của một job, cùng tham số với DAG medallion_pipeline."""
    cmd = ["spark-submit", "--master", settings["master"],
           "--driver-memory", args.driver_memory[job],
           "--conf", f"spark.sql.shuffle.partitions={args.shuffle_partitions}",
           "--py-files", py_files]
    for conf in settings["conf"]:
        cmd += ["--conf", conf]
    cmd += [str(Path(args.jobs_dir) / f"{job}.py"), "--scale", scale]
    if job == "bronze_ingest":
        cmd += ["--batch-id", f"bench_{scale}"]
    elif job == "silver_clean":
        cmd += ["--batch-id", f"bench_{scale}", "--full-refresh"]
    return cmd


def parse_audit(output: str) -> tuple:
    """(audit_id, status) từ dòng AUDIT_WRITTEN mà job in ra; ('', '') nếu không có."""
    found = AUDIT_RE.findall(output)
    if not found:
        return "", ""
    audit_id, _job, status = found[-1]
    return audit_id, status


def read_code_version(jobs_dir: str) -> str:
    path = Path(jobs_dir) / "DEPLOYED_VERSION.txt"
    try:
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.startswith("version="):
                return line.split("=", 1)[1].strip()
    except OSError:
        pass
    return "undeployed"


def append_run(path: Path, row: dict) -> None:
    new = not path.exists() or path.stat().st_size == 0
    with path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=RUN_FIELDS)
        if new:
            writer.writeheader()
        writer.writerow(row)


def load_runs(path: Path) -> list:
    if not path.exists():
        return []
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def summarize(rows: list) -> list:
    """Thống kê theo (quy mô, chế độ, job); thêm dòng pipeline_total = tổng 3 job của mỗi lần
    chạy mà cả 3 job đều SUCCESS. Chỉ tính thời gian của job SUCCESS."""
    groups, failed, per_run = {}, {}, {}
    for r in rows:
        key = (r["scale"], r["mode"], r["job"])
        if r["status"] == "SUCCESS":
            groups.setdefault(key, []).append(float(r["wall_sec"]))
            per_run.setdefault((r["scale"], r["mode"], r["run_id"]), {})[r["job"]] = float(r["wall_sec"])
        else:
            failed[key] = failed.get(key, 0) + 1
            groups.setdefault(key, [])
    for (scale, mode, _run), jobs in per_run.items():
        if all(j in jobs for j in JOBS):
            groups.setdefault((scale, mode, TOTAL), []).append(sum(jobs[j] for j in JOBS))

    order = {s: i for i, s in enumerate(SCALES)}
    job_order = {j: i for i, j in enumerate((*JOBS, TOTAL))}

    def sort_key(key):
        scale, mode, job = key
        m = LOCAL_RE.match(mode)
        return (order.get(scale, 99), (0, int(m.group(1))) if m else (1, 0), job_order.get(job, 99))

    out = []
    for key in sorted(groups, key=sort_key):
        values = groups[key]
        out.append({
            "scale": key[0], "mode": key[1], "job": key[2], "n": len(values),
            "mean_sec": round(statistics.mean(values), 1) if values else "",
            "std_sec": round(statistics.stdev(values), 1) if len(values) > 1 else "",
            "min_sec": round(min(values), 1) if values else "",
            "max_sec": round(max(values), 1) if values else "",
            "failed": failed.get(key, 0),
        })
    return out


def write_atomic(path: Path, text: str) -> None:
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(text, encoding="utf-8", newline="")
    os.replace(tmp, path)


def render_markdown(summary: list, generated: str) -> str:
    lines = [
        "# Kết quả benchmark (tự sinh bởi bench/benchmark.py)",
        "",
        f"Cập nhật: {generated}. Thời gian tính bằng giây (wall-clock của spark-submit). "
        "`n` là số lần đo thành công; `failed` là số lần lỗi hoặc bị bỏ qua.",
        "",
        "| Quy mô | Chế độ | Job | n | Trung bình | Độ lệch chuẩn | Min | Max | failed |",
        "|---|---|---|---:|---:|---:|---:|---:|---:|",
    ]
    for s in summary:
        lines.append(f"| {s['scale']} | {s['mode']} | {s['job']} | {s['n']} | {s['mean_sec']} | "
                     f"{s['std_sec']} | {s['min_sec']} | {s['max_sec']} | {s['failed']} |")
    return "\n".join(lines) + "\n"


def refresh_summary(results: Path) -> None:
    summary = summarize(load_runs(results / "benchmark_runs.csv"))
    rows = [",".join(SUMMARY_FIELDS)]
    rows += [",".join(str(s[f]) for f in SUMMARY_FIELDS) for s in summary]
    write_atomic(results / "benchmark_summary.csv", "\n".join(rows) + "\n")
    write_atomic(results / "benchmark_summary.md", render_markdown(summary, now_utc()))


def build_py_files(jobs_dir: str, dest: Path) -> str:
    """Đóng gói các module dùng chung để executor (kể cả trên cụm Standalone) import được."""
    with zipfile.ZipFile(dest, "w") as zf:
        for py in sorted(Path(jobs_dir).glob("*.py")):
            zf.write(py, py.name)
    return str(dest)


def check_standalone(master: str) -> None:
    host, port = master.replace("spark://", "").split(":")
    try:
        socket.create_connection((host, int(port)), timeout=5).close()
    except OSError as exc:
        raise SystemExit(f"Không kết nối được {master} ({exc}). Bật profile standalone trước.")


def run_job(cmd: list, log_path: Path, env: dict) -> tuple:
    start = time.monotonic()
    with log_path.open("w", encoding="utf-8") as log:
        log.write("$ " + " ".join(cmd) + "\n")
        log.flush()
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                              encoding="utf-8", errors="replace", env=env)
        log.write(proc.stdout)
    return proc.returncode, round(time.monotonic() - start, 1), proc.stdout


def run_matrix(args) -> int:
    results = Path(args.results)
    (results / "logs").mkdir(parents=True, exist_ok=True)
    runs_csv = results / "benchmark_runs.csv"
    py_files = build_py_files(args.jobs_dir, Path("/tmp") / "medallion_jobs.zip")
    # Xen kẽ các chế độ trong mỗi vòng lặp (r1: mọi chế độ, rồi r2...) để yếu tố thay đổi theo
    # thời gian (nhiệt độ máy, cache) không dồn vào một chế độ.
    plan = [(scale, mode, rep) for scale in args.scales for rep in range(1, args.reps + 1)
            for mode in args.modes]
    settings = {mode: mode_settings(mode, args) for mode in args.modes}
    if "standalone" in args.modes:
        check_standalone(args.standalone_master)

    print(f"BENCH_PLAN {len(plan)} lần chạy x {len(JOBS)} job: scales={args.scales} "
          f"modes={args.modes} reps={args.reps}", flush=True)
    failures = 0
    for i, (scale, mode, rep) in enumerate(plan, 1):
        run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{scale}_{mode.replace('[', '').replace(']', '')}" \
                 f"_r{rep}_{uuid.uuid4().hex[:4]}"
        env = dict(os.environ, RUN_BY=f"benchmark:{run_id}", TRIGGER_SOURCE="benchmark")
        broken = False
        for job in JOBS:
            s = settings[mode]
            row = {"run_id": run_id, "started_utc": now_utc(), "scale": scale, "mode": mode, "rep": rep,
                   "job": job, "code_version": read_code_version(args.jobs_dir), "spark_master": s["master"],
                   "cores": s["cores"], "driver_memory": args.driver_memory[job],
                   "executor_memory": s["executor_memory"], "shuffle_partitions": args.shuffle_partitions,
                   "host": socket.gethostname()}
            if broken:
                row.update(status="SKIPPED", exit_code="", wall_sec="", audit_id="")
            else:
                code, wall, output = run_job(job_command(job, scale, s, args, py_files),
                                             results / "logs" / f"{run_id}_{job}.log", env)
                audit_id, audit_status = parse_audit(output)
                status = "SUCCESS" if code == 0 and audit_status == "SUCCESS" else (audit_status or "FAILED")
                row.update(status=status, exit_code=code, wall_sec=wall, audit_id=audit_id)
                broken = status != "SUCCESS"
            append_run(runs_csv, row)
            refresh_summary(results)
            print(f"[{now_utc()}] {i}/{len(plan)} {scale} {mode} r{rep} {job}: {row['status']} "
                  f"{row['wall_sec']}s", flush=True)
        failures += broken
        if i < len(plan) and args.pause:
            time.sleep(args.pause)
    print(f"BENCH_DONE runs={len(plan)} failed_runs={failures} results={results}", flush=True)
    return 1 if failures else 0


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Benchmark pipeline Medallion (mục 5.1).")
    p.add_argument("--scales", default="1M", help="Danh sách quy mô, phân cách bằng dấu phẩy")
    p.add_argument("--modes", default="local[2]", help="Ví dụ: local[2],local[4],local[8],standalone")
    p.add_argument("--reps", type=int, default=1, help="Số lần lặp mỗi tổ hợp")
    p.add_argument("--results", default="/results", help="Thư mục ghi kết quả")
    p.add_argument("--jobs-dir", default="/opt/airflow/jobs", help="Thư mục chứa job đã deploy")
    p.add_argument("--shuffle-partitions", type=int, default=16)
    p.add_argument("--driver-memory-bronze", default="2g")
    p.add_argument("--driver-memory-silver", default="3g")
    p.add_argument("--driver-memory-gold", default="2g")
    p.add_argument("--standalone-master", default="spark://spark-master:7077")
    p.add_argument("--standalone-cores", type=int, default=2, help="spark.cores.max cho chế độ standalone")
    p.add_argument("--executor-memory", default="1g", help="spark.executor.memory cho chế độ standalone")
    p.add_argument("--driver-host", default=socket.gethostname(),
                   help="Tên host để executor Standalone kết nối ngược về driver")
    p.add_argument("--pause", type=int, default=5, help="Số giây nghỉ giữa hai lần chạy")
    args = p.parse_args(argv)
    args.scales = [s.strip() for s in args.scales.split(",") if s.strip()]
    args.modes = [m.strip() for m in args.modes.split(",") if m.strip()]
    bad = [s for s in args.scales if s not in SCALES]
    if bad:
        p.error(f"Quy mô không hợp lệ: {bad}")
    for mode in args.modes:
        try:
            mode_settings(mode, args)
        except ValueError as exc:
            p.error(str(exc))
    if args.reps < 1:
        p.error("--reps phải >= 1")
    args.driver_memory = {"bronze_ingest": args.driver_memory_bronze, "silver_clean": args.driver_memory_silver,
                          "gold_nii": args.driver_memory_gold}
    return args


if __name__ == "__main__":
    sys.exit(run_matrix(parse_args()))
