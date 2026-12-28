"""Kiểm tra sức khỏe toàn bộ hệ thống PoC bằng một lệnh (chạy trên máy host, cần Docker).

    python ci/verify_stack.py              # kiểm tra nhanh (~1 phút)
    python ci/verify_stack.py --e2e        # thêm: chạy DAG medallion_pipeline bộ 1M và chờ kết quả (~5 phút)

Các mục kiểm tra:
    containers  mọi container của stack đang chạy, container có healthcheck ở trạng thái healthy
    endpoints   Airflow, MinIO, Spark master, Jenkins trả lời HTTP
    dags        Airflow không có lỗi import, các DAG chính có mặt và không bị tạm dừng
    deploy      phiên bản code Airflow đang chạy (DEPLOYED_VERSION) so với commit HEAD của repo
    data        bucket landing có dữ liệu 1M (cần để chạy pipeline)
    rbac        ma trận phân quyền MinIO khớp thiết kế (infra/minio/check_access.py)
    jenkins     build gần nhất của job medallion-ci thành công
    e2e         (tùy chọn) pipeline Bronze -> Silver -> Gold chạy thành công qua Airflow

Kết quả: mỗi mục một dòng PASS / WARN / FAIL; thoát mã 1 nếu có FAIL.
"""
import argparse
import json
import subprocess
import sys
import time
import urllib.request
from base64 import b64encode
from datetime import datetime, timezone
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SCHED = "medallion-airflow-scheduler"
CORE = ["medallion-minio", "medallion-postgres", "medallion-airflow-webserver", SCHED]
OPTIONAL = ["medallion-spark-master", "medallion-spark-worker", "medallion-jenkins"]
DAGS = ["medallion_pipeline", "bronze_ingest", "silver_clean", "silver_forget", "gold_nii"]
ENDPOINTS = {
    "airflow": "http://localhost:8080/health",
    "minio": "http://localhost:9000/minio/health/live",
    "spark-master": "http://localhost:8081",
    "jenkins": "http://localhost:8090/login",
}

results = []


def report(name: str, status: str, detail: str) -> None:
    results.append(status)
    print(f"{status:<4} {name:<11} {detail}", flush=True)


def sh(cmd: list, timeout: int = 120) -> tuple:
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
        return p.returncode, p.stdout.strip()
    except (OSError, subprocess.TimeoutExpired) as exc:
        return 1, str(exc)


def airflow(*args, timeout: int = 120) -> tuple:
    return sh(["docker", "exec", SCHED, "airflow", *args], timeout=timeout)


def http(url: str, auth: str = None) -> int:
    req = urllib.request.Request(url)
    if auth:
        req.add_header("Authorization", "Basic " + b64encode(auth.encode()).decode())
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code
    except OSError:
        return 0


def check_containers() -> set:
    code, out = sh(["docker", "ps", "-a", "--format", "{{.Names}}|{{.State}}|{{.Status}}"])
    if code:
        report("containers", "FAIL", f"không gọi được Docker: {out[:120]}")
        return set()
    rows = (line.split("|", 2) for line in out.splitlines() if line.startswith("medallion"))
    state = {n: (s, st) for n, s, st in rows}
    running = {n for n, (s, _) in state.items() if s == "running"}
    bad = [n for n in CORE if n not in running]
    unhealthy = [n for n, (_, st) in state.items() if "unhealthy" in st]
    off = [n for n in OPTIONAL if n not in running]
    if bad or unhealthy:
        report("containers", "FAIL", f"không chạy: {bad} | unhealthy: {unhealthy}")
    elif off:
        report("containers", "WARN", f"lõi chạy đủ; chưa bật (profile): {off}")
    else:
        report("containers", "PASS", f"{len(running)} container đang chạy, không có unhealthy")
    return running


def check_endpoints(running: set) -> None:
    for name, url in ENDPOINTS.items():
        code = http(url)
        optional = name in ("spark-master", "jenkins")
        if code == 200:
            report("endpoints", "PASS", f"{name} {url} -> 200")
        else:
            report("endpoints", "WARN" if optional else "FAIL", f"{name} {url} -> {code or 'không kết nối'}")


def check_spark_cluster(running: set) -> None:
    if "medallion-spark-master" not in running:
        return
    try:
        with urllib.request.urlopen("http://localhost:8081/json/", timeout=10) as r:
            info = json.load(r)
    except (OSError, ValueError) as exc:
        report("spark", "WARN", f"không đọc được trạng thái cụm Spark ({exc.__class__.__name__})")
        return
    workers = info.get("aliveworkers", 0)
    report("spark", "PASS" if workers >= 1 else "FAIL",
           f"cụm Standalone: {workers} worker sống, {info.get('cores')} core")


def check_dags() -> None:
    code, out = airflow("dags", "list-import-errors", "-o", "json")
    errors = [] if code or not out.strip().startswith("[") else json.loads(out)
    code2, out2 = airflow("dags", "list", "-o", "json")
    if code2:
        report("dags", "FAIL", f"không đọc được danh sách DAG: {out2[:120]}")
        return
    dags = {d["dag_id"]: d for d in json.loads(out2)}
    missing = [d for d in DAGS if d not in dags]
    paused = [d for d in DAGS if d in dags and str(dags[d].get("paused")).lower() == "true"]
    if errors or missing:
        report("dags", "FAIL", f"lỗi import: {len(errors)} | thiếu: {missing}")
    elif paused:
        report("dags", "WARN", f"đang tạm dừng: {paused}")
    else:
        report("dags", "PASS", f"{len(dags)} DAG, không lỗi import, {len(DAGS)} DAG chính đang bật")


def check_deploy() -> None:
    code, out = sh(["docker", "exec", SCHED, "cat", "/opt/airflow/jobs/DEPLOYED_VERSION.txt"])
    lines = out.splitlines() if not code else []
    deployed = next((x.split("=", 1)[1] for x in lines if x.startswith("version=")), None)
    _, head = sh(["git", "-C", str(REPO), "rev-parse", "HEAD"])
    if not deployed:
        report("deploy", "FAIL", "Airflow chưa có code deploy (chạy ci/deploy_local.ps1 hoặc Jenkins)")
    elif deployed == head:
        report("deploy", "PASS", f"Airflow chạy đúng commit HEAD {head[:7]}")
    else:
        report("deploy", "WARN", f"Airflow chạy {deployed[:40]}, repo HEAD {head[:7]} (push để Jenkins deploy)")


def check_data() -> None:
    code, out = sh(["docker", "exec", "medallion-minio", "sh", "-c", "ls /bitnami/minio/data/landing/1M"])
    files = set(out.split()) if not code else set()
    need = {"customer.csv", "account.csv", "transaction.csv", "ground_truth.csv"}
    if need <= files:
        report("data", "PASS", "landing/1M đủ 3 tệp nguồn và ground truth")
    else:
        report("data", "FAIL", f"landing/1M thiếu {sorted(need - files)} "
                               "(tạo lại: python data_gen/build_landing.py --scales 1M)")


def check_rbac() -> None:
    code, out = sh([sys.executable, str(REPO / "infra" / "minio" / "check_access.py")], timeout=600)
    line = next((x for x in out.splitlines() if x.startswith("ACCESS_")), out[-160:])
    report("rbac", "PASS" if code == 0 and line.startswith("ACCESS_OK") else "FAIL", line)


def check_jenkins() -> None:
    url = "http://localhost:8090/job/medallion-ci/lastBuild/api/json?tree=number,result,building"
    req = urllib.request.Request(url)
    req.add_header("Authorization", "Basic " + b64encode(b"admin:admin").decode())
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            b = json.load(r)
    except OSError as exc:
        report("jenkins", "WARN", f"không đọc được Jenkins ({exc.__class__.__name__}); bật bằng --profile ci")
        return
    status = "PASS" if b.get("result") == "SUCCESS" else ("WARN" if b.get("building") else "FAIL")
    report("jenkins", status, f"build #{b.get('number')}: {b.get('result') or 'đang chạy'}")


def check_e2e(timeout_min: int) -> None:
    run_id = f"verify_1M_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    code, out = airflow("dags", "trigger", "medallion_pipeline", "-r", run_id, "-c", json.dumps({"scale": "1M"}))
    if code:
        report("e2e", "FAIL", f"không kích hoạt được DAG: {out[-160:]}")
        return
    deadline = time.monotonic() + timeout_min * 60
    state = "queued"
    while time.monotonic() < deadline:
        time.sleep(20)
        _, runs = airflow("dags", "list-runs", "-d", "medallion_pipeline", "-o", "json")
        try:
            state = next((r["state"] for r in json.loads(runs) if r["run_id"] == run_id), state)
        except ValueError:
            continue
        if state in ("success", "failed"):
            break
    report("e2e", "PASS" if state == "success" else "FAIL", f"run {run_id}: {state}")


def main() -> int:
    p = argparse.ArgumentParser(description="Kiểm tra sức khỏe hệ thống PoC.")
    p.add_argument("--e2e", action="store_true", help="Chạy thêm pipeline 1M qua Airflow")
    p.add_argument("--skip-rbac", action="store_true", help="Bỏ qua kiểm tra phân quyền (~1 phút)")
    p.add_argument("--e2e-timeout", type=int, default=30, help="Số phút tối đa chờ pipeline")
    args = p.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")

    running = check_containers()
    if SCHED not in running:
        print("Bật stack trước: docker compose -f infra/docker-compose.yml up -d")
        return 1
    check_endpoints(running)
    check_spark_cluster(running)
    check_dags()
    check_deploy()
    check_data()
    if not args.skip_rbac:
        check_rbac()
    check_jenkins()
    if args.e2e:
        check_e2e(args.e2e_timeout)
    fails, warns = results.count("FAIL"), results.count("WARN")
    print(f"VERIFY_{'FAILED' if fails else 'OK'} pass={results.count('PASS')} warn={warns} fail={fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
