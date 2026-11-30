"""Mục 3.8: kiểm tra quyền thực tế của từng user MinIO so với bảng ACCESS.

Chạy từ thư mục gốc repo, sau setup_iam.py:
    python infra/minio/check_access.py

Với mỗi user và mỗi bucket, thử:
    đọc : liệt kê bucket (mc ls)
    ghi : tải lên một object thử ở prefix _access_check/ rồi xóa ngay
So kết quả với quyền kỳ vọng; in ma trận và thoát với mã lỗi nếu có ô lệch.
"""
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from iam_config import ACCESS, BUCKETS, USERS, secret_var  # noqa: E402
from setup_iam import CONTAINER, read_env  # noqa: E402


def run(script: str, env_vars: dict) -> bool:
    cmd = ["docker", "exec"]
    for k, v in env_vars.items():
        cmd += ["-e", f"{k}={v}"]
    cmd += [CONTAINER, "sh", "-c", script]
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace").returncode == 0


def main() -> int:
    env = read_env()
    mismatches = 0
    header = f"{'user':14s} {'nhóm':17s} " + " ".join(f"{b:>9s}" for b in BUCKETS)
    print(header)
    for user, group in USERS.items():
        creds = {"U": user, "P": env[secret_var(user)]}
        alias = f"chk_{user}"
        run(f'mc alias set {alias} http://localhost:9000 "$U" "$P" >/dev/null', creds)
        cells = []
        for bucket in BUCKETS:
            can_read = run(f"mc ls {alias}/{bucket}/ >/dev/null 2>&1", {})
            obj = f"{alias}/{bucket}/_access_check/{user}.txt"
            can_write = run(f"echo test | mc pipe {obj} >/dev/null 2>&1 && mc rm {obj} >/dev/null 2>&1", {})
            got = "rw" if (can_read and can_write) else "r" if can_read else "w" if can_write else "-"
            expected = ACCESS[group].get(bucket, "-")
            ok = got == expected
            mismatches += not ok
            cells.append(f"{got:>6s}{'   ' if ok else ' !!'}")
        run(f"mc alias remove {alias} >/dev/null 2>&1", {})
        print(f"{user:14s} {group:17s} " + " ".join(cells))

    bi_bronze = "-" if ACCESS["bi-analyst"].get("bronze") is None else "?"
    print(f"\nKý hiệu: rw đọc/ghi, r chỉ đọc, - không truy cập, !! lệch so với kỳ vọng.")
    print(f"ACCESS_{'OK' if mismatches == 0 else 'MISMATCH'} mismatches={mismatches} "
          f"bi_user_on_bronze_expected={bi_bronze}")
    return 0 if mismatches == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
