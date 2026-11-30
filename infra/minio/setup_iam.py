"""Mục 3.8: tạo policy, nhóm và user MinIO theo vai trò. Chạy lại an toàn (idempotent).

Chạy từ thư mục gốc repo, khi stack Docker đang chạy:
    python infra/minio/setup_iam.py

- Policy sinh từ bảng ACCESS trong iam_config.py, cũng được ghi ra infra/minio/policies/
  để xem và đưa vào tài liệu.
- Mật khẩu user đọc từ infra/.env (biến <USER>_SECRET). Chưa có thì sinh ngẫu nhiên và
  ghi thêm vào infra/.env (file không commit). Script không in mật khẩu.
- Lệnh mc chạy bên trong container MinIO bằng tài khoản root (MINIO_ROOT_USER/PASSWORD).
"""
import json
import secrets
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from iam_config import ACCESS, USERS, build_policy, policy_name, secret_var  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
ENV_FILE = REPO / "infra" / ".env"
POLICY_DIR = REPO / "infra" / "minio" / "policies"
CONTAINER = "medallion-minio"


def read_env() -> dict:
    if not ENV_FILE.exists():
        return {}
    pairs = {}
    for line in ENV_FILE.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            k, v = line.split("=", 1)
            pairs[k.strip()] = v.strip()
    return pairs


def ensure_secrets(env: dict) -> dict:
    missing = [u for u in USERS if not env.get(secret_var(u))]
    if missing:
        lines = ["", "# Mật khẩu user MinIO theo vai trò (mục 3.8), sinh bởi infra/minio/setup_iam.py"]
        for user in missing:
            value = secrets.token_urlsafe(24)
            env[secret_var(user)] = value
            lines.append(f"{secret_var(user)}={value}")
        with ENV_FILE.open("a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        print(f"đã sinh mật khẩu cho {len(missing)} user và ghi vào infra/.env")
    # Thông tin đăng nhập S3 cho các job Spark (Airflow đọc qua docker-compose).
    if not env.get("PIPELINE_S3_USER"):
        env["PIPELINE_S3_USER"] = "pipeline_svc"
        env["PIPELINE_S3_SECRET"] = env[secret_var("pipeline_svc")]
        with ENV_FILE.open("a", encoding="utf-8") as f:
            f.write("# Job Spark truy cập MinIO bằng tài khoản pipeline_svc thay cho root (mục 3.8)\n"
                    f"PIPELINE_S3_USER={env['PIPELINE_S3_USER']}\n"
                    f"PIPELINE_S3_SECRET={env['PIPELINE_S3_SECRET']}\n")
        print("đã ghi PIPELINE_S3_USER/PIPELINE_S3_SECRET vào infra/.env")
    return env


def mc(script: str, env_vars: dict = None, check: bool = True) -> subprocess.CompletedProcess:
    cmd = ["docker", "exec"]
    for k, v in (env_vars or {}).items():
        cmd += ["-e", f"{k}={v}"]
    cmd += [CONTAINER, "sh", "-c", script]
    result = subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if check and result.returncode != 0:
        raise SystemExit(f"Lỗi khi chạy mc: {result.stderr.strip() or result.stdout.strip()}")
    return result


def main() -> int:
    env = ensure_secrets(read_env())
    root_user = env.get("MINIO_ROOT_USER", "minioadmin")
    root_pw = env.get("MINIO_ROOT_PASSWORD", "minioadmin123")
    mc('mc alias set local http://localhost:9000 "$ROOT_USER" "$ROOT_PW" >/dev/null',
       {"ROOT_USER": root_user, "ROOT_PW": root_pw})

    POLICY_DIR.mkdir(parents=True, exist_ok=True)
    mc("mkdir -p /tmp/iam-policies")
    for group in ACCESS:
        name = policy_name(group)
        path = POLICY_DIR / f"{name}.json"
        path.write_text(json.dumps(build_policy(group), indent=2) + "\n", encoding="utf-8")
        subprocess.run(["docker", "cp", str(path), f"{CONTAINER}:/tmp/iam-policies/{name}.json"],
                       check=True, capture_output=True)
        mc(f"mc admin policy create local {name} /tmp/iam-policies/{name}.json >/dev/null")
        print(f"policy {name}: {ACCESS[group]}")

    for user, group in USERS.items():
        mc('mc admin user add local "$U" "$P" >/dev/null', {"U": user, "P": env[secret_var(user)]})
        mc(f'mc admin group add local {group} "$U" >/dev/null', {"U": user})
        attach = mc(f"mc admin policy attach local {policy_name(group)} --group {group}", check=False)
        if attach.returncode != 0 and "already" not in (attach.stderr + attach.stdout).lower():
            raise SystemExit(f"Không gắn được policy cho nhóm {group}: {attach.stderr.strip()}")
        print(f"user {user} -> nhóm {group}")

    print("IAM_SETUP_OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
