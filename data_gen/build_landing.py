"""Tạo lại toàn bộ dữ liệu landing (mục 2.4) từ đầu, chỉ cần seed và script.

Với mỗi quy mô (1M, 5M, 10M) thực hiện:
    1. Sinh dữ liệu sạch vào <data-dir>/raw/<quy mô>           (generate.py)
    2. Cài lỗi và ghi ground truth vào <data-dir>/landing/<quy mô>  (inject_errors.py)
    3. Đưa landing lên MinIO bucket landing/<quy mô>             (cần stack Docker đang chạy)
    4. Xóa raw nếu không truyền --keep-raw (raw sinh lại được từ seed)

Bước đã có kết quả (manifest.json hoặc ground_truth_summary.json) sẽ được bỏ qua,
trừ khi truyền --force.

Ví dụ:
    python data_gen/build_landing.py                       # cả 3 quy mô, có upload lên MinIO
    python data_gen/build_landing.py --scales 1M --no-upload
"""
import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from generate import SCALES, generate  # noqa: E402
from inject_errors import inject  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = REPO_ROOT / "data"
# Tên network do docker compose tạo ra từ project "medallion-poc" (infra/docker-compose.yml).
COMPOSE_NETWORK = "medallion-poc_default"
# Image mc có sẵn trong image MinIO đang dùng, không cần kéo thêm image.
MC_IMAGE = "bitnamilegacy/minio:2024.6.6"


def upload_to_minio(local_dir: Path, scale: str, access_key: str, secret_key: str) -> None:
    script = (
        f"mc alias set local http://medallion-minio:9000 {access_key} {secret_key} >/dev/null 2>&1 && "
        f"mc cp --recursive /data/ local/landing/{scale}/"
    )
    cmd = [
        "docker", "run", "--rm",
        "--network", COMPOSE_NETWORK,
        "-v", f"{local_dir}:/data:ro",
        "--entrypoint", "sh",
        MC_IMAGE,
        "-c", script,
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(
            f"Upload {scale} lên MinIO thất bại. Kiểm tra stack Docker đã chạy chưa "
            f"(docker compose -f infra/docker-compose.yml up -d).\n{result.stderr.strip()}"
        )
    print(f"  đã upload landing/{scale}/ lên MinIO")


def build_scale(scale: str, seed: int, data_dir: Path, upload: bool, keep_raw: bool, force: bool,
                access_key: str, secret_key: str) -> None:
    raw_dir = data_dir / "raw" / scale
    landing_dir = data_dir / "landing" / scale
    print(f"[{scale}] seed={seed}")

    need_landing = force or not (landing_dir / "ground_truth_summary.json").exists()

    if need_landing:
        if force or not (raw_dir / "manifest.json").exists():
            if raw_dir.exists():
                shutil.rmtree(raw_dir)
            print(f"  sinh dữ liệu sạch -> {raw_dir}")
            generate(scale, seed, raw_dir)
        if landing_dir.exists():
            shutil.rmtree(landing_dir)
        print(f"  cài lỗi -> {landing_dir}")
        summary = inject(raw_dir, landing_dir, seed)
        print(f"  tổng lỗi: {summary['total_errors']}")
    else:
        print(f"  bỏ qua sinh dữ liệu và cài lỗi, đã có {landing_dir}")

    if upload:
        upload_to_minio(landing_dir.resolve(), scale, access_key, secret_key)

    if not keep_raw and raw_dir.exists():
        shutil.rmtree(raw_dir)
        print(f"  đã xóa raw {raw_dir} (sinh lại được từ seed)")


def main() -> None:
    import os

    parser = argparse.ArgumentParser(description="Tạo lại dữ liệu landing từ seed (mục 2.4).")
    parser.add_argument("--scales", nargs="+", choices=list(SCALES), default=list(SCALES),
                        help="Các quy mô cần tạo (mặc định: 1M 5M 10M)")
    parser.add_argument("--seed", type=int, default=42, help="Seed tái lập (mặc định 42)")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR,
                        help="Thư mục dữ liệu (mặc định: <repo>/data)")
    parser.add_argument("--no-upload", action="store_true", help="Không đưa lên MinIO")
    parser.add_argument("--keep-raw", action="store_true", help="Giữ lại dữ liệu sạch sau khi tạo landing")
    parser.add_argument("--force", action="store_true", help="Sinh lại dù đã có kết quả")
    args = parser.parse_args()

    access_key = os.getenv("MINIO_ROOT_USER", "minioadmin")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")

    for scale in args.scales:
        build_scale(scale, args.seed, args.data_dir, not args.no_upload, args.keep_raw, args.force,
                    access_key, secret_key)

    print("Xong.")


if __name__ == "__main__":
    main()
