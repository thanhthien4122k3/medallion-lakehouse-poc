"""Bảo trì định kỳ các bảng Delta để hệ thống chạy lâu dài không phình dung lượng.

Mỗi lần Silver MERGE hay Gold ghi đè, Delta giữ lại tệp của phiên bản cũ (phục vụ Time Travel).
Không dọn thì dung lượng MinIO tăng mãi. Job này, cho từng bảng đang tồn tại:
    1. OPTIMIZE (gộp tệp nhỏ) cho bảng Silver/Gold được ghi nhiều lần - bỏ qua với --no-optimize
    2. VACUUM, giữ lại tệp của --retain-hours giờ gần nhất (mặc định 168 giờ = 7 ngày, bằng
       mặc định của Delta), nên Time Travel trong 7 ngày gần nhất vẫn dùng được.

Không xóa dữ liệu hiện hành; chỉ xóa tệp không còn thuộc phiên bản nào trong thời hạn giữ.
Bảng chưa tồn tại (ví dụ quy mô chưa chạy) được bỏ qua.

    spark-submit --master local[2] jobs/delta_maintenance.py
    spark-submit --master local[2] jobs/delta_maintenance.py --scales 1M --retain-hours 336
"""
import argparse
import sys

from lakehouse_audit import audit_run
from lakehouse_common import SCALES, TABLES, build_spark

MIN_RETAIN_HOURS = 168  # dưới mức này Delta coi là nguy hiểm cho truy vấn đang chạy


def maintenance_targets(scales) -> list:
    """Danh sách (đường dẫn, có OPTIMIZE hay không) của các bảng Delta cần bảo trì."""
    targets = []
    for s in scales:
        targets += [(f"s3a://bronze/{s}/{t}", False) for t in TABLES]
        targets += [(f"s3a://silver/{s}/{t}", True) for t in TABLES]
        targets += [(f"s3a://silver/{s}/quarantine/{t}", True) for t in TABLES]
        targets += [(f"s3a://silver/{s}/{t}", True) for t in ("customer_account", "dq_metrics", "erasure_audit")]
        targets += [(f"s3a://gold/{s}/{t}", True) for t in ("nii_daily", "nii_daily_by_segment", "dq_verification")]
    targets.append(("s3a://gold/audit_log", True))
    return targets


def main() -> int:
    p = argparse.ArgumentParser(description="OPTIMIZE + VACUUM các bảng Delta.")
    p.add_argument("--scales", default=",".join(SCALES), help="Danh sách quy mô, phân cách bằng dấu phẩy")
    p.add_argument("--retain-hours", type=int, default=MIN_RETAIN_HOURS)
    p.add_argument("--no-optimize", action="store_true")
    args = p.parse_args()
    if args.retain_hours < MIN_RETAIN_HOURS:
        p.error(f"--retain-hours phải >= {MIN_RETAIN_HOURS} để không làm hỏng truy vấn đang chạy")
    scales = [s.strip() for s in args.scales.split(",") if s.strip() in SCALES]
    with audit_run("delta_maintenance") as audit:
        return run(scales, args, audit)


def run(scales, args, audit) -> int:
    from delta.tables import DeltaTable

    spark = build_spark("delta_maintenance")
    done, skipped, failed = [], 0, []
    for path, optimize in maintenance_targets(scales):
        if not DeltaTable.isDeltaTable(spark, path):
            skipped += 1
            continue
        try:
            table = DeltaTable.forPath(spark, path)
            if optimize and not args.no_optimize:
                table.optimize().executeCompaction()
            table.vacuum(args.retain_hours)
            version = table.history(1).select("version").first()[0]
            done.append(path)
            print(f"MAINT_OK {path} version={version}", flush=True)
        except Exception as exc:  # noqa: BLE001 - một bảng lỗi không dừng cả lượt bảo trì
            failed.append(path)
            print(f"MAINT_FAILED {path}: {str(exc)[:300]}", flush=True)
    print(f"MAINTENANCE_{'OK' if not failed else 'PARTIAL'} tables={len(done)} skipped={skipped} failed={len(failed)}")
    audit.update(status="SUCCESS" if not failed else "CHECK_FAILED", rows_read=len(done) + len(failed),
                 rows_written=len(done),
                 details={"retain_hours": args.retain_hours, "tables": len(done), "skipped": skipped, "failed": failed})
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
