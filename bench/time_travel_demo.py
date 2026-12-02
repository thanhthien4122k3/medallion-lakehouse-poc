"""Mục 5.5: demo Delta Lake Time Travel - khôi phục bảng sau một thao tác xóa nhầm.

Kịch bản trên bảng silver/<quy mô>/transaction:
1. Ghi lại phiên bản hiện tại (v_truoc) và "dấu vân tay" của bảng: số dòng, tổng amount,
   tổng xxhash64 của txn_id (đổi bất kỳ dòng nào cũng làm dấu vân tay đổi).
2. Sự cố: DELETE nhầm toàn bộ giao dịch của một ngày.
3. Đọc lại dữ liệu cũ mà chưa cần khôi phục: VERSION AS OF v_truoc và TIMESTAMP AS OF
   (thời điểm trước sự cố).
4. Khôi phục: RESTORE TABLE ... TO VERSION AS OF v_truoc.
5. Kiểm tra: dấu vân tay sau khôi phục = trước sự cố; lịch sử bảng có đủ DELETE và RESTORE.

Ví dụ:
    spark-submit --master local[2] bench/time_travel_demo.py --scale 1M --day 2026-06-29
"""
import argparse
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, "/opt/airflow/jobs")

from delta.tables import DeltaTable  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from lakehouse_audit import audit_run  # noqa: E402
from lakehouse_common import SCALES, build_spark, layer_path  # noqa: E402


def fingerprint(df) -> tuple:
    r = df.agg(F.count("*").alias("rows"), F.sum("amount").alias("amount"),
               F.sum(F.xxhash64("txn_id")).alias("h")).first()
    return r["rows"], str(r["amount"]), r["h"]


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc):%H:%M:%S}] {msg}", flush=True)


def main() -> int:
    p = argparse.ArgumentParser(description="Demo Time Travel và RESTORE (mục 5.5).")
    p.add_argument("--scale", choices=SCALES, default="1M")
    p.add_argument("--day", default="2026-06-29", help="Ngày giao dịch bị xóa nhầm (yyyy-MM-dd)")
    args = p.parse_args()
    with audit_run("time_travel_demo", scale=args.scale) as audit:
        return run(args, audit)


def run(args, audit) -> int:
    spark = build_spark(f"time_travel_demo_{args.scale}")
    path = layer_path("silver", args.scale, "transaction")
    table = DeltaTable.forPath(spark, path)

    v_before = table.history(1).select("version").first()[0]
    before = fingerprint(spark.read.format("delta").load(path))
    day_rows = spark.read.format("delta").load(path).filter(F.to_date("txn_ts") == args.day).count()
    log(f"TT_BEFORE version={v_before} rows={before[0]} sum_amount={before[1]} hash={before[2]} "
        f"rows_on_{args.day}={day_rows}")

    time.sleep(2)  # tách thời điểm trước sự cố với commit DELETE (TIMESTAMP AS OF tính theo giây)
    ts_before = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    time.sleep(2)

    table.delete(F.to_date("txn_ts") == args.day)
    after_delete = fingerprint(spark.read.format("delta").load(path))
    v_delete = table.history(1).select("version").first()[0]
    log(f"TT_INCIDENT DELETE giao dịch ngày {args.day}: version={v_delete} rows={after_delete[0]} "
        f"(mất {before[0] - after_delete[0]} dòng)")

    by_version = fingerprint(spark.read.format("delta").option("versionAsOf", v_before).load(path))
    by_time = fingerprint(spark.read.format("delta").option("timestampAsOf", ts_before).load(path))
    log(f"TT_READ_OLD versionAsOf={v_before} rows={by_version[0]} khớp_trước={by_version == before} | "
        f"timestampAsOf='{ts_before}' rows={by_time[0]} khớp_trước={by_time == before}")

    table.restoreToVersion(v_before)
    restored = fingerprint(spark.read.format("delta").load(path))
    v_restore = table.history(1).select("version").first()[0]
    log(f"TT_RESTORE version={v_restore} rows={restored[0]} sum_amount={restored[1]} hash={restored[2]}")

    history = (table.history(3).select("version", "timestamp", "operation", "operationMetrics")
               .orderBy("version").collect())
    for h in history:
        metrics = {k: v for k, v in (h["operationMetrics"] or {}).items()
                   if k in ("numDeletedRows", "numRemovedFiles", "numRestoredFiles", "tableSizeAfterRestore",
                            "numOutputRows", "numCopiedRows")}
        log(f"TT_HISTORY version={h['version']} ts={h['timestamp']} op={h['operation']} {metrics}")

    ok = restored == before and by_version == before and by_time == before and after_delete[0] == before[0] - day_rows
    log(f"TT_{'OK' if ok else 'MISMATCH'} restored_equals_before={restored == before}")
    audit.update(batch_id=f"silver_txn_v{v_before}", status="SUCCESS" if ok else "CHECK_FAILED",
                 rows_read=before[0], rows_written=restored[0],
                 details={"version_before": v_before, "version_delete": v_delete, "version_restore": v_restore,
                          "deleted_rows": before[0] - after_delete[0], "day": args.day,
                          "restored_equals_before": restored == before})
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
