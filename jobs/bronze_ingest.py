"""Mục 3.1: nạp dữ liệu nguyên bản từ landing vào lớp Bronze (Delta).

Nguyên tắc của lớp Bronze:
- Giữ nguyên dữ liệu nguồn: mọi cột đọc dưới dạng chuỗi, không ép kiểu, không lọc,
  không loại trùng. Dòng lỗi (null, trùng, sai định dạng) vẫn được giữ để lớp Silver xử lý.
- Thêm 3 cột metadata: ingest_ts (thời điểm nạp), source_file (file nguồn),
  batch_id (mã lần nạp).
- Chạy lại cùng batch_id thì ghi đè đúng phần của batch đó (replaceWhere),
  nên không nhân đôi dữ liệu; các batch khác được giữ nguyên.

Kiểm tra: số dòng của batch trong Bronze phải bằng số dòng dữ liệu của file nguồn.
Số dòng nguồn được đếm độc lập bằng cách đọc file dạng text (bỏ dòng tiêu đề),
không dựa vào bộ đọc CSV. Lệch thì job thoát với mã lỗi.

Ví dụ:
    spark-submit --master local[2] jobs/bronze_ingest.py --scale 1M --batch-id manual_001
"""
import argparse
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse_audit import audit_run
from lakehouse_common import SCALES, TABLES, build_spark, landing_path, layer_path


def read_header(spark, path: str) -> list:
    first = spark.read.text(path).first()
    return first[0].split(",")


def count_source_rows(spark, path: str) -> int:
    # Đếm dòng không rỗng của file rồi trừ dòng tiêu đề. Dữ liệu sinh ra không có
    # giá trị nhiều dòng, nên mỗi dòng text là một bản ghi.
    return spark.read.text(path).filter(F.length("value") > 0).count() - 1


def ingest_table(spark, scale: str, table: str, batch_id: str, ingest_ts: datetime) -> dict:
    src = landing_path(scale, table)
    dst = layer_path("bronze", scale, table)

    # Toàn bộ cột là chuỗi: Bronze lưu đúng những gì nguồn gửi.
    columns = read_header(spark, src)
    schema = StructType([StructField(c, StringType(), True) for c in columns])
    df = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(src)
        .withColumn("ingest_ts", F.lit(ingest_ts).cast("timestamp"))
        .withColumn("source_file", F.input_file_name())
        .withColumn("batch_id", F.lit(batch_id))
    )

    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"batch_id = '{batch_id}'")
        .option("mergeSchema", "true")
        .save(dst)
    )

    source_rows = count_source_rows(spark, src)
    bronze_rows = spark.read.format("delta").load(dst).filter(F.col("batch_id") == batch_id).count()
    return {"table": table, "source_rows": source_rows, "bronze_rows": bronze_rows, "path": dst}


def main() -> int:
    parser = argparse.ArgumentParser(description="Nạp landing vào Bronze (mục 3.1).")
    parser.add_argument("--scale", choices=SCALES, required=True)
    parser.add_argument("--batch-id", default=None, help="Mã lần nạp; mặc định theo thời điểm chạy (UTC)")
    parser.add_argument("--tables", nargs="+", choices=TABLES, default=list(TABLES))
    args = parser.parse_args()

    ingest_ts = datetime.now(timezone.utc).replace(microsecond=0)
    batch_id = args.batch_id or ingest_ts.strftime("batch_%Y%m%dT%H%M%SZ")

    with audit_run("bronze_ingest", scale=args.scale) as audit:
        audit.update(batch_id=batch_id)
        spark = build_spark(f"bronze_ingest_{args.scale}")
        results = [ingest_table(spark, args.scale, t, batch_id, ingest_ts) for t in args.tables]

        ok = True
        for r in results:
            status = "OK" if r["source_rows"] == r["bronze_rows"] else "MISMATCH"
            ok &= status == "OK"
            print(f"BRONZE_{status} scale={args.scale} batch_id={batch_id} table={r['table']} "
                  f"source_rows={r['source_rows']} bronze_rows={r['bronze_rows']} path={r['path']}")
        audit.update(
            status="SUCCESS" if ok else "CHECK_FAILED",
            rows_read=sum(r["source_rows"] for r in results),
            rows_written=sum(r["bronze_rows"] for r in results),
            details={r["table"]: {"source_rows": r["source_rows"], "bronze_rows": r["bronze_rows"]} for r in results},
        )
        return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
