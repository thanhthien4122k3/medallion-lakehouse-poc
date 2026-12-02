"""Mục 5.3: kiểm chứng chất lượng - đối chiếu lỗi Silver bắt được với ground truth, theo từng khóa.

Ground truth (mục 2.3) liệt kê từng lỗi đã cài: (bảng, khóa, cột, loại lỗi). Quarantine của
Silver (mục 3.2) giữ từng dòng lỗi với mảng mã dq_reasons "<loại>:<cột>". Job này so khớp hai
tập ở mức (bảng, khóa, loại lỗi, cột), không chỉ so tổng số lượng:

    TP  lỗi có trong ground truth và Silver bắt đúng khóa, đúng loại, đúng cột
    FN  lỗi có trong ground truth nhưng Silver không bắt (bỏ sót)
    FP  Silver gắn lỗi nhưng ground truth không có (bắt nhầm)
    recall    = TP / (TP + FN)   tỷ lệ phát hiện
    precision = TP / (TP + FP)   độ chính xác của cảnh báo

Ánh xạ mã lỗi Silver sang loại lỗi của ground truth (xem jobs/silver_rules.py):
    null:<cột>                         -> null
    duplicate:<cột>                    -> duplicate
    format:<cột>, domain:<cột>, range:<cột> -> format_type
    fk:<cột>                           -> fk (ground truth không cài lỗi này: mọi dòng fk là FP)

Một dòng quarantine có thể mang nhiều mã lỗi; mỗi mã được tính riêng.

Kết quả:
    s3a://gold/<quy mô>/dq_verification     số liệu theo bảng × loại lỗi × cột (Delta, ghi đè)
    --out-csv <file>                        bản CSV của bảng trên (tùy chọn)
In ra tối đa 10 khóa FN/FP mỗi nhóm để điều tra.

Job lỗi (CHECK_FAILED) nếu có FN hoặc FP.

Ví dụ:
    spark-submit --master local[2] jobs/dq_verify.py --scale 1M
    spark-submit --master local[2] jobs/dq_verify.py --scale 1M --batch-id bench_1M --out-csv /results/dq.csv
"""
import argparse
import csv
import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse_audit import audit_run
from lakehouse_common import SCALES, TABLES, build_spark

KEY_COLUMN = {"customer": "customer_id", "account": "account_id", "transaction": "txn_id"}
REASON_TO_TYPE = {"null": "null", "duplicate": "duplicate", "format": "format_type",
                  "domain": "format_type", "range": "format_type", "fk": "fk"}
GROUP = ["table", "error_type", "column"]
METRIC_FIELDS = ["table", "error_type", "column", "expected", "detected", "tp", "fn", "fp", "recall", "precision"]


def reason_type(reason: F.Column) -> F.Column:
    """Loại lỗi của ground truth ứng với một mã dq_reasons; 'other' nếu mã lạ."""
    prefix = F.split(reason, ":").getItem(0)
    expr = F.lit("other")
    for code, error_type in REASON_TO_TYPE.items():
        expr = F.when(prefix == code, F.lit(error_type)).otherwise(expr)
    return expr


def detected_errors(quarantine: DataFrame, table: str) -> DataFrame:
    """Mỗi mã lỗi của mỗi dòng quarantine thành một dòng (table, key, error_type, column)."""
    return (
        quarantine.select(F.col(KEY_COLUMN[table]).alias("key"), F.explode("dq_reasons").alias("reason"))
        .select(F.lit(table).alias("table"), "key", reason_type(F.col("reason")).alias("error_type"),
                F.split("reason", ":").getItem(1).alias("column"))
        .distinct()
    )


def compare(expected: DataFrame, detected: DataFrame) -> DataFrame:
    """Gắn nhãn TP/FN/FP cho từng lỗi (so theo table, key, error_type, column)."""
    cols = ["table", "key", "error_type", "column"]
    e = expected.select(*cols).distinct().withColumn("_e", F.lit(True))
    d = detected.select(*cols).distinct().withColumn("_d", F.lit(True))
    return e.join(d, on=cols, how="full").select(
        *cols,
        F.when(F.col("_e") & F.col("_d"), "TP").when(F.col("_e"), "FN").otherwise("FP").alias("outcome"),
    )


def metrics(labelled: DataFrame) -> list:
    """Số liệu theo bảng × loại lỗi × cột, kèm recall và precision (làm tròn 4 chữ số)."""
    rows = (
        labelled.groupBy(*GROUP)
        .agg(*[F.sum(F.when(F.col("outcome") == o, 1).otherwise(0)).alias(o.lower()) for o in ("TP", "FN", "FP")])
        .orderBy(*GROUP)
        .collect()
    )
    out = []
    for r in rows:
        tp, fn, fp = r["tp"], r["fn"], r["fp"]
        out.append({
            "table": r["table"], "error_type": r["error_type"], "column": r["column"],
            "expected": tp + fn, "detected": tp + fp, "tp": tp, "fn": fn, "fp": fp,
            "recall": round(tp / (tp + fn), 4) if tp + fn else None,
            "precision": round(tp / (tp + fp), 4) if tp + fp else None,
        })
    return out


def totals(rows: list, by: str = None) -> list:
    """Cộng dồn số liệu theo một trường (ví dụ 'error_type'), hoặc toàn bộ nếu by=None."""
    groups = {}
    for r in rows:
        k = r[by] if by else "all"
        g = groups.setdefault(k, {"tp": 0, "fn": 0, "fp": 0})
        for f in ("tp", "fn", "fp"):
            g[f] += r[f]
    out = []
    for k, g in sorted(groups.items()):
        tp, fn, fp = g["tp"], g["fn"], g["fp"]
        out.append({"group": k, "expected": tp + fn, "detected": tp + fp, **g,
                    "recall": round(tp / (tp + fn), 4) if tp + fn else None,
                    "precision": round(tp / (tp + fp), 4) if tp + fp else None})
    return out


def latest_batch(spark, scale: str) -> str:
    q = spark.read.format("delta").load(f"s3a://silver/{scale}/quarantine/transaction")
    return q.orderBy(F.col("dq_ts").desc()).select("batch_id").first()[0]


def main() -> int:
    parser = argparse.ArgumentParser(description="Đối chiếu lỗi Silver với ground truth theo khóa (mục 5.3).")
    parser.add_argument("--scale", choices=SCALES, required=True)
    parser.add_argument("--batch-id", default=None, help="Batch quarantine cần đối chiếu; mặc định batch mới nhất")
    parser.add_argument("--out-csv", default=None, help="Ghi thêm bảng kết quả ra file CSV")
    args = parser.parse_args()
    with audit_run("dq_verify", scale=args.scale) as audit:
        return run(args, audit)


def run(args, audit) -> int:
    spark = build_spark(f"dq_verify_{args.scale}")
    scale = args.scale
    batch_id = args.batch_id or latest_batch(spark, scale)

    truth = (spark.read.option("header", "true").csv(f"s3a://landing/{scale}/ground_truth.csv")
             .select("table", "key", "error_type", "column"))
    truth_rows = truth.count()
    truth_distinct = truth.distinct().count()

    detected = None
    quarantine_rows = 0
    for t in TABLES:
        q = (spark.read.format("delta").load(f"s3a://silver/{scale}/quarantine/{t}")
             .filter(F.col("batch_id") == batch_id))
        quarantine_rows += q.count()
        d = detected_errors(q, t)
        detected = d if detected is None else detected.unionByName(d)

    labelled = compare(truth, detected).cache()
    rows = metrics(labelled)
    by_type = totals(rows, "error_type")
    overall = totals(rows)[0]

    (spark.createDataFrame([(batch_id, *[r[f] for f in METRIC_FIELDS]) for r in rows],
                           "batch_id string, table string, error_type string, column string, expected long, "
                           "detected long, tp long, fn long, fp long, recall double, precision double")
     .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
     .save(f"s3a://gold/{scale}/dq_verification"))

    if args.out_csv:
        with open(args.out_csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=["scale", "batch_id", *METRIC_FIELDS])
            w.writeheader()
            for r in rows:
                w.writerow({"scale": scale, "batch_id": batch_id, **r})

    print(f"DQV scale={scale} batch_id={batch_id} ground_truth_rows={truth_rows} "
          f"ground_truth_distinct={truth_distinct} quarantine_rows={quarantine_rows}")
    for r in rows:
        print("DQV_ROW " + " ".join(f"{k}={r[k]}" for k in METRIC_FIELDS))
    for r in by_type:
        print("DQV_TYPE " + " ".join(f"{k}={r[k]}" for k in r))
    print("DQV_ALL " + " ".join(f"{k}={overall[k]}" for k in overall))
    for outcome in ("FN", "FP"):
        sample = labelled.filter(F.col("outcome") == outcome).orderBy(*GROUP, "key").limit(10).collect()
        for s in sample:
            print(f"DQV_{outcome} table={s['table']} error_type={s['error_type']} column={s['column']} key={s['key']}")

    ok = overall["fn"] == 0 and overall["fp"] == 0 and truth_rows == truth_distinct
    print(f"DQV_{'OK' if ok else 'MISMATCH'} recall={overall['recall']} precision={overall['precision']}")
    labelled.unpersist()
    audit.update(
        batch_id=batch_id,
        status="SUCCESS" if ok else "CHECK_FAILED",
        rows_read=truth_rows + quarantine_rows,
        rows_written=len(rows),
        details={"tp": overall["tp"], "fn": overall["fn"], "fp": overall["fp"],
                 "recall": overall["recall"], "precision": overall["precision"],
                 "by_type": {r["group"]: {"recall": r["recall"], "precision": r["precision"]} for r in by_type}},
    )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
