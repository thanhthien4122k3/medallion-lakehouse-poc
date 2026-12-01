"""Mục 3.5: lớp Gold - thu nhập lãi thuần (NII) theo ngày và chỉ tiêu lũy kế MTD, QTD, YTD.

Định nghĩa:
    interest_income  = tổng amount của giao dịch txn_type = 'interest_income' trong ngày
    interest_expense = tổng amount của giao dịch txn_type = 'interest_expense' trong ngày
    nii              = interest_income - interest_expense
    nii_mtd / nii_qtd / nii_ytd = tổng nii từ đầu tháng / quý / năm đến hết ngày đó

Ngày giao dịch lấy theo txn_ts ở múi giờ UTC. Lịch ngày được lấp đủ từ ngày giao dịch
đầu tiên đến ngày cuối cùng, nên ngày không có giao dịch vẫn có dòng (nii = 0) và lũy kế
được giữ nguyên.

Bảng (Delta, ghi đè mỗi lần chạy vì Gold được tính lại hoàn toàn từ Silver):
    s3a://gold/<quy mô>/nii_daily              toàn ngân hàng, mỗi ngày một dòng
    s3a://gold/<quy mô>/nii_daily_by_segment   theo phân khúc khách hàng (retail/sme/corporate);
                                               giao dịch không gắn được khách hàng hợp lệ
                                               vào nhóm 'unknown'

Tự kiểm tra (sai thì job lỗi):
    - YTD của ngày cuối mỗi năm = tổng nii của năm đó
    - MTD của ngày cuối mỗi tháng = tổng nii của tháng đó; tương tự QTD theo quý
    - Tổng nii theo phân khúc = tổng nii toàn ngân hàng, cho từng ngày
    - Tổng interest_income và interest_expense khớp với tổng tính trực tiếp từ Silver

Ví dụ:
    spark-submit --master local[2] jobs/gold_nii.py --scale 1M
"""
import argparse
import sys
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from lakehouse_audit import audit_run
from lakehouse_common import SCALES, build_spark, layer_path

NII_TYPES = ("interest_income", "interest_expense")
MONEY = "decimal(20,2)"


def sum_of_type(txn_type: str):
    """Tổng amount của các giao dịch thuộc một loại, kiểu tiền decimal(20,2)."""
    return F.sum(F.when(F.col("txn_type") == txn_type, F.col("amount")).otherwise(0)).cast(MONEY)


def daily_nii(txn: DataFrame, group_cols: list) -> DataFrame:
    """Tổng lãi thu, lãi chi và NII theo ngày (và theo các cột nhóm thêm)."""
    return (
        txn.filter(F.col("txn_type").isin(*NII_TYPES))
        .withColumn("business_date", F.to_date("txn_ts"))
        .groupBy("business_date", *group_cols)
        .agg(
            sum_of_type("interest_income").alias("interest_income"),
            sum_of_type("interest_expense").alias("interest_expense"),
            F.count("*").alias("nii_txn_count"),
        )
    )


def fill_calendar(spark, daily: DataFrame, group_cols: list) -> DataFrame:
    """Lấp đủ mọi ngày (x mọi nhóm) trong khoảng dữ liệu, ngày trống có giá trị 0."""
    bounds = daily.agg(F.min("business_date").alias("lo"), F.max("business_date").alias("hi")).first()
    calendar = spark.createDataFrame([(bounds["lo"], bounds["hi"])], "lo date, hi date").select(
        F.explode(F.sequence("lo", "hi", F.expr("interval 1 day"))).alias("business_date")
    )
    grid = calendar
    if group_cols:
        grid = calendar.crossJoin(daily.select(*group_cols).distinct())
    return (
        grid.join(daily, on=["business_date", *group_cols], how="left")
        .fillna(0, subset=["interest_income", "interest_expense", "nii_txn_count"])
        .withColumn("interest_income", F.col("interest_income").cast(MONEY))
        .withColumn("interest_expense", F.col("interest_expense").cast(MONEY))
    )


def add_cumulative(df: DataFrame, group_cols: list) -> DataFrame:
    """Thêm nii và các chỉ tiêu lũy kế MTD, QTD, YTD."""
    out = (
        df.withColumn("nii", (F.col("interest_income") - F.col("interest_expense")).cast(MONEY))
        .withColumn("year", F.year("business_date"))
        .withColumn("quarter", F.quarter("business_date"))
        .withColumn("month", F.month("business_date"))
    )
    upto_today = Window.unboundedPreceding, Window.currentRow
    for name, period in (("nii_mtd", ["year", "month"]), ("nii_qtd", ["year", "quarter"]), ("nii_ytd", ["year"])):
        w = Window.partitionBy(*group_cols, *period).orderBy("business_date").rowsBetween(*upto_today)
        out = out.withColumn(name, F.sum("nii").over(w).cast(MONEY))
    return out


def check_cumulative(df: DataFrame, group_cols: list) -> dict:
    """Số dòng sai: lũy kế ở ngày cuối kỳ phải bằng tổng nii của kỳ."""
    errors = {}
    for name, period in (("nii_mtd", ["year", "month"]), ("nii_qtd", ["year", "quarter"]), ("nii_ytd", ["year"])):
        keys = [*group_cols, *period]
        last_day = df.groupBy(*keys).agg(F.max("business_date").alias("business_date"),
                                         F.sum("nii").alias("period_sum"))
        joined = last_day.join(df.select(*keys, "business_date", name), on=[*keys, "business_date"])
        errors[name] = joined.filter(F.col(name) != F.col("period_sum")).count()
    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Gold: NII theo ngày và MTD/QTD/YTD (mục 3.5).")
    parser.add_argument("--scale", choices=SCALES, required=True)
    args = parser.parse_args()
    with audit_run("gold_nii", scale=args.scale) as audit:
        return run(args, audit)


def run(args, audit) -> int:
    spark = build_spark(f"gold_nii_{args.scale}")
    scale = args.scale
    computed_ts = datetime.now(timezone.utc).replace(microsecond=0)

    txn_path = layer_path("silver", scale, "transaction")
    txn = spark.read.format("delta").load(txn_path)
    silver_version = DeltaTable.forPath(spark, txn_path).history(1).select("version").first()[0]
    link = spark.read.format("delta").load(f"s3a://silver/{scale}/customer_account").select("account_id", "segment")
    txn_seg = txn.join(link, on="account_id", how="left").withColumn("segment", F.coalesce("segment", F.lit("unknown")))

    lineage = [F.lit(computed_ts).cast("timestamp").alias("computed_ts"),
               F.lit(silver_version).alias("silver_txn_version")]

    total = add_cumulative(fill_calendar(spark, daily_nii(txn, []), []), [])
    total = total.select("business_date", "year", "quarter", "month", "interest_income", "interest_expense",
                         "nii", "nii_mtd", "nii_qtd", "nii_ytd", "nii_txn_count", *lineage)
    by_seg = add_cumulative(fill_calendar(spark, daily_nii(txn_seg, ["segment"]), ["segment"]), ["segment"])
    by_seg = by_seg.select("business_date", "segment", "year", "quarter", "month", "interest_income",
                           "interest_expense", "nii", "nii_mtd", "nii_qtd", "nii_ytd", "nii_txn_count", *lineage)

    total_path = f"s3a://gold/{scale}/nii_daily"
    seg_path = f"s3a://gold/{scale}/nii_daily_by_segment"
    total.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(total_path)
    by_seg.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(seg_path)

    total_g = spark.read.format("delta").load(total_path)
    seg_g = spark.read.format("delta").load(seg_path)

    cum_errors = check_cumulative(total_g, [])
    seg_errors = check_cumulative(seg_g, ["segment"])
    seg_vs_total = (
        seg_g.groupBy("business_date").agg(F.sum("nii").alias("seg_nii"))
        .join(total_g.select("business_date", "nii"), on="business_date", how="full")
        .filter(F.coalesce(F.col("seg_nii"), F.lit(0)) != F.coalesce(F.col("nii"), F.lit(0))).count()
    )
    direct = txn.groupBy().agg(sum_of_type("interest_income").alias("ii"),
                               sum_of_type("interest_expense").alias("ie")).first()
    gold_sum = total_g.groupBy().agg(F.sum("interest_income").alias("ii"),
                                     F.sum("interest_expense").alias("ie")).first()
    days = total_g.count()
    span = total_g.agg(F.min("business_date"), F.max("business_date")).first()
    segments = sorted(r[0] for r in seg_g.select("segment").distinct().collect())
    last = total_g.orderBy(F.col("business_date").desc()).first()
    rows_read = txn.count()
    seg_rows = seg_g.count()

    sums_ok = direct["ii"] == gold_sum["ii"] and direct["ie"] == gold_sum["ie"]
    ok = sums_ok and seg_vs_total == 0 and not any(cum_errors.values()) and not any(seg_errors.values())
    print(f"GOLD_{'OK' if ok else 'MISMATCH'} scale={scale} table=nii_daily days={days} "
          f"from={span[0]} to={span[1]} silver_txn_version={silver_version}")
    print(f"CHECK cumulative_errors_total={cum_errors} cumulative_errors_by_segment={seg_errors} "
          f"segment_vs_total_mismatch_days={seg_vs_total}")
    print(f"CHECK interest_income silver={direct['ii']} gold={gold_sum['ii']} | "
          f"interest_expense silver={direct['ie']} gold={gold_sum['ie']}")
    print(f"SEGMENTS {segments}")
    print(f"LAST_DAY date={last['business_date']} nii={last['nii']} mtd={last['nii_mtd']} "
          f"qtd={last['nii_qtd']} ytd={last['nii_ytd']}")
    audit.update(
        batch_id=f"silver_txn_v{silver_version}",
        status="SUCCESS" if ok else "CHECK_FAILED",
        rows_read=rows_read,
        rows_written=days + seg_rows,
        details={"nii_daily_rows": days, "nii_daily_by_segment_rows": seg_rows,
                 "last_day": str(last["business_date"]), "nii_ytd_last_day": str(last["nii_ytd"]),
                 "nii_mtd_last_day": str(last["nii_mtd"]),
                 "from": str(span[0]), "to": str(span[1]), "silver_txn_version": silver_version,
                 "cumulative_errors": cum_errors, "segment_vs_total_mismatch_days": seg_vs_total},
    )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
