"""Kiểm thử tính NII và lũy kế MTD/QTD/YTD (jobs/gold_nii.py)."""
from datetime import date
from decimal import Decimal

from gold_nii import add_cumulative, check_cumulative, daily_nii, fill_calendar


def txns(spark, rows):
    return spark.createDataFrame(
        [(t, ts, typ, Decimal(a), seg) for t, ts, typ, a, seg in rows],
        "txn_id string, txn_ts string, txn_type string, amount decimal(18,2), segment string",
    ).selectExpr("txn_id", "CAST(txn_ts AS timestamp) AS txn_ts", "txn_type", "amount", "segment")


ROWS = [
    # cuối năm 2024 -> đầu năm 2025
    ("1", "2024-12-31 10:00:00", "interest_income", "100.00", "retail"),
    ("2", "2025-01-01 09:00:00", "interest_income", "50.00", "retail"),
    ("3", "2025-01-01 15:00:00", "interest_expense", "20.00", "sme"),
    # cuối quý 1 -> đầu quý 2 năm 2025, ngày 2025-04-01 không có giao dịch NII
    ("4", "2025-03-31 08:00:00", "interest_income", "70.00", "retail"),
    ("5", "2025-03-31 12:00:00", "deposit", "999.00", "retail"),  # không thuộc NII
    ("6", "2025-04-02 08:00:00", "interest_expense", "30.00", "sme"),
]


def build(spark, group_cols=()):
    group_cols = list(group_cols)
    daily = fill_calendar(spark, daily_nii(txns(spark, ROWS), group_cols), group_cols)
    return add_cumulative(daily, group_cols)


def by_date(df):
    return {r["business_date"]: r for r in df.collect()}


def test_daily_nii_only_counts_interest_types(spark):
    d = by_date(build(spark))
    assert d[date(2025, 3, 31)]["interest_income"] == Decimal("70.00")
    assert d[date(2025, 3, 31)]["nii"] == Decimal("70.00")  # giao dịch deposit 999 không tính
    assert d[date(2025, 1, 1)]["nii"] == Decimal("30.00")   # 50 - 20


def test_calendar_is_filled_with_zero(spark):
    d = by_date(build(spark))
    assert len(d) == (date(2025, 4, 2) - date(2024, 12, 31)).days + 1
    assert d[date(2025, 4, 1)]["nii"] == Decimal("0.00")
    assert d[date(2025, 4, 1)]["nii_txn_count"] == 0


def test_ytd_resets_on_new_year(spark):
    d = by_date(build(spark))
    assert d[date(2024, 12, 31)]["nii_ytd"] == Decimal("100.00")
    assert d[date(2025, 1, 1)]["nii_ytd"] == Decimal("30.00")
    assert d[date(2025, 1, 1)]["nii_mtd"] == Decimal("30.00")


def test_mtd_qtd_reset_on_new_quarter_and_ytd_continues(spark):
    d = by_date(build(spark))
    assert d[date(2025, 3, 31)]["nii_qtd"] == Decimal("100.00")   # 30 (01/01) + 70 (31/03)
    assert d[date(2025, 4, 1)]["nii_mtd"] == Decimal("0.00")
    assert d[date(2025, 4, 1)]["nii_qtd"] == Decimal("0.00")
    assert d[date(2025, 4, 1)]["nii_ytd"] == Decimal("100.00")
    assert d[date(2025, 4, 2)]["nii_ytd"] == Decimal("70.00")     # 100 - 30


def test_check_cumulative_finds_no_error_on_correct_data(spark):
    assert check_cumulative(build(spark), []) == {"nii_mtd": 0, "nii_qtd": 0, "nii_ytd": 0}


def test_check_cumulative_detects_wrong_value(spark):
    from pyspark.sql import functions as F
    broken = build(spark).withColumn(
        "nii_ytd", F.when(F.col("business_date") == "2025-04-02", F.lit(Decimal("1.00"))).otherwise(F.col("nii_ytd")))
    assert check_cumulative(broken, [])["nii_ytd"] == 1


def test_segments_sum_to_total(spark):
    total = by_date(build(spark))
    seg = build(spark, ["segment"]).groupBy("business_date").sum("nii").collect()
    for r in seg:
        assert r["sum(nii)"] == total[r["business_date"]]["nii"]
