"""Mục 5.4: kiểm chứng độ chính xác lớp Gold bằng một cách tính độc lập.

Cách tính tham chiếu KHÔNG dùng Spark, không dùng quy tắc của Silver, không dùng code Gold:
- Nguồn: file landing (CSV có lỗi) và ground_truth.csv của mục 2.3, đọc bằng module csv.
- Xác định bản ghi lỗi bằng ground truth thay vì regex của Silver: một bản (copy) của khóa K
  là lỗi nếu ground truth ghi K có lỗi null/format_type ở cột c và giá trị cột c của bản đó
  khác giá trị gốc (tức bản đó mang lỗi đã cài).
- Mỗi khóa giữ một bản không lỗi (bản đầu tiên); khóa không còn bản nào sạch thì bị loại.
  Bản trùng thừa bị bỏ.
- Phân khúc: giao dịch -> tài khoản hợp lệ -> khách hàng hợp lệ -> segment; thiếu một mắt
  xích thì 'unknown' (giống định nghĩa của Gold ở mục 3.5).
- Tính tiền bằng decimal.Decimal; ngày = 10 ký tự đầu của txn_ts (UTC); lấp đủ lịch từ ngày
  đầu đến ngày cuối; MTD/QTD/YTD cộng dồn tuần tự.

Sau đó so với gold/<quy mô>/nii_daily và nii_daily_by_segment cho TOÀN BỘ các ngày (mẫu đối
chiếu = mọi ngày, mọi phân khúc), trên các cột interest_income, interest_expense, nii,
nii_mtd, nii_qtd, nii_ytd, nii_txn_count. Sai lệch phải bằng 0.

Kết quả: in ra GOLDREF_OK/GOLDREF_MISMATCH, ghi <results>/gold_reference_<quy mô>.csv
(mỗi ô lệch một dòng; file chỉ có tiêu đề nếu không lệch) và gold_reference_<quy mô>_summary.csv.

Chạy (cần Spark chỉ để đọc bảng Gold dạng Delta):
    spark-submit --master local[2] bench/gold_reference.py --scale 1M --landing /landing --results /results
"""
import argparse
import csv
import sys
from collections import defaultdict
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

KEY = {"customer": "customer_id", "account": "account_id", "transaction": "txn_id"}
NII_TYPES = ("interest_income", "interest_expense")
FIELDS = ("interest_income", "interest_expense", "nii", "nii_mtd", "nii_qtd", "nii_ytd", "nii_txn_count")
ZERO = Decimal("0.00")


def load_truth(rows) -> dict:
    """{bảng: {khóa: {cột: giá trị gốc}}} cho các lỗi null/format_type (lỗi làm hỏng giá trị)."""
    bad = defaultdict(lambda: defaultdict(dict))
    for r in rows:
        if r["error_type"] in ("null", "format_type"):
            bad[r["table"]][r["key"]][r["column"]] = r["original_value"]
    return bad


def clean_records(rows, table: str, bad: dict) -> dict:
    """{khóa: bản ghi} - mỗi khóa một bản không mang lỗi đã cài; khóa không có bản sạch bị loại."""
    key = KEY[table]
    kept = {}
    for r in rows:
        k = r[key]
        if k in kept:
            continue  # bản trùng thừa
        errors = bad.get(table, {}).get(k, {})
        if any(r[col] != original for col, original in errors.items()):
            continue  # bản này mang lỗi đã cài
        kept[k] = r
    return kept


def clean_stream(rows, table: str, bad: dict):
    """Như clean_records nhưng trả về dần từng bản ghi, chỉ giữ tập khóa đã gặp (đủ RAM cho 10M)."""
    key = KEY[table]
    seen = set()
    for r in rows:
        k = r[key]
        if k in seen:
            continue  # bản trùng thừa
        errors = bad.get(table, {}).get(k, {})
        if any(r[col] != original for col, original in errors.items()):
            continue  # bản này mang lỗi đã cài
        seen.add(k)
        yield r


def quarter(d: date) -> int:
    return (d.month - 1) // 3 + 1


def cumulative(daily: dict) -> dict:
    """daily: {ngày: [ii, ie, count]} -> {ngày: {trường: giá trị}}, lấp đủ lịch, lũy kế theo kỳ."""
    if not daily:
        return {}
    lo, hi = min(daily), max(daily)
    out, d = {}, lo
    mtd = qtd = ytd = ZERO
    prev = None
    while d <= hi:
        ii, ie, cnt = daily.get(d, (ZERO, ZERO, 0))
        nii = ii - ie
        if prev is None or d.year != prev.year:
            ytd = ZERO
        if prev is None or (d.year, quarter(d)) != (prev.year, quarter(prev)):
            qtd = ZERO
        if prev is None or (d.year, d.month) != (prev.year, prev.month):
            mtd = ZERO
        mtd, qtd, ytd = mtd + nii, qtd + nii, ytd + nii
        out[d] = {"interest_income": ii, "interest_expense": ie, "nii": nii, "nii_mtd": mtd,
                  "nii_qtd": qtd, "nii_ytd": ytd, "nii_txn_count": cnt}
        prev, d = d, d + timedelta(days=1)
    return out


def reference(customers: dict, accounts: dict, txns) -> tuple:
    """(theo ngày, theo (ngày, phân khúc)) tính độc lập từ các bản ghi sạch.

    txns: dict {khóa: bản ghi} hoặc một dãy bản ghi (ví dụ clean_stream)."""
    segment_of = {a: customers[r["customer_id"]]["segment"] for a, r in accounts.items()
                  if r["customer_id"] in customers}
    total = defaultdict(lambda: [ZERO, ZERO, 0])
    by_seg = defaultdict(lambda: defaultdict(lambda: [ZERO, ZERO, 0]))
    segments = set()
    for t in (txns.values() if isinstance(txns, dict) else txns):
        if t["txn_type"] not in NII_TYPES:
            continue
        d = date.fromisoformat(t["txn_ts"][:10])
        seg = segment_of.get(t["account_id"], "unknown")
        segments.add(seg)
        idx = 0 if t["txn_type"] == "interest_income" else 1
        amount = Decimal(t["amount"])
        for bucket in (total[d], by_seg[seg][d]):
            bucket[idx] += amount
            bucket[2] += 1
    total_c = cumulative(dict(total))
    # Gold lấp lịch cho mỗi phân khúc trên cùng khoảng ngày của toàn bộ dữ liệu.
    lo, hi = min(total_c), max(total_c)
    seg_c = {}
    for seg in segments:
        daily = dict(by_seg[seg])
        daily.setdefault(lo, (ZERO, ZERO, 0))
        daily.setdefault(hi, (ZERO, ZERO, 0))
        for d, v in cumulative(daily).items():
            seg_c[(d, seg)] = v
    return {(d,): v for d, v in total_c.items()}, seg_c


def compare(ref: dict, gold: dict, level: str) -> list:
    """Danh sách ô lệch (level, khóa, trường, tham chiếu, gold); thiếu dòng cũng là lệch."""
    diffs = []
    for k in sorted(set(ref) | set(gold), key=lambda x: tuple(str(i) for i in x)):
        r, g = ref.get(k), gold.get(k)
        if r is None or g is None:
            diffs.append((level, k, "_row", "present" if r else "missing", "present" if g else "missing"))
            continue
        for f in FIELDS:
            rv = r[f] if f == "nii_txn_count" else Decimal(r[f]).quantize(ZERO)
            gv = int(g[f]) if f == "nii_txn_count" else Decimal(g[f]).quantize(ZERO)
            if rv != gv:
                diffs.append((level, k, f, str(rv), str(gv)))
    return diffs


def read_csv(path: Path):
    with open(path, newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f)


def read_gold(spark, scale: str) -> tuple:
    cols = ["business_date", *FIELDS]
    total = {(r["business_date"],): r.asDict()
             for r in spark.read.format("delta").load(f"s3a://gold/{scale}/nii_daily").select(*cols).collect()}
    seg = {(r["business_date"], r["segment"]): r.asDict()
           for r in spark.read.format("delta").load(f"s3a://gold/{scale}/nii_daily_by_segment")
           .select(*cols, "segment").collect()}
    return total, seg


def main() -> int:
    p = argparse.ArgumentParser(description="Kiểm chứng Gold bằng cách tính độc lập (mục 5.4).")
    p.add_argument("--scale", required=True)
    p.add_argument("--landing", required=True, help="Thư mục landing/<quy mô> (CSV + ground_truth.csv)")
    p.add_argument("--results", default="/results")
    args = p.parse_args()

    landing = Path(args.landing)
    bad = load_truth(read_csv(landing / "ground_truth.csv"))
    customers = clean_records(read_csv(landing / "customer.csv"), "customer", bad)
    accounts = clean_records(read_csv(landing / "account.csv"), "account", bad)
    txn_count = [0]

    def counted(rows):
        for r in rows:
            txn_count[0] += 1
            yield r

    txns = counted(clean_stream(read_csv(landing / "transaction.csv"), "transaction", bad))
    ref_total, ref_seg = reference(customers, accounts, txns)

    sys.path.insert(0, "/opt/airflow/jobs")
    from lakehouse_common import build_spark  # noqa: E402 - chỉ cần khi đọc Gold

    spark = build_spark(f"gold_reference_{args.scale}")
    gold_total, gold_seg = read_gold(spark, args.scale)
    spark.stop()

    diffs = compare(ref_total, gold_total, "total") + compare(ref_seg, gold_seg, "segment")
    results = Path(args.results)
    with open(results / f"gold_reference_{args.scale}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["level", "key", "field", "reference", "gold"])
        w.writerows((lvl, "|".join(map(str, k)), fld, rv, gv) for lvl, k, fld, rv, gv in diffs)
    last = max(ref_total)
    summary = {
        "scale": args.scale, "clean_customers": len(customers), "clean_accounts": len(accounts),
        "clean_transactions": txn_count[0], "days_compared": len(ref_total), "segment_rows_compared": len(ref_seg),
        "cells_compared": (len(ref_total) + len(ref_seg)) * len(FIELDS), "mismatched_cells": len(diffs),
        "last_day": str(last[0]), "ref_nii_ytd_last_day": str(ref_total[last]["nii_ytd"]),
        "ref_interest_income_total": str(sum(v["interest_income"] for v in ref_total.values())),
        "ref_interest_expense_total": str(sum(v["interest_expense"] for v in ref_total.values())),
    }
    with open(results / f"gold_reference_{args.scale}_summary.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(summary.keys())
        w.writerow(summary.values())
    print("GOLDREF " + " ".join(f"{k}={v}" for k, v in summary.items()))
    for d in diffs[:10]:
        print(f"GOLDREF_DIFF {d}")
    print(f"GOLDREF_{'OK' if not diffs else 'MISMATCH'} mismatched_cells={len(diffs)}")
    return 0 if not diffs else 1


if __name__ == "__main__":
    sys.exit(main())
