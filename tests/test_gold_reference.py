"""Kiểm thử cách tính Gold độc lập (bench/gold_reference.py, mục 5.4) - không cần Spark."""
from datetime import date
from decimal import Decimal

import gold_reference as gr


def txn(tid, ts, ttype, amount, account="A1"):
    return {"txn_id": tid, "account_id": account, "txn_ts": ts, "txn_type": ttype, "amount": amount}


def test_clean_records_uses_ground_truth_and_keeps_clean_duplicate():
    truth = gr.load_truth([
        {"table": "transaction", "key": "T1", "column": "amount", "error_type": "format_type", "original_value": "10"},
        {"table": "transaction", "key": "T2", "column": "amount", "error_type": "null", "original_value": "5"},
        {"table": "transaction", "key": "T3", "column": "txn_id", "error_type": "duplicate", "original_value": "T3"},
    ])
    rows = [
        txn("T1", "2024-01-01 00:00:00", "interest_income", "abc"),   # bản lỗi đứng trước
        txn("T1", "2024-01-01 00:00:00", "interest_income", "10"),    # bản sạch -> được giữ
        txn("T2", "2024-01-01 00:00:00", "interest_income", ""),      # chỉ có bản lỗi -> loại
        txn("T3", "2024-01-01 00:00:00", "interest_expense", "3"),
        txn("T3", "2024-01-01 00:00:00", "interest_expense", "3"),    # bản trùng thừa -> bỏ
    ]
    kept = gr.clean_records(rows, "transaction", truth)
    assert set(kept) == {"T1", "T3"} and kept["T1"]["amount"] == "10"
    streamed = list(gr.clean_stream(rows, "transaction", truth))  # bản đọc dần cho kết quả giống hệt
    assert streamed == list(kept.values())


def test_cumulative_resets_by_month_quarter_year_and_fills_gaps():
    daily = {
        date(2024, 3, 31): (Decimal("10.00"), Decimal("0.00"), 1),
        date(2024, 4, 2): (Decimal("5.00"), Decimal("1.00"), 2),
        date(2025, 1, 1): (Decimal("7.00"), Decimal("0.00"), 1),
    }
    out = gr.cumulative(daily)
    assert len(out) == (date(2025, 1, 1) - date(2024, 3, 31)).days + 1
    gap = out[date(2024, 4, 1)]                      # ngày trống: nii 0, MTD/QTD reset sang tháng 4/quý 2
    assert gap["nii"] == 0 and gap["nii_mtd"] == 0 and gap["nii_qtd"] == 0 and gap["nii_ytd"] == Decimal("10.00")
    d = out[date(2024, 4, 2)]
    assert (d["nii"], d["nii_mtd"], d["nii_qtd"], d["nii_ytd"]) == (Decimal("4.00"),) * 3 + (Decimal("14.00"),)
    assert out[date(2025, 1, 1)]["nii_ytd"] == Decimal("7.00")


def test_reference_segments_and_unknown():
    customers = {"C1": {"customer_id": "C1", "segment": "sme"}}
    accounts = {"A1": {"account_id": "A1", "customer_id": "C1"},
                "A2": {"account_id": "A2", "customer_id": "C9"}}     # khách hàng không hợp lệ -> unknown
    txns = {t["txn_id"]: t for t in [
        txn("T1", "2024-01-01 08:00:00", "interest_income", "100.50", "A1"),
        txn("T2", "2024-01-02 09:00:00", "interest_expense", "40.25", "A2"),
        txn("T3", "2024-01-02 09:00:00", "deposit", "999", "A1"),       # không phải giao dịch lãi
        txn("T4", "2024-01-02 10:00:00", "interest_income", "1", "A7"),  # tài khoản không hợp lệ -> unknown
    ]}
    total, seg = gr.reference(customers, accounts, txns)
    assert total[(date(2024, 1, 2),)]["nii"] == Decimal("-39.25")
    assert total[(date(2024, 1, 2),)]["nii_ytd"] == Decimal("61.25")
    assert seg[(date(2024, 1, 1), "sme")]["interest_income"] == Decimal("100.50")
    assert seg[(date(2024, 1, 2), "unknown")]["nii_txn_count"] == 2
    assert seg[(date(2024, 1, 1), "unknown")]["nii"] == 0          # lịch được lấp cho mọi phân khúc


def test_compare_reports_value_and_missing_row_differences():
    base = {f: Decimal("1.00") for f in gr.FIELDS}
    base["nii_txn_count"] = 1
    ref = {(date(2024, 1, 1),): base, (date(2024, 1, 2),): base}
    gold = {(date(2024, 1, 1),): {**base, "nii_ytd": Decimal("1.01")}}
    diffs = gr.compare(ref, gold, "total")
    assert ("total", (date(2024, 1, 1),), "nii_ytd", "1.00", "1.01") in diffs
    assert any(d[1] == (date(2024, 1, 2),) and d[2] == "_row" for d in diffs)
    assert gr.compare(ref, dict(ref), "total") == []
