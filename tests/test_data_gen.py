"""Kiểm thử sinh dữ liệu và cài lỗi có kiểm soát (data_gen/)."""
import csv
import hashlib
import json
import re

import pytest

import generate
import inject_errors
from silver_rules import RULES


@pytest.fixture()
def tiny_raw(tmp_path, monkeypatch):
    # Quy mô nhỏ chỉ dùng cho test: 2.000 giao dịch, 100 khách hàng, 150 tài khoản.
    monkeypatch.setitem(generate.SCALES, "tiny", 2000)
    out = tmp_path / "raw"
    generate.generate("tiny", 42, out)
    return out


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def rows(path):
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def test_generate_counts_and_keys(tiny_raw):
    manifest = json.loads((tiny_raw / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["rows"] == {"customer": 100, "account": 150, "transaction": 2000}
    customers = {r["customer_id"] for r in rows(tiny_raw / "customer.csv")}
    accounts = rows(tiny_raw / "account.csv")
    assert all(a["customer_id"] in customers for a in accounts)
    account_ids = {a["account_id"] for a in accounts}
    assert all(t["account_id"] in account_ids for t in rows(tiny_raw / "transaction.csv"))


def test_generate_is_reproducible(tmp_path, monkeypatch, tiny_raw):
    monkeypatch.setitem(generate.SCALES, "tiny", 2000)
    again = tmp_path / "again"
    generate.generate("tiny", 42, again)
    for name in ("customer.csv", "account.csv", "transaction.csv"):
        assert sha(tiny_raw / name) == sha(again / name)


def test_inject_counts_match_plan(tiny_raw, tmp_path):
    summary = inject_errors.inject(tiny_raw, tmp_path / "landing", 42)
    base = {"customer": 100, "account": 150, "transaction": 2000}
    expected = {}
    for table, _col, kind, rate in inject_errors.ERROR_PLAN:
        key = f"{table}.{kind}"
        expected[key] = expected.get(key, 0) + max(1, round(base[table] * rate))
    assert summary["by_table_and_type"] == expected
    assert summary["total_errors"] == sum(expected.values())
    gt = rows(tmp_path / "landing" / "ground_truth.csv")
    assert len(gt) == summary["total_errors"]


def test_inject_is_reproducible(tiny_raw, tmp_path):
    inject_errors.inject(tiny_raw, tmp_path / "a", 42)
    inject_errors.inject(tiny_raw, tmp_path / "b", 42)
    for name in ("customer.csv", "account.csv", "transaction.csv", "ground_truth.csv", "ground_truth_summary.json"):
        assert sha(tmp_path / "a" / name) == sha(tmp_path / "b" / name)


@pytest.mark.parametrize("table,column,value", [
    ("customer", "national_id", "123456789"),
    ("transaction", "txn_ts", "2024-06-16 01:28:43"),
    ("transaction", "amount", "421977831.77"),
])
def test_corrupted_values_are_caught_by_silver_patterns(table, column, value):
    # Lỗi định dạng do script cài vào phải bị quy tắc Silver bắt được.
    pattern = RULES[table]["patterns"][column]
    assert re.fullmatch(pattern.strip("^$"), value)
    for seed in range(5):
        import random
        bad = inject_errors.corrupt_format(column, value, random.Random(seed))
        assert not re.search(pattern, bad), f"{column}: {bad!r} vẫn khớp {pattern}"
