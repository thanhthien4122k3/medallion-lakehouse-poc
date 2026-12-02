"""Kiểm thử quy tắc chất lượng lớp Silver (jobs/silver_rules.py)."""
from decimal import Decimal

from silver_rules import apply_foreign_key, apply_rules, cast_valid, parent_keys

CUSTOMER_COLS = ["customer_id", "full_name", "national_id", "date_of_birth", "gender", "phone", "address",
                 "segment", "created_at", "updated_at", "is_deleted", "source_file", "batch_id"]
ACCOUNT_COLS = ["account_id", "customer_id", "account_number", "account_type", "open_date", "status",
                "principal_amount", "interest_rate", "currency", "updated_at", "source_file", "batch_id"]
TXN_COLS = ["txn_id", "account_id", "txn_ts", "txn_type", "amount", "currency", "channel", "description",
            "ingest_ts", "source_file", "batch_id"]


def customer(**overrides):
    row = {
        "customer_id": "C00000001", "full_name": "Nguyễn Văn A", "national_id": "123456789",
        "date_of_birth": "1990-01-01", "gender": "M", "phone": "0912345678", "address": "Số 1, Hà Nội",
        "segment": "retail", "created_at": "2024-01-01 00:00:00", "updated_at": "2024-01-01 00:00:00",
        "is_deleted": "false", "source_file": "f", "batch_id": "b",
    }
    row.update(overrides)
    return tuple(row[c] for c in CUSTOMER_COLS)


def account(**overrides):
    row = {
        "account_id": "A0000000001", "customer_id": "C00000001", "account_number": "1234567890",
        "account_type": "deposit", "open_date": "2024-01-01", "status": "active", "principal_amount": "1000.50",
        "interest_rate": "0.0500", "currency": "VND", "updated_at": "2024-01-01 00:00:00",
        "source_file": "f", "batch_id": "b",
    }
    row.update(overrides)
    return tuple(row[c] for c in ACCOUNT_COLS)


def txn(**overrides):
    row = {
        "txn_id": "T000000000001", "account_id": "A0000000001", "txn_ts": "2024-05-01 10:00:00",
        "txn_type": "deposit", "amount": "250000.00", "currency": "VND", "channel": "mobile",
        "description": "x", "ingest_ts": "2024-05-02 00:00:00", "source_file": "f", "batch_id": "b",
    }
    row.update(overrides)
    return tuple(row[c] for c in TXN_COLS)


def frame(spark, cols, rows):
    return spark.createDataFrame(rows, ", ".join(f"{c} string" for c in cols))


def reasons_by(df, key):
    return {r[key]: sorted(r["dq_reasons"]) for r in df.select(key, "dq_reasons").collect()}


def test_valid_customer_has_no_reasons(spark):
    out = apply_rules(frame(spark, CUSTOMER_COLS, [customer()]), "customer")
    assert reasons_by(out, "customer_id") == {"C00000001": []}


def test_duplicate_keeps_latest_and_keeps_own_errors(spark):
    rows = [
        customer(updated_at="2024-03-01 00:00:00", phone=None, full_name="ban cu"),  # bản cũ, còn thiếu phone
        customer(updated_at="2024-06-01 00:00:00", full_name="ban moi"),
        customer(updated_at="2024-01-01 00:00:00", full_name="ban rat cu"),
    ]
    out = apply_rules(frame(spark, CUSTOMER_COLS, rows), "customer").collect()
    by_name = {r["full_name"]: r["dq_reasons"] for r in out}
    assert by_name["ban moi"] == []
    # Bản trùng mang duplicate đứng đầu, kèm lỗi riêng của nó (nếu có).
    assert by_name["ban cu"] == ["duplicate:customer_id", "null:phone"]
    assert by_name["ban rat cu"] == ["duplicate:customer_id"]


def test_duplicate_prefers_valid_copy_when_contents_differ(spark):
    # Hai bản cùng khóa, cùng ingest_ts (như dữ liệu cài lỗi ở mục 2.3): bản sạch phải được giữ,
    # dù bản lỗi đứng trước trong dữ liệu.
    rows = [txn(txn_ts="01/05/2024 10:00:00", description="ban loi"), txn(description="ban sach")]
    for ordered in (rows, rows[::-1]):
        out = apply_rules(frame(spark, TXN_COLS, ordered), "transaction").collect()
        by_desc = {r["description"]: r["dq_reasons"] for r in out}
        assert by_desc["ban sach"] == []
        assert by_desc["ban loi"] == ["duplicate:txn_id", "format:txn_ts"]


def test_duplicate_prefers_older_valid_version_over_newer_invalid(spark):
    # Bản mới hơn bị lỗi: Silver giữ phiên bản hợp lệ mới nhất (giống MERGE giữ bản cũ khi bản mới lỗi).
    rows = [
        customer(updated_at="2024-06-01 00:00:00", phone="12", full_name="moi nhung loi"),
        customer(updated_at="2024-03-01 00:00:00", full_name="cu hop le"),
    ]
    out = apply_rules(frame(spark, CUSTOMER_COLS, rows), "customer").collect()
    by_name = {r["full_name"]: r["dq_reasons"] for r in out}
    assert by_name["cu hop le"] == []
    assert by_name["moi nhung loi"] == ["duplicate:customer_id", "format:phone"]


def test_blank_key_is_not_treated_as_duplicate(spark):
    rows = [customer(customer_id=None), customer(customer_id=None, full_name="khac")]
    out = apply_rules(frame(spark, CUSTOMER_COLS, rows), "customer").collect()
    for r in out:
        assert "null:customer_id" in r["dq_reasons"]
        assert "duplicate:customer_id" not in r["dq_reasons"]


def test_null_and_blank_values(spark):
    rows = [customer(customer_id="C00000001", phone=None), customer(customer_id="C00000002", phone="   ")]
    out = reasons_by(apply_rules(frame(spark, CUSTOMER_COLS, rows), "customer"), "customer_id")
    assert out == {"C00000001": ["null:phone"], "C00000002": ["null:phone"]}


def test_format_and_domain_rules_customer(spark):
    rows = [
        customer(customer_id="C00000001", national_id="123X56789"),
        customer(customer_id="C00000002", segment="vip"),
        customer(customer_id="C00000003", national_id="123456789012", gender=None),  # 12 số và gender trống là hợp lệ
    ]
    out = reasons_by(apply_rules(frame(spark, CUSTOMER_COLS, rows), "customer"), "customer_id")
    assert out == {"C00000001": ["format:national_id"], "C00000002": ["domain:segment"], "C00000003": []}


def test_range_rules_account(spark):
    rows = [
        account(account_id="A0000000001", principal_amount="-5.00"),
        account(account_id="A0000000002", interest_rate="1.5000"),
        account(account_id="A0000000003", interest_rate=None),
    ]
    out = reasons_by(apply_rules(frame(spark, ACCOUNT_COLS, rows), "account"), "account_id")
    assert out == {
        "A0000000001": ["range:principal_amount"],
        "A0000000002": ["range:interest_rate"],
        "A0000000003": ["null:interest_rate"],
    }


def test_transaction_format_errors_like_injected_ones(spark):
    rows = [
        txn(txn_id="T000000000001", txn_ts="16/06/2024 01:28:43"),
        txn(txn_id="T000000000002", amount="N/A"),
        txn(txn_id="T000000000003", amount="1.234,56"),
        txn(txn_id="T000000000004", txn_type="refund"),
    ]
    out = reasons_by(apply_rules(frame(spark, TXN_COLS, rows), "transaction"), "txn_id")
    assert out == {
        "T000000000001": ["format:txn_ts"],
        "T000000000002": ["format:amount"],
        "T000000000003": ["format:amount"],
        "T000000000004": ["domain:txn_type"],
    }


def test_foreign_key_orphan_only_when_parent_missing_in_source(spark):
    customers = frame(spark, CUSTOMER_COLS, [customer(customer_id="C00000001")])
    accounts = frame(spark, ACCOUNT_COLS, [
        account(account_id="A0000000001", customer_id="C00000001"),
        account(account_id="A0000000002", customer_id="C99999999"),
        account(account_id="A0000000003", customer_id="C99999999", interest_rate=None),
    ])
    checked = apply_foreign_key(apply_rules(accounts, "account"), "account", parent_keys(customers, "customer"))
    out = reasons_by(checked, "account_id")
    assert out["A0000000001"] == []
    assert out["A0000000002"] == ["fk:customer_id"]
    # Dòng đã có lỗi khác thì không gắn thêm fk (một nguyên nhân gốc).
    assert out["A0000000003"] == ["null:interest_rate"]


def test_cast_valid_types(spark):
    df = frame(spark, ACCOUNT_COLS, [account()]).drop("source_file", "batch_id")
    row = cast_valid(df, "account").first()
    assert row["principal_amount"] == Decimal("1000.50")
    assert row["interest_rate"] == Decimal("0.0500")
    assert str(row["open_date"]) == "2024-01-01"
    assert str(row["updated_at"]) == "2024-01-01 00:00:00"
