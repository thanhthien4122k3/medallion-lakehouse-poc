"""Kiểm thử đối chiếu lỗi Silver với ground truth (mục 5.3)."""
import dq_verify as dv


def quarantine(spark, rows):
    return spark.createDataFrame(rows, "txn_id string, dq_reasons array<string>")


def test_reason_mapping_and_explode(spark):
    q = quarantine(spark, [
        ("T1", ["null:amount"]),
        ("T2", ["format:txn_ts", "range:amount"]),     # một dòng nhiều lỗi: tính riêng từng mã
        ("T3", ["duplicate:txn_id"]),
        ("T4", ["domain:channel"]),
        ("T5", ["fk:account_id"]),
    ])
    got = {tuple(r) for r in dv.detected_errors(q, "transaction").collect()}
    assert got == {
        ("transaction", "T1", "null", "amount"),
        ("transaction", "T2", "format_type", "txn_ts"),
        ("transaction", "T2", "format_type", "amount"),
        ("transaction", "T3", "duplicate", "txn_id"),
        ("transaction", "T4", "format_type", "channel"),
        ("transaction", "T5", "fk", "account_id"),
    }


def test_compare_labels_tp_fn_fp_by_key_type_and_column(spark):
    schema = "table string, key string, error_type string, column string"
    expected = spark.createDataFrame([
        ("transaction", "T1", "null", "amount"),        # bắt đúng -> TP
        ("transaction", "T2", "null", "amount"),        # không bắt -> FN
        ("transaction", "T3", "format_type", "txn_ts"),  # bắt sai cột -> FN + FP
    ], schema)
    detected = spark.createDataFrame([
        ("transaction", "T1", "null", "amount"),
        ("transaction", "T3", "format_type", "amount"),
        ("transaction", "T9", "fk", "account_id"),       # ground truth không có -> FP
    ], schema)
    labelled = {(r["key"], r["column"]): r["outcome"] for r in dv.compare(expected, detected).collect()}
    assert labelled == {("T1", "amount"): "TP", ("T2", "amount"): "FN", ("T3", "txn_ts"): "FN",
                        ("T3", "amount"): "FP", ("T9", "account_id"): "FP"}

    rows = {(r["error_type"], r["column"]): r for r in dv.metrics(dv.compare(expected, detected))}
    null = rows[("null", "amount")]
    assert (null["expected"], null["detected"], null["tp"], null["fn"], null["fp"]) == (2, 1, 1, 1, 0)
    assert null["recall"] == 0.5 and null["precision"] == 1.0
    fk = rows[("fk", "account_id")]
    assert fk["recall"] is None and fk["precision"] == 0.0     # không có lỗi kỳ vọng: recall không xác định

    overall = dv.totals(list(rows.values()))[0]
    assert (overall["tp"], overall["fn"], overall["fp"]) == (1, 2, 2)
    by_type = {r["group"]: r for r in dv.totals(list(rows.values()), "error_type")}
    assert by_type["format_type"]["recall"] == 0.0 and by_type["null"]["recall"] == 0.5


def test_perfect_match_gives_full_recall_and_precision(spark):
    schema = "table string, key string, error_type string, column string"
    same = [("customer", "C1", "duplicate", "customer_id"), ("customer", "C2", "null", "phone")]
    rows = dv.metrics(dv.compare(spark.createDataFrame(same, schema), spark.createDataFrame(same, schema)))
    assert all(r["recall"] == 1.0 and r["precision"] == 1.0 and r["fn"] == 0 and r["fp"] == 0 for r in rows)
