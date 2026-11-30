"""Mục 3.2, 3.3, 3.4: làm sạch dữ liệu từ Bronze sang Silver.

Với một batch Bronze, cho ba bảng customer, account, transaction:
1. Loại trùng theo khóa chính (giữ bản mới nhất, bản thừa là lỗi duplicate).       [3.2]
2. Kiểm tra quy tắc trong silver_rules.py: null, định dạng, miền giá trị, khoảng.   [3.2]
3. Kiểm tra khóa ngoại: khóa cha phải có trong nguồn của batch hoặc đã có trong
   Silver, không thì lỗi fk:<cột>.                                                    [3.3]
4. Dòng hợp lệ được ép kiểu, mã hóa PII (AES-256-GCM) rồi MERGE vào Silver:          [3.3, 3.4]
     customer: cập nhật khi updated_at mới hơn, không cập nhật khách hàng đã xóa
               (is_deleted = true) để dữ liệu đã xóa không bị ghi lại từ Bronze;
     account : cập nhật khi updated_at mới hơn; bỏ qua tài khoản của khách hàng đã xóa;
     transaction: chỉ thêm giao dịch mới (giao dịch không thay đổi sau khi ghi nhận).
   Với --full-refresh: ghi đè toàn bộ bảng thay vì MERGE (dựng lại từ đầu).
5. Dòng lỗi vào quarantine, giữ giá trị gốc kèm dq_reasons; cột PII cũng mã hóa.    [3.2, 3.3]
6. Dựng lại bảng liên kết customer_account từ toàn bộ Silver.                        [3.3]
7. Số liệu chất lượng ghi vào dq_metrics.                                            [3.2, 3.3]

Kiểm tra: với từng bảng, số dòng của batch = số dòng hợp lệ + số dòng quarantine;
customer_account không trùng account_id và không có tài khoản thiếu khách hàng.

Đường dẫn (Delta):
    s3a://silver/<quy mô>/<bảng>
    s3a://silver/<quy mô>/quarantine/<bảng>
    s3a://silver/<quy mô>/customer_account
    s3a://silver/<quy mô>/dq_metrics

Cần biến môi trường PII_AES_KEY_B64 và PII_HASH_SALT (infra/.env).

Ví dụ:
    spark-submit --master local[2] jobs/silver_clean.py --scale 1M
    spark-submit --master local[2] jobs/silver_clean.py --scale 1M --full-refresh
"""
import argparse
import sys
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import functions as F

from lakehouse_audit import audit_run
from lakehouse_common import SCALES, TABLES, build_spark, layer_path
from pii_crypto import encrypt_pii, load_key, load_salt
from silver_rules import FOREIGN_KEYS, RULES, apply_foreign_key, apply_rules, cast_valid, parent_keys

MERGE_UPDATE_CONDITION = {
    "customer": "t.is_deleted = false AND s.updated_at > t.updated_at",
    "account": "s.updated_at > t.updated_at",
    "transaction": None,  # chỉ thêm mới
}


def latest_batch(spark, scale: str) -> str:
    """batch_id mới nhất của bảng transaction trong Bronze."""
    df = spark.read.format("delta").load(layer_path("bronze", scale, "transaction"))
    return df.orderBy(F.col("ingest_ts").desc()).select("batch_id").first()[0]


def table_exists(spark, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def write_delta(df, path: str, batch_id: str = None) -> None:
    writer = df.write.format("delta").mode("overwrite")
    if batch_id is None:
        writer = writer.option("overwriteSchema", "true")
    else:
        writer = writer.option("replaceWhere", f"batch_id = '{batch_id}'").option("mergeSchema", "true")
    writer.save(path)


def upsert(spark, df, path: str, table: str, full_refresh: bool) -> dict:
    """Ghi bảng Silver: MERGE theo khóa chính, hoặc ghi đè nếu full_refresh / bảng chưa có.
    Trả về số dòng thêm mới và cập nhật lấy từ lịch sử Delta."""
    if full_refresh or not table_exists(spark, path):
        write_delta(df, path)
        return {"mode": "overwrite", "inserted": None, "updated": None}

    key = RULES[table]["key"]
    merge = DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), f"t.{key} = s.{key}")
    condition = MERGE_UPDATE_CONDITION[table]
    if condition:
        merge = merge.whenMatchedUpdateAll(condition=condition)
    merge.whenNotMatchedInsertAll().execute()

    op = DeltaTable.forPath(spark, path).history(1).select("operationMetrics").first()[0]
    return {"mode": "merge", "inserted": int(op.get("numTargetRowsInserted", 0)),
            "updated": int(op.get("numTargetRowsUpdated", 0))}


def silver_keys(spark, scale: str, table: str, alias: str):
    """Khóa đang có trong bảng Silver (rỗng nếu bảng chưa tồn tại)."""
    path = layer_path("silver", scale, table)
    key = RULES[table]["key"]
    if not table_exists(spark, path):
        return spark.createDataFrame([], f"{alias} string")
    return spark.read.format("delta").load(path).select(F.col(key).alias(alias))


def main() -> int:
    parser = argparse.ArgumentParser(description="Làm sạch Bronze sang Silver (mục 3.2–3.4).")
    parser.add_argument("--scale", choices=SCALES, required=True)
    parser.add_argument("--batch-id", default=None, help="Batch Bronze cần xử lý; mặc định batch mới nhất")
    parser.add_argument("--full-refresh", action="store_true", help="Ghi đè Silver thay vì MERGE")
    args = parser.parse_args()
    with audit_run("silver_clean", scale=args.scale) as audit:
        return run(args, audit)


def run(args, audit) -> int:
    key_b64, salt = load_key(), load_salt()
    spark = build_spark(f"silver_clean_{args.scale}")
    scale = args.scale
    batch_id = args.batch_id or latest_batch(spark, scale)
    run_ts = datetime.now(timezone.utc).replace(microsecond=0)

    bronze = {
        t: spark.read.format("delta").load(layer_path("bronze", scale, t)).filter(F.col("batch_id") == batch_id)
        for t in TABLES
    }

    # 1-3: quy tắc chất lượng rồi khóa ngoại. Khóa cha hợp lệ nếu có trong nguồn của batch
    # hoặc đã có trong Silver (batch tăng dần có thể tham chiếu bản ghi của batch trước).
    checked = {t: apply_rules(bronze[t], t) for t in TABLES}
    for child, (_, parent) in FOREIGN_KEYS.items():
        keys = parent_keys(bronze[parent], parent)
        if not args.full_refresh:
            keys = keys.unionByName(silver_keys(spark, scale, parent, "_parent_key")).distinct()
        checked[child] = apply_foreign_key(checked[child], child, keys)
    for t in TABLES:
        checked[t] = checked[t].persist(StorageLevel.MEMORY_AND_DISK)

    valid = {t: checked[t].filter(F.size("dq_reasons") == 0).drop("dq_reasons") for t in TABLES}

    # Cảnh báo: dòng hợp lệ nhưng bản ghi cha không hợp lệ trong batch và chưa có trong Silver.
    warnings = {}
    for child, (col, parent) in FOREIGN_KEYS.items():
        parent_ok = valid[parent].select(F.col(RULES[parent]["key"]).alias(col))
        if not args.full_refresh:
            parent_ok = parent_ok.unionByName(silver_keys(spark, scale, parent, col))
        warnings[child] = (f"warn_parent_quarantined:{col}",
                           valid[child].join(parent_ok.distinct(), on=col, how="left_anti").count())

    # Khách hàng đã xóa theo yêu cầu: không ghi lại tài khoản của họ từ Bronze.
    deleted_customers = None
    customer_path = layer_path("silver", scale, "customer")
    if not args.full_refresh and table_exists(spark, customer_path):
        deleted_customers = (spark.read.format("delta").load(customer_path)
                             .filter(F.col("is_deleted")).select("customer_id"))

    results = []
    for t in TABLES:
        silver_path = layer_path("silver", scale, t)
        quarantine_path = f"s3a://silver/{scale}/quarantine/{t}"

        source = encrypt_pii(cast_valid(valid[t], t), t, key_b64, salt)
        skipped_deleted = 0
        if t == "account" and deleted_customers is not None:
            before = valid[t].count()
            source = source.join(deleted_customers, on="customer_id", how="left_anti")
            skipped_deleted = before - source.count()
        merge_stats = upsert(spark, source, silver_path, t, args.full_refresh)

        quarantine = checked[t].filter(F.size("dq_reasons") > 0).withColumn("dq_ts", F.lit(run_ts).cast("timestamp"))
        write_delta(encrypt_pii(quarantine, t, key_b64, salt), quarantine_path, batch_id)

        total = checked[t].count()
        valid_rows = valid[t].count()
        by_rule = checked[t].select(F.explode("dq_reasons").alias("rule")).groupBy("rule").count().collect()
        table_rows = spark.read.format("delta").load(silver_path).count()
        quarantine_rows = (spark.read.format("delta").load(quarantine_path)
                           .filter(F.col("batch_id") == batch_id).count())
        metrics = [(batch_id, t, r["rule"], int(r["count"]), total, run_ts) for r in by_rule]
        if t in warnings:
            metrics.append((batch_id, t, warnings[t][0], warnings[t][1], total, run_ts))
        metrics += [
            (batch_id, t, "_total_quarantined", quarantine_rows, total, run_ts),
            (batch_id, t, "_total_valid", valid_rows, total, run_ts),
        ]
        results.append({"table": t, "batch_rows": total, "valid_rows": valid_rows,
                        "quarantine_rows": quarantine_rows, "table_rows": table_rows,
                        "skipped_deleted": skipped_deleted, "merge": merge_stats, "metrics": metrics})

    # 6: dựng lại bảng liên kết từ toàn bộ Silver sau khi MERGE.
    account_all = spark.read.format("delta").load(layer_path("silver", scale, "account"))
    customer_all = spark.read.format("delta").load(customer_path)
    link_path = f"s3a://silver/{scale}/customer_account"
    link = (
        account_all.select("account_id", "customer_id", "account_type", "status", "open_date")
        .join(customer_all.select("customer_id", "segment"), on="customer_id", how="inner")
        .withColumn("batch_id", F.lit(batch_id))
    )
    write_delta(link, link_path)
    link_df = spark.read.format("delta").load(link_path)
    link_rows = link_df.count()
    link_distinct = link_df.select("account_id").distinct().count()
    expected_link = account_all.join(customer_all.select("customer_id"), on="customer_id", how="left_semi").count()

    for t in TABLES:
        checked[t].unpersist()

    metrics_path = f"s3a://silver/{scale}/dq_metrics"
    metric_rows = [m for r in results for m in r["metrics"]]
    metric_rows.append((batch_id, "customer_account", "_total_valid", link_rows, expected_link, run_ts))
    metrics_df = spark.createDataFrame(
        metric_rows,
        "batch_id string, table_name string, rule string, failed_rows long, total_rows long, run_ts timestamp",
    )
    write_delta(metrics_df, metrics_path, batch_id)

    ok = True
    for r in results:
        conserved = r["batch_rows"] == r["valid_rows"] + r["quarantine_rows"]
        ok &= conserved
        m = r["merge"]
        print(f"SILVER_{'OK' if conserved else 'MISMATCH'} scale={scale} batch_id={batch_id} "
              f"table={r['table']} batch_rows={r['batch_rows']} valid_rows={r['valid_rows']} "
              f"quarantine_rows={r['quarantine_rows']} table_rows={r['table_rows']} "
              f"write={m['mode']} inserted={m['inserted']} updated={m['updated']} "
              f"skipped_deleted_customer={r['skipped_deleted']}")
        for (_, table, rule, failed, total, _) in sorted(r["metrics"], key=lambda x: x[2]):
            if not rule.startswith("_"):
                print(f"DQ table={table} rule={rule} failed_rows={failed} total_rows={total}")
    link_ok = link_rows == link_distinct == expected_link
    ok &= link_ok
    print(f"LINK_{'OK' if link_ok else 'MISMATCH'} table=customer_account rows={link_rows} "
          f"distinct_account_id={link_distinct} expected={expected_link}")
    print(f"DQ_METRICS path={metrics_path}")
    audit.update(
        batch_id=batch_id,
        status="SUCCESS" if ok else "CHECK_FAILED",
        rows_read=sum(r["batch_rows"] for r in results),
        rows_written=sum(r["valid_rows"] + r["quarantine_rows"] for r in results),
        details={
            "full_refresh": args.full_refresh,
            "tables": {r["table"]: {"valid_rows": r["valid_rows"], "quarantine_rows": r["quarantine_rows"],
                                    "table_rows": r["table_rows"], "write": r["merge"]} for r in results},
            "customer_account_rows": link_rows,
        },
    )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
