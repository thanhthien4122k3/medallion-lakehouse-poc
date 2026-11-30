"""Mục 3.4: xóa dữ liệu cá nhân theo yêu cầu khách hàng (quyền được lãng quên).

Với danh sách customer_id:
1. MERGE vào silver/<quy mô>/customer: đặt is_deleted = true, xóa trắng (null) các cột
   PII full_name, national_id, phone, address và national_id_hash; cập nhật updated_at.
2. Xóa trắng account_number của các tài khoản thuộc khách hàng đó trong Silver.
3. Quarantine: xóa dòng của khách hàng trong quarantine/customer và xóa trắng
   account_number trong quarantine/account.
4. Ghi một dòng cho mỗi khách hàng vào silver/<quy mô>/erasure_audit: mã yêu cầu,
   người yêu cầu, lý do, thời điểm, số dòng bị ảnh hưởng, phiên bản Delta trước và sau.

Giao dịch không chứa PII nên được giữ để số liệu tổng hợp (NII) không bị sai.
silver_clean không ghi lại khách hàng có is_deleted = true khi chạy lại từ Bronze.

Giới hạn của PoC: các phiên bản Delta cũ (Time Travel) và lớp Bronze vẫn còn dữ liệu
trước khi xóa. Môi trường thật cần VACUUM sau thời gian lưu giữ và xử lý cả Bronze.

Ví dụ:
    spark-submit --master local[2] jobs/silver_forget.py --scale 1M \
        --customer-id C00000004 --requested-by dpo@example.com --reason "Yêu cầu của khách hàng"
"""
import argparse
import sys
import uuid
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse_audit import audit_run
from lakehouse_common import SCALES, build_spark, layer_path

CUSTOMER_PII = ["full_name", "national_id", "phone", "address", "national_id_hash"]


def latest_version(spark, path: str) -> int:
    return DeltaTable.forPath(spark, path).history(1).select("version").first()[0]


def last_metric(spark, path: str, name: str) -> int:
    op = DeltaTable.forPath(spark, path).history(1).select("operationMetrics").first()[0]
    return int(op.get(name, 0))


def main() -> int:
    parser = argparse.ArgumentParser(description="Xóa dữ liệu cá nhân theo yêu cầu (mục 3.4).")
    parser.add_argument("--scale", choices=SCALES, required=True)
    parser.add_argument("--customer-id", nargs="+", required=True)
    parser.add_argument("--requested-by", required=True, help="Người/bộ phận gửi yêu cầu")
    parser.add_argument("--reason", required=True)
    parser.add_argument("--request-id", default=None, help="Mã yêu cầu; mặc định sinh ngẫu nhiên")
    args = parser.parse_args()
    with audit_run("silver_forget", scale=args.scale) as audit:
        return run(args, audit)


def run(args, audit) -> int:
    spark = build_spark(f"silver_forget_{args.scale}")
    scale = args.scale
    request_id = args.request_id or f"erasure-{uuid.uuid4().hex[:12]}"
    requested_ts = datetime.now(timezone.utc).replace(microsecond=0)
    ids = spark.createDataFrame([(c,) for c in args.customer_id], "customer_id string")

    customer_path = layer_path("silver", scale, "customer")
    account_path = layer_path("silver", scale, "account")
    q_customer_path = f"s3a://silver/{scale}/quarantine/customer"
    q_account_path = f"s3a://silver/{scale}/quarantine/account"

    found = spark.read.format("delta").load(customer_path).join(ids, "customer_id", "left_semi").count()
    v_before = latest_version(spark, customer_path)

    # 1. MERGE: đánh dấu xóa và xóa trắng PII.
    update_set = {c: F.lit(None).cast("string") for c in CUSTOMER_PII}
    update_set.update({"is_deleted": F.lit(True), "updated_at": F.current_timestamp()})
    (DeltaTable.forPath(spark, customer_path).alias("t")
     .merge(ids.alias("s"), "t.customer_id = s.customer_id")
     .whenMatchedUpdate(set=update_set)
     .execute())
    customers_updated = last_metric(spark, customer_path, "numTargetRowsUpdated")
    v_after = latest_version(spark, customer_path)

    # 2. Xóa trắng số tài khoản của khách hàng.
    (DeltaTable.forPath(spark, account_path).alias("t")
     .merge(ids.alias("s"), "t.customer_id = s.customer_id")
     .whenMatchedUpdate(set={"account_number": F.lit(None).cast("string")})
     .execute())
    accounts_updated = last_metric(spark, account_path, "numTargetRowsUpdated")

    # 3. Quarantine.
    q_customers_deleted = 0
    if DeltaTable.isDeltaTable(spark, q_customer_path):
        DeltaTable.forPath(spark, q_customer_path).alias("t").merge(
            ids.alias("s"), "t.customer_id = s.customer_id").whenMatchedDelete().execute()
        q_customers_deleted = last_metric(spark, q_customer_path, "numTargetRowsDeleted")
    q_accounts_updated = 0
    if DeltaTable.isDeltaTable(spark, q_account_path):
        DeltaTable.forPath(spark, q_account_path).alias("t").merge(
            ids.alias("s"), "t.customer_id = s.customer_id").whenMatchedUpdate(
            set={"account_number": F.lit(None).cast("string")}).execute()
        q_accounts_updated = last_metric(spark, q_account_path, "numTargetRowsUpdated")

    # 4. Audit.
    executed_ts = datetime.now(timezone.utc).replace(microsecond=0)
    audit_path = f"s3a://silver/{scale}/erasure_audit"
    erasure = spark.createDataFrame(
        [(request_id, c, args.requested_by, args.reason, requested_ts, executed_ts, found > 0,
          customers_updated, accounts_updated, q_customers_deleted, q_accounts_updated, v_before, v_after)
         for c in args.customer_id],
        "request_id string, customer_id string, requested_by string, reason string, "
        "requested_ts timestamp, executed_ts timestamp, customer_found boolean, "
        "customer_rows_updated long, account_rows_updated long, quarantine_customer_rows_deleted long, "
        "quarantine_account_rows_updated long, customer_version_before long, customer_version_after long",
    )
    erasure.write.format("delta").mode("append").save(audit_path)

    print(f"ERASURE_DONE request_id={request_id} customers_requested={len(args.customer_id)} "
          f"customers_found={found} customer_rows_updated={customers_updated} "
          f"account_rows_updated={accounts_updated} quarantine_customer_rows_deleted={q_customers_deleted} "
          f"quarantine_account_rows_updated={q_accounts_updated} "
          f"customer_version={v_before}->{v_after} audit={audit_path}")
    ok = found == len(set(args.customer_id))
    audit.update(
        batch_id=request_id,
        status="SUCCESS" if ok else "CHECK_FAILED",
        rows_read=len(args.customer_id),
        rows_written=customers_updated + accounts_updated + q_customers_deleted + q_accounts_updated,
        details={"request_id": request_id, "customers_requested": len(args.customer_id), "customers_found": found,
                 "customer_version_before": v_before, "customer_version_after": v_after},
    )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
