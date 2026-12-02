"""Quy tắc chất lượng dữ liệu cho lớp Silver (mục 3.2).

Tách riêng khỏi job để kiểm thử đơn vị được (mục 4.1).

Mỗi bảng có:
- key: khóa chính, dùng để loại trùng.
- order_by: cột chọn bản giữ lại khi trùng khóa (bản mới nhất).
- required: cột bắt buộc khác rỗng.
- patterns: cột phải khớp regex (kiểm tra định dạng trước khi ép kiểu).
- allowed: cột chỉ nhận giá trị trong tập cho trước (null bỏ qua; null do "required" bắt).
- non_negative / ranges: ràng buộc giá trị số.
- casts: kiểu dữ liệu đích ở Silver.

Mã lỗi (dq_reasons) có dạng "<loại>:<cột>", ví dụ "null:phone", "format:txn_ts",
"duplicate:txn_id". Ba loại khớp với ground truth của mục 2.3: null, duplicate, format.
Các vi phạm miền giá trị ("domain:<cột>") và khoảng ("range:<cột>") được tính vào
nhóm format_type khi đối chiếu, vì đều là giá trị sai kiểu/sai định dạng nghiệp vụ.
"""
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

TS_PATTERN = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"
DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"
DECIMAL_PATTERN = r"^-?\d+(\.\d+)?$"

RULES = {
    "customer": {
        "key": "customer_id",
        "order_by": "updated_at",
        "required": ["customer_id", "full_name", "national_id", "date_of_birth", "phone",
                     "segment", "created_at", "updated_at", "is_deleted"],
        "patterns": {
            "customer_id": r"^C\d{8}$",
            "national_id": r"^(\d{9}|\d{12})$",
            "date_of_birth": DATE_PATTERN,
            "phone": r"^0\d{9}$",
            "created_at": TS_PATTERN,
            "updated_at": TS_PATTERN,
        },
        "allowed": {
            "gender": ["M", "F", "O"],
            "segment": ["retail", "sme", "corporate"],
            "is_deleted": ["true", "false"],
        },
        "non_negative": [],
        "ranges": {},
        "casts": {
            "date_of_birth": "date",
            "created_at": "timestamp",
            "updated_at": "timestamp",
            "is_deleted": "boolean",
        },
    },
    "account": {
        "key": "account_id",
        "order_by": "updated_at",
        "required": ["account_id", "customer_id", "account_number", "account_type", "open_date",
                     "status", "principal_amount", "interest_rate", "currency", "updated_at"],
        "patterns": {
            "account_id": r"^A\d{10}$",
            "customer_id": r"^C\d{8}$",
            "account_number": r"^\d{10}$",
            "open_date": DATE_PATTERN,
            "principal_amount": DECIMAL_PATTERN,
            "interest_rate": DECIMAL_PATTERN,
            "currency": r"^[A-Z]{3}$",
            "updated_at": TS_PATTERN,
        },
        "allowed": {
            "account_type": ["deposit", "loan"],
            "status": ["active", "closed"],
        },
        "non_negative": ["principal_amount"],
        "ranges": {"interest_rate": (0.0, 1.0)},
        "casts": {
            "open_date": "date",
            "principal_amount": "decimal(18,2)",
            "interest_rate": "decimal(7,4)",
            "updated_at": "timestamp",
        },
    },
    "transaction": {
        "key": "txn_id",
        "order_by": "ingest_ts",
        "required": ["txn_id", "account_id", "txn_ts", "txn_type", "amount", "currency"],
        "patterns": {
            "txn_id": r"^T\d{12}$",
            "account_id": r"^A\d{10}$",
            "txn_ts": TS_PATTERN,
            "amount": DECIMAL_PATTERN,
            "currency": r"^[A-Z]{3}$",
        },
        "allowed": {
            "txn_type": ["deposit", "withdrawal", "transfer", "loan_disbursement",
                         "loan_repayment", "interest_income", "interest_expense"],
            "channel": ["branch", "mobile", "internet", "atm"],
        },
        "non_negative": ["amount"],
        "ranges": {},
        "casts": {
            "txn_ts": "timestamp",
            "amount": "decimal(18,2)",
        },
    },
}


def _blank(col: str) -> Column:
    return F.col(col).isNull() | (F.trim(F.col(col)) == "")


def mark_duplicates(df: DataFrame, table: str, has_error: Column = None) -> DataFrame:
    """Thêm cột _dup: True cho các bản trùng khóa ngoài bản được giữ lại.

    Bản giữ lại: ưu tiên bản hợp lệ (has_error = false), sau đó bản có order_by lớn nhất.
    Nhờ vậy khi các bản trùng khác nội dung (một bản sạch, một bản lỗi), bản sạch được giữ
    thay vì chọn ngẫu nhiên giữa các bản cùng order_by (mục 5.3). Với cập nhật trong cùng
    batch, Silver nhận phiên bản hợp lệ mới nhất.
    Dòng có khóa rỗng không bị coi là trùng (sẽ bị bắt bởi quy tắc null).
    """
    rule = RULES[table]
    key = rule["key"]
    order = [F.col(rule["order_by"]).desc_nulls_last(), F.col("source_file"), F.col("batch_id")]
    if has_error is not None:
        order.insert(0, has_error.asc())
    w = Window.partitionBy(key).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).withColumn(
        "_dup", (~_blank(key)) & (F.col("_rn") > 1)
    ).drop("_rn")


def reason_columns(table: str) -> list:
    """Biểu thức mã lỗi của từng quy tắc (null nếu dòng đạt quy tắc đó), chưa gồm loại trùng."""
    rule = RULES[table]
    checks = []

    for col in rule["required"]:
        checks.append(F.when(_blank(col), F.lit(f"null:{col}")))
    for col, pattern in rule["patterns"].items():
        checks.append(F.when(~_blank(col) & ~F.col(col).rlike(pattern), F.lit(f"format:{col}")))
    for col, values in rule["allowed"].items():
        checks.append(F.when(~_blank(col) & ~F.col(col).isin(values), F.lit(f"domain:{col}")))
    for col in rule["non_negative"]:
        checks.append(F.when(F.col(col).rlike(DECIMAL_PATTERN) & (F.col(col).cast("double") < 0),
                             F.lit(f"range:{col}")))
    for col, (lo, hi) in rule["ranges"].items():
        value = F.col(col).cast("double")
        checks.append(F.when(F.col(col).rlike(DECIMAL_PATTERN) & ((value < lo) | (value > hi)),
                             F.lit(f"range:{col}")))
    return checks


def apply_rules(df: DataFrame, table: str) -> DataFrame:
    """Gắn cột dq_reasons (mảng mã lỗi, rỗng nếu hợp lệ).

    Bản trùng bị loại mang mã duplicate:<khóa> đứng đầu, kèm các lỗi riêng của chính bản đó
    (nếu có), để không mất thông tin khi bản trùng còn sai dữ liệu. Mỗi dòng vẫn chỉ vào
    quarantine một lần; số dòng lỗi lấy theo số dòng quarantine, không theo số mã lỗi.
    """
    checked = df.withColumn("_base", F.filter(F.array(*reason_columns(table)), lambda x: x.isNotNull()))
    marked = mark_duplicates(checked, table, has_error=F.size("_base") > 0)
    dup = F.concat(F.array(F.lit(f"duplicate:{RULES[table]['key']}")), F.col("_base"))
    return marked.withColumn("dq_reasons", F.when(F.col("_dup"), dup).otherwise(F.col("_base"))).drop("_dup", "_base")


# Khóa ngoại (mục 3.3): bảng con -> (cột khóa ngoại, bảng cha).
FOREIGN_KEYS = {
    "account": ("customer_id", "customer"),
    "transaction": ("account_id", "account"),
}


def parent_keys(parent_df: DataFrame, parent_table: str) -> DataFrame:
    """Tập khóa cha có trong dữ liệu nguồn (kể cả bản ghi cha bị quarantine)."""
    key = RULES[parent_table]["key"]
    return parent_df.filter(~_blank(key)).select(F.col(key).alias("_parent_key")).distinct()


def apply_foreign_key(checked: DataFrame, table: str, keys: DataFrame) -> DataFrame:
    """Gắn lỗi fk:<cột> cho dòng có khóa ngoại không tồn tại trong dữ liệu nguồn của bảng cha.

    Chỉ gắn cho dòng chưa có lỗi khác (mỗi bản ghi lỗi tính một nguyên nhân gốc).
    Dòng có khóa cha tồn tại nhưng bản ghi cha bị quarantine thì không bị loại ở đây;
    job ghi số lượng các dòng đó thành cảnh báo trong dq_metrics.
    """
    col, _ = FOREIGN_KEYS[table]
    marked = checked.join(
        keys.withColumn("_parent_exists", F.lit(True)),
        checked[col] == keys["_parent_key"],
        "left",
    ).drop("_parent_key")
    orphan = (F.size("dq_reasons") == 0) & ~_blank(col) & F.col("_parent_exists").isNull()
    return marked.withColumn(
        "dq_reasons", F.when(orphan, F.array(F.lit(f"fk:{col}"))).otherwise(F.col("dq_reasons"))
    ).drop("_parent_exists")


def cast_valid(df: DataFrame, table: str) -> DataFrame:
    """Ép kiểu các dòng hợp lệ sang kiểu đích của Silver."""
    out = df
    for col, dtype in RULES[table]["casts"].items():
        out = out.withColumn(col, F.col(col).cast(dtype))
    return out
