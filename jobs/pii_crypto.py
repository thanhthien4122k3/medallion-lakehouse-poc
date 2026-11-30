"""Mã hóa dữ liệu cá nhân (PII) ở lớp Silver (mục 3.3).

- Mã hóa: AES-256-GCM bằng hàm aes_encrypt có sẵn của Spark SQL (chạy trong JVM,
  không cần UDF Python). GCM sinh IV ngẫu nhiên cho mỗi giá trị nên cùng một giá trị
  gốc cho ra bản mã khác nhau; bản mã được lưu dạng base64.
- Băm: national_id_hash = SHA-256(salt + national_id) để tìm kiếm/so khớp khách hàng
  mà không cần giải mã.
- Khóa (32 byte, base64) và salt đọc từ biến môi trường PII_AES_KEY_B64, PII_HASH_SALT
  (đặt trong infra/.env, không commit).

Lưu ý PoC: khóa được truyền vào biểu thức Spark nên có thể xuất hiện trong kế hoạch
truy vấn (Spark UI). Môi trường thật nên dùng KMS/secret manager.
"""
import base64
import os

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

PII_COLUMNS = {
    "customer": ["full_name", "national_id", "phone", "address"],
    "account": ["account_number"],
    "transaction": [],
}


def load_key() -> str:
    key_b64 = os.getenv("PII_AES_KEY_B64", "")
    try:
        raw = base64.b64decode(key_b64, validate=True)
    except Exception as exc:  # noqa: BLE001
        raise SystemExit("PII_AES_KEY_B64 không phải base64 hợp lệ") from exc
    if len(raw) != 32:
        raise SystemExit("PII_AES_KEY_B64 phải là khóa 32 byte (AES-256). Xem infra/.env.example")
    return key_b64


def load_salt() -> str:
    salt = os.getenv("PII_HASH_SALT", "")
    if len(salt) < 16:
        raise SystemExit("PII_HASH_SALT phải có ít nhất 16 ký tự. Xem infra/.env.example")
    return salt


def encrypt_col(col: str, key_b64: str) -> Column:
    return F.expr(f"base64(aes_encrypt(CAST(`{col}` AS BINARY), unbase64('{key_b64}'), 'GCM'))")


def decrypt_col(col: str, key_b64: str) -> Column:
    return F.expr(f"CAST(aes_decrypt(unbase64(`{col}`), unbase64('{key_b64}'), 'GCM') AS STRING)")


def encrypt_pii(df: DataFrame, table: str, key_b64: str, salt: str) -> DataFrame:
    """Thêm national_id_hash (với customer) rồi thay các cột PII bằng bản mã. Giá trị null giữ null."""
    out = df
    if table == "customer":
        out = out.withColumn(
            "national_id_hash",
            F.when(F.col("national_id").isNull(), F.lit(None))
            .otherwise(F.sha2(F.concat(F.lit(salt), F.col("national_id")), 256)),
        )
    for col in PII_COLUMNS[table]:
        out = out.withColumn(col, F.when(F.col(col).isNull(), F.lit(None)).otherwise(encrypt_col(col, key_b64)))
    return out
