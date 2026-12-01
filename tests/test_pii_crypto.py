"""Kiểm thử mã hóa PII (jobs/pii_crypto.py)."""
import base64
import hashlib
import os

import pytest

import pii_crypto
from pii_crypto import decrypt_col, encrypt_col, encrypt_pii

KEY = base64.b64encode(os.urandom(32)).decode()
SALT = "unit-test-salt-0123456789"


def customers(spark):
    return spark.createDataFrame(
        [("C00000001", "Nguyễn Văn A", "123456789", "0912345678", "Số 1, Hà Nội"),
         ("C00000002", None, "987654321012", "0912000000", None)],
        "customer_id string, full_name string, national_id string, phone string, address string",
    )


def test_encrypt_then_decrypt_returns_original(spark):
    enc = encrypt_pii(customers(spark), "customer", KEY, SALT)
    plain = customers(spark).collect()
    dec = enc.select("customer_id", *[decrypt_col(c, KEY).alias(c) for c in pii_crypto.PII_COLUMNS["customer"]])
    assert sorted(dec.collect()) == sorted(plain)


def test_ciphertext_differs_from_plaintext_and_nulls_stay_null(spark):
    enc = {r["customer_id"]: r for r in encrypt_pii(customers(spark), "customer", KEY, SALT).collect()}
    assert enc["C00000001"]["full_name"] != "Nguyễn Văn A"
    assert enc["C00000001"]["phone"] != "0912345678"
    assert enc["C00000002"]["full_name"] is None
    assert enc["C00000002"]["address"] is None


def test_gcm_gives_different_ciphertext_for_same_value(spark):
    df = spark.createDataFrame([("x",), ("x",)], "v string").select(encrypt_col("v", KEY).alias("c"))
    assert df.distinct().count() == 2


def test_national_id_hash_is_salted_sha256(spark):
    row = encrypt_pii(customers(spark), "customer", KEY, SALT).filter("customer_id = 'C00000001'").first()
    assert row["national_id_hash"] == hashlib.sha256((SALT + "123456789").encode()).hexdigest()


def test_account_number_encrypted(spark):
    acc = spark.createDataFrame([("A1", "1234567890")], "account_id string, account_number string")
    out = encrypt_pii(acc, "account", KEY, SALT)
    assert out.first()["account_number"] != "1234567890"
    assert out.select(decrypt_col("account_number", KEY)).first()[0] == "1234567890"


def test_wrong_key_cannot_decrypt(spark):
    other = base64.b64encode(os.urandom(32)).decode()
    enc = encrypt_pii(customers(spark), "customer", KEY, SALT).filter("customer_id = 'C00000001'")
    with pytest.raises(Exception):
        enc.select(decrypt_col("phone", other)).collect()


def test_load_key_validates_length(monkeypatch):
    monkeypatch.setenv("PII_AES_KEY_B64", base64.b64encode(b"short").decode())
    with pytest.raises(SystemExit):
        pii_crypto.load_key()
    monkeypatch.setenv("PII_AES_KEY_B64", KEY)
    assert pii_crypto.load_key() == KEY


def test_load_salt_validates_length(monkeypatch):
    monkeypatch.setenv("PII_HASH_SALT", "ngan")
    with pytest.raises(SystemExit):
        pii_crypto.load_salt()


def test_hash_column_null_when_national_id_null(spark):
    df = spark.createDataFrame([("C1", None, None, None, None)],
                               "customer_id string, full_name string, national_id string, phone string, address string")
    row = encrypt_pii(df, "customer", KEY, SALT).first()
    assert row["national_id_hash"] is None
