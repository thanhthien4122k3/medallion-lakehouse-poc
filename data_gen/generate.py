"""Mục 2.2: sinh dữ liệu tài chính mô phỏng có tham số quy mô và seed tái lập.

Sinh ba file CSV theo mô hình trong docs/data_model.md:
    customer.csv, account.csv, transaction.csv
kèm manifest.json ghi quy mô, seed và số dòng.

Quy mô (--scale) là số dòng của bảng transaction. Số khách hàng và tài khoản
suy ra từ quy mô: 1 khách hàng ~ 20 giao dịch, 1 khách hàng ~ 1,5 tài khoản.

Ví dụ:
    python data_gen/generate.py --scale 1M --seed 42 --out data/raw/1M
    python data_gen/generate.py --scale 10M --seed 42 --out data/raw/10M

Chỉ dùng thư viện chuẩn. Cùng seed và cùng quy mô luôn cho ra cùng dữ liệu.
"""
import argparse
import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

SCALES = {"1M": 1_000_000, "5M": 5_000_000, "10M": 10_000_000}
TXN_PER_CUSTOMER = 20
ACCOUNTS_PER_CUSTOMER = 1.5

SEGMENTS = ["retail", "sme", "corporate"]
SEGMENT_WEIGHTS = [0.85, 0.12, 0.03]
GENDERS = ["M", "F", "O"]
CHANNELS = ["branch", "mobile", "internet", "atm"]
TXN_TYPES = [
    "deposit",
    "withdrawal",
    "transfer",
    "loan_disbursement",
    "loan_repayment",
    "interest_income",
    "interest_expense",
]
TXN_TYPE_WEIGHTS = [0.25, 0.20, 0.25, 0.02, 0.10, 0.10, 0.08]
FIRST_NAMES = ["An", "Bình", "Châu", "Dũng", "Hà", "Hùng", "Lan", "Minh", "Nam", "Thảo", "Tuấn", "Yến"]
LAST_NAMES = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Vũ", "Đặng", "Bùi", "Đỗ", "Ngô"]
MIDDLE_NAMES = ["Văn", "Thị", "Minh", "Quang", "Thanh", "Ngọc"]
CITIES = ["Hà Nội", "TP. Hồ Chí Minh", "Đà Nẵng", "Hải Phòng", "Cần Thơ", "Huế", "Nghệ An"]

START_DATE = date(2024, 1, 1)
END_DATE = date(2026, 6, 30)
_START_DT = datetime.combine(START_DATE, datetime.min.time())
_END_DT = datetime.combine(END_DATE, datetime.min.time())
DATE_SPAN_SECONDS = int((_END_DT - _START_DT).total_seconds())


def random_date(rng: random.Random) -> date:
    return START_DATE + timedelta(days=rng.randint(0, (END_DATE - START_DATE).days))


def random_ts(rng: random.Random) -> str:
    base = datetime.combine(START_DATE, datetime.min.time())
    return (base + timedelta(seconds=rng.randint(0, DATE_SPAN_SECONDS))).isoformat(sep=" ")


def national_id(rng: random.Random) -> str:
    length = rng.choice([9, 12])
    return str(rng.randint(10 ** (length - 1), 10**length - 1))


def phone(rng: random.Random) -> str:
    return "0" + str(rng.randint(300_000_000, 989_999_999))


def full_name(rng: random.Random) -> str:
    return f"{rng.choice(LAST_NAMES)} {rng.choice(MIDDLE_NAMES)} {rng.choice(FIRST_NAMES)}"


def address(rng: random.Random) -> str:
    return f"Số {rng.randint(1, 999)}, đường {rng.randint(1, 80)}, {rng.choice(CITIES)}"


def generate(scale_name: str, seed: int, out_dir: Path) -> dict:
    total_txn = SCALES[scale_name]
    n_customers = total_txn // TXN_PER_CUSTOMER
    n_accounts = int(n_customers * ACCOUNTS_PER_CUSTOMER)
    rng = random.Random(seed)
    out_dir.mkdir(parents=True, exist_ok=True)

    customer_ids = [f"C{i:08d}" for i in range(1, n_customers + 1)]
    account_ids = [f"A{i:010d}" for i in range(1, n_accounts + 1)]

    with open(out_dir / "customer.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "customer_id", "full_name", "national_id", "date_of_birth", "gender",
            "phone", "address", "segment", "created_at", "updated_at", "is_deleted",
        ])
        for cid in customer_ids:
            created = random_ts(rng)
            w.writerow([
                cid,
                full_name(rng),
                national_id(rng),
                date(rng.randint(1950, 2003), rng.randint(1, 12), rng.randint(1, 28)).isoformat(),
                rng.choice(GENDERS),
                phone(rng),
                address(rng),
                rng.choices(SEGMENTS, weights=SEGMENT_WEIGHTS)[0],
                created,
                created,
                "false",
            ])

    with open(out_dir / "account.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow([
            "account_id", "customer_id", "account_number", "account_type", "open_date",
            "status", "principal_amount", "interest_rate", "currency", "updated_at",
        ])
        for aid in account_ids:
            owner = rng.choice(customer_ids)
            atype = rng.choices(["deposit", "loan"], weights=[0.7, 0.3])[0]
            principal = round(rng.uniform(1e6, 5e9), 2) if atype == "deposit" else round(rng.uniform(5e6, 3e9), 2)
            rate = round(rng.uniform(0.03, 0.12), 4)
            w.writerow([
                aid,
                owner,
                str(rng.randint(10**9, 10**10 - 1)),
                atype,
                random_date(rng).isoformat(),
                rng.choices(["active", "closed"], weights=[0.95, 0.05])[0],
                f"{principal:.2f}",
                f"{rate:.4f}",
                "VND",
                random_ts(rng),
            ])

    with open(out_dir / "transaction.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["txn_id", "account_id", "txn_ts", "txn_type", "amount", "currency", "channel", "description"])
        for i in range(1, total_txn + 1):
            aid = rng.choice(account_ids)
            ttype = rng.choices(TXN_TYPES, weights=TXN_TYPE_WEIGHTS)[0]
            amount = round(rng.uniform(10_000, 500_000_000), 2)
            w.writerow([
                f"T{i:012d}",
                aid,
                random_ts(rng),
                ttype,
                f"{amount:.2f}",
                "VND",
                rng.choice(CHANNELS),
                f"GD mô phỏng {ttype}",
            ])

    manifest = {
        "scale": scale_name,
        "seed": seed,
        "rows": {
            "customer": n_customers,
            "account": n_accounts,
            "transaction": total_txn,
        },
        "date_range": [START_DATE.isoformat(), END_DATE.isoformat()],
        "generator": "data_gen/generate.py",
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Sinh dữ liệu tài chính mô phỏng (mục 2.2).")
    parser.add_argument("--scale", choices=list(SCALES), required=True, help="Quy mô: 1M, 5M hoặc 10M dòng transaction")
    parser.add_argument("--seed", type=int, default=42, help="Seed để tái lập dữ liệu")
    parser.add_argument("--out", type=Path, required=True, help="Thư mục đầu ra")
    args = parser.parse_args()

    manifest = generate(args.scale, args.seed, args.out)
    print(json.dumps(manifest, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
