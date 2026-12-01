"""Mục 2.3: cài lỗi có kiểm soát vào dữ liệu sạch và ghi ground truth.

Đọc bộ dữ liệu sạch sinh bởi generate.py, cài một số lỗi xác định theo seed,
rồi ghi:
    <out>/customer.csv, account.csv, transaction.csv   (dữ liệu có lỗi)
    <out>/ground_truth.csv      (từng lỗi: bảng, cột, khóa dòng, loại lỗi, giá trị gốc)
    <out>/ground_truth_summary.json   (số lượng lỗi theo từng loại và bảng)

Các loại lỗi:
    null                : giá trị bị xóa (để trống)
    duplicate           : bản ghi bị nhân đôi (cùng khóa chính)
    format_type         : giá trị sai kiểu hoặc sai định dạng

Tỷ lệ lỗi tính trên số dòng của từng bảng. Cùng seed cho cùng vị trí lỗi.

Ví dụ:
    python data_gen/inject_errors.py --src data/raw/1M --out data/landing/1M --seed 42
"""
import argparse
import csv
import json
import random
from collections import Counter
from pathlib import Path

# (bảng, cột, loại lỗi, tỷ lệ trên số dòng bảng)
ERROR_PLAN = [
    ("customer", "phone", "null", 0.005),
    ("account", "interest_rate", "null", 0.003),
    ("transaction", "amount", "null", 0.003),
    ("customer", "customer_id", "duplicate", 0.001),
    ("transaction", "txn_id", "duplicate", 0.002),
    ("customer", "national_id", "format_type", 0.002),
    ("transaction", "txn_ts", "format_type", 0.002),
    ("transaction", "amount", "format_type", 0.001),
]

KEY_COLUMN = {"customer": "customer_id", "account": "account_id", "transaction": "txn_id"}


def read_table(path: Path):
    with open(path, newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader)
        rows = list(reader)
    return header, rows


def write_table(path: Path, header, rows) -> None:
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def corrupt_format(column: str, value: str, rng: random.Random) -> str:
    if column == "national_id":
        return value[:3] + "X" + value[4:]
    if column == "txn_ts":
        # Đổi sang dd/mm/yyyy HH:MM:SS, không đúng định dạng ISO của cột
        date_part, _, time_part = value.partition(" ")
        y, m, d = date_part.split("-")
        return f"{d}/{m}/{y} {time_part}"
    if column == "amount":
        return rng.choice(["N/A", "1.234,56", "abc"])
    return value + "?"


def inject(src: Path, out: Path, seed: int) -> dict:
    rng = random.Random(seed)
    out.mkdir(parents=True, exist_ok=True)

    tables = {}
    for name in ("customer", "account", "transaction"):
        header, rows = read_table(src / f"{name}.csv")
        # base_len: số dòng gốc, dùng để tính số lỗi. Không tính theo số dòng sau khi đã nhân bản.
        tables[name] = {"header": header, "rows": rows, "base_len": len(rows)}

    truth = []  # (table, key, column, error_type, original_value, note)
    counts = Counter()

    for table, column, error_type, rate in ERROR_PLAN:
        t = tables[table]
        header, rows = t["header"], t["rows"]
        col_idx = header.index(column)
        key_idx = header.index(KEY_COLUMN[table])
        n = max(1, round(t["base_len"] * rate))

        if error_type == "duplicate":
            picks = rng.sample(range(t["base_len"]), n)
            for idx in picks:
                original = list(rows[idx])
                rows.append(list(original))
                truth.append((table, original[key_idx], column, error_type, original[col_idx],
                              "bản sao được thêm vào cuối file"))
                counts[(table, error_type)] += 1
            continue

        # null và format_type: chọn dòng chưa bị lỗi trong cùng bảng
        touched = set(t.setdefault("touched", set()))
        # Chỉ chọn trong các dòng gốc: bản sao do duplicate thêm vào không bị lỗi thêm,
        # để mỗi lỗi trong ground truth gắn với đúng một dòng.
        candidates = [i for i in range(t["base_len"]) if i not in touched]
        picks = rng.sample(candidates, n)
        for idx in picks:
            touched.add(idx)
            original = rows[idx][col_idx]
            if error_type == "null":
                rows[idx][col_idx] = ""
                note = "giá trị bị xóa"
            else:
                rows[idx][col_idx] = corrupt_format(column, original, rng)
                note = "sai định dạng/kiểu"
            truth.append((table, rows[idx][key_idx], column, error_type, original, note))
            counts[(table, error_type)] += 1
        t["touched"] = touched

    for name in ("customer", "account", "transaction"):
        write_table(out / f"{name}.csv", tables[name]["header"], tables[name]["rows"])

    with open(out / "ground_truth.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["table", "key", "column", "error_type", "original_value", "note"])
        w.writerows(truth)

    summary = {
        "seed": seed,
        "source": src.name,  # chỉ tên thư mục, không ghi đường dẫn máy để kết quả giống nhau trên mọi máy
        "total_errors": len(truth),
        "by_table_and_type": {f"{t}.{e}": c for (t, e), c in sorted(counts.items())},
    }
    (out / "ground_truth_summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Cài lỗi có kiểm soát và ghi ground truth (mục 2.3).")
    parser.add_argument("--src", type=Path, required=True, help="Thư mục dữ liệu sạch (đầu ra của generate.py)")
    parser.add_argument("--out", type=Path, required=True, help="Thư mục đầu ra dữ liệu có lỗi")
    parser.add_argument("--seed", type=int, default=42, help="Seed để chọn vị trí lỗi")
    args = parser.parse_args()

    summary = inject(args.src, args.out, args.seed)
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
