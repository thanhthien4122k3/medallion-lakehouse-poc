"""Mục 4.2: kiểm tra Airflow nạp được mọi DAG trước khi deploy.

Dùng DagBag của Airflow (cùng phiên bản với môi trường chạy thật) để nạp thư mục DAG.
Có lỗi import hoặc thiếu DAG mong đợi thì thoát với mã lỗi, Jenkins sẽ dừng trước bước Deploy.

    python ci/check_dags.py dags
"""
import os
import sys

os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from airflow.models import DagBag  # noqa: E402

EXPECTED = {"medallion_pipeline", "bronze_ingest", "silver_clean", "silver_forget", "gold_nii",
            "lakehouse_maintenance"}


def main() -> int:
    folder = sys.argv[1] if len(sys.argv) > 1 else "dags"
    bag = DagBag(dag_folder=folder, include_examples=False)
    for path, err in bag.import_errors.items():
        print(f"IMPORT_ERROR {path}: {err}")
    missing = EXPECTED - set(bag.dag_ids)
    for dag_id in sorted(missing):
        print(f"MISSING_DAG {dag_id}")
    print(f"DAGS_FOUND {sorted(bag.dag_ids)}")
    if bag.import_errors or missing:
        print("DAG_CHECK_FAILED")
        return 1
    print(f"DAG_CHECK_OK dags={len(bag.dag_ids)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
