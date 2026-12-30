# Kết quả benchmark (tự sinh bởi bench/benchmark.py)

Cập nhật: 2026-12-30T02:19:20Z. Thời gian tính bằng giây (wall-clock của spark-submit). `n` là số lần đo thành công; `failed` là số lần lỗi hoặc bị bỏ qua.

| Quy mô | Chế độ | Job | n | Trung bình | Độ lệch chuẩn | Min | Max | failed |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 1M | local[8] | bronze_ingest | 3 | 40.6 | 1.5 | 38.9 | 41.5 | 0 |
| 1M | local[8] | silver_clean | 3 | 73.9 | 1.8 | 71.9 | 75.5 | 0 |
| 1M | local[8] | gold_nii | 3 | 45.0 | 1.4 | 43.8 | 46.6 | 0 |
| 1M | local[8] | pipeline_total | 3 | 159.5 | 2.2 | 157.2 | 161.5 | 0 |
