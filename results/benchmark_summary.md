# Kết quả benchmark (tự sinh bởi bench/benchmark.py)

Cập nhật: 2026-12-02T14:05:25Z. Thời gian tính bằng giây (wall-clock của spark-submit). `n` là số lần đo thành công; `failed` là số lần lỗi hoặc bị bỏ qua.

| Quy mô | Chế độ | Job | n | Trung bình | Độ lệch chuẩn | Min | Max | failed |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 1M | local[2] | bronze_ingest | 3 | 55.6 | 7.9 | 48.8 | 64.2 | 0 |
| 1M | local[2] | silver_clean | 3 | 116.5 | 9.9 | 107.3 | 126.9 | 0 |
| 1M | local[2] | gold_nii | 3 | 65.2 | 6.2 | 59.1 | 71.4 | 0 |
| 1M | local[2] | pipeline_total | 3 | 237.3 | 21.9 | 223.2 | 262.5 | 0 |
| 1M | local[4] | bronze_ingest | 3 | 47.9 | 4.5 | 44.8 | 53.1 | 0 |
| 1M | local[4] | silver_clean | 3 | 98.3 | 11.6 | 85.9 | 108.8 | 0 |
| 1M | local[4] | gold_nii | 3 | 54.6 | 5.8 | 48.3 | 59.6 | 0 |
| 1M | local[4] | pipeline_total | 3 | 200.8 | 20.7 | 180.1 | 221.5 | 0 |
| 1M | local[8] | bronze_ingest | 3 | 47.0 | 1.3 | 45.8 | 48.4 | 0 |
| 1M | local[8] | silver_clean | 3 | 92.3 | 6.0 | 85.6 | 97.0 | 0 |
| 1M | local[8] | gold_nii | 3 | 54.9 | 1.7 | 53.0 | 56.3 | 0 |
| 1M | local[8] | pipeline_total | 3 | 194.3 | 4.2 | 189.5 | 197.5 | 0 |
| 1M | standalone | bronze_ingest | 3 | 65.6 | 2.4 | 63.4 | 68.2 | 0 |
| 1M | standalone | silver_clean | 3 | 131.6 | 7.0 | 124.4 | 138.3 | 0 |
| 1M | standalone | gold_nii | 3 | 81.1 | 2.7 | 79.5 | 84.2 | 0 |
| 1M | standalone | pipeline_total | 3 | 278.4 | 5.7 | 272.0 | 283.1 | 0 |
