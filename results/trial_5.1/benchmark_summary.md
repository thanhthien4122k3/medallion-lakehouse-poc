# Kết quả benchmark (tự sinh bởi bench/benchmark.py)

Cập nhật: 2026-12-02T12:25:42Z. Thời gian tính bằng giây (wall-clock của spark-submit). `n` là số lần đo thành công; `failed` là số lần lỗi hoặc bị bỏ qua.

| Quy mô | Chế độ | Job | n | Trung bình | Độ lệch chuẩn | Min | Max | failed |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 1M | local[2] | bronze_ingest | 1 | 90.6 |  | 90.6 | 90.6 | 0 |
| 1M | local[2] | silver_clean | 1 | 126.6 |  | 126.6 | 126.6 | 0 |
| 1M | local[2] | gold_nii | 1 | 80.8 |  | 80.8 | 80.8 | 0 |
| 1M | local[2] | pipeline_total | 1 | 298.0 |  | 298.0 | 298.0 | 0 |
| 1M | standalone | bronze_ingest | 1 | 95.0 |  | 95.0 | 95.0 | 0 |
| 1M | standalone | silver_clean | 1 | 195.4 |  | 195.4 | 195.4 | 0 |
| 1M | standalone | gold_nii | 1 | 101.9 |  | 101.9 | 101.9 | 0 |
| 1M | standalone | pipeline_total | 1 | 392.3 |  | 392.3 | 392.3 | 0 |
