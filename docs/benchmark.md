# Benchmark thời gian chạy pipeline (mục 5.1)

Script `bench/benchmark.py` đo thời gian từng job của pipeline Bronze → Silver → Gold, ghi kết quả vào bảng và tự tính lại bảng tổng hợp sau mỗi job. Mục 5.2 dùng script này để chạy ma trận 3 quy mô × 4 chế độ × 3 lần lặp.

## Cách đo

- Mỗi **lần chạy** là một bộ (quy mô, chế độ Spark, lần lặp), gồm 3 job chạy nối tiếp: `bronze_ingest` → `silver_clean` → `gold_nii`.
- **Thời gian đo** là wall-clock của cả lệnh `spark-submit`, gồm cả khởi động JVM và SparkSession, tức đúng thời gian một task Airflow mất.
- **Các lần lặp làm cùng một khối lượng việc:**
  - Bronze dùng batch cố định `bench_<quy mô>` và ghi đè đúng batch đó.
  - Silver chạy `--full-refresh`, dựng lại từ batch đó thay vì MERGE vào kết quả lần trước.
  - Gold vốn tính lại toàn bộ.
- **Chạy đúng code của Airflow:** job lấy từ volume `airflow_jobs`, tức bản đã deploy qua CI. Tham số (`--driver-memory`, `spark.sql.shuffle.partitions=16`) giống DAG `medallion_pipeline`.
- **Kiểm tra dữ liệu vẫn chạy:** mỗi job vẫn tự kiểm tra như bình thường. Một lần đo chỉ được tính là `SUCCESS` khi job thoát mã 0 **và** dòng audit có trạng thái `SUCCESS`. Job lỗi thì các job sau của lần chạy đó ghi `SKIPPED`.
- **Truy vết:** mỗi job ghi `gold/audit_log` với `run_by = benchmark:<run_id>`. Bảng kết quả lưu `audit_id` và `code_version` để đối chiếu.

| Chế độ | Ý nghĩa | Tài nguyên |
|---|---|---|
| `local[N]` | Driver và executor trong một JVM, N luồng | `--driver-memory` 2g/3g/2g (Bronze/Silver/Gold) |
| `standalone` | Executor chạy trên cụm Spark Standalone, driver ở container benchmark (client mode) | Worker 2 core, 2 GB (`SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`); `spark.cores.max=2`, `spark.executor.memory=1g` |

## Chạy

Cần bật stack; với chế độ `standalone` cần thêm profile `standalone`. Không chạy cùng lúc với pipeline Airflow hoặc Jenkins build, để số đo không bị nhiễu.

```powershell
docker compose -f infra/docker-compose.yml --profile standalone up -d
powershell -File bench/run_benchmark.ps1 -Scales 1M -Modes "local[2],standalone" -Reps 1
```

`run_benchmark.ps1` chạy script trong container `medallion-bench`, dùng image `medallion-airflow:1.3` và nối vào mạng `medallion-poc_default`. Khóa PII và tài khoản `pipeline_svc` đọc từ `infra/.env`, truyền vào container qua biến môi trường nên không hiện trên dòng lệnh. Tham số khác của `benchmark.py` truyền qua `-Extra`, ví dụ `-Extra "--standalone-cores","4"`.

## Bảng kết quả

| File | Nội dung |
|---|---|
| `results/benchmark_runs.csv` | Mỗi job một dòng; chỉ ghi thêm, không sửa dòng cũ. Cột: `run_id, started_utc, scale, mode, rep, job, status, exit_code, wall_sec, audit_id, code_version, spark_master, cores, driver_memory, executor_memory, shuffle_partitions, host` |
| `results/benchmark_summary.csv` | Theo quy mô × chế độ × job: `n`, trung bình, độ lệch chuẩn, min, max, số lần lỗi. Dòng `pipeline_total` là tổng 3 job của các lần chạy mà cả 3 job đều thành công |
| `results/benchmark_summary.md` | Bảng trên dạng Markdown |
| `results/logs/` | Log đầy đủ từng job (không commit) |

Hai file tổng hợp được tính lại từ `benchmark_runs.csv` sau mỗi job: dừng giữa chừng vẫn còn kết quả đã đo, chạy tiếp thì số liệu được cộng dồn.

## Chạy thử (02/12/2026, bộ 1M, mỗi chế độ 1 lần)

Code version `cf2bd1e`, cả 6 job đều thành công:

| Chế độ | Bronze | Silver | Gold | Cả pipeline |
|---|---:|---:|---:|---:|
| `local[2]` | 90,6 s | 126,6 s | 80,8 s | 298,0 s |
| `standalone` (2 core) | 95,0 s | 195,4 s | 101,9 s | 392,3 s |

Kiểm tra dữ liệu trong cả hai lần đều đạt:

- Bronze nạp đủ 50.050 / 75.000 / 1.002.000 dòng.
- Silver cách ly 400 + 225 + 8.000 = 8.625 dòng, khớp ground truth.
- Gold có 911 ngày và các kiểm tra lũy kế đều đạt.

Đây chỉ là lần chạy để kiểm tra script, chưa dùng làm số liệu cho quyển; số liệu chính thức lấy từ mục 5.2 (3 lần lặp). Với cùng 2 core, Standalone chậm hơn local. Nguyên nhân có thể là executor chỉ có 1 GB RAM và phải trao đổi dữ liệu với driver qua mạng; điều này sẽ được xem lại khi phân tích ở mục 5.2.

## Ma trận 5.2: bộ 1M (02/12/2026)

Chạy 4 chế độ × 3 lần lặp, xen kẽ các chế độ trong mỗi vòng, từ 13:19 đến 14:05 UTC, code version `cf2bd1e`. Kết quả: 12/12 lần chạy, 36/36 job thành công. Số liệu gốc ở `results/benchmark_runs.csv`; kết quả chạy thử của 5.1 tách riêng ở `results/trial_5.1/`.

Thời gian trung bình ± độ lệch chuẩn, n = 3, đơn vị giây:

| Chế độ | Bronze | Silver | Gold | Cả pipeline | So với local[2] |
|---|---:|---:|---:|---:|---:|
| `local[2]` | 55,6 ± 7,9 | 116,5 ± 9,9 | 65,2 ± 6,2 | 237,3 ± 21,9 | 1,00× |
| `local[4]` | 47,9 ± 4,5 | 98,3 ± 11,6 | 54,6 ± 5,8 | 200,8 ± 20,7 | 1,18× nhanh hơn |
| `local[8]` | 47,0 ± 1,3 | 92,3 ± 6,0 | 54,9 ± 1,7 | 194,3 ± 4,2 | 1,22× nhanh hơn |
| `standalone` (2 core) | 65,6 ± 2,4 | 131,6 ± 7,0 | 81,1 ± 2,7 | 278,4 ± 5,7 | 1,17× chậm hơn |

**Kiểm chứng:**
- **Số liệu đúng ở mọi lần chạy:**
  - Bronze nạp đủ 50.050 / 75.000 / 1.002.000 dòng.
  - Silver cách ly đúng 400 / 225 / 8.000 dòng (tổng 8.625, khớp ground truth).
  - Số liệu 5.1 và 5.2 đo bằng code `cf2bd1e`, trước khi sửa loại trùng ở mục 5.3. Sau khi sửa, transaction quarantine còn 7.993 dòng (7 giao dịch hợp lệ được giữ lại); khối lượng xử lý gần như không đổi, nên số đo thời gian vẫn dùng được.
  - Gold cho cùng một kết quả trong cả 12 lần: tổng lãi thu và lãi chi khớp Silver, NII ngày cuối 8.322.835.185,37, YTD 976.322.010.238,41.
- **Khớp với `gold/audit_log`:** tìm thấy đủ 36/36 dòng audit theo `audit_id`. Cả 36 dòng đều đúng job, `trigger_source = benchmark`, `run_by` chứa đúng `run_id`, đúng `spark_master`, trạng thái SUCCESS, cùng `code_version`.
- **Chi phí khởi động:** wall-clock dài hơn `duration_sec` trong audit trung bình 6,4 giây mỗi job (từ 4,9 đến 11,2 giây). Đây là phần khởi động `spark-submit` và JVM trước khi job bắt đầu ghi giờ.

**Nhận xét sơ bộ** (phân tích đầy đủ ở mục 5.6):
- Tăng từ 2 lên 4 luồng giảm 15% thời gian; từ 4 lên 8 luồng chỉ giảm thêm 3%. Ở quy mô 1M, phần không song song hóa được chiếm tỷ trọng lớn: khởi động JVM, đọc/ghi Delta trên MinIO, ghi log giao dịch Delta, các bước `count()` kiểm tra. Ngoài ra, máy ảo WSL chỉ có 8 core cho cả MinIO và Airflow.
- Lần lặp đầu chậm hơn các lần sau, nhất là `local[2]` (262,5 s so với 223,2 và 226,2 s), nên độ lệch chuẩn của `local[2]` và `local[4]` lớn hơn.
- Standalone với 2 core chậm hơn `local[2]` khoảng 17%. Nguyên nhân là chi phí phân tán: dữ liệu trao đổi qua mạng giữa driver và executor, executor chỉ có 1 GB RAM, và phải khởi động executor riêng. Ở quy mô một máy, Standalone không có lợi về tốc độ. Giá trị của nó là chứng minh pipeline chạy được trên cụm mà không phải sửa code.

## Quy mô 5M và 10M (30/12/2026)

Ma trận rút gọn: chỉ chế độ `local[8]` (nhanh nhất ở 1M), 2 lần lặp mỗi quy mô, chạy từ 01:26 đến 01:43 UTC, code version `f67fe7f`. Kết quả 4/4 lần chạy, 12/12 job thành công. Jenkins và cụm Spark tắt trong lúc đo. Dữ liệu sinh bằng seed 42: 5M có 43.125 lỗi cài, 10M có 86.250 lỗi cài.

Thời gian trung bình ± độ lệch chuẩn, đơn vị giây (1M n = 3; 5M, 10M n = 2). Hàng 1M là lần đo lại cùng ngày, cùng code `f67fe7f` và cùng điều kiện (`results/do_lai_1M_20261230/`), không lấy từ ma trận 5.2: ở ma trận 5.2 (code `cf2bd1e`) 1M `local[8]` mất 194,3 s, nên không dùng làm mốc so sánh.

| Quy mô | Tổng dòng đầu vào | Bronze | Silver | Gold | Cả pipeline | So với 1M | Dòng/giây |
|---|---:|---:|---:|---:|---:|---:|---:|
| 1M | 1.127.050 | 40,6 ± 1,5 | 73,9 ± 1,8 | 45,0 ± 1,4 | 159,5 ± 2,2 | 1,00× | ≈ 7.100 |
| 5M | 5.635.250 | 46,0 ± 2,6 | 105,7 ± 9,6 | 45,0 ± 1,5 | 196,8 ± 13,7 | 1,23× | ≈ 28.600 |
| 10M | 11.270.500 | 56,9 ± 8,2 | 167,2 ± 11,8 | 48,6 ± 1,6 | 272,8 ± 21,6 | 1,71× | ≈ 41.300 |

**Số dòng (lần chạy thứ 2 của mỗi quy mô):**
- 5M: Bronze 250.250 / 375.000 / 5.010.000; Silver hợp lệ 248.250 / 373.875 / 4.970.035; quarantine 2.000 / 1.125 / 39.965; `customer_account` 371.292 dòng; Gold 911 ngày.
- 10M: Bronze 500.500 / 750.000 / 10.020.000; Silver hợp lệ 496.501 / 747.750 / 9.940.059; quarantine 3.999 / 2.250 / 79.941; `customer_account` 742.590 dòng; Gold 911 ngày.
- Kiểm chứng trên chính các batch này (xem `docs/data_model.md` mục 5.3, 5.4): DQ bắt đúng 43.125/43.125 (5M) và 86.250/86.250 (10M) lỗi, không bắt nhầm; Gold lệch 0/31.885 ô ở cả hai quy mô.

**Nhận xét sơ bộ:**
- Dữ liệu tăng 5 lần thì thời gian cả pipeline tăng 1,23 lần; tăng 10 lần thì thời gian tăng 1,71 lần. Mức tăng không đều: 1M lên 5M thêm khoảng 9 giây mỗi triệu giao dịch, 5M lên 10M thêm khoảng 15 giây, nên không ngoại suy ra quy mô lớn hơn. Ở 1M và 5M, chi phí cố định chiếm phần lớn: khởi động `spark-submit` và JVM (khoảng 6 giây mỗi job), đọc/ghi log giao dịch Delta trên MinIO, các bước `count()` kiểm tra.
- Silver là job tăng rõ nhất theo quy mô (73,9 lên 167,2 giây, khoảng 2,3 lần), vì có loại trùng, kiểm tra khóa ngoại và mã hóa PII trên toàn bộ dòng. Gold gần như không đổi, vì đầu ra chỉ có 911 ngày và đọc Silver đã lọc.
- Ở cả ba quy mô, pipeline chạy hết trong khoảng 5 phút trên một máy 8 core, 10 GB RAM cho WSL; không job nào lỗi hay hết bộ nhớ.

Lệnh đã chạy (dữ liệu sinh lại được từ seed):

```powershell
python data_gen/build_landing.py --scales 5M 10M --data-dir C:/medallion-data
powershell -File bench/run_benchmark.ps1 -Scales "5M,10M" -Modes "local[8]" -Reps 2
```

## Lưu ý

- Silver `--full-refresh` ghi đè bảng Silver của quy mô đang đo bằng batch `bench_<quy mô>`. Thao tác xóa khách hàng (mục 3.4) áp dụng trước đó vì vậy cũng bị ghi đè. Muốn demo lại thì chạy lại `silver_forget` sau benchmark.
- Trên máy 16 GB RAM (WSL cấp 10 GB), không đặt `local[8]` cùng `--driver-memory` lớn hơn mặc định, để tránh làm sập máy ảo Docker.
