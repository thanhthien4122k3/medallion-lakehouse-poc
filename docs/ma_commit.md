# Đối chiếu mã commit cũ và mới

Ngày 30/12/2026, lịch sử nhánh `main` được viết lại để bỏ dòng `Co-Authored-By` khỏi message của các commit. Nội dung mọi file không đổi, chỉ mã commit đổi.

Tài liệu trong `docs/`, cột `code_version` của `results/*.csv` và bảng `gold/audit_log` vẫn ghi **mã cũ**, vì đó là phiên bản code lúc chạy thực nghiệm. Muốn xem đúng commit trên GitHub, tra mã mới theo bảng dưới.

| Mã cũ | Mã mới | Commit |
|---|---|---|
| `c669b57` | `cdec9cc` | first commit |
| `ece3abf` | `5acd0a6` | Hạ tầng, dữ liệu mô phỏng và thiết kế mô hình (mục 0.1–2.4) |
| `e17364d` | `bfeac75` | Thêm script tạo lại dữ liệu landing từ seed |
| `66aa384` | `677e4d9` | Spark Standalone, Jenkins và tài liệu môi trường (mục 1.5–1.7) |
| `314c9bc` | `acaa313` | Pipeline Medallion Bronze -> Silver -> Gold (mục 3.1–3.8) |
| `cf2bd1e` | `1371029` | CI/CD: unit test, Jenkinsfile và deploy không gián đoạn Airflow (mục 4.1–4.3) |
| `26b2ad3` | `45735d6` | Thực nghiệm: benchmark, kiểm chứng DQ/Gold, thử lỗi và Time Travel (mục 5.1–5.5) |
| `2d8f049` | `5a05b56` | Vận hành ổn định: kiểm tra sức khỏe một lệnh, healthcheck, bảo trì Delta hằng tuần |
| `b9b6f40` | `0040904` | DAG lakehouse_maintenance mặc định tạm dừng, chỉ chạy khi người vận hành bật |
| `f67fe7f` | `8fa687a` | Gỡ DAG bảo trì lakehouse_maintenance (ngoài phạm vi đề cương) |
| `d03e95d` | `6e4dd65` | Ghi kết quả kiểm tra hệ thống 28/12 và quyết định không chạy 5M/10M |
| `85a07a3` | `237ecae` | 5M/10M: hoãn sang sáng 29/12, không phải bỏ |
| `34a0bbf` | `a470cd3` | 5.2: kết quả 5M/10M (local[8] x 2 lần) |
| `f8489fd` | `5ac583b` | 5.3/5.4: kiểm chứng DQ và Gold ở 5M/10M; gold_reference đọc dần giao dịch |
| `fdbace4` | `cc09e11` | benchmark.md: tỷ lệ theo quy mô tính từ 1M đo lại cùng đợt (1,23x / 1,71x) |
| `537553b` | `34666c2` | results: đo lại 1M local[8] ngày 30/12 (mốc so sánh quy mô) |
