# Mô hình dữ liệu mô phỏng (mục 2.1)

Bộ dữ liệu mô phỏng nghiệp vụ tài chính gồm ba nhóm: **khách hàng**, **tài khoản/khoản vay** và **giao dịch**. Dữ liệu không lấy từ khách hàng thật. Các trường định danh (mã khách hàng, mã tài khoản) được dùng làm khóa liên kết xuyên suốt các lớp Bronze, Silver và Gold.

## Sơ đồ quan hệ (ERD)

```mermaid
erDiagram
    CUSTOMER ||--o{ ACCOUNT : "sở hữu"
    ACCOUNT ||--o{ TRANSACTION : "phát sinh"

    CUSTOMER {
        string customer_id PK
        string full_name "PII"
        string national_id "PII - CMND/CCCD"
        date date_of_birth
        string gender
        string phone "PII"
        string address "PII"
        string segment
        timestamp created_at
        timestamp updated_at
        boolean is_deleted
    }
    ACCOUNT {
        string account_id PK
        string customer_id FK
        string account_number "PII"
        string account_type "deposit | loan"
        date open_date
        string status "active | closed"
        decimal principal_amount
        decimal interest_rate
        string currency
        timestamp updated_at
    }
    TRANSACTION {
        string txn_id PK
        string account_id FK
        timestamp txn_ts
        string txn_type
        decimal amount
        string currency
        string channel
        string description
    }
```

## Từ điển dữ liệu

### 1. `customer` (khách hàng)

| Cột | Kiểu | Khóa | Bắt buộc | PII | Mô tả |
|---|---|---|---|---|---|
| `customer_id` | string | PK | có | không | Mã khách hàng mô phỏng, dạng `C` + 8 chữ số |
| `full_name` | string | | có | có | Họ tên |
| `national_id` | string | | có | có | Số CMND/CCCD mô phỏng (9 hoặc 12 chữ số) |
| `date_of_birth` | date | | có | không | Ngày sinh |
| `gender` | string | | không | không | `M`, `F`, `O` |
| `phone` | string | | không | có | Số điện thoại mô phỏng |
| `address` | string | | không | có | Địa chỉ |
| `segment` | string | | có | không | `retail`, `sme`, `corporate` |
| `created_at` | timestamp | | có | không | Thời điểm tạo |
| `updated_at` | timestamp | | có | không | Thời điểm cập nhật gần nhất |
| `is_deleted` | boolean | | có | không | Cờ xóa logic, đặt `true` khi có yêu cầu xóa (mục 2.5.4) |

### 2. `account` (tài khoản và khoản vay)

| Cột | Kiểu | Khóa | Bắt buộc | PII | Mô tả |
|---|---|---|---|---|---|
| `account_id` | string | PK | có | không | Mã tài khoản mô phỏng, dạng `A` + 10 chữ số |
| `customer_id` | string | FK → `customer.customer_id` | có | không | Chủ tài khoản |
| `account_number` | string | | có | có | Số tài khoản hiển thị cho người dùng |
| `account_type` | string | | có | không | `deposit` (tiền gửi) hoặc `loan` (khoản vay) |
| `open_date` | date | | có | không | Ngày mở |
| `status` | string | | có | không | `active` hoặc `closed` |
| `principal_amount` | decimal(18,2) | | có | không | Số dư gốc (tiền gửi hoặc dư nợ gốc) |
| `interest_rate` | decimal(7,4) | | có | không | Lãi suất năm, tính bằng tỷ lệ (ví dụ 0,0850 = 8,5%) |
| `currency` | string | | có | không | Mặc định `VND` |
| `updated_at` | timestamp | | có | không | Thời điểm cập nhật gần nhất |

### 3. `transaction` (giao dịch)

| Cột | Kiểu | Khóa | Bắt buộc | PII | Mô tả |
|---|---|---|---|---|---|
| `txn_id` | string | PK | có | không | Mã giao dịch, duy nhất trên toàn bộ dữ liệu |
| `account_id` | string | FK → `account.account_id` | có | không | Tài khoản phát sinh giao dịch |
| `txn_ts` | timestamp | | có | không | Thời điểm giao dịch |
| `txn_type` | string | | có | không | `deposit`, `withdrawal`, `transfer`, `loan_disbursement`, `loan_repayment`, `interest_income`, `interest_expense` |
| `amount` | decimal(18,2) | | có | không | Số tiền, luôn dương; chiều được xác định bởi `txn_type` |
| `currency` | string | | có | không | Mặc định `VND` |
| `channel` | string | | không | không | `branch`, `mobile`, `internet`, `atm` |
| `description` | string | | không | không | Nội dung giao dịch |

## Khóa và quan hệ

- `customer.customer_id` là khóa chính; một khách hàng có nhiều tài khoản (1-n).
- `account.account_id` là khóa chính; mỗi tài khoản thuộc đúng một khách hàng (`customer_id`).
- `transaction.txn_id` là khóa chính; mỗi giao dịch thuộc đúng một tài khoản (`account_id`).
- Khóa liên kết dùng xuyên suốt pipeline: `customer_id` nối khách hàng với tài khoản, `account_id` nối tài khoản với giao dịch.

## Liên hệ với các mục sau

- **Lớp Silver (mục 3.3):** các cột đánh dấu PII (`full_name`, `national_id`, `phone`, `address`, `account_number`) được mã hóa AES-256 bằng UDF Spark.
- **Lớp Silver (mục 3.4):** `is_deleted` được dùng cho yêu cầu xóa theo quyền được lãng quên.
- **Lớp Gold (mục 3.5):** NII được tính từ `txn_type` thuộc `interest_income` và `interest_expense`, tổng hợp theo ngày, và các chỉ tiêu lũy kế MTD, QTD, YTD được tính từ kết quả này.
- **Dữ liệu lỗi có kiểm soát (mục 2.3):** các loại lỗi cài vào gồm giá trị null, bản ghi trùng `customer_id` hoặc `txn_id`, và sai kiểu hoặc định dạng (ví dụ `national_id` có ký tự chữ, `txn_ts` sai định dạng).
