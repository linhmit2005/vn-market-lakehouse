# VN Market Lakehouse

Hệ thống Data Lakehouse đầu-cuối (End-to-End) thu thập, xử lý, kiểm soát chất lượng và phân tích dữ liệu thị trường chứng khoán Việt Nam cùng tin tức tài chính theo kiến trúc Medallion (Bronze / Silver / Gold) trên Delta Lake, điều phối bằng Apache Airflow, phục vụ truy vấn qua DuckDB và trực quan hóa trên Power BI.

---

## 1. Kiến trúc hệ thống

```text
[ Nguồn dữ liệu ]
  ├── API Chứng khoán VN (vnstock)
  ├── RSS Tin tức tài chính (feedparser)
  └── Dữ liệu giao dịch danh mục (CSV)
          │
          ▼
[ Bronze Layer - Delta Lake ]       (Lưu dữ liệu thô, giữ nguyên gốc)
          │
          ▼
[ Silver Layer - Delta Lake ]       (Làm sạch, chuẩn hóa schema, khử trùng)
  ├── Data Quality Gate (DQ Thresholds)
  └── Quarantine Table (Tách riêng bản ghi lỗi)
          │
          ▼
[ Gold Layer - Delta Lake ]         (Star Schema + Z-ORDER)
  ├── fact_asset_daily
  ├── dim_asset (SCD Type 2 - Delta MERGE)
  ├── dim_portfolio
  ├── dim_market_signal
  └── dim_date
          │
          ▼
[ Serving Layer - DuckDB ]          (Materialized Tables + Analytics Views)
  ├── vw_latest_portfolio_snapshot
  ├── vw_signal_distribution
  └── vw_portfolio_summary
          │
          ▼
[ Trực quan hóa - Power BI ]        (Kết nối qua DuckDB ODBC Driver)

[ Điều phối & Cảnh báo ]
  └── Apache Airflow (Docker) + Telegram Bot Alert (on_task_failure callback)
```

---

## 2. Công nghệ sử dụng

| Tầng / Chức năng | Công nghệ |
| :--- | :--- |
| Ngôn ngữ & Xử lý dữ liệu | Python, PySpark, Pandas |
| Lưu trữ & Định dạng bảng | Delta Lake |
| Kiểm soát chất lượng (DQ) | Quarantine Pattern & DQ Gate |
| Serving Engine | DuckDB (Materialized Tables & SQL Views) |
| Điều phối (Orchestration) | Apache Airflow (Docker Compose) |
| Cảnh báo lỗi (Alerting) | Telegram Bot API |
| Trực quan hóa (BI) | Power BI Desktop (ODBC) |
| Môi trường phát triển | Ubuntu (WSL2), Docker Desktop, Git |

---

## 3. Tính năng nổi bật

* **Kiến trúc Medallion trên Delta Lake:** Tách bạch rõ ràng dữ liệu thô (Bronze), dữ liệu đã làm sạch (Silver), và mô hình phân tích Star Schema (Gold).
* **Data Quality Gate & Quarantine Table:** Tự động phát hiện và cách ly các bản ghi sai định dạng/vi phạm quy tắc nghiệp vụ sang bảng Quarantine trước khi đi vào tầng phân tích, tránh làm bẩn dữ liệu Gold.
* **SCD Type 2 trên `dim_asset`:** Sử dụng kỹ thuật `MERGE INTO` của Delta Lake kết hợp `row_hash` (SHA-256) và các cột `asset_key`, `effective_from`, `effective_to`, `is_current` để lưu vết lịch sử khi cổ phiếu thay đổi thuộc tính.
* **Serving Layer độc lập với DuckDB:** Materialize 5 bảng Star Schema từ Delta Lake vào file `serving_lakehouse.duckdb` và tạo sẵn 3 Analytics Views (`vw_latest_portfolio_snapshot`, `vw_signal_distribution`, `vw_portfolio_summary`) giúp Power BI trên Windows đọc dữ liệu mượt mà qua ODBC mà không phụ thuộc đường dẫn Linux/WSL2.
* **Tự động cảnh báo qua Telegram:** Tích hợp callback trong Airflow DAG để gửi tin nhắn cảnh báo ngay lập tức kèm `dag_id`, `task_id`, `run_id`, mã lỗi và đường dẫn log khi task thất bại.

---

## 4. Cấu trúc thư mục dự án

```text
vn-market-lakehouse/
├── dags/
│   └── vn_market_lakehouse_dag.py   # Airflow DAG & Telegram failure callback
├── src/
│   ├── ingestion/
│   │   ├── ingest_market_api.py     # Thu thập dữ liệu giá chứng khoán VN (vnstock)
│   │   ├── ingest_news_rss.py       # Thu thập RSS tin tức tài chính (feedparser)
│   │   └── ingest_portfolio.py      # Đọc dữ liệu giao dịch danh mục (CSV)
│   ├── spark_jobs/
│   │   ├── bronze_to_silver.py      # Làm sạch, chuẩn hóa schema, DQ Gate & Quarantine
│   │   ├── silver_to_gold.py        # Xây Star Schema, SCD Type 2
|   |   └── spark_session.py
│   ├── serving/
│   │   └── init_duckdb.py           # Tạo Analytics Views
├── sql/
│   └── analytics_queries.sql        # Bộ truy vấn phân tích 
├── dashboard/
│   └── vn_market_lakehouse.pbix     # Power BI Dashboard (bổ sung sau)
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── README.md

```

---

## 5. Hướng dẫn cài đặt và chạy dự án

### Bước 1: Clone repository

```bash
git clone https://github.com/linhmit2005/vn-market-lakehouse.git
cd vn-market-lakehouse
```

### Bước 2: Cấu hình biến môi trường Telegram Alert (tùy chọn)

Trong `docker-compose.yml`, thêm token và chat ID của bot Telegram vào mục `environment:` của dịch vụ Airflow (không commit token thật lên Git):

```yaml
environment:
  - TELEGRAM_BOT_TOKEN=<your_bot_token>
  - TELEGRAM_CHAT_ID=<your_chat_id>
```

### Bước 3: Khởi động hệ thống bằng Docker Compose

```bash
docker compose up -d
```

### Bước 4: Khởi tạo / cập nhật lớp Serving DuckDB

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install duckdb
python -m src.serving.init_duckdb
```

### Bước 5: Kết nối Power BI Desktop (Windows)

1. Cài đặt **DuckDB ODBC Driver** cho Windows.
2. Tạo User DSN tên `VNMarketLakehouse` trỏ tới file:

   ```text
   \\wsl$\Ubuntu\home\<user>\vn-market-lakehouse\data\serving_lakehouse.duckdb
   ```
3. Mở Power BI Desktop → **File → Options → Data Load** → tắt nạp song song (*Parallel loading of tables = One*) để tránh xung đột file lock.
4. Chọn **Get Data → ODBC → VNMarketLakehouse** và tải 5 bảng Star Schema cùng 3 Analytics Views.

---

## 6. Dashboard Power BI
<img width="1191" height="702" alt="image" src="https://github.com/user-attachments/assets/8737c09a-e631-44fe-a492-4a4d8d7aa5a1" />

---

## Tác giả

**Nguyễn Thị Ngọc Linh** — [@linhmit2005](https://github.com/linhmit2005)
