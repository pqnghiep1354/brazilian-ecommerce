# 📖 Hướng dẫn Chạy Chi Tiết trên Databricks

## 🎯 Mục tiêu
Hướng dẫn từng bước để setup và chạy Brazilian E-Commerce Data Pipeline trên Databricks từ đầu đến cuối.

**Thời gian ước tính**: 45-60 phút  
**Độ khó**: Trung bình  
**Yêu cầu**: Databricks workspace (Community hoặc Enterprise)

---

## 📋 PHẦN 1: SETUP DATABRICKS WORKSPACE (10 phút)

### Bước 1.1: Tạo Databricks Account (nếu chưa có)

**Databricks Community Edition (Miễn phí)**:
1. Truy cập: https://community.cloud.databricks.com/login.html
2. Click "Sign up" → "Community Edition"
3. Điền email và tạo tài khoản
4. Xác nhận email và đăng nhập

**Databricks Enterprise (Dùng thử 14 ngày)**:
1. Truy cập: https://databricks.com/try-databricks
2. Chọn Cloud Provider (AWS/Azure/GCP)
3. Điền thông tin và đăng ký

### Bước 1.2: Tạo Cluster

1. **Vào Compute** (menu bên trái)
2. Click **"Create Cluster"**
3. **Cấu hình Cluster**:
   ```
   Cluster Name: ecommerce-pipeline-cluster
   Cluster Mode: Standard
   Databricks Runtime: 13.3 LTS (hoặc mới hơn)
   
   Worker Type: Standard_DS3_v2 (hoặc tương đương)
   Min Workers: 2
   Max Workers: 4
   Enable Autoscaling: ✓
   
   Terminate after: 120 minutes of inactivity
   ```

4. Click **"Create Cluster"**
5. Đợi cluster khởi động (2-3 phút) - đợi status chuyển sang "Running"

### Bước 1.3: Cài đặt Libraries (nếu cần)

1. Vào cluster vừa tạo
2. Tab **"Libraries"** → **"Install New"**
3. Cài đặt (nếu chưa có):
   ```
   PyPI:
   - delta-spark==2.3.0
   - great-expectations==0.15.0
   ```

4. Click **"Install"** và đợi hoàn tất

---

## 📥 PHẦN 2: DOWNLOAD VÀ UPLOAD DATASET (10 phút)

### Bước 2.1: Download Dataset từ Kaggle

**Cách 1: Download trực tiếp**
1. Đăng nhập Kaggle: https://www.kaggle.com
2. Vào dataset: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce/data
3. Click **"Download"** (2.14 GB)
4. Giải nén file ZIP → sẽ có 9 file CSV

**Cách 2: Dùng Kaggle API** (nhanh hơn)
```bash
# Trên máy local
pip install kaggle

# Lấy API key từ kaggle.com/settings
# Download "kaggle.json" và đặt vào ~/.kaggle/

# Download dataset
kaggle datasets download -d olistbr/brazilian-ecommerce
unzip brazilian-ecommerce.zip -d brazilian-ecommerce/
```

### Bước 2.2: Upload Dataset lên DBFS

**Cách 1: Qua UI (Community Edition)**
1. Vào **Data** → **Upload Data**
2. Chọn **DBFS**
3. Tạo folder: `/FileStore/brazilian-ecommerce/`
4. Upload từng file CSV (có thể upload nhiều files cùng lúc)
5. Đợi upload hoàn tất (5-7 phút)

**Cách 2: Dùng Databricks CLI** (Enterprise, nhanh hơn)
```bash
# Cài đặt Databricks CLI
pip install databricks-cli

# Configure
databricks configure --token
# Nhập Databricks Host: https://your-workspace.cloud.databricks.com
# Nhập Token: (lấy từ User Settings → Access Tokens)

# Upload dataset
databricks fs mkdirs dbfs:/FileStore/brazilian-ecommerce/
databricks fs cp brazilian-ecommerce/*.csv dbfs:/FileStore/brazilian-ecommerce/ --recursive
```

**Cách 3: Dùng Notebook** (khuyến nghị)
```python
# Tạo notebook mới và chạy
# Upload files qua UI Upload, sau đó move

import shutil
import os

# Giả sử bạn đã upload vào /FileStore/tables/
source = "/dbfs/FileStore/tables/"
target = "/dbfs/FileStore/brazilian-ecommerce/"

# Tạo thư mục
dbutils.fs.mkdirs("dbfs:/FileStore/brazilian-ecommerce/")

# List files để kiểm tra
display(dbutils.fs.ls("dbfs:/FileStore/tables/"))

# Move files (nếu cần)
for file in dbutils.fs.ls("dbfs:/FileStore/tables/"):
    if file.name.endswith('.csv'):
        dbutils.fs.mv(file.path, f"dbfs:/FileStore/brazilian-ecommerce/{file.name}")

# Verify
display(dbutils.fs.ls("dbfs:/FileStore/brazilian-ecommerce/"))
```

### Bước 2.3: Verify Dataset

Chạy notebook cell này để kiểm tra:
```python
# Check files
files = dbutils.fs.ls("dbfs:/FileStore/brazilian-ecommerce/")
print(f"Total files: {len(files)}")

for file in files:
    print(f"✓ {file.name} - {file.size / (1024*1024):.2f} MB")

# Expected files:
expected_files = [
    "olist_customers_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "product_category_name_translation.csv"
]

# Validate
found_files = [f.name for f in files]
missing = [f for f in expected_files if f not in found_files]

if missing:
    print(f"\n❌ Missing files: {missing}")
else:
    print("\n✅ All files present!")
```

---

## 📂 PHẦN 3: IMPORT PROJECT VÀO DATABRICKS (5 phút)

### Bước 3.1: Tạo Repo (khuyến nghị)

**Nếu có Git Repository**:
1. Vào **Repos** (menu trái)
2. Click **"Add Repo"**
3. Nhập Git URL hoặc upload ZIP
4. Click **"Create Repo"**

**Nếu không có Git**:
Skip và làm Bước 3.2

### Bước 3.2: Upload Project Files

1. **Tạo Folder Structure**:
   - Vào **Workspace** → **Users** → *your-email*
   - Click menu → **Create** → **Folder**: `brazilian-ecommerce-pipeline`
   - Trong folder này, tạo các sub-folders:
     - `config`
     - `databricks` (có sub: `bronze`, `silver`, `gold`, `business`)
     - `python` (có sub: `utils`, `alerts`)

2. **Upload Files**:
   
   **A. Config Files**:
   - Upload `config/pipeline_config.py` vào folder `config/`
   
   **B. Databricks Notebooks**:
   - Click vào folder `databricks/bronze/`
   - **Import** → **File** → chọn `01_load_bronze_tables.py`
   - Lặp lại cho tất cả notebooks trong `silver/`, `gold/`, `business/`
   
   **C. Python Utilities**:
   - Upload tất cả files trong `python/utils/` và `python/alerts/`

### Bước 3.3: Verify Import

```python
# Chạy trong notebook để test import
import sys
sys.path.append('/Workspace/Users/your-email@domain.com/brazilian-ecommerce-pipeline')

from config.pipeline_config import *

print(f"✓ Catalog: {CATALOG_NAME}")
print(f"✓ Data Path: {DATA_SOURCE_PATH}")
print(f"✓ Config loaded successfully!")
```

---

## 🚀 PHẦN 4: CHẠY PIPELINE (30 phút)

### 📌 **QUAN TRỌNG**: Thứ tự thực thi PHẢI đúng!

### Bước 4.1: Bronze Layer - Ingestion (5 phút)

1. **Mở Notebook**: `databricks/bronze/01_load_bronze_tables.py`

2. **Attach Cluster**: Click "Connect" → chọn cluster đã tạo

3. **Chỉnh sửa Config** (nếu cần):
   ```python
   # Trong cell đầu tiên, verify paths
   DATA_SOURCE_PATH = "/FileStore/brazilian-ecommerce/"
   CATALOG_NAME = "ecommerce_lakehouse"
   ```

4. **Run All Cells**: Click **"Run All"** hoặc Ctrl+Shift+Enter

5. **Quan sát Output**:
   ```
   ============================================================
   BRONZE LAYER INGESTION SUMMARY
   ============================================================
   
   ✅ customers_raw
      Source: olist_customers_dataset.csv
      Rows: 99,441
   
   ✅ orders_raw
      Source: olist_orders_dataset.csv
      Rows: 99,441
   
   ... (7 tables nữa)
   
   ============================================================
   Total Tables: 9
   ✅ Success: 9
   ❌ Failed: 0
   📊 Total Rows: 1,115,394
   ============================================================
   ```

6. **Verify trong Data Explorer**:
   - Vào **Data** → **ecommerce_lakehouse** → **bronze**
   - Kiểm tra có 9 tables

### Bước 4.2: Silver Layer - Dimensions với SCD Type 2 (7 phút)

1. **Mở Notebook**: `databricks/silver/02_silver_dimensions.py`

2. **Attach Cluster** và **Run All**

3. **Theo dõi Progress**:
   ```
   ============================================================
   CREATING DIM_CUSTOMERS WITH SCD TYPE 2
   ============================================================
   📦 Initial load - creating table...
   ✅ Created table with 99,441 rows
   
   ============================================================
   CREATING DIM_PRODUCTS WITH SCD TYPE 2
   ============================================================
   📦 Initial load - creating table...
   ✅ Created table with 32,951 rows
   
   ... (2 dimensions nữa)
   
   ============================================================
   SILVER DIMENSIONS SUMMARY
   ============================================================
   
   ✅ dim_customers
      Rows: 99,441
      Current: 99,441
      Historical: 0
   
   ✅ dim_products
      Rows: 32,951
   
   ✅ dim_sellers
      Rows: 3,095
   
   ✅ dim_date
      Rows: 2,922
   ============================================================
   ```

4. **Test SCD Type 2**:
   ```sql
   -- Chạy query này để xem SCD records
   SELECT 
     customer_id,
     customer_city,
     effective_from,
     effective_to,
     is_current
   FROM ecommerce_lakehouse.silver.dim_customers
   WHERE customer_id = 'some_customer_id'
   ORDER BY effective_from;
   ```

### Bước 4.3: Silver Layer - Facts với Streaming (5 phút)

1. **Mở Notebook**: `databricks/silver/03_silver_facts_streaming.py`

2. **Attach Cluster** và **Run All**

3. **Theo dõi Streaming Queries**:
   ```
   ============================================================
   CREATING FACT_ORDERS WITH STREAMING
   ============================================================
   Target table: ecommerce_lakehouse.silver.fact_orders
   Checkpoint: /FileStore/checkpoints/ecommerce/fact_orders
   ✅ Streaming query started: fact_orders_stream
      Query ID: 12345-abcde-67890
   
   ============================================================
   ACTIVE STREAMING QUERIES
   ============================================================
   
   📊 Stream: fact_orders_stream
      ID: 12345-abcde-67890
      Status: ACTIVE
      Batch: 5
      Input Rows: 99,441
      Processing Rate: 3,314.70 rows/sec
   ```

4. **Monitor Streams**:
   ```python
   # Cell riêng để monitor
   for stream in spark.streams.active:
       print(f"Stream: {stream.name}")
       print(f"Status: {stream.status}")
       print(f"Latest Progress:")
       display(stream.lastProgress)
   ```

5. **⚠️ Lưu ý**: Streaming queries sẽ chạy liên tục. Bạn có thể:
   - Để chạy (recommended cho production)
   - Hoặc stop sau khi xử lý xong batch đầu tiên (cho development)

### Bước 4.4: Gold Layer - Aggregations (8 phút)

1. **Mở Notebook**: `databricks/gold/04_gold_aggregations.py`

2. **Attach Cluster** và **Run All**

3. **Theo dõi Progress**:
   ```
   ============================================================
   CREATING SALES_BY_DATE
   ============================================================
   ✅ Created sales_by_date with 792 rows
   
   ============================================================
   CREATING PRODUCT_PERFORMANCE
   ============================================================
   ✅ Created product_performance with 32,951 rows
   
   📊 Top 10 Products by Sales:
   +------------+----------------------------------+-------------+
   |sales_rank  |product_category_english          |total_sales  |
   +------------+----------------------------------+-------------+
   |1           |bed_bath_table                    |1,832,451.67 |
   |2           |health_beauty                     |1,264,632.85 |
   |3           |sports_leisure                    |1,224,890.12 |
   ...
   
   ============================================================
   CREATING CUSTOMER_SEGMENTS (RFM)
   ============================================================
   ✅ Created customer_segments with 96,096 rows
   
   📊 Customer Segment Distribution:
   +-------------------+--------------+-------------+----------+
   |rfm_segment        |customer_count|total_revenue|avg_clv   |
   +-------------------+--------------+-------------+----------+
   |Champions          |12,450        |4,521,890.45 |363.22    |
   |Loyal Customers    |18,670        |5,342,123.78 |286.14    |
   ...
   ```

4. **Verify Aggregations**:
   ```sql
   -- Test queries
   SELECT * FROM ecommerce_lakehouse.gold.sales_by_date 
   ORDER BY sale_date DESC LIMIT 10;
   
   SELECT * FROM ecommerce_lakehouse.gold.customer_segments 
   WHERE rfm_segment = 'Champions' LIMIT 10;
   ```

### Bước 4.5: Business Layer - Star Schema (5 phút)

1. **Mở Notebook**: `databricks/business/05_business_star_schema.py`

2. **Attach Cluster** và **Run All**

3. **Theo dõi Output**:
   ```
   ============================================================
   CREATING DIM_CUSTOMER_BUSINESS
   ============================================================
   ✅ Created dim_customer with 96,096 rows
   
   ============================================================
   CREATING FACT_SALES
   ============================================================
   ✅ Created fact_sales with 112,650 rows
   
   ✅ Created vw_sales_analysis
   ✅ Created vw_executive_kpis
   
   ============================================================
   BUSINESS LAYER STAR SCHEMA SUMMARY
   ============================================================
   
   📊 DIMENSIONS:
     ✅ dim_customer: 96,096 rows
     ✅ dim_product: 32,951 rows
     ✅ dim_seller: 3,095 rows
     ✅ dim_date: 2,922 rows
   
   📊 FACTS:
     ✅ fact_sales: 112,650 rows
   
   📊 VIEWS:
     ✅ vw_sales_analysis
     ✅ vw_executive_kpis
   ============================================================
   ```

4. **Test Star Schema**:
   ```sql
   -- Executive KPIs
   SELECT * FROM ecommerce_lakehouse.business.vw_executive_kpis
   ORDER BY year_month DESC LIMIT 12;
   
   -- Sales Analysis
   SELECT 
     d.month_name,
     p.product_category,
     SUM(f.total_revenue) as revenue
   FROM ecommerce_lakehouse.business.fact_sales f
   JOIN ecommerce_lakehouse.business.dim_date d 
     ON f.order_date_key = d.date_key
   JOIN ecommerce_lakehouse.business.dim_product p 
     ON f.product_key = p.product_key
   WHERE d.year = 2017
   GROUP BY d.month_name, p.product_category
   ORDER BY revenue DESC
   LIMIT 20;
   ```

---

## 📊 PHẦN 5: TẠO DASHBOARD (10 phút)

### Bước 5.1: Tạo SQL Dashboard

1. **Vào SQL Editor**:
   - Click **SQL** trong menu trái
   - Hoặc truy cập: https://your-workspace.cloud.databricks.com/sql

2. **Create Query**:
   - Click **"Create"** → **"Query"**
   - Chọn SQL Warehouse (hoặc tạo mới nếu chưa có)

3. **Copy Dashboard Queries**:
   - Mở file `dashboards/01_executive_dashboard.sql`
   - Copy từng query section

### Bước 5.2: Tạo Visualizations

**Query 1: Total Revenue KPI**
```sql
USE CATALOG ecommerce_lakehouse;
USE SCHEMA business;

SELECT 
  'Total Revenue' AS metric,
  CONCAT('R$ ', FORMAT_NUMBER(SUM(total_revenue), 2)) AS value,
  CONCAT('+', FORMAT_NUMBER(
    (SUM(CASE WHEN order_year = 2017 THEN total_revenue ELSE 0 END) - 
     SUM(CASE WHEN order_year = 2016 THEN total_revenue ELSE 0 END)) * 100.0 /
    SUM(CASE WHEN order_year = 2016 THEN total_revenue ELSE 0 END), 1
  ), '% YoY') AS trend
FROM fact_sales;
```

1. Chạy query
2. Click **"+ Add Visualization"**
3. Chọn type: **Counter**
4. Configure:
   - Counter Value: `value`
   - Counter Label: `metric`
5. Save với tên: "Total Revenue KPI"

**Query 2: Monthly Revenue Trend**
```sql
SELECT 
  d.year_month,
  SUM(f.total_revenue) AS total_revenue,
  COUNT(DISTINCT f.order_id) AS total_orders
FROM fact_sales f
JOIN dim_date d ON f.order_date_key = d.date_key
WHERE d.date >= DATE_SUB(CURRENT_DATE(), 365)
GROUP BY d.year_month
ORDER BY d.year_month;
```

1. Chạy query
2. Click **"+ Add Visualization"**
3. Chọn type: **Line Chart**
4. Configure:
   - X Column: `year_month`
   - Y Columns: `total_revenue`
5. Save với tên: "Revenue Trend"

**Query 3: Top Products**
```sql
SELECT 
  p.product_category,
  SUM(f.total_revenue) AS total_revenue,
  COUNT(DISTINCT f.order_id) AS orders
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
GROUP BY p.product_category
ORDER BY total_revenue DESC
LIMIT 10;
```

1. Chạy query
2. Visualization type: **Bar Chart**
3. Configure:
   - X Column: `product_category`
   - Y Column: `total_revenue`

### Bước 5.3: Tạo Dashboard

1. Click **"Create"** → **"Dashboard"**
2. Đặt tên: "Executive Dashboard - Brazilian E-Commerce"
3. Click **"Add"** → **"Visualization"**
4. Chọn các visualizations đã tạo
5. Arrange layout:
   - KPI cards ở trên cùng
   - Charts phía dưới
6. **Save** và **Publish**

### Bước 5.4: Schedule Refresh (Optional)

1. Mở Dashboard
2. Click **"Schedule"**
3. Configure:
   ```
   Refresh: Every 1 hour
   Start: 00:00
   Ends: Never
   ```
4. Save

---

## 🔔 PHẦN 6: SETUP ALERTING (5 phút)

### Bước 6.1: Test Anomaly Detector

1. **Tạo Notebook Mới**: `test_alerts`

2. **Run Detector**:
   ```python
   %run /Workspace/Users/your-email@domain.com/brazilian-ecommerce-pipeline/python/alerts/revenue_anomaly_detector.py
   ```

3. **Observe Output**:
   ```
   ============================================================
   REVENUE ANOMALY DETECTION
   ============================================================
   Lookback period: 7 days
   
   📊 Loading revenue data...
   📈 Calculating moving average...
   🔍 Detecting anomalies...
   
   ⚠️  Found 2 anomalies
   
   🔴 REVENUE ANOMALY DETECTED
   
   📅 Date: 2017-11-24
   💰 Metric: Daily Revenue
   📊 Expected: R$ 65,423.00
   📈 Actual: R$ 98,132.00
   📉 Deviation: +50.1% (WARNING level)
   
   🔍 Possible Causes:
   1. Successful marketing campaign
   2. Black Friday effect
   3. Viral product or promotion
   ```

### Bước 6.2: Schedule Alert Job

1. **Vào Workflows** → **Create Job**

2. **Configure Job**:
   ```
   Name: Daily Revenue Anomaly Check
   
   Task 1:
   - Type: Notebook
   - Path: /Workspace/.../python/alerts/revenue_anomaly_detector.py
   - Cluster: ecommerce-pipeline-cluster
   
   Schedule:
   - Cron: 0 8 * * * (every day at 8 AM)
   - Timezone: Your timezone
   
   Alerts:
   - On Failure: Email to data-team@company.com
   ```

3. **Save** và **Enable**

---

## ✅ PHẦN 7: VALIDATION & TESTING (5 phút)

### Bước 7.1: Data Quality Checks

```sql
-- 1. Check row counts
USE CATALOG ecommerce_lakehouse;

SELECT 'bronze.customers_raw' as table_name, COUNT(*) as row_count 
FROM bronze.customers_raw
UNION ALL
SELECT 'silver.dim_customers', COUNT(*) FROM silver.dim_customers
UNION ALL
SELECT 'gold.customer_segments', COUNT(*) FROM gold.customer_segments
UNION ALL
SELECT 'business.dim_customer', COUNT(*) FROM business.dim_customer
UNION ALL
SELECT 'business.fact_sales', COUNT(*) FROM business.fact_sales;

-- Expected results:
-- bronze.customers_raw:   99,441
-- silver.dim_customers:   99,441
-- gold.customer_segments: 96,096
-- business.dim_customer:  96,096
-- business.fact_sales:    112,650
```

```sql
-- 2. Check for nulls in key columns
SELECT 
  SUM(CASE WHEN order_id IS NULL THEN 1 ELSE 0 END) as null_order_ids,
  SUM(CASE WHEN customer_key IS NULL THEN 1 ELSE 0 END) as null_customer_keys,
  SUM(CASE WHEN total_revenue IS NULL THEN 1 ELSE 0 END) as null_revenue
FROM business.fact_sales;

-- Expected: All zeros
```

```sql
-- 3. Check date range
SELECT 
  MIN(order_date) as earliest_order,
  MAX(order_date) as latest_order,
  COUNT(DISTINCT DATE(order_date)) as unique_days
FROM business.fact_sales;

-- Expected: 2016-09-04 to 2018-10-17, ~792 days
```

### Bước 7.2: Performance Checks

```sql
-- Check table optimization
DESCRIBE DETAIL ecommerce_lakehouse.business.fact_sales;

-- Look for:
-- - num_files: Should be small (< 100)
-- - Statistics: Should have min/max values
```

### Bước 7.3: Business Logic Validation

```sql
-- Validate revenue calculations
SELECT 
  order_id,
  product_revenue,
  freight_value,
  total_revenue,
  (product_revenue + freight_value) as calculated_total,
  ABS(total_revenue - (product_revenue + freight_value)) as diff
FROM business.fact_sales
WHERE ABS(total_revenue - (product_revenue + freight_value)) > 0.01
LIMIT 10;

-- Expected: No rows or very few with small differences
```

---

## 🎉 HOÀN THÀNH!

### Checklist Cuối Cùng

- [ ] ✅ Dataset uploaded (9 files CSV)
- [ ] ✅ Cluster running
- [ ] ✅ Bronze layer: 9 tables loaded
- [ ] ✅ Silver layer: 8 tables (4 dims + 4 facts)
- [ ] ✅ Gold layer: 5 aggregation tables
- [ ] ✅ Business layer: Star schema (5 dims + 1 fact + 2 views)
- [ ] ✅ Dashboard created
- [ ] ✅ Alerts configured

### 📊 Expected Data Volumes

| Layer | Tables | Total Rows | Size |
|-------|--------|------------|------|
| Bronze | 9 | 1,115,394 | ~500 MB |
| Silver | 8 | 950,000 | ~400 MB |
| Gold | 5 | 300,000 | ~150 MB |
| Business | 7 | 400,000 | ~200 MB |

### 🔗 Quick Access Links

```
Dashboard: 
https://your-workspace.cloud.databricks.com/sql/dashboards/your-dashboard-id

Data Explorer:
https://your-workspace.cloud.databricks.com/explore/data/ecommerce_lakehouse

Workflows:
https://your-workspace.cloud.databricks.com/jobs
```

---

## 🆘 TROUBLESHOOTING

### Lỗi thường gặp và cách fix:

**1. "Table or view not found"**
```python
# Check catalog và schema
spark.sql("SHOW CATALOGS").show()
spark.sql("USE CATALOG ecommerce_lakehouse")
spark.sql("SHOW SCHEMAS").show()
```

**2. "Path not found: /FileStore/brazilian-ecommerce/"**
```python
# Verify path
display(dbutils.fs.ls("dbfs:/FileStore/"))
display(dbutils.fs.ls("dbfs:/FileStore/brazilian-ecommerce/"))
```

**3. Streaming query fails**
```python
# Clear checkpoints
dbutils.fs.rm("/FileStore/checkpoints/ecommerce/", recurse=True)
# Re-run streaming notebook
```

**4. "Permission denied"**
```sql
-- Grant yourself access
GRANT ALL PRIVILEGES ON CATALOG ecommerce_lakehouse TO `your.email@company.com`;
```

**5. Cluster timeout**
- Increase timeout: Cluster → Edit → Advanced Options → Timeout
- Or manually restart cluster

---

## 📞 Support

Cần help? Check:
1. README.md - Tài liệu tổng quan
2. docs/architecture.md - Chi tiết kiến trúc
3. docs/data_dictionary.md - Định nghĩa dữ liệu

**Thời gian hoàn thành**: 45-60 phút ✓  
**Chúc bạn thành công!** 🎊
