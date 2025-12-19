# 🚀 Quick Start Guide

Get your Brazilian E-Commerce Data Pipeline up and running in 30 minutes!

## Prerequisites Checklist

- [ ] Databricks Workspace (Community or Enterprise)
- [ ] Dataset downloaded from [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce/data)
- [ ] Basic knowledge of SQL and Python
- [ ] Databricks Runtime 13.3 LTS or higher

---

## 📦 Step 1: Download Dataset (5 minutes)

### Option A: Using Kaggle CLI

```bash
# Install Kaggle CLI
pip install kaggle

# Configure API credentials (get from kaggle.com/settings)
export KAGGLE_USERNAME=your_username
export KAGGLE_KEY=your_api_key

# Download dataset
kaggle datasets download -d olistbr/brazilian-ecommerce
unzip brazilian-ecommerce.zip -d data/
```

### Option B: Manual Download

1. Go to https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce/data
2. Click "Download" button
3. Extract the ZIP file

---

## 📤 Step 2: Upload to Databricks (3 minutes)

1. Open your Databricks workspace
2. Navigate to **Data** → **Create Table**
3. Upload all CSV files to: `/FileStore/brazilian-ecommerce/`

Or use Databricks CLI:
```bash
databricks fs cp data/*.csv dbfs:/FileStore/brazilian-ecommerce/ --recursive
```

---

## 🗂️ Step 3: Import Project (2 minutes)

### Option A: Using Git (Recommended)

1. In Databricks, go to **Repos**
2. Click **Add Repo**
3. Enter your Git URL or upload the project
4. Click **Create**

### Option B: Manual Import

1. Create a folder in **Workspace**
2. Upload all `.py` files from the project
3. Upload the `config/` folder

---

## ⚙️ Step 4: Configure Pipeline (5 minutes)

Edit `config/pipeline_config.py`:

```python
# Update these paths based on your setup
DATA_SOURCE_PATH = "/FileStore/brazilian-ecommerce/"
CHECKPOINT_BASE_PATH = "/FileStore/checkpoints/ecommerce/"

# Catalog name (change if needed)
CATALOG_NAME = "ecommerce_lakehouse"
```

---

## 🏃 Step 5: Run the Pipeline (15 minutes)

### Execute in Order:

1. **Bronze Layer** (2-3 min)
   ```
   Open: databricks/bronze/01_load_bronze_tables.py
   Run all cells
   ```
   ✅ Expected: 9 tables created, ~1.1M rows loaded

2. **Silver Dimensions** (5-7 min)
   ```
   Open: databricks/silver/02_silver_dimensions.py
   Run all cells
   ```
   ✅ Expected: 4 dimension tables with SCD Type 2

3. **Silver Facts** (3-5 min)
   ```
   Open: databricks/silver/03_silver_facts_streaming.py
   Run all cells
   ```
   ✅ Expected: 2 streaming + 2 batch fact tables

4. **Gold Aggregations** (3-4 min)
   ```
   Open: databricks/gold/04_gold_aggregations.py
   Run all cells
   ```
   ✅ Expected: 5 analytics tables created

5. **Business Star Schema** (2-3 min)
   ```
   Open: databricks/business/05_business_star_schema.py
   Run all cells
   ```
   ✅ Expected: Star schema with 5 tables + 2 views

---

## ✅ Step 6: Verify Installation

### Run Validation Queries

```sql
-- Check table counts
USE CATALOG ecommerce_lakehouse;

-- Bronze layer
SELECT 'bronze' as layer, COUNT(*) as table_count 
FROM system.information_schema.tables 
WHERE table_catalog = 'ecommerce_lakehouse' 
  AND table_schema = 'bronze';

-- Silver layer
SELECT 'silver' as layer, COUNT(*) as table_count 
FROM system.information_schema.tables 
WHERE table_catalog = 'ecommerce_lakehouse' 
  AND table_schema = 'silver';

-- Gold layer
SELECT 'gold' as layer, COUNT(*) as table_count 
FROM system.information_schema.tables 
WHERE table_catalog = 'ecommerce_lakehouse' 
  AND table_schema = 'gold';

-- Business layer
SELECT 'business' as layer, COUNT(*) as table_count 
FROM system.information_schema.tables 
WHERE table_catalog = 'ecommerce_lakehouse' 
  AND table_schema = 'business';
```

Expected results:
- Bronze: 9 tables
- Silver: 8 tables
- Gold: 5 tables
- Business: 5 tables

### Test Sample Query

```sql
-- Get top 10 products by revenue
USE CATALOG ecommerce_lakehouse;
USE SCHEMA business;

SELECT 
  p.product_category,
  SUM(f.total_revenue) AS revenue,
  COUNT(DISTINCT f.order_id) AS orders
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
GROUP BY p.product_category
ORDER BY revenue DESC
LIMIT 10;
```

---

## 📊 Step 7: Create Dashboard (Optional, 5 minutes)

1. Go to **SQL** → **Dashboards** → **Create Dashboard**
2. Copy queries from `dashboards/01_executive_dashboard.sql`
3. Add visualizations:
   - KPI Cards: Total Revenue, Orders, AOV
   - Line Chart: Monthly Revenue Trend
   - Bar Chart: Top 10 Products
   - Pie Chart: Customer Segments

---

## 🎉 Success! What's Next?

### Explore the Data

```sql
-- Customer segmentation
SELECT * FROM business.dim_customer LIMIT 10;

-- Sales analysis
SELECT * FROM business.vw_sales_analysis LIMIT 10;

-- Executive KPIs
SELECT * FROM business.vw_executive_kpis 
ORDER BY year_month DESC 
LIMIT 12;
```

### Run Anomaly Detection

```python
%run ./python/alerts/revenue_anomaly_detector.py
```

### Schedule Automated Jobs

1. Go to **Workflows** → **Create Job**
2. Add tasks in order:
   - Bronze ingestion (Daily 2 AM)
   - Silver transformation (Daily 3 AM)
   - Gold aggregation (Daily 5 AM)
3. Set up email alerts

---

## 🐛 Troubleshooting

### Issue: "Table not found"

**Solution**: Check catalog and schema names
```python
print(f"Catalog: {CATALOG_NAME}")
print(f"Schema: {BRONZE_SCHEMA}")
```

### Issue: "File not found"

**Solution**: Verify data path
```python
dbutils.fs.ls("/FileStore/brazilian-ecommerce/")
```

### Issue: Streaming query fails

**Solution**: Clear checkpoints
```python
dbutils.fs.rm("/FileStore/checkpoints/ecommerce/", recurse=True)
```

### Issue: Permission denied

**Solution**: Grant access
```sql
GRANT USE CATALOG ON CATALOG ecommerce_lakehouse TO `your_user`;
```

---

## 📚 Learn More

- [Full README](README.md) - Comprehensive documentation
- [Architecture](docs/architecture.md) - System design details
- [Data Dictionary](docs/data_dictionary.md) - Table and column definitions

---

## 💬 Get Help

- 📧 Email: data-team@company.com
- 💬 Slack: #data-engineering
- 🐛 Issues: GitHub Issues

---

## ✨ Tips for Success

1. **Start Small**: Run with sample data first (10% of dataset)
2. **Monitor Costs**: Use auto-terminating clusters
3. **Version Control**: Commit changes to Git regularly
4. **Document**: Add comments for custom modifications
5. **Test**: Validate data quality at each layer

---

**Estimated Total Time**: 30 minutes  
**Difficulty**: Intermediate  
**Support**: Full documentation available

🎊 Congratulations! Your data pipeline is ready!
