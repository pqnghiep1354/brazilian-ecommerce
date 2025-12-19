# Databricks notebook source
# MAGIC %md
# MAGIC # Business Layer - Star Schema for BI
# MAGIC
# MAGIC **Purpose**: Create optimized star schema for business intelligence and reporting
# MAGIC
# MAGIC **Features**:
# MAGIC - Conformed dimensions
# MAGIC - Denormalized fact table
# MAGIC - Pre-joined analytical views
# MAGIC - Optimized for BI tools (Power BI, Tableau)
# MAGIC
# MAGIC **Author**: Data Engineering Team
# MAGIC **Created**: 2024-12-18

# COMMAND ----------

# MAGIC %md
# MAGIC ## Setup

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import sys

sys.path.append('/Workspace/Repos/brazilian-ecommerce-pipeline')
from config.pipeline_config import *

print(f"Catalog: {CATALOG_NAME}")
print(f"Business Schema: {BUSINESS_SCHEMA}")

# COMMAND ----------

# Create Business schema
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}")
spark.sql(f"USE CATALOG {CATALOG_NAME}")
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {BUSINESS_SCHEMA}
    COMMENT 'Business layer - star schema for BI and reporting'
""")

print(f"✓ Schema {CATALOG_NAME}.{BUSINESS_SCHEMA} created/verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Star Schema Design
# MAGIC
# MAGIC ```
# MAGIC                  ┌──────────────┐
# MAGIC                  │  dim_date    │
# MAGIC                  └──────┬───────┘
# MAGIC                         │
# MAGIC   ┌────────────┐        │        ┌──────────────┐
# MAGIC   │dim_customer├────┐   │   ┌────┤ dim_product  │
# MAGIC   └────────────┘    │   │   │    └──────────────┘
# MAGIC                     │   │   │
# MAGIC                  ┌──▼───▼───▼──┐
# MAGIC                  │  fact_sales │
# MAGIC                  └──┬───┬───┬──┘
# MAGIC                     │   │   │
# MAGIC   ┌────────────┐   │   │   │    ┌──────────────┐
# MAGIC   │ dim_seller ├───┘   │   └────┤ dim_geography│
# MAGIC   └────────────┘        │        └──────────────┘
# MAGIC                         │
# MAGIC                  ┌──────┴───────┐
# MAGIC                  │ dim_payment  │
# MAGIC                  └──────────────┘
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Conformed Dimension: Customer

# COMMAND ----------

print("\n" + "="*80)
print("CREATING DIM_CUSTOMER_BUSINESS")
print("="*80)

# Read from Silver (current records only)
dim_customers_silver = spark.table(get_full_table_name(SILVER_SCHEMA, "dim_customers")) \
    .filter(col("is_current") == True)

# Read customer segments
customer_segments = spark.table(get_full_table_name(GOLD_SCHEMA, "customer_segments"))

# Create business dimension
dim_customer_business = dim_customers_silver.alias("c") \
    .join(
        customer_segments.alias("s"),
        col("c.customer_id") == col("s.customer_key"),
        "left"
    ) \
    .select(
        col("c.customer_id").alias("customer_key"),
        col("c.customer_unique_id"),
        col("c.customer_city"),
        col("c.customer_state"),
        col("c.customer_state_code"),
        col("c.customer_location"),
        
        # RFM attributes
        coalesce(col("s.rfm_segment"), lit("Unknown")).alias("customer_segment"),
        coalesce(col("s.recency_days"), lit(0)).alias("recency_days"),
        coalesce(col("s.frequency"), lit(0)).alias("purchase_frequency"),
        coalesce(col("s.monetary"), lit(0)).alias("lifetime_value"),
        coalesce(col("s.recency_score"), lit(0)).alias("recency_score"),
        coalesce(col("s.frequency_score"), lit(0)).alias("frequency_score"),
        coalesce(col("s.monetary_score"), lit(0)).alias("monetary_score")
    )

# Write to Business
target_table = get_full_table_name(BUSINESS_SCHEMA, "dim_customer")

dim_customer_business.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created dim_customer with {row_count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Conformed Dimension: Product

# COMMAND ----------

print("\n" + "="*80)
print("CREATING DIM_PRODUCT_BUSINESS")
print("="*80)

# Read from Silver
dim_products_silver = spark.table(get_full_table_name(SILVER_SCHEMA, "dim_products")) \
    .filter(col("is_current") == True)

# Read product performance
product_performance = spark.table(get_full_table_name(GOLD_SCHEMA, "product_performance"))

# Create business dimension
dim_product_business = dim_products_silver.alias("p") \
    .join(
        product_performance.alias("perf"),
        col("p.product_id") == col("perf.product_id"),
        "left"
    ) \
    .select(
        col("p.product_id").alias("product_key"),
        col("p.product_category_name"),
        col("p.product_category_english").alias("product_category"),
        col("p.product_size_category"),
        col("p.product_weight_g"),
        col("p.product_length_cm"),
        col("p.product_height_cm"),
        col("p.product_width_cm"),
        col("p.product_volume_cm3"),
        
        # Performance attributes
        coalesce(col("perf.avg_rating"), lit(0)).alias("avg_product_rating"),
        coalesce(col("perf.total_units_sold"), lit(0)).alias("total_units_sold"),
        coalesce(col("perf.sales_rank"), lit(999999)).alias("sales_rank"),
        
        # Classification
        when(col("perf.sales_rank") <= 100, "Top Seller")
        .when(col("perf.sales_rank") <= 500, "Good Seller")
        .when(col("perf.sales_rank") <= 1000, "Average")
        .otherwise("Low Seller").alias("product_performance_tier")
    )

# Write to Business
target_table = get_full_table_name(BUSINESS_SCHEMA, "dim_product")

dim_product_business.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created dim_product with {row_count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Conformed Dimension: Seller

# COMMAND ----------

print("\n" + "="*80)
print("CREATING DIM_SELLER_BUSINESS")
print("="*80)

# Read from Silver
dim_sellers_silver = spark.table(get_full_table_name(SILVER_SCHEMA, "dim_sellers")) \
    .filter(col("is_current") == True)

# Read seller performance
seller_performance = spark.table(get_full_table_name(GOLD_SCHEMA, "seller_performance"))

# Create business dimension
dim_seller_business = dim_sellers_silver.alias("s") \
    .join(
        seller_performance.alias("perf"),
        col("s.seller_id") == col("perf.seller_id"),
        "left"
    ) \
    .select(
        col("s.seller_id").alias("seller_key"),
        col("s.seller_city"),
        col("s.seller_state"),
        col("s.seller_state_code"),
        col("s.seller_region"),
        col("s.seller_location"),
        
        # Performance attributes
        coalesce(col("perf.total_sales"), lit(0)).alias("seller_total_sales"),
        coalesce(col("perf.total_orders"), lit(0)).alias("seller_total_orders"),
        coalesce(col("perf.avg_rating"), lit(0)).alias("seller_avg_rating"),
        coalesce(col("perf.on_time_delivery_rate"), lit(0)).alias("on_time_delivery_rate"),
        coalesce(col("perf.seller_rank"), lit(999999)).alias("seller_rank"),
        
        # Performance tier
        when(col("perf.seller_rank") <= 50, "Top Performer")
        .when(col("perf.seller_rank") <= 200, "High Performer")
        .when(col("perf.seller_rank") <= 500, "Average Performer")
        .otherwise("Low Performer").alias("seller_performance_tier")
    )

# Write to Business
target_table = get_full_table_name(BUSINESS_SCHEMA, "dim_seller")

dim_seller_business.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created dim_seller with {row_count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Conformed Dimension: Date

# COMMAND ----------

print("\n" + "="*80)
print("CREATING DIM_DATE_BUSINESS")
print("="*80)

# Read from Silver
dim_date_silver = spark.table(get_full_table_name(SILVER_SCHEMA, "dim_date"))

# Enhance with additional business attributes
dim_date_business = dim_date_silver.select(
    col("date_key"),
    col("date"),
    col("year"),
    col("quarter"),
    col("month"),
    col("day"),
    col("day_of_week"),
    col("week_of_year"),
    col("month_name"),
    col("day_name"),
    col("quarter_name"),
    col("year_month"),
    col("is_weekend"),
    col("is_month_start"),
    col("is_month_end"),
    
    # Fiscal periods (assuming calendar year = fiscal year)
    col("year").alias("fiscal_year"),
    col("quarter").alias("fiscal_quarter"),
    
    # Brazilian holidays flag (simplified - extend as needed)
    when(
        (month("date") == 1) & (day("date") == 1) |  # New Year
        (month("date") == 11) & (day("date") == 15) |  # Republic Day
        (month("date") == 11) & (day("date") == 20) |  # Black Consciousness Day  
        (month("date") == 12) & (day("date") == 25)    # Christmas
        , True
    ).otherwise(False).alias("is_holiday"),
    
    # Black Friday (last Friday of November)
    when(
        (month("date") == 11) & 
        (dayofweek("date") == 6) &
        (day("date") >= 23),
        True
    ).otherwise(False).alias("is_black_friday")
)

# Write to Business
target_table = get_full_table_name(BUSINESS_SCHEMA, "dim_date")

dim_date_business.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created dim_date with {row_count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Fact Table: Sales

# COMMAND ----------

print("\n" + "="*80)
print("CREATING FACT_SALES")
print("="*80)

# Read from Silver
fact_orders = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_orders"))
fact_order_items = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_order_items"))
fact_payments = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_payments"))
fact_reviews = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_reviews"))

# Create denormalized fact table
fact_sales = fact_orders.alias("o") \
    .join(
        fact_order_items.alias("i"),
        col("o.order_key") == col("i.order_key"),
        "inner"
    ) \
    .join(
        fact_payments.alias("p").groupBy("order_key").agg(
            first("payment_type").alias("primary_payment_type"),
            sum("payment_value").alias("total_payment_value"),
            max("payment_installments").alias("max_installments")
        ),
        col("o.order_key") == col("p.order_key"),
        "left"
    ) \
    .join(
        fact_reviews.alias("r").groupBy("order_key").agg(
            avg("review_score").alias("review_score"),
            first("review_sentiment").alias("review_sentiment")
        ),
        col("o.order_key") == col("r.order_key"),
        "left"
    ) \
    .select(
        # Keys
        col("o.order_key").alias("order_id"),
        col("i.order_item_id"),
        to_date(col("o.order_date")).alias("order_date_key"),
        col("o.customer_key"),
        col("i.product_key"),
        col("i.seller_key"),
        
        # Order attributes
        col("o.order_status"),
        col("o.order_date"),
        col("o.order_purchase_timestamp"),
        
        # Measures - Revenue
        col("i.item_price").alias("product_revenue"),
        col("i.freight_value"),
        col("i.total_item_value").alias("total_revenue"),
        coalesce(col("p.total_payment_value"), col("i.total_item_value")).alias("payment_amount"),
        
        # Measures - Quantity
        lit(1).alias("order_item_quantity"),
        
        # Delivery metrics
        col("o.days_to_delivery"),
        col("o.delivery_vs_estimate_days"),
        col("o.is_delivered"),
        col("o.is_late_delivery"),
        
        # Payment attributes
        coalesce(col("p.primary_payment_type"), lit("unknown")).alias("payment_type"),
        coalesce(col("p.max_installments"), lit(1)).alias("payment_installments"),
        
        # Review attributes
        col("r.review_score"),
        col("r.review_sentiment"),
        
        # Calculated measures
        (col("i.freight_value") / col("i.total_item_value") * 100).alias("freight_percentage"),
        
        # Date components for partitioning
        year(col("o.order_date")).alias("order_year"),
        month(col("o.order_date")).alias("order_month")
    )

# Write to Business
target_table = get_full_table_name(BUSINESS_SCHEMA, "fact_sales")

fact_sales.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created fact_sales with {row_count:,} rows")

# Show sample
print("\n📊 Sample records:")
spark.table(target_table).show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Create Analytical Views

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View: Sales Analysis with all dimensions
# MAGIC CREATE OR REPLACE VIEW ${CATALOG_NAME}.${BUSINESS_SCHEMA}.vw_sales_analysis AS
# MAGIC SELECT 
# MAGIC   -- Fact
# MAGIC   f.order_id,
# MAGIC   f.order_item_id,
# MAGIC   f.order_date,
# MAGIC   f.order_status,
# MAGIC   
# MAGIC   -- Date dimension
# MAGIC   d.year,
# MAGIC   d.quarter,
# MAGIC   d.month,
# MAGIC   d.month_name,
# MAGIC   d.day_name,
# MAGIC   d.is_weekend,
# MAGIC   d.is_holiday,
# MAGIC   
# MAGIC   -- Customer dimension
# MAGIC   c.customer_state,
# MAGIC   c.customer_segment,
# MAGIC   c.lifetime_value AS customer_lifetime_value,
# MAGIC   
# MAGIC   -- Product dimension
# MAGIC   p.product_category,
# MAGIC   p.product_size_category,
# MAGIC   p.product_performance_tier,
# MAGIC   
# MAGIC   -- Seller dimension
# MAGIC   s.seller_state,
# MAGIC   s.seller_region,
# MAGIC   s.seller_performance_tier,
# MAGIC   
# MAGIC   -- Measures
# MAGIC   f.product_revenue,
# MAGIC   f.freight_value,
# MAGIC   f.total_revenue,
# MAGIC   f.payment_amount,
# MAGIC   f.days_to_delivery,
# MAGIC   f.is_late_delivery,
# MAGIC   f.review_score,
# MAGIC   f.review_sentiment,
# MAGIC   f.payment_type,
# MAGIC   f.payment_installments
# MAGIC   
# MAGIC FROM ${CATALOG_NAME}.${BUSINESS_SCHEMA}.fact_sales f
# MAGIC LEFT JOIN ${CATALOG_NAME}.${BUSINESS_SCHEMA}.dim_date d ON f.order_date_key = d.date_key
# MAGIC LEFT JOIN ${CATALOG_NAME}.${BUSINESS_SCHEMA}.dim_customer c ON f.customer_key = c.customer_key
# MAGIC LEFT JOIN ${CATALOG_NAME}.${BUSINESS_SCHEMA}.dim_product p ON f.product_key = p.product_key
# MAGIC LEFT JOIN ${CATALOG_NAME}.${BUSINESS_SCHEMA}.dim_seller s ON f.seller_key = s.seller_key

# COMMAND ----------

print("✅ Created vw_sales_analysis")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- View: Executive KPIs
# MAGIC CREATE OR REPLACE VIEW ${CATALOG_NAME}.${BUSINESS_SCHEMA}.vw_executive_kpis AS
# MAGIC SELECT
# MAGIC   d.year,
# MAGIC   d.quarter,
# MAGIC   d.month,
# MAGIC   d.month_name,
# MAGIC   
# MAGIC   -- Revenue metrics
# MAGIC   SUM(f.total_revenue) AS total_revenue,
# MAGIC   SUM(f.product_revenue) AS product_revenue,
# MAGIC   SUM(f.freight_value) AS freight_revenue,
# MAGIC   
# MAGIC   -- Order metrics
# MAGIC   COUNT(DISTINCT f.order_id) AS total_orders,
# MAGIC   COUNT(*) AS total_items,
# MAGIC   AVG(f.total_revenue) AS avg_order_value,
# MAGIC   
# MAGIC   -- Customer metrics
# MAGIC   COUNT(DISTINCT f.customer_key) AS unique_customers,
# MAGIC   SUM(f.total_revenue) / COUNT(DISTINCT f.customer_key) AS revenue_per_customer,
# MAGIC   
# MAGIC   -- Satisfaction metrics
# MAGIC   AVG(f.review_score) AS avg_review_score,
# MAGIC   SUM(CASE WHEN f.review_score >= 4 THEN 1 ELSE 0 END) * 100.0 / COUNT(f.review_score) AS positive_review_rate,
# MAGIC   
# MAGIC   -- Delivery metrics
# MAGIC   AVG(f.days_to_delivery) AS avg_delivery_days,
# MAGIC   SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END) * 100.0 / COUNT(*) AS late_delivery_rate
# MAGIC   
# MAGIC FROM ${CATALOG_NAME}.${BUSINESS_SCHEMA}.fact_sales f
# MAGIC LEFT JOIN ${CATALOG_NAME}.${BUSINESS_SCHEMA}.dim_date d ON f.order_date_key = d.date_key
# MAGIC GROUP BY d.year, d.quarter, d.month, d.month_name

# COMMAND ----------

print("✅ Created vw_executive_kpis")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optimize Business Tables

# COMMAND ----------

# Optimize all Business tables
print("\n🔧 Optimizing Business layer...")

business_tables = [
    "dim_customer",
    "dim_product",
    "dim_seller",
    "dim_date",
    "fact_sales"
]

for table_name in business_tables:
    full_table = get_full_table_name(BUSINESS_SCHEMA, table_name)
    
    try:
        print(f"  Optimizing {full_table}...")
        spark.sql(f"OPTIMIZE {full_table}")
        
        # Z-Order fact table
        if table_name == "fact_sales":
            print(f"    Z-Ordering by: customer_key, product_key, order_date_key")
            spark.sql(f"OPTIMIZE {full_table} ZORDER BY (customer_key, product_key, order_date_key)")
        
        print(f"  ✅ Optimized")
        
    except Exception as e:
        print(f"  ⚠️  Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary & Validation

# COMMAND ----------

print("\n" + "="*80)
print("BUSINESS LAYER STAR SCHEMA SUMMARY")
print("="*80)

print("\n📊 DIMENSIONS:")
for dim in ["dim_customer", "dim_product", "dim_seller", "dim_date"]:
    full_table = get_full_table_name(BUSINESS_SCHEMA, dim)
    row_count = spark.table(full_table).count()
    print(f"  ✅ {dim}: {row_count:,} rows")

print("\n📊 FACTS:")
fact_sales_count = spark.table(get_full_table_name(BUSINESS_SCHEMA, "fact_sales")).count()
print(f"  ✅ fact_sales: {fact_sales_count:,} rows")

print("\n📊 VIEWS:")
print("  ✅ vw_sales_analysis")
print("  ✅ vw_executive_kpis")

print("\n" + "="*80)
print("✅ Business star schema created successfully!")
print("\n🎉 Pipeline Complete! Ready for BI tools and dashboards")
print("="*80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Sample Queries

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sample: Top 10 products by revenue
# MAGIC SELECT 
# MAGIC   p.product_category,
# MAGIC   SUM(f.total_revenue) AS total_revenue,
# MAGIC   COUNT(DISTINCT f.order_id) AS orders,
# MAGIC   AVG(f.review_score) AS avg_rating
# MAGIC FROM ${CATALOG_NAME}.${BUSINESS_SCHEMA}.fact_sales f
# MAGIC JOIN ${CATALOG_NAME}.${BUSINESS_SCHEMA}.dim_product p ON f.product_key = p.product_key
# MAGIC GROUP BY p.product_category
# MAGIC ORDER BY total_revenue DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sample: Monthly revenue trend
# MAGIC SELECT 
# MAGIC   year_month,
# MAGIC   total_revenue,
# MAGIC   total_orders,
# MAGIC   avg_order_value
# MAGIC FROM ${CATALOG_NAME}.${BUSINESS_SCHEMA}.vw_executive_kpis
# MAGIC ORDER BY year_month DESC
# MAGIC LIMIT 12
