# Databricks notebook source
# MAGIC %md
# MAGIC # Gold Layer - Analytics Aggregations
# MAGIC
# MAGIC **Purpose**: Create aggregated, analytics-ready datasets
# MAGIC
# MAGIC **Features**:
# MAGIC - Pre-aggregated metrics for fast querying
# MAGIC - Time-series data for trend analysis
# MAGIC - Customer segmentation (RFM analysis)
# MAGIC - Product and seller performance metrics
# MAGIC - Business KPIs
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
from pyspark.sql.window import Window
import sys

sys.path.append('/Workspace/Repos/brazilian-ecommerce-pipeline')
from config.pipeline_config import *

print(f"Catalog: {CATALOG_NAME}")
print(f"Gold Schema: {GOLD_SCHEMA}")

# COMMAND ----------

# Create Gold schema
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}")
spark.sql(f"USE CATALOG {CATALOG_NAME}")
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {GOLD_SCHEMA}
    COMMENT 'Gold layer - aggregated analytics datasets'
""")

print(f"✓ Schema {CATALOG_NAME}.{GOLD_SCHEMA} created/verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Sales by Date

# COMMAND ----------

print("\n" + "="*80)
print("CREATING SALES_BY_DATE")
print("="*80)

# Read from Silver
fact_orders = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_orders"))
fact_order_items = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_order_items"))
fact_payments = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_payments"))

# Aggregate sales by date
sales_by_date = fact_orders.alias("o") \
    .join(
        fact_order_items.alias("i"),
        col("o.order_key") == col("i.order_key"),
        "inner"
    ) \
    .join(
        fact_payments.alias("p").groupBy("order_key").agg(
            sum("payment_value").alias("total_payment")
        ),
        col("o.order_key") == col("p.order_key"),
        "left"
    ) \
    .groupBy(
        to_date(col("o.order_date")).alias("sale_date"),
        col("o.order_year"),
        col("o.order_month")
    ) \
    .agg(
        # Revenue metrics
        sum(col("i.total_item_value")).alias("total_revenue"),
        sum(col("i.item_price")).alias("total_product_revenue"),
        sum(col("i.freight_value")).alias("total_freight_revenue"),
        coalesce(sum(col("p.total_payment")), lit(0)).alias("total_payments"),
        
        # Order metrics
        countDistinct("o.order_key").alias("total_orders"),
        count("i.order_item_id").alias("total_items"),
        countDistinct("o.customer_key").alias("unique_customers"),
        countDistinct("i.product_key").alias("unique_products"),
        countDistinct("i.seller_key").alias("unique_sellers"),
        
        # Delivery metrics
        avg("o.days_to_delivery").alias("avg_delivery_days"),
        sum(when(col("o.is_delivered"), 1).otherwise(0)).alias("delivered_orders"),
        sum(when(col("o.is_late_delivery"), 1).otherwise(0)).alias("late_deliveries"),
    ) \
    .withColumn(
        "avg_order_value",
        col("total_revenue") / col("total_orders")
    ) \
    .withColumn(
        "avg_items_per_order",
        col("total_items") / col("total_orders")
    ) \
    .withColumn(
        "on_time_delivery_rate",
        (col("delivered_orders") - col("late_deliveries")) / col("delivered_orders") * 100
    )

# Write to Gold
target_table = get_full_table_name(GOLD_SCHEMA, "sales_by_date")

sales_by_date.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created sales_by_date with {row_count:,} rows")

# Show sample
spark.table(target_table).orderBy(desc("sale_date")).show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Product Performance

# COMMAND ----------

print("\n" + "="*80)
print("CREATING PRODUCT_PERFORMANCE")
print("="*80)

# Read from Silver
dim_products = spark.table(get_full_table_name(SILVER_SCHEMA, "dim_products")) \
    .filter(col("is_current") == True)
fact_order_items = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_order_items"))
fact_reviews = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_reviews"))

# Aggregate product performance
product_performance = fact_order_items.alias("i") \
    .join(
        dim_products.alias("p"),
        col("i.product_key") == col("p.product_id"),
        "left"
    ) \
    .join(
        fact_reviews.alias("r").groupBy("order_key").agg(
            avg("review_score").alias("avg_review_score"),
            count("*").alias("review_count")
        ),
        col("i.order_key") == col("r.order_key"),
        "left"
    ) \
    .groupBy(
        col("p.product_id"),
        col("p.product_category_name"),
        col("p.product_category_english"),
        col("p.product_size_category")
    ) \
    .agg(
        # Sales metrics
        sum("i.total_item_value").alias("total_sales"),
        sum("i.item_price").alias("total_product_revenue"),
        sum("i.freight_value").alias("total_freight"),
        count("*").alias("total_units_sold"),
        countDistinct("i.order_key").alias("total_orders"),
        
        # Average metrics
        avg("i.item_price").alias("avg_price"),
        avg("i.freight_value").alias("avg_freight"),
        
        # Review metrics
        avg("r.avg_review_score").alias("avg_rating"),
        sum("r.review_count").alias("total_reviews")
    ) \
    .withColumn(
        "revenue_per_unit",
        col("total_product_revenue") / col("total_units_sold")
    ) \
    .withColumn(
        "freight_to_price_ratio",
        col("total_freight") / col("total_product_revenue") * 100
    )

# Add ranking
window_spec = Window.orderBy(desc("total_sales"))
product_performance = product_performance.withColumn(
    "sales_rank",
    row_number().over(window_spec)
)

# Write to Gold
target_table = get_full_table_name(GOLD_SCHEMA, "product_performance")

product_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created product_performance with {row_count:,} rows")

# Show top products
print("\n📊 Top 10 Products by Sales:")
spark.table(target_table).orderBy("sales_rank").select(
    "sales_rank", "product_category_english", "total_sales", 
    "total_units_sold", "avg_rating"
).show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Customer Segmentation (RFM Analysis)

# COMMAND ----------

print("\n" + "="*80)
print("CREATING CUSTOMER_SEGMENTS (RFM)")
print("="*80)

# Calculate RFM scores
fact_orders = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_orders"))
fact_order_items = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_order_items"))

# Get current date from data
current_date = fact_orders.select(max("order_date")).collect()[0][0]

# Calculate RFM metrics
rfm = fact_orders.alias("o") \
    .join(
        fact_order_items.alias("i"),
        col("o.order_key") == col("i.order_key"),
        "inner"
    ) \
    .groupBy("o.customer_key") \
    .agg(
        # Recency: Days since last purchase
        datediff(lit(current_date), max("o.order_date")).alias("recency_days"),
        
        # Frequency: Number of orders
        countDistinct("o.order_key").alias("frequency"),
        
        # Monetary: Total spend
        sum("i.total_item_value").alias("monetary"),
        
        # Additional metrics
        min("o.order_date").alias("first_order_date"),
        max("o.order_date").alias("last_order_date"),
        avg("i.total_item_value").alias("avg_order_value")
    )

# Calculate percentile-based scores (1-5)
rfm_scored = rfm.withColumn(
    "recency_score",
    when(col("recency_days") <= 30, 5)
    .when(col("recency_days") <= 90, 4)
    .when(col("recency_days") <= 180, 3)
    .when(col("recency_days") <= 365, 2)
    .otherwise(1)
).withColumn(
    "frequency_score",
    when(col("frequency") >= 5, 5)
    .when(col("frequency") >= 4, 4)
    .when(col("frequency") >= 3, 3)
    .when(col("frequency") >= 2, 2)
    .otherwise(1)
).withColumn(
    "monetary_score",
    when(col("monetary") >= 1000, 5)
    .when(col("monetary") >= 500, 4)
    .when(col("monetary") >= 250, 3)
    .when(col("monetary") >= 100, 2)
    .otherwise(1)
)

# Create customer segments
customer_segments = rfm_scored.withColumn(
    "rfm_segment",
    when((col("recency_score") >= 4) & (col("frequency_score") >= 4) & (col("monetary_score") >= 4), "Champions")
    .when((col("recency_score") >= 3) & (col("frequency_score") >= 3) & (col("monetary_score") >= 3), "Loyal Customers")
    .when((col("recency_score") >= 4) & (col("frequency_score") <= 2), "New Customers")
    .when((col("recency_score") <= 2) & (col("frequency_score") >= 3) & (col("monetary_score") >= 3), "At Risk")
    .when((col("recency_score") <= 2) & (col("frequency_score") <= 2), "Lost")
    .when((col("recency_score") >= 3) & (col("frequency_score") <= 2) & (col("monetary_score") >= 3), "Potential Loyalists")
    .otherwise("Others")
).withColumn(
    "customer_lifetime_value",
    col("monetary")
).withColumn(
    "customer_tenure_days",
    datediff(col("last_order_date"), col("first_order_date"))
)

# Write to Gold
target_table = get_full_table_name(GOLD_SCHEMA, "customer_segments")

customer_segments.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created customer_segments with {row_count:,} rows")

# Show segment distribution
print("\n📊 Customer Segment Distribution:")
spark.table(target_table).groupBy("rfm_segment").agg(
    count("*").alias("customer_count"),
    sum("monetary").alias("total_revenue"),
    avg("monetary").alias("avg_clv")
).orderBy(desc("total_revenue")).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Seller Performance

# COMMAND ----------

print("\n" + "="*80)
print("CREATING SELLER_PERFORMANCE")
print("="*80)

# Read from Silver
dim_sellers = spark.table(get_full_table_name(SILVER_SCHEMA, "dim_sellers")) \
    .filter(col("is_current") == True)
fact_order_items = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_order_items"))
fact_orders = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_orders"))
fact_reviews = spark.table(get_full_table_name(SILVER_SCHEMA, "fact_reviews"))

# Aggregate seller metrics
seller_performance = fact_order_items.alias("i") \
    .join(
        dim_sellers.alias("s"),
        col("i.seller_key") == col("s.seller_id"),
        "left"
    ) \
    .join(
        fact_orders.alias("o"),
        col("i.order_key") == col("o.order_key"),
        "left"
    ) \
    .join(
        fact_reviews.alias("r").groupBy("order_key").agg(
            avg("review_score").alias("avg_review_score")
        ),
        col("i.order_key") == col("r.order_key"),
        "left"
    ) \
    .groupBy(
        col("s.seller_id"),
        col("s.seller_city"),
        col("s.seller_state"),
        col("s.seller_region")
    ) \
    .agg(
        # Sales metrics
        sum("i.total_item_value").alias("total_sales"),
        count("*").alias("total_items_sold"),
        countDistinct("i.order_key").alias("total_orders"),
        countDistinct("i.product_key").alias("unique_products"),
        
        # Performance metrics
        avg("i.item_price").alias("avg_item_price"),
        avg("r.avg_review_score").alias("avg_rating"),
        
        # Delivery metrics
        avg("o.days_to_delivery").alias("avg_delivery_days"),
        sum(when(col("o.is_delivered"), 1).otherwise(0)).alias("delivered_orders"),
        sum(when(col("o.is_late_delivery"), 1).otherwise(0)).alias("late_deliveries")
    ) \
    .withColumn(
        "on_time_delivery_rate",
        (col("delivered_orders") - col("late_deliveries")) / col("delivered_orders") * 100
    ) \
    .withColumn(
        "revenue_per_order",
        col("total_sales") / col("total_orders")
    )

# Add ranking
window_spec = Window.orderBy(desc("total_sales"))
seller_performance = seller_performance.withColumn(
    "seller_rank",
    row_number().over(window_spec)
)

# Write to Gold
target_table = get_full_table_name(GOLD_SCHEMA, "seller_performance")

seller_performance.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created seller_performance with {row_count:,} rows")

# Show top sellers
print("\n📊 Top 10 Sellers by Sales:")
spark.table(target_table).orderBy("seller_rank").select(
    "seller_rank", "seller_state", "total_sales", 
    "total_orders", "avg_rating", "on_time_delivery_rate"
).show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Category Trends

# COMMAND ----------

print("\n" + "="*80)
print("CREATING CATEGORY_TRENDS")
print("="*80)

# Analyze category performance over time
category_trends = fact_order_items.alias("i") \
    .join(
        dim_products.alias("p"),
        col("i.product_key") == col("p.product_id"),
        "left"
    ) \
    .groupBy(
        col("p.product_category_english").alias("category"),
        col("i.order_year"),
        col("i.order_month")
    ) \
    .agg(
        sum("i.total_item_value").alias("total_revenue"),
        count("*").alias("total_units"),
        countDistinct("i.order_key").alias("total_orders"),
        avg("i.item_price").alias("avg_price")
    )

# Calculate month-over-month growth
window_spec = Window.partitionBy("category").orderBy("order_year", "order_month")

category_trends = category_trends.withColumn(
    "prev_month_revenue",
    lag("total_revenue", 1).over(window_spec)
).withColumn(
    "revenue_growth_pct",
    when(col("prev_month_revenue").isNotNull(),
         (col("total_revenue") - col("prev_month_revenue")) / col("prev_month_revenue") * 100
    )
)

# Write to Gold
target_table = get_full_table_name(GOLD_SCHEMA, "category_trends")

category_trends.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created category_trends with {row_count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optimize Gold Tables

# COMMAND ----------

# Optimize all Gold tables
print("\n🔧 Optimizing Gold tables...")

gold_tables = [
    "sales_by_date",
    "product_performance",
    "customer_segments",
    "seller_performance",
    "category_trends"
]

for table_name in gold_tables:
    full_table = get_full_table_name(GOLD_SCHEMA, table_name)
    
    try:
        print(f"  Optimizing {full_table}...")
        spark.sql(f"OPTIMIZE {full_table}")
        print(f"  ✅ Optimized")
    except Exception as e:
        print(f"  ⚠️  Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("\n" + "="*80)
print("GOLD LAYER SUMMARY")
print("="*80)

for table_name in gold_tables:
    full_table = get_full_table_name(GOLD_SCHEMA, table_name)
    
    if spark.catalog.tableExists(full_table):
        row_count = spark.table(full_table).count()
        print(f"\n✅ {table_name}")
        print(f"   Rows: {row_count:,}")

print("\n" + "="*80)
print("✅ Gold analytics datasets created successfully!")
print("\n⏭️  Next: Run 05_business_star_schema.py")
print("="*80)
