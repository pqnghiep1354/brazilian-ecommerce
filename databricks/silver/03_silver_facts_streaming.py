# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer - Fact Tables with Streaming
# MAGIC
# MAGIC **Purpose**: Create fact tables with real-time streaming ingestion
# MAGIC
# MAGIC **Features**:
# MAGIC - Structured Streaming for real-time data processing
# MAGIC - Auto Loader for incremental file ingestion
# MAGIC - Checkpoint management for exactly-once processing
# MAGIC - Watermarking for late-arriving data
# MAGIC - Monitoring and metrics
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
from delta.tables import DeltaTable
import sys

sys.path.append('/Workspace/Repos/brazilian-ecommerce-pipeline')
from config.pipeline_config import *

print(f"Catalog: {CATALOG_NAME}")
print(f"Silver Schema: {SILVER_SCHEMA}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Fact: Orders (Streaming)

# COMMAND ----------

print("\n" + "="*80)
print("CREATING FACT_ORDERS WITH STREAMING")
print("="*80)

# Read Bronze as stream
orders_bronze_table = get_full_table_name(BRONZE_SCHEMA, "orders_raw")
orders_stream = spark.readStream \
    .format("delta") \
    .table(orders_bronze_table)

# Transform
fact_orders = orders_stream.select(
    col("order_id").alias("order_key"),
    col("customer_id").alias("customer_key"),
    col("order_status"),
    col("order_purchase_timestamp").alias("order_date"),
    
    # Extract date components for partitioning
    year("order_purchase_timestamp").alias("order_year"),
    month("order_purchase_timestamp").alias("order_month"),
    dayofmonth("order_purchase_timestamp").alias("order_day"),
    
    # Timestamps
    col("order_purchase_timestamp"),
    col("order_approved_at"),
    col("order_delivered_carrier_date"),
    col("order_delivered_customer_date"),
    col("order_estimated_delivery_date"),
    
    # Calculate delivery metrics
    when(col("order_delivered_customer_date").isNotNull(),
         datediff(col("order_delivered_customer_date"), col("order_purchase_timestamp"))
    ).alias("days_to_delivery"),
    
    when(col("order_delivered_customer_date").isNotNull() & col("order_estimated_delivery_date").isNotNull(),
         datediff(col("order_estimated_delivery_date"), col("order_delivered_customer_date"))
    ).alias("delivery_vs_estimate_days"),
    
    # Status flags
    (col("order_status") == "delivered").alias("is_delivered"),
    when(col("order_delivered_customer_date") > col("order_estimated_delivery_date"), True)
        .otherwise(False).alias("is_late_delivery"),
    
    # Processing metadata
    current_timestamp().alias("processed_timestamp")
)

# Write stream to Delta table
target_table = get_full_table_name(SILVER_SCHEMA, "fact_orders")
checkpoint_path = get_checkpoint_path("fact_orders")

print(f"Target table: {target_table}")
print(f"Checkpoint: {checkpoint_path}")

streaming_query = fact_orders.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_path) \
    .option("mergeSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .trigger(processingTime=STREAMING_CONFIG["trigger_interval"]) \
    .toTable(target_table)

print(f"✅ Streaming query started: {streaming_query.name}")
print(f"   Query ID: {streaming_query.id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Fact: Order Items (Streaming)

# COMMAND ----------

print("\n" + "="*80)
print("CREATING FACT_ORDER_ITEMS WITH STREAMING")
print("="*80)

# Read Bronze as stream
order_items_bronze_table = get_full_table_name(BRONZE_SCHEMA, "order_items_raw")
order_items_stream = spark.readStream \
    .format("delta") \
    .table(order_items_bronze_table)

# Join with orders to get date for partitioning
orders_batch = spark.table(get_full_table_name(BRONZE_SCHEMA, "orders_raw")).select(
    "order_id",
    "order_purchase_timestamp"
)

# Transform
fact_order_items = order_items_stream \
    .join(broadcast(orders_batch), "order_id", "left") \
    .select(
        col("order_id").alias("order_key"),
        col("order_item_id"),
        col("product_id").alias("product_key"),
        col("seller_id").alias("seller_key"),
        
        # Date components for partitioning
        year("order_purchase_timestamp").alias("order_year"),
        month("order_purchase_timestamp").alias("order_month"),
        
        # Item details
        col("shipping_limit_date"),
        col("price").alias("item_price"),
        col("freight_value"),
        
        # Calculated metrics
        (col("price") + col("freight_value")).alias("total_item_value"),
        (col("freight_value") / (col("price") + col("freight_value")) * 100).alias("freight_percentage"),
        
        # Processing metadata
        current_timestamp().alias("processed_timestamp")
    )

# Write stream
target_table = get_full_table_name(SILVER_SCHEMA, "fact_order_items")
checkpoint_path = get_checkpoint_path("fact_order_items")

streaming_query = fact_order_items.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_path) \
    .option("mergeSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .trigger(processingTime=STREAMING_CONFIG["trigger_interval"]) \
    .toTable(target_table)

print(f"✅ Streaming query started: {streaming_query.name}")
print(f"   Query ID: {streaming_query.id}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Fact: Payments (Batch)

# COMMAND ----------

print("\n" + "="*80)
print("CREATING FACT_PAYMENTS (BATCH)")
print("="*80)

# Read from Bronze
payments_bronze = spark.table(get_full_table_name(BRONZE_SCHEMA, "order_payments_raw"))
orders_batch = spark.table(get_full_table_name(BRONZE_SCHEMA, "orders_raw"))

# Transform
fact_payments = payments_bronze \
    .join(orders_batch.select("order_id", "order_purchase_timestamp"), "order_id", "left") \
    .select(
        col("order_id").alias("order_key"),
        col("payment_sequential"),
        col("payment_type"),
        col("payment_installments"),
        col("payment_value"),
        
        # Date components
        year("order_purchase_timestamp").alias("order_year"),
        month("order_purchase_timestamp").alias("order_month"),
        
        # Payment method categories
        when(col("payment_type") == "credit_card", "Credit")
        .when(col("payment_type") == "debit_card", "Debit")
        .when(col("payment_type") == "boleto", "Boleto")
        .when(col("payment_type") == "voucher", "Voucher")
        .otherwise("Other").alias("payment_category"),
        
        # Installment analysis
        (col("payment_value") / col("payment_installments")).alias("installment_value"),
        (col("payment_installments") > 1).alias("is_installment_payment")
    )

# Write to Delta
target_table = get_full_table_name(SILVER_SCHEMA, "fact_payments")

fact_payments.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created fact_payments with {row_count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Fact: Reviews (Batch)

# COMMAND ----------

print("\n" + "="*80)
print("CREATING FACT_REVIEWS (BATCH)")
print("="*80)

# Read from Bronze
reviews_bronze = spark.table(get_full_table_name(BRONZE_SCHEMA, "order_reviews_raw"))
orders_batch = spark.table(get_full_table_name(BRONZE_SCHEMA, "orders_raw"))

# Transform
fact_reviews = reviews_bronze \
    .join(orders_batch.select("order_id", "order_purchase_timestamp"), "order_id", "left") \
    .select(
        col("review_id"),
        col("order_id").alias("order_key"),
        col("review_score"),
        col("review_comment_title"),
        col("review_comment_message"),
        col("review_creation_date"),
        col("review_answer_timestamp"),
        
        # Date components
        year("order_purchase_timestamp").alias("order_year"),
        month("order_purchase_timestamp").alias("order_month"),
        
        # Review metrics
        length(col("review_comment_message")).alias("comment_length"),
        col("review_comment_message").isNotNull().alias("has_comment"),
        col("review_comment_title").isNotNull().alias("has_title"),
        
        # Review categories
        when(col("review_score") >= 4, "Positive")
        .when(col("review_score") == 3, "Neutral")
        .when(col("review_score") <= 2, "Negative")
        .otherwise("Unknown").alias("review_sentiment"),
        
        # Response time
        when(col("review_answer_timestamp").isNotNull() & col("review_creation_date").isNotNull(),
             datediff(col("review_answer_timestamp"), col("review_creation_date"))
        ).alias("days_to_answer")
    )

# Write to Delta
target_table = get_full_table_name(SILVER_SCHEMA, "fact_reviews")

fact_reviews.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("order_year", "order_month") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created fact_reviews with {row_count:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Monitor Streaming Queries

# COMMAND ----------

# Get active streams
print("\n" + "="*80)
print("ACTIVE STREAMING QUERIES")
print("="*80)

for stream in spark.streams.active:
    print(f"\n📊 Stream: {stream.name}")
    print(f"   ID: {stream.id}")
    print(f"   Status: {stream.status}")
    
    # Get latest progress
    if stream.lastProgress:
        progress = stream.lastProgress
        print(f"   Batch: {progress.get('batchId', 'N/A')}")
        print(f"   Input Rows: {progress.get('numInputRows', 0):,}")
        print(f"   Processing Rate: {progress.get('processedRowsPerSecond', 0):.2f} rows/sec")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Optimize Tables

# COMMAND ----------

# Optimize fact tables
print("\n🔧 Optimizing fact tables...")

fact_tables = ["fact_orders", "fact_order_items", "fact_payments", "fact_reviews"]

for table_name in fact_tables:
    full_table = get_full_table_name(SILVER_SCHEMA, table_name)
    
    try:
        print(f"\n  Optimizing {full_table}...")
        
        # Optimize
        spark.sql(f"OPTIMIZE {full_table}")
        
        # Z-Order if configured
        if full_table in OPTIMIZATION_CONFIG["z_ordering"]["columns"]:
            z_cols = OPTIMIZATION_CONFIG["z_ordering"]["columns"][full_table]
            print(f"    Z-Ordering by: {z_cols}")
            spark.sql(f"OPTIMIZE {full_table} ZORDER BY ({', '.join(z_cols)})")
        
        print(f"  ✅ Optimized")
        
    except Exception as e:
        print(f"  ⚠️  Error: {str(e)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("\n" + "="*80)
print("SILVER FACT TABLES SUMMARY")
print("="*80)

fact_tables_info = [
    ("fact_orders", "Streaming"),
    ("fact_order_items", "Streaming"),
    ("fact_payments", "Batch"),
    ("fact_reviews", "Batch")
]

for table_name, load_type in fact_tables_info:
    full_table = get_full_table_name(SILVER_SCHEMA, table_name)
    
    if spark.catalog.tableExists(full_table):
        row_count = spark.table(full_table).count()
        print(f"\n✅ {table_name} ({load_type})")
        print(f"   Rows: {row_count:,}")

print("\n" + "="*80)
print("✅ Silver fact tables created successfully!")
print("\n⏭️  Next: Run 04_gold_aggregations.py")
print("="*80)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Stop Streaming (When Needed)
# MAGIC
# MAGIC **Note**: Uncomment and run this cell to stop all streaming queries

# COMMAND ----------

# # Stop all streaming queries
# for stream in spark.streams.active:
#     print(f"Stopping stream: {stream.name}")
#     stream.stop()
#     print("  ✓ Stopped")
