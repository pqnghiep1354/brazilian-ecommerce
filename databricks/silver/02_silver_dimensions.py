# Databricks notebook source
# MAGIC %md
# MAGIC # Silver Layer - Dimension Tables with SCD Type 2
# MAGIC
# MAGIC **Purpose**: Create slowly changing dimensions with historical tracking
# MAGIC
# MAGIC **Features**:
# MAGIC - SCD Type 2 implementation for tracking historical changes
# MAGIC - Business transformations and data cleansing
# MAGIC - Surrogate key generation
# MAGIC - Effective date tracking (effective_from, effective_to, is_current)
# MAGIC - Data enrichment and standardization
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
from delta.tables import DeltaTable
import hashlib
import sys

sys.path.append('/Workspace/Repos/brazilian-ecommerce-pipeline')
from config.pipeline_config import *

print(f"Catalog: {CATALOG_NAME}")
print(f"Silver Schema: {SILVER_SCHEMA}")

# COMMAND ----------

# Create Silver schema
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG_NAME}")
spark.sql(f"USE CATALOG {CATALOG_NAME}")
spark.sql(f"""
    CREATE SCHEMA IF NOT EXISTS {SILVER_SCHEMA}
    COMMENT 'Silver layer - cleaned and transformed data with SCD Type 2'
""")

print(f"✓ Schema {CATALOG_NAME}.{SILVER_SCHEMA} created/verified")

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD Type 2 Helper Functions

# COMMAND ----------

def generate_surrogate_key(df, natural_key_cols):
    """Generate surrogate key from natural keys"""
    concat_cols = concat_ws("_", *[col(c) for c in natural_key_cols])
    return df.withColumn(
        "surrogate_key",
        sha2(concat_cols, 256).cast("bigint")
    )

def calculate_row_hash(df, columns_to_hash):
    """Calculate hash for detecting changes"""
    concat_cols = concat_ws("|", *[coalesce(col(c).cast("string"), lit("NULL")) for c in columns_to_hash])
    return df.withColumn(
        "row_hash",
        sha2(concat_cols, 256)
    )

def add_scd_columns(df, is_initial_load=True):
    """Add SCD Type 2 tracking columns"""
    if is_initial_load:
        return df \
            .withColumn("effective_from", current_timestamp()) \
            .withColumn("effective_to", to_timestamp(lit("9999-12-31 23:59:59"))) \
            .withColumn("is_current", lit(True))
    else:
        return df

def merge_scd_type2(target_table, source_df, natural_keys, tracked_columns):
    """
    Perform SCD Type 2 merge operation
    
    Args:
        target_table: Full table name (catalog.schema.table)
        source_df: Source DataFrame with new/updated records
        natural_keys: List of business key columns
        tracked_columns: List of columns to track for changes
    """
    
    print(f"\n{'='*60}")
    print(f"SCD Type 2 Merge: {target_table}")
    print(f"{'='*60}")
    
    # Check if table exists
    table_exists = spark.catalog.tableExists(target_table)
    
    if not table_exists:
        # Initial load
        print("📦 Initial load - creating table...")
        
        result_df = source_df
        result_df = calculate_row_hash(result_df, tracked_columns)
        result_df = add_scd_columns(result_df, is_initial_load=True)
        
        result_df.write \
            .format("delta") \
            .mode("overwrite") \
            .option("delta.autoOptimize.optimizeWrite", "true") \
            .saveAsTable(target_table)
        
        row_count = result_df.count()
        print(f"✅ Created table with {row_count:,} rows")
        return row_count
    
    else:
        # Incremental merge with SCD Type 2 logic
        print("🔄 Incremental merge with SCD Type 2...")
        
        target = DeltaTable.forName(spark, target_table)
        
        # Prepare source with hash
        source_prep = calculate_row_hash(source_df, tracked_columns)
        source_prep = source_prep.withColumn("merge_key", concat_ws("_", *[col(k) for k in natural_keys]))
        
        # Get current records from target
        target_current = spark.table(target_table) \
            .filter(col("is_current") == True) \
            .withColumn("merge_key", concat_ws("_", *[col(k) for k in natural_keys]))
        
        # Identify changes
        changes = source_prep.alias("source") \
            .join(
                target_current.alias("target"),
                source_prep["merge_key"] == target_current["merge_key"],
                "left"
            ) \
            .where(
                (col("target.row_hash").isNull()) |  # New record
                (col("source.row_hash") != col("target.row_hash"))  # Changed record
            )
        
        changes_count = changes.count()
        
        if changes_count == 0:
            print("ℹ️  No changes detected")
            return 0
        
        print(f"📝 Detected {changes_count:,} changes")
        
        # Step 1: Expire old records (set effective_to = current_timestamp, is_current = False)
        merge_condition = " AND ".join([f"target.{k} = source.{k}" for k in natural_keys])
        merge_condition += " AND target.is_current = true"
        
        target.alias("target").merge(
            source_prep.alias("source"),
            merge_condition
        ).whenMatchedUpdate(
            condition = "target.row_hash != source.row_hash",
            set = {
                "effective_to": current_timestamp(),
                "is_current": lit(False)
            }
        ).execute()
        
        print("  ✓ Expired old records")
        
        # Step 2: Insert new versions
        new_records = source_prep \
            .withColumn("effective_from", current_timestamp()) \
            .withColumn("effective_to", to_timestamp(lit("9999-12-31 23:59:59"))) \
            .withColumn("is_current", lit(True))
        
        new_records.write \
            .format("delta") \
            .mode("append") \
            .saveAsTable(target_table)
        
        print("  ✓ Inserted new versions")
        print(f"✅ Merged {changes_count:,} changes")
        
        return changes_count

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Dimension: Customers

# COMMAND ----------

print("\n" + "="*80)
print("CREATING DIM_CUSTOMERS WITH SCD TYPE 2")
print("="*80)

# Read from Bronze
customers_bronze = spark.table(get_full_table_name(BRONZE_SCHEMA, "customers_raw"))

# Transform and cleanse
dim_customers = customers_bronze.select(
    col("customer_id"),
    col("customer_unique_id"),
    col("customer_zip_code_prefix"),
    col("customer_city"),
    col("customer_state"),
    
    # Add derived columns
    when(col("customer_state").isNotNull(), 
         concat(col("customer_city"), lit(", "), col("customer_state"))
    ).otherwise(col("customer_city")).alias("customer_location"),
    
    # Standardize state names
    upper(trim(col("customer_state"))).alias("customer_state_code"),
    
    # Data quality flag
    when(
        col("customer_id").isNotNull() & 
        col("customer_unique_id").isNotNull() &
        col("customer_city").isNotNull() &
        col("customer_state").isNotNull(),
        lit("VALID")
    ).otherwise(lit("INCOMPLETE")).alias("data_quality_flag")
)

# Define natural keys and tracked columns
natural_keys = ["customer_id"]
tracked_columns = [
    "customer_unique_id", "customer_zip_code_prefix", 
    "customer_city", "customer_state"
]

# Merge with SCD Type 2
target_table = get_full_table_name(SILVER_SCHEMA, "dim_customers")
merge_scd_type2(target_table, dim_customers, natural_keys, tracked_columns)

# Show sample
print("\n📊 Sample records:")
spark.table(target_table).show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Dimension: Products

# COMMAND ----------

print("\n" + "="*80)
print("CREATING DIM_PRODUCTS WITH SCD TYPE 2")
print("="*80)

# Read from Bronze
products_bronze = spark.table(get_full_table_name(BRONZE_SCHEMA, "products_raw"))
category_translation = spark.table(get_full_table_name(BRONZE_SCHEMA, "product_category_translation_raw"))

# Transform and enrich
dim_products = products_bronze.alias("p") \
    .join(
        category_translation.alias("c"),
        col("p.product_category_name") == col("c.product_category_name"),
        "left"
    ) \
    .select(
        col("p.product_id"),
        col("p.product_category_name"),
        col("c.product_category_name_english").alias("product_category_english"),
        col("p.product_name_lenght"),
        col("p.product_description_lenght"),
        col("p.product_photos_qty"),
        col("p.product_weight_g"),
        col("p.product_length_cm"),
        col("p.product_height_cm"),
        col("p.product_width_cm"),
        
        # Calculate volume
        (col("p.product_length_cm") * col("p.product_height_cm") * col("p.product_width_cm"))
            .alias("product_volume_cm3"),
        
        # Size category
        when(col("p.product_weight_g") < 500, "Small")
        .when(col("p.product_weight_g") < 2000, "Medium")
        .when(col("p.product_weight_g") < 5000, "Large")
        .otherwise("Extra Large").alias("product_size_category"),
        
        # Data completeness score
        (
            (col("p.product_category_name").isNotNull().cast("int")) +
            (col("p.product_weight_g").isNotNull().cast("int")) +
            (col("p.product_photos_qty").isNotNull().cast("int"))
        ).alias("data_completeness_score")
    )

natural_keys = ["product_id"]
tracked_columns = [
    "product_category_name", "product_weight_g", 
    "product_length_cm", "product_height_cm", "product_width_cm"
]

target_table = get_full_table_name(SILVER_SCHEMA, "dim_products")
merge_scd_type2(target_table, dim_products, natural_keys, tracked_columns)

print("\n📊 Sample records:")
spark.table(target_table).show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Dimension: Sellers

# COMMAND ----------

print("\n" + "="*80)
print("CREATING DIM_SELLERS WITH SCD TYPE 2")
print("="*80)

# Read from Bronze
sellers_bronze = spark.table(get_full_table_name(BRONZE_SCHEMA, "sellers_raw"))

# Transform
dim_sellers = sellers_bronze.select(
    col("seller_id"),
    col("seller_zip_code_prefix"),
    col("seller_city"),
    col("seller_state"),
    
    # Location string
    when(col("seller_state").isNotNull(),
         concat(col("seller_city"), lit(", "), col("seller_state"))
    ).otherwise(col("seller_city")).alias("seller_location"),
    
    # Standardize
    upper(trim(col("seller_state"))).alias("seller_state_code"),
    
    # Region classification (Brazilian regions)
    when(col("seller_state").isin(["SP", "RJ", "MG", "ES"]), "Southeast")
    .when(col("seller_state").isin(["RS", "SC", "PR"]), "South")
    .when(col("seller_state").isin(["BA", "SE", "AL", "PE", "PB", "RN", "CE", "PI", "MA"]), "Northeast")
    .when(col("seller_state").isin(["GO", "DF", "MT", "MS"]), "Central-West")
    .when(col("seller_state").isin(["AM", "RR", "AP", "PA", "TO", "RO", "AC"]), "North")
    .otherwise("Unknown").alias("seller_region")
)

natural_keys = ["seller_id"]
tracked_columns = ["seller_zip_code_prefix", "seller_city", "seller_state"]

target_table = get_full_table_name(SILVER_SCHEMA, "dim_sellers")
merge_scd_type2(target_table, dim_sellers, natural_keys, tracked_columns)

print("\n📊 Sample records:")
spark.table(target_table).show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Dimension: Date (Type 1 - No SCD)

# COMMAND ----------

print("\n" + "="*80)
print("CREATING DIM_DATE (Type 1 Dimension)")
print("="*80)

# Generate date dimension for the range of data
from datetime import datetime, timedelta

# Get min and max dates from orders
orders_bronze = spark.table(get_full_table_name(BRONZE_SCHEMA, "orders_raw"))
date_range = orders_bronze.select(
    min("order_purchase_timestamp").alias("min_date"),
    max("order_purchase_timestamp").alias("max_date")
).collect()[0]

start_date = date_range["min_date"].date() if date_range["min_date"] else datetime(2016, 1, 1).date()
end_date = date_range["max_date"].date() if date_range["max_date"] else datetime(2024, 12, 31).date()

# Extend range
start_date = start_date - timedelta(days=365)
end_date = end_date + timedelta(days=365)

print(f"Date range: {start_date} to {end_date}")

# Generate date spine
date_list = []
current_date = start_date
while current_date <= end_date:
    date_list.append((current_date,))
    current_date += timedelta(days=1)

# Create DataFrame
date_spine = spark.createDataFrame(date_list, ["date"])

# Add date attributes
dim_date = date_spine.select(
    col("date").alias("date_key"),
    col("date"),
    year("date").alias("year"),
    quarter("date").alias("quarter"),
    month("date").alias("month"),
    dayofmonth("date").alias("day"),
    dayofweek("date").alias("day_of_week"),
    dayofyear("date").alias("day_of_year"),
    weekofyear("date").alias("week_of_year"),
    
    # Month name
    date_format("date", "MMMM").alias("month_name"),
    
    # Day name
    date_format("date", "EEEE").alias("day_name"),
    
    # Quarter text
    concat(lit("Q"), quarter("date")).alias("quarter_name"),
    
    # Year-Month
    date_format("date", "yyyy-MM").alias("year_month"),
    
    # Is weekend
    when(dayofweek("date").isin([1, 7]), True).otherwise(False).alias("is_weekend"),
    
    # Is month start/end
    (dayofmonth("date") == 1).alias("is_month_start"),
    (dayofmonth(last_day("date")) == dayofmonth("date")).alias("is_month_end")
)

# Write dimension
target_table = get_full_table_name(SILVER_SCHEMA, "dim_date")
dim_date.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(target_table)

row_count = spark.table(target_table).count()
print(f"✅ Created dim_date with {row_count:,} rows")

print("\n📊 Sample records:")
spark.table(target_table).orderBy("date").show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------

print("\n" + "="*80)
print("SILVER DIMENSIONS SUMMARY")
print("="*80)

dimensions = [
    "dim_customers",
    "dim_products",
    "dim_sellers",
    "dim_date"
]

for dim in dimensions:
    full_table = get_full_table_name(SILVER_SCHEMA, dim)
    
    if spark.catalog.tableExists(full_table):
        df = spark.table(full_table)
        row_count = df.count()
        
        print(f"\n✅ {dim}")
        print(f"   Rows: {row_count:,}")
        
        # For SCD tables, show current vs historical
        if "is_current" in df.columns:
            current_count = df.filter(col("is_current") == True).count()
            historical_count = df.filter(col("is_current") == False).count()
            print(f"   Current: {current_count:,}")
            print(f"   Historical: {historical_count:,}")

print("\n" + "="*80)
print("✅ Silver dimensions created successfully!")
print("\n⏭️  Next: Run 03_silver_facts_streaming.py for fact tables")
print("="*80)
