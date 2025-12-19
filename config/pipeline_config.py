# Pipeline Configuration
# Brazilian E-Commerce Data Lakehouse Pipeline

from datetime import datetime
from typing import Dict, List

# ============================================================================
# CATALOG & SCHEMA CONFIGURATION
# ============================================================================

# Unity Catalog Configuration
CATALOG_NAME = "ecommerce_lakehouse"
BRONZE_SCHEMA = "bronze"
SILVER_SCHEMA = "silver"
GOLD_SCHEMA = "gold"
BUSINESS_SCHEMA = "business"

# ============================================================================
# STORAGE PATHS
# ============================================================================

# Data Storage Paths (adjust based on your environment)
# For DBFS
DATA_SOURCE_PATH = "/FileStore/brazilian-ecommerce/"
CHECKPOINT_BASE_PATH = "/FileStore/checkpoints/ecommerce/"

# For External Storage (S3/ADLS/GCS)
# DATA_SOURCE_PATH = "s3://your-bucket/brazilian-ecommerce/"
# CHECKPOINT_BASE_PATH = "s3://your-bucket/checkpoints/ecommerce/"

# ============================================================================
# TABLE DEFINITIONS
# ============================================================================

BRONZE_TABLES = {
    "customers": {
        "source_file": "olist_customers_dataset.csv",
        "table_name": "customers_raw",
        "primary_key": "customer_id",
        "partition_by": None,
    },
    "orders": {
        "source_file": "olist_orders_dataset.csv",
        "table_name": "orders_raw",
        "primary_key": "order_id",
        "partition_by": ["order_year", "order_month"],
    },
    "order_items": {
        "source_file": "olist_order_items_dataset.csv",
        "table_name": "order_items_raw",
        "primary_key": ["order_id", "order_item_id"],
        "partition_by": None,
    },
    "order_payments": {
        "source_file": "olist_order_payments_dataset.csv",
        "table_name": "order_payments_raw",
        "primary_key": ["order_id", "payment_sequential"],
        "partition_by": None,
    },
    "order_reviews": {
        "source_file": "olist_order_reviews_dataset.csv",
        "table_name": "order_reviews_raw",
        "primary_key": "review_id",
        "partition_by": None,
    },
    "products": {
        "source_file": "olist_products_dataset.csv",
        "table_name": "products_raw",
        "primary_key": "product_id",
        "partition_by": None,
    },
    "sellers": {
        "source_file": "olist_sellers_dataset.csv",
        "table_name": "sellers_raw",
        "primary_key": "seller_id",
        "partition_by": None,
    },
    "geolocation": {
        "source_file": "olist_geolocation_dataset.csv",
        "table_name": "geolocation_raw",
        "primary_key": None,  # No unique key
        "partition_by": ["geolocation_state"],
    },
    "product_category_translation": {
        "source_file": "product_category_name_translation.csv",
        "table_name": "product_category_translation_raw",
        "primary_key": "product_category_name",
        "partition_by": None,
    },
}

# ============================================================================
# STREAMING CONFIGURATION
# ============================================================================

STREAMING_CONFIG = {
    "trigger_interval": "30 seconds",  # Processing trigger
    "max_files_per_trigger": 1000,     # Max files per micro-batch
    "checkpoint_location_base": f"{CHECKPOINT_BASE_PATH}silver/",
    "enable_schema_evolution": True,
    "merge_schema": True,
}

# Tables configured for streaming
STREAMING_TABLES = [
    "fact_orders",
    "fact_order_items",
]

# ============================================================================
# SCD TYPE 2 CONFIGURATION
# ============================================================================

SCD_TYPE2_CONFIG = {
    "effective_date_column": "effective_from",
    "end_date_column": "effective_to",
    "is_current_column": "is_current",
    "hash_column": "row_hash",
    "default_end_date": "9999-12-31",
}

# Dimension tables with SCD Type 2
SCD_DIMENSIONS = [
    "dim_customers",
    "dim_products",
    "dim_sellers",
]

# ============================================================================
# DATA QUALITY RULES
# ============================================================================

DATA_QUALITY_RULES = {
    "customers": {
        "not_null": ["customer_id", "customer_unique_id"],
        "unique": ["customer_id"],
        "valid_values": {},
    },
    "orders": {
        "not_null": ["order_id", "customer_id"],
        "unique": ["order_id"],
        "valid_values": {
            "order_status": [
                "delivered", "shipped", "processing", 
                "unavailable", "canceled", "invoiced", "created"
            ]
        },
    },
    "products": {
        "not_null": ["product_id"],
        "unique": ["product_id"],
        "valid_values": {},
    },
    "order_items": {
        "not_null": ["order_id", "order_item_id", "product_id", "seller_id"],
        "valid_range": {
            "price": (0, 10000),
            "freight_value": (0, 1000),
        },
    },
}

# ============================================================================
# GOLD LAYER AGGREGATIONS
# ============================================================================

GOLD_AGGREGATIONS = {
    "sales_by_date": {
        "grain": ["sale_date"],
        "metrics": [
            "total_revenue",
            "total_orders",
            "total_items",
            "avg_order_value",
            "unique_customers",
        ],
        "refresh_frequency": "daily",
    },
    "product_performance": {
        "grain": ["product_id", "product_category"],
        "metrics": [
            "total_sales",
            "total_units",
            "avg_rating",
            "return_rate",
        ],
        "refresh_frequency": "daily",
    },
    "customer_segments": {
        "grain": ["customer_id"],
        "metrics": [
            "recency_score",
            "frequency_score",
            "monetary_score",
            "rfm_segment",
        ],
        "refresh_frequency": "weekly",
    },
    "seller_performance": {
        "grain": ["seller_id", "seller_state"],
        "metrics": [
            "total_sales",
            "total_orders",
            "avg_rating",
            "on_time_delivery_rate",
        ],
        "refresh_frequency": "daily",
    },
}

# ============================================================================
# ALERTING CONFIGURATION
# ============================================================================

ALERT_CONFIG = {
    "revenue_anomaly": {
        "enabled": True,
        "check_frequency": "1 hour",
        "lookback_period_days": 7,
        "deviation_threshold_critical": 0.5,  # 50% deviation
        "deviation_threshold_warning": 0.3,   # 30% deviation
        "deviation_threshold_info": 0.15,     # 15% deviation
        "notification_channels": {
            "email": ["data-team@company.com"],
            "slack": ["#data-alerts"],
        },
    },
    "data_freshness": {
        "enabled": True,
        "max_delay_hours": 2,
        "check_tables": [
            f"{CATALOG_NAME}.{SILVER_SCHEMA}.fact_orders",
            f"{CATALOG_NAME}.{GOLD_SCHEMA}.sales_by_date",
        ],
    },
    "data_quality": {
        "enabled": True,
        "quality_threshold": 0.95,  # 95% records must pass checks
        "check_frequency": "6 hours",
    },
}

# ============================================================================
# OPTIMIZATION SETTINGS
# ============================================================================

OPTIMIZATION_CONFIG = {
    "auto_optimize": {
        "enabled": True,
        "auto_compact": True,
    },
    "z_ordering": {
        "enabled": True,
        "columns": {
            f"{SILVER_SCHEMA}.fact_orders": ["customer_id", "order_date"],
            f"{SILVER_SCHEMA}.fact_order_items": ["product_id", "order_date"],
            f"{GOLD_SCHEMA}.sales_by_date": ["sale_date"],
        },
    },
    "vacuum": {
        "enabled": True,
        "retention_hours": 168,  # 7 days
        "schedule": "weekly",
    },
    "cache": {
        "dimension_tables": True,
        "frequently_accessed_tables": [
            f"{SILVER_SCHEMA}.dim_products",
            f"{SILVER_SCHEMA}.dim_customers",
        ],
    },
}

# ============================================================================
# CLUSTER CONFIGURATION
# ============================================================================

CLUSTER_CONFIG = {
    "bronze_ingestion": {
        "cluster_mode": "Standard",
        "node_type": "Standard_DS3_v2",
        "num_workers": 2,
        "autoscaling": {
            "min_workers": 2,
            "max_workers": 4,
        },
        "spark_config": {
            "spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite": "true",
            "spark.databricks.delta.properties.defaults.autoOptimize.autoCompact": "true",
        },
    },
    "silver_transformation": {
        "cluster_mode": "Standard",
        "node_type": "Standard_DS4_v2",
        "num_workers": 4,
        "autoscaling": {
            "min_workers": 2,
            "max_workers": 8,
        },
        "spark_config": {
            "spark.databricks.adaptive.enabled": "true",
            "spark.databricks.delta.optimizeWrite.enabled": "true",
        },
    },
    "gold_analytics": {
        "cluster_mode": "Standard",
        "node_type": "Standard_DS3_v2",
        "num_workers": 2,
        "autoscaling": {
            "min_workers": 2,
            "max_workers": 6,
        },
    },
}

# ============================================================================
# HELPER FUNCTIONS
# ============================================================================

def get_full_table_name(schema: str, table: str) -> str:
    """Get fully qualified table name with catalog"""
    return f"{CATALOG_NAME}.{schema}.{table}"

def get_checkpoint_path(table: str) -> str:
    """Get checkpoint path for streaming table"""
    return f"{CHECKPOINT_BASE_PATH}{table}/_checkpoint"

def get_table_location(schema: str, table: str) -> str:
    """Get table location path"""
    return f"/mnt/delta/{CATALOG_NAME}/{schema}/{table}"

# ============================================================================
# METADATA
# ============================================================================

PIPELINE_METADATA = {
    "name": "Brazilian E-Commerce Data Lakehouse",
    "version": "1.0.0",
    "author": "Data Engineering Team",
    "created_date": "2024-12-18",
    "description": "End-to-end medallion architecture pipeline for e-commerce analytics",
    "source": "Kaggle - Olist Brazilian E-Commerce Dataset",
    "license": "MIT",
}

# Print configuration summary
def print_config_summary():
    """Print pipeline configuration summary"""
    print("=" * 80)
    print(f"Pipeline: {PIPELINE_METADATA['name']}")
    print(f"Version: {PIPELINE_METADATA['version']}")
    print("=" * 80)
    print(f"\nCatalog: {CATALOG_NAME}")
    print(f"Schemas: {BRONZE_SCHEMA} → {SILVER_SCHEMA} → {GOLD_SCHEMA} → {BUSINESS_SCHEMA}")
    print(f"\nBronze Tables: {len(BRONZE_TABLES)}")
    print(f"Streaming Tables: {len(STREAMING_TABLES)}")
    print(f"SCD Type 2 Dimensions: {len(SCD_DIMENSIONS)}")
    print(f"Gold Aggregations: {len(GOLD_AGGREGATIONS)}")
    print("\n" + "=" * 80)

if __name__ == "__main__":
    print_config_summary()
