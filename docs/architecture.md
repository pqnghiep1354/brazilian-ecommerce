# Architecture Documentation

## 🏗️ System Architecture

### Overview

The Brazilian E-Commerce Data Lakehouse implements a **Medallion Architecture** (Bronze-Silver-Gold) on Databricks with Unity Catalog governance. The system processes e-commerce transaction data through multiple layers of refinement, ending with a business-ready star schema.

```
┌─────────────────────────────────────────────────────────────────────────┐
│                          DATA SOURCES                                   │
│                 Kaggle: Olist Brazilian E-Commerce                      │
│                        ~100K orders (2016-2018)                         │
└────────────────────────────────┬────────────────────────────────────────┘
                                 │
                                 │ CSV Files
                                 │
                    ┌────────────▼────────────┐
                    │    INGESTION LAYER      │
                    │   - Auto Loader         │
                    │   - Schema Validation   │
                    │   - Error Handling      │
                    └────────────┬────────────┘
                                 │
                    ┌────────────▼────────────┐
                    │    BRONZE LAYER         │
                    │   - Raw Delta Tables    │
                    │   - Schema Enforcement  │
                    │   - Audit Columns       │
                    │   - 9 Tables, ~1.1M rows│
                    └────────────┬────────────┘
                                 │
                                 │ Delta Lake
                                 │
                    ┌────────────▼────────────┐
                    │    SILVER LAYER         │
                    │   - SCD Type 2 (Dims)   │
                    │   - Streaming (Facts)   │
                    │   - Business Rules      │
                    │   - Data Quality Checks │
                    │   - 8 Tables, ~950K rows│
                    └────────────┬────────────┘
                                 │
                                 │ Delta Lake
                                 │
                    ┌────────────▼────────────┐
                    │    GOLD LAYER           │
                    │   - Aggregations        │
                    │   - RFM Analysis        │
                    │   - KPIs & Metrics      │
                    │   - 6 Tables, ~300K rows│
                    └────────────┬────────────┘
                                 │
                                 │ Delta Lake
                                 │
                    ┌────────────▼────────────┐
                    │   BUSINESS LAYER        │
                    │   - Star Schema         │
                    │   - Conformed Dims      │
                    │   - Denormalized Facts  │
                    │   - BI-Optimized Views  │
                    └────────────┬────────────┘
                                 │
                    ┌────────────▼────────────┐
                    │   CONSUMPTION LAYER     │
                    │   - Dashboards          │
                    │   - BI Tools            │
                    │   - ML Models           │
                    │   - APIs                │
                    └─────────────────────────┘
```

---

## 🎯 Design Principles

### 1. Separation of Concerns
- **Bronze**: Raw data storage, no business logic
- **Silver**: Business logic and data quality
- **Gold**: Pre-calculated metrics
- **Business**: BI-optimized structures

### 2. Slowly Changing Dimensions (SCD Type 2)
- Track historical changes in dimension attributes
- Enable point-in-time analysis
- Support regulatory compliance

### 3. Streaming Architecture
- Real-time processing for high-velocity data
- Exactly-once semantics with checkpointing
- Automatic failure recovery

### 4. Data Quality by Design
- Schema enforcement at ingestion
- Business rule validation in Silver
- Automated quality checks
- Anomaly detection

### 5. Unity Catalog Governance
- Centralized metadata management
- Fine-grained access control
- Automatic lineage tracking
- Audit logging

---

## 📊 Data Flow

### Bronze Layer Flow

```
CSV Files → Spark Read → Schema Validation → Add Audit Columns 
         → Write Delta → OPTIMIZE → Bronze Tables
```

**Key Features**:
- Schema enforcement with explicit schemas
- Duplicate detection and handling
- Audit columns: ingestion_timestamp, source_system
- No business transformations

### Silver Layer Flow

**Dimensions (SCD Type 2)**:
```
Bronze → Read Current → Calculate Hash → Compare with Target
      → Expire Old Records → Insert New Versions → Silver Dimensions
```

**Facts (Streaming)**:
```
Bronze Delta → readStream → Transform & Enrich → Join Dimensions
           → writeStream → Checkpoint → Silver Facts
```

**Key Features**:
- SCD Type 2 merge logic for dimensions
- Structured streaming for facts
- Business rule application
- Foreign key validation

### Gold Layer Flow

```
Silver → Group By & Aggregate → Calculate Metrics → Write Delta
      → Z-Order Optimization → Gold Tables
```

**Key Features**:
- Pre-calculated aggregations
- Window functions for trends
- RFM segmentation
- Performance optimization

### Business Layer Flow

```
Gold + Silver → Join & Denormalize → Create Star Schema
             → Create Views → Optimize for BI
```

**Key Features**:
- Star schema design
- Conformed dimensions
- Pre-joined views
- Query optimization

---

## 🔧 Technical Stack

### Core Technologies

| Component | Technology | Version | Purpose |
|-----------|-----------|---------|---------|
| Compute | Databricks | DBR 13.3+ | Unified analytics platform |
| Storage | Delta Lake | 2.3+ | ACID transactions, time travel |
| Catalog | Unity Catalog | Latest | Data governance |
| Language | Python | 3.9+ | ETL orchestration |
| Language | SQL | Spark SQL | Analytics queries |
| Streaming | Structured Streaming | Latest | Real-time processing |

### Delta Lake Features Used

1. **ACID Transactions**
   - Atomic writes and reads
   - Isolation between concurrent operations
   - Consistency guarantees

2. **Time Travel**
   ```sql
   SELECT * FROM table_name VERSION AS OF 10
   SELECT * FROM table_name TIMESTAMP AS OF '2024-01-01'
   ```

3. **Schema Evolution**
   - Automatic schema merging
   - Backward compatibility
   - Column additions/deletions

4. **Optimizations**
   - Auto-compaction (small files)
   - Z-ordering (data clustering)
   - Liquid clustering (adaptive)
   - Caching (Delta cache)

---

## 🎪 Slowly Changing Dimensions (SCD Type 2)

### Implementation Details

**Tracking Columns**:
- `effective_from`: Start of validity period
- `effective_to`: End of validity period (9999-12-31 for current)
- `is_current`: Boolean flag for current version
- `row_hash`: SHA-256 hash for change detection

**Merge Logic**:
```python
# 1. Calculate hash on incoming records
source_with_hash = calculate_row_hash(source_df, tracked_columns)

# 2. Identify changes
changes = source_with_hash.join(
    target_current,
    natural_keys,
    "left"
).where(
    (target.row_hash.isNull()) |  # New record
    (source.row_hash != target.row_hash)  # Changed record
)

# 3. Expire old records
target.merge(source, merge_condition)
  .whenMatchedUpdate(
      condition="target.row_hash != source.row_hash",
      set={
          "effective_to": current_timestamp(),
          "is_current": False
      }
  )

# 4. Insert new versions
new_versions.write.mode("append").saveAsTable(target)
```

**Benefits**:
- Historical analysis ("What was the customer's address in 2017?")
- Audit trail for compliance
- Trend analysis over time

---

## 🌊 Streaming Architecture

### Structured Streaming

**Configuration**:
```python
stream = df.readStream \
    .format("delta") \
    .table(source_table)

query = transformed_stream.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint_path) \
    .trigger(processingTime="30 seconds") \
    .toTable(target_table)
```

**Checkpoint Management**:
- Stores processing state
- Enables exactly-once semantics
- Automatic recovery on failure
- Location: `/FileStore/checkpoints/<table_name>/`

**Watermarking** (for late data):
```python
df.withWatermark("event_time", "1 hour")
```

**Monitoring**:
```python
# Get active streams
spark.streams.active

# Query metrics
query.lastProgress
query.status
```

---

## 🌟 Star Schema Design

### Fact Table Grain

**fact_sales**: One row per order line item

**Measures**:
- **Additive**: product_revenue, freight_value, total_revenue
- **Semi-additive**: days_to_delivery (can't sum across time)
- **Non-additive**: review_score (must use AVG)

### Dimension Tables

**Type 1 (No History)**:
- dim_date

**Type 2 (With History)**:
- dim_customer
- dim_product
- dim_seller

### Conformed Dimensions

Shared across multiple fact tables:
- dim_date: Calendar attributes
- dim_customer: Customer attributes + RFM segment
- dim_product: Product attributes + performance tier
- dim_seller: Seller attributes + performance tier

---

## 🔒 Security & Governance

### Unity Catalog Hierarchy

```
Catalog: ecommerce_lakehouse
├── Schema: bronze (Data Engineers only)
├── Schema: silver (Data Engineers only)
├── Schema: gold (Analysts read-only)
└── Schema: business (All users read-only)
```

### Access Control

**Role-Based Access**:
```sql
-- Data Engineers: Full access
GRANT ALL PRIVILEGES ON CATALOG ecommerce_lakehouse TO `data_engineers`;

-- Analysts: Read access to Gold/Business
GRANT SELECT ON SCHEMA gold TO `analysts`;
GRANT SELECT ON SCHEMA business TO `analysts`;

-- Business Users: Business layer only
GRANT SELECT ON SCHEMA business TO `business_users`;
```

### Data Classification

| Classification | Examples | Protection |
|---------------|----------|------------|
| PII | customer_unique_id | Column masking |
| Confidential | Revenue data | Access logging |
| Internal | Aggregated metrics | Standard access |
| Public | None | N/A |

### Lineage Tracking

Unity Catalog automatically tracks:
- Table-to-table dependencies
- Column-level lineage
- Transformation logic
- Data sources

---

## 📈 Performance Optimization

### Partitioning Strategy

**Bronze**:
- No partitioning (small tables)

**Silver Facts**:
- Partition by: order_year, order_month
- Reason: Time-based queries are common

**Gold**:
- Partition by: year, month
- Reason: Dashboard queries filter by date

**Business**:
- Partition by: order_year, order_month
- Reason: BI tools query recent data

### Z-Ordering

**Applied to**:
```sql
-- Silver
OPTIMIZE silver.fact_orders ZORDER BY (customer_id, order_date);
OPTIMIZE silver.fact_order_items ZORDER BY (product_id);

-- Gold
OPTIMIZE gold.sales_by_date ZORDER BY (sale_date);

-- Business
OPTIMIZE business.fact_sales ZORDER BY (customer_key, product_key, order_date_key);
```

**Benefits**:
- Co-locates related data
- Reduces data scanning
- Improves query performance by 10-100x

### Caching Strategy

**Delta Cache**:
- Enabled on all compute clusters
- Caches frequently accessed data
- SSD-based caching

**Broadcast Joins**:
- Small dimension tables (< 10MB)
- Reduces shuffle operations

---

## 🚀 Deployment & CI/CD

### Environment Strategy

**Development**:
- Individual developer workspaces
- Sample data (10% of production)
- Rapid iteration

**Staging**:
- Pre-production testing
- Full data volume
- Performance testing

**Production**:
- Scheduled jobs via Workflows
- Monitoring and alerting
- Automated backups

### Databricks Workflows

**Bronze Ingestion**:
- Schedule: Daily at 2 AM
- Cluster: Standard_DS3_v2, 2-4 workers
- Retry: 3 times

**Silver Transformation**:
- Schedule: Daily at 3 AM (after Bronze)
- Cluster: Standard_DS4_v2, 2-8 workers
- Streaming jobs: Always-on

**Gold Aggregation**:
- Schedule: Daily at 5 AM (after Silver)
- Cluster: Standard_DS3_v2, 2-6 workers

---

## 📊 Monitoring & Observability

### Key Metrics

**Data Quality**:
- Row counts by layer
- Null percentages
- Schema compliance
- Constraint violations

**Performance**:
- Query execution time
- Data volume processed
- Cluster utilization
- Streaming lag

**Business**:
- Daily revenue
- Order count
- Customer growth
- Data freshness

### Alerting

**Critical Alerts**:
- Pipeline failures
- Data quality issues (> 5% failures)
- Revenue anomalies (> 50% deviation)
- System downtime

**Warning Alerts**:
- Performance degradation (> 2x baseline)
- Late data (> 2 hours old)
- Moderate anomalies (30-50% deviation)

---

## 🔄 Disaster Recovery

### Backup Strategy

**Delta Lake Time Travel**:
- Automatic versioning
- 7-day retention by default
- Point-in-time recovery

**Snapshots**:
```sql
-- Create snapshot
CREATE TABLE backup.table_name_20241218
  CLONE source.table_name;

-- Restore from version
CREATE OR REPLACE TABLE source.table_name
  AS SELECT * FROM source.table_name VERSION AS OF 10;
```

### Recovery Procedures

**Data Corruption**:
1. Identify corrupt version
2. Restore from previous version
3. Re-run affected jobs
4. Validate data quality

**Pipeline Failure**:
1. Check logs and errors
2. Fix code/configuration
3. Clear checkpoints if needed
4. Restart streaming queries

---

## 📚 Additional Resources

- [Databricks Documentation](https://docs.databricks.com)
- [Delta Lake Guide](https://docs.delta.io)
- [Unity Catalog Docs](https://docs.databricks.com/data-governance/unity-catalog)
- [Medallion Architecture](https://www.databricks.com/glossary/medallion-architecture)

---

**Document Version**: 1.0.0  
**Last Updated**: December 2024  
**Maintained By**: Data Engineering Team
