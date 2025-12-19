# Data Dictionary - Brazilian E-Commerce Data Lakehouse

## 📚 Overview

This document provides comprehensive definitions for all tables, columns, and metrics in the Brazilian E-Commerce Data Lakehouse.

**Last Updated**: December 2024  
**Version**: 1.0.0

---

## 🏗️ Architecture Layers

### Bronze Layer (Raw Data)
Landing zone for source data with minimal transformation.

### Silver Layer (Cleansed Data)
Cleaned, validated, and enriched data with business logic applied.

### Gold Layer (Analytics)
Aggregated, pre-calculated metrics for fast querying.

### Business Layer (Star Schema)
Optimized dimensional model for BI tools and reporting.

---

## 📊 BRONZE LAYER

### customers_raw
Raw customer information from source system.

| Column | Type | Description | Nullable | Source |
|--------|------|-------------|----------|--------|
| customer_id | STRING | Unique customer identifier (hashed) | No | Olist |
| customer_unique_id | STRING | Unique customer ID (actual person) | No | Olist |
| customer_zip_code_prefix | INTEGER | First 5 digits of zip code | Yes | Olist |
| customer_city | STRING | Customer city name | Yes | Olist |
| customer_state | STRING | Customer state (2-letter code) | Yes | Olist |
| ingestion_timestamp | TIMESTAMP | When record was ingested | No | System |
| ingestion_date | DATE | Date of ingestion | No | System |
| source_system | STRING | Source system identifier | No | System |

**Business Rules**:
- customer_id is per-order (same person can have multiple IDs)
- customer_unique_id tracks actual individual across orders
- Brazilian state codes: SP, RJ, MG, etc.

---

### orders_raw
Raw order transaction data.

| Column | Type | Description | Nullable | Source |
|--------|------|-------------|----------|--------|
| order_id | STRING | Unique order identifier | No | Olist |
| customer_id | STRING | Customer who placed order | No | Olist |
| order_status | STRING | Order status | Yes | Olist |
| order_purchase_timestamp | TIMESTAMP | When order was placed | Yes | Olist |
| order_approved_at | TIMESTAMP | When payment approved | Yes | Olist |
| order_delivered_carrier_date | TIMESTAMP | Handed to carrier | Yes | Olist |
| order_delivered_customer_date | TIMESTAMP | Delivered to customer | Yes | Olist |
| order_estimated_delivery_date | TIMESTAMP | Expected delivery date | Yes | Olist |

**Valid Values**:
- order_status: delivered, shipped, processing, unavailable, canceled, invoiced, created

**Business Rules**:
- Timestamps progress: purchase → approved → carrier → customer
- Estimated date set at purchase time

---

### order_items_raw
Line items within orders.

| Column | Type | Description | Nullable | Source |
|--------|------|-------------|----------|--------|
| order_id | STRING | Parent order ID | No | Olist |
| order_item_id | INTEGER | Item sequence number | No | Olist |
| product_id | STRING | Product identifier | No | Olist |
| seller_id | STRING | Seller identifier | No | Olist |
| shipping_limit_date | TIMESTAMP | Seller must ship by | Yes | Olist |
| price | DOUBLE | Item price (R$) | Yes | Olist |
| freight_value | DOUBLE | Shipping cost (R$) | Yes | Olist |

**Business Rules**:
- Composite key: (order_id, order_item_id)
- Total item value = price + freight_value
- One order can have multiple items

---

### products_raw
Product catalog information.

| Column | Type | Description | Nullable | Source |
|--------|------|-------------|----------|--------|
| product_id | STRING | Unique product identifier | No | Olist |
| product_category_name | STRING | Category (Portuguese) | Yes | Olist |
| product_name_lenght | INTEGER | Product name length | Yes | Olist |
| product_description_lenght | INTEGER | Description length | Yes | Olist |
| product_photos_qty | INTEGER | Number of photos | Yes | Olist |
| product_weight_g | INTEGER | Weight in grams | Yes | Olist |
| product_length_cm | INTEGER | Length in cm | Yes | Olist |
| product_height_cm | INTEGER | Height in cm | Yes | Olist |
| product_width_cm | INTEGER | Width in cm | Yes | Olist |

**Business Rules**:
- Dimensions used for logistics calculations
- Weight affects shipping costs

---

## 🥈 SILVER LAYER

### dim_customers (SCD Type 2)
Customer dimension with historical tracking.

| Column | Type | Description | Business Logic |
|--------|------|-------------|----------------|
| customer_id | STRING | Natural key | From Bronze |
| customer_unique_id | STRING | Actual person ID | From Bronze |
| customer_city | STRING | Customer city | Cleansed, trimmed |
| customer_state | STRING | State name | Standardized |
| customer_state_code | STRING | 2-letter code | UPPER(TRIM()) |
| customer_location | STRING | "City, State" | Derived |
| data_quality_flag | STRING | VALID/INCOMPLETE | Data completeness check |
| **SCD Columns** | | | |
| effective_from | TIMESTAMP | Record valid from | SCD Type 2 |
| effective_to | TIMESTAMP | Record valid until | SCD Type 2 |
| is_current | BOOLEAN | Current version flag | SCD Type 2 |
| row_hash | STRING | Change detection hash | SHA-256 |

**SCD Logic**:
- Tracks changes to customer attributes over time
- is_current = TRUE for latest version
- effective_to = '9999-12-31' for current records

---

### fact_orders (Streaming)
Order-level facts, ingested via streaming.

| Column | Type | Description | Calculation |
|--------|------|-------------|-------------|
| order_key | STRING | Order identifier | From Bronze |
| customer_key | STRING | FK to dim_customers | From Bronze |
| order_date | TIMESTAMP | Purchase timestamp | From Bronze |
| order_status | STRING | Current status | From Bronze |
| days_to_delivery | INTEGER | Delivery duration | DATEDIFF(delivered, purchase) |
| delivery_vs_estimate_days | INTEGER | Early/late indicator | DATEDIFF(estimate, delivered) |
| is_delivered | BOOLEAN | Delivered flag | status = 'delivered' |
| is_late_delivery | BOOLEAN | Late delivery flag | delivered > estimate |
| processed_timestamp | TIMESTAMP | Processing time | CURRENT_TIMESTAMP() |

**Streaming Details**:
- Source: Bronze orders_raw (Delta table)
- Trigger: 30 seconds
- Checkpoint: /FileStore/checkpoints/fact_orders/

---

## 🥇 GOLD LAYER

### sales_by_date
Daily sales aggregations.

| Column | Type | Description | Aggregation |
|--------|------|-------------|-------------|
| sale_date | DATE | Transaction date | GROUP BY |
| total_revenue | DOUBLE | Total sales (R$) | SUM(price + freight) |
| total_product_revenue | DOUBLE | Product only (R$) | SUM(price) |
| total_freight_revenue | DOUBLE | Shipping only (R$) | SUM(freight) |
| total_orders | BIGINT | Number of orders | COUNT(DISTINCT order_id) |
| total_items | BIGINT | Items sold | COUNT(*) |
| unique_customers | BIGINT | Unique buyers | COUNT(DISTINCT customer_id) |
| avg_order_value | DOUBLE | AOV (R$) | revenue / orders |
| avg_delivery_days | DOUBLE | Avg delivery time | AVG(days_to_delivery) |
| on_time_delivery_rate | DOUBLE | % on-time | (delivered - late) / delivered |

**Refresh**: Daily via scheduled job

---

### customer_segments (RFM)
Customer segmentation using RFM analysis.

| Column | Type | Description | Calculation |
|--------|------|-------------|-------------|
| customer_key | STRING | Customer ID | GROUP BY |
| recency_days | INTEGER | Days since last purchase | DATEDIFF(current, last_order) |
| frequency | INTEGER | Number of orders | COUNT(DISTINCT order_id) |
| monetary | DOUBLE | Total spend (R$) | SUM(revenue) |
| recency_score | INTEGER | 1-5 scale | Bucketed |
| frequency_score | INTEGER | 1-5 scale | Bucketed |
| monetary_score | INTEGER | 1-5 scale | Bucketed |
| rfm_segment | STRING | Customer segment | Business rules |
| customer_lifetime_value | DOUBLE | CLV (R$) | Same as monetary |

**RFM Segments**:
- **Champions**: R≥4, F≥4, M≥4
- **Loyal Customers**: R≥3, F≥3, M≥3
- **At Risk**: R≤2, F≥3, M≥3
- **Lost**: R≤2, F≤2
- **New Customers**: R≥4, F≤2
- **Potential Loyalists**: R≥3, F≤2, M≥3

---

## 💼 BUSINESS LAYER

### dim_customer
Conformed customer dimension for BI.

| Column | Type | Description | Source |
|--------|------|-------------|--------|
| customer_key | STRING | PK | Silver dim_customers |
| customer_state | STRING | State name | Silver |
| customer_segment | STRING | RFM segment | Gold customer_segments |
| lifetime_value | DOUBLE | Total spend | Gold |
| recency_score | INTEGER | 1-5 | Gold |
| frequency_score | INTEGER | 1-5 | Gold |
| monetary_score | INTEGER | 1-5 | Gold |

---

### fact_sales
Denormalized sales fact table.

| Column | Type | Description | Grain |
|--------|------|-------------|-------|
| order_id | STRING | Order identifier | Order line item |
| order_item_id | INTEGER | Item sequence | Order line item |
| order_date_key | DATE | FK to dim_date | |
| customer_key | STRING | FK to dim_customer | |
| product_key | STRING | FK to dim_product | |
| seller_key | STRING | FK to dim_seller | |
| **Measures** | | | |
| product_revenue | DOUBLE | Item price (R$) | Additive |
| freight_value | DOUBLE | Shipping (R$) | Additive |
| total_revenue | DOUBLE | Total (R$) | Additive |
| order_item_quantity | INTEGER | Quantity | Additive (always 1) |
| days_to_delivery | INTEGER | Delivery days | Semi-additive |
| review_score | INTEGER | 1-5 rating | Non-additive |

**Grain**: One row per order line item

---

## 📊 Key Metrics Glossary

### Revenue Metrics

**Total Revenue**
```sql
SUM(product_revenue + freight_value)
```
Total sales including shipping.

**Average Order Value (AOV)**
```sql
SUM(total_revenue) / COUNT(DISTINCT order_id)
```
Average value per order.

**Revenue Growth Rate**
```sql
(Current Period Revenue - Previous Period Revenue) / Previous Period Revenue * 100
```

---

### Customer Metrics

**Customer Lifetime Value (CLV)**
```sql
SUM(total_revenue) per customer
```
Total historical spend per customer.

**Repeat Purchase Rate**
```sql
COUNT(DISTINCT customers with frequency > 1) / COUNT(DISTINCT customers) * 100
```

**Churn Rate**
```sql
COUNT(customers with recency > 365 days) / COUNT(total customers) * 100
```

---

### Operational Metrics

**On-Time Delivery Rate**
```sql
(COUNT(delivered orders) - COUNT(late deliveries)) / COUNT(delivered orders) * 100
```

**Average Delivery Time**
```sql
AVG(DATEDIFF(delivered_date, purchase_date))
```

**Net Promoter Score (NPS)**
```sql
(% Promoters - % Detractors)
where Promoters = review_score >= 4
      Detractors = review_score <= 2
```

---

## 🔒 Data Governance

### PII (Personally Identifiable Information)

**PII Fields**:
- customer_unique_id
- customer_zip_code_prefix (first 5 digits)

**Protection**:
- Column-level security applied
- Masked in non-production environments
- Access logged in audit tables

### Data Classification

| Layer | Classification | Retention | Access |
|-------|---------------|-----------|--------|
| Bronze | Confidential | 7 years | Data Engineers |
| Silver | Internal | 5 years | Data Engineers, Analysts |
| Gold | Internal | 3 years | All authenticated users |
| Business | Internal | 3 years | All authenticated users |

---

## 📝 Change Log

| Date | Version | Changes | Author |
|------|---------|---------|--------|
| 2024-12-18 | 1.0.0 | Initial data dictionary | Data Engineering Team |

---

## 📞 Support

For questions about data definitions:
- 📧 Email: data-team@company.com
- 💬 Slack: #data-engineering
- 📚 Wiki: [Internal Documentation](https://wiki.company.com/data)
