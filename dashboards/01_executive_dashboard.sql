-- ============================================================================
-- EXECUTIVE DASHBOARD
-- ============================================================================
-- Purpose: High-level KPIs and trends for executives and stakeholders
-- Refresh: Real-time from Business layer
-- Owner: Data Engineering Team

-- Set catalog and schema
USE CATALOG ecommerce_lakehouse;
USE SCHEMA business;

-- ============================================================================
-- 1. KPI CARDS - Overall Performance
-- ============================================================================

-- Total Revenue (All Time)
SELECT 
  'Total Revenue' AS metric,
  CONCAT('R$ ', FORMAT_NUMBER(SUM(total_revenue), 2)) AS value,
  CONCAT('+', FORMAT_NUMBER(
    (SUM(CASE WHEN order_year = YEAR(CURRENT_DATE()) THEN total_revenue ELSE 0 END) - 
     SUM(CASE WHEN order_year = YEAR(CURRENT_DATE()) - 1 THEN total_revenue ELSE 0 END)) /
    SUM(CASE WHEN order_year = YEAR(CURRENT_DATE()) - 1 THEN total_revenue ELSE 0 END) * 100, 1
  ), '% YoY') AS trend
FROM fact_sales;

-- Total Orders
SELECT 
  'Total Orders' AS metric,
  FORMAT_NUMBER(COUNT(DISTINCT order_id), 0) AS value,
  CONCAT('+', FORMAT_NUMBER(
    (COUNT(DISTINCT CASE WHEN order_year = YEAR(CURRENT_DATE()) THEN order_id END) - 
     COUNT(DISTINCT CASE WHEN order_year = YEAR(CURRENT_DATE()) - 1 THEN order_id END)) * 100.0 /
    COUNT(DISTINCT CASE WHEN order_year = YEAR(CURRENT_DATE()) - 1 THEN order_id END), 1
  ), '% YoY') AS trend
FROM fact_sales;

-- Average Order Value
SELECT 
  'Avg Order Value' AS metric,
  CONCAT('R$ ', FORMAT_NUMBER(AVG(total_revenue), 2)) AS value,
  CONCAT(
    CASE 
      WHEN AVG(CASE WHEN order_year = YEAR(CURRENT_DATE()) THEN total_revenue END) > 
           AVG(CASE WHEN order_year = YEAR(CURRENT_DATE()) - 1 THEN total_revenue END)
      THEN '+'
      ELSE ''
    END,
    FORMAT_NUMBER(
      (AVG(CASE WHEN order_year = YEAR(CURRENT_DATE()) THEN total_revenue END) - 
       AVG(CASE WHEN order_year = YEAR(CURRENT_DATE()) - 1 THEN total_revenue END)) * 100.0 /
      AVG(CASE WHEN order_year = YEAR(CURRENT_DATE()) - 1 THEN total_revenue END), 1
    ), '% YoY'
  ) AS trend
FROM fact_sales;

-- Customer Satisfaction (NPS)
SELECT 
  'Customer Satisfaction' AS metric,
  CONCAT(FORMAT_NUMBER(AVG(review_score), 2), ' / 5.0') AS value,
  CONCAT(
    FORMAT_NUMBER(
      SUM(CASE WHEN review_score >= 4 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1
    ), '% Positive'
  ) AS trend
FROM fact_sales
WHERE review_score IS NOT NULL;

-- ============================================================================
-- 2. REVENUE TREND - Daily/Monthly/Yearly
-- ============================================================================

-- Monthly Revenue Trend (Last 12 Months)
SELECT 
  d.year_month,
  d.month_name,
  d.year,
  SUM(f.total_revenue) AS total_revenue,
  COUNT(DISTINCT f.order_id) AS total_orders,
  AVG(f.total_revenue) AS avg_order_value,
  SUM(f.total_revenue) - LAG(SUM(f.total_revenue)) 
    OVER (ORDER BY d.year, d.month) AS revenue_change,
  (SUM(f.total_revenue) - LAG(SUM(f.total_revenue)) 
    OVER (ORDER BY d.year, d.month)) * 100.0 / 
    LAG(SUM(f.total_revenue)) OVER (ORDER BY d.year, d.month) AS revenue_growth_pct
FROM fact_sales f
JOIN dim_date d ON f.order_date_key = d.date_key
WHERE d.date >= DATE_SUB(CURRENT_DATE(), 365)
GROUP BY d.year_month, d.month_name, d.year, d.month
ORDER BY d.year, d.month;

-- Daily Revenue Trend (Last 30 Days)
SELECT 
  d.date AS sale_date,
  d.day_name,
  d.is_weekend,
  SUM(f.total_revenue) AS daily_revenue,
  COUNT(DISTINCT f.order_id) AS daily_orders,
  AVG(f.total_revenue) AS avg_order_value,
  SUM(SUM(f.total_revenue)) OVER (
    ORDER BY d.date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
  ) / 7 AS revenue_7day_ma
FROM fact_sales f
JOIN dim_date d ON f.order_date_key = d.date_key
WHERE d.date >= DATE_SUB(CURRENT_DATE(), 30)
GROUP BY d.date, d.day_name, d.is_weekend
ORDER BY d.date;

-- ============================================================================
-- 3. TOP PRODUCTS
-- ============================================================================

-- Top 10 Products by Revenue
SELECT 
  p.product_category,
  COUNT(DISTINCT f.order_id) AS orders,
  SUM(f.order_item_quantity) AS units_sold,
  SUM(f.total_revenue) AS total_revenue,
  AVG(f.review_score) AS avg_rating,
  p.product_performance_tier
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
WHERE f.order_date >= DATE_SUB(CURRENT_DATE(), 90)  -- Last 90 days
GROUP BY p.product_category, p.product_performance_tier
ORDER BY total_revenue DESC
LIMIT 10;

-- ============================================================================
-- 4. CUSTOMER SEGMENTS
-- ============================================================================

-- Revenue by Customer Segment
SELECT 
  c.customer_segment,
  COUNT(DISTINCT f.customer_key) AS customer_count,
  COUNT(DISTINCT f.order_id) AS total_orders,
  SUM(f.total_revenue) AS total_revenue,
  AVG(f.total_revenue) AS avg_order_value,
  AVG(c.lifetime_value) AS avg_lifetime_value,
  AVG(c.purchase_frequency) AS avg_frequency
FROM fact_sales f
JOIN dim_customer c ON f.customer_key = c.customer_key
GROUP BY c.customer_segment
ORDER BY total_revenue DESC;

-- ============================================================================
-- 5. GEOGRAPHIC DISTRIBUTION
-- ============================================================================

-- Revenue by State (Top 10)
SELECT 
  c.customer_state,
  COUNT(DISTINCT f.customer_key) AS customers,
  COUNT(DISTINCT f.order_id) AS orders,
  SUM(f.total_revenue) AS total_revenue,
  AVG(f.total_revenue) AS avg_order_value,
  SUM(f.total_revenue) * 100.0 / SUM(SUM(f.total_revenue)) OVER () AS revenue_share_pct
FROM fact_sales f
JOIN dim_customer c ON f.customer_key = c.customer_key
GROUP BY c.customer_state
ORDER BY total_revenue DESC
LIMIT 10;

-- Revenue by Seller Region
SELECT 
  s.seller_region,
  COUNT(DISTINCT s.seller_key) AS seller_count,
  COUNT(DISTINCT f.order_id) AS orders,
  SUM(f.total_revenue) AS total_revenue,
  AVG(f.days_to_delivery) AS avg_delivery_days,
  SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END) * 100.0 / 
    COUNT(*) AS late_delivery_rate
FROM fact_sales f
JOIN dim_seller s ON f.seller_key = s.seller_key
GROUP BY s.seller_region
ORDER BY total_revenue DESC;

-- ============================================================================
-- 6. DELIVERY PERFORMANCE
-- ============================================================================

-- Delivery Metrics
SELECT 
  d.year_month,
  COUNT(*) AS total_deliveries,
  AVG(f.days_to_delivery) AS avg_delivery_days,
  PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY f.days_to_delivery) AS median_delivery_days,
  SUM(CASE WHEN f.is_delivered THEN 1 ELSE 0 END) * 100.0 / 
    COUNT(*) AS delivery_rate,
  SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END) * 100.0 / 
    COUNT(*) AS late_delivery_rate,
  SUM(CASE WHEN f.days_to_delivery <= 7 THEN 1 ELSE 0 END) * 100.0 / 
    COUNT(*) AS fast_delivery_rate
FROM fact_sales f
JOIN dim_date d ON f.order_date_key = d.date_key
WHERE f.is_delivered = TRUE
  AND d.date >= DATE_SUB(CURRENT_DATE(), 180)
GROUP BY d.year_month
ORDER BY d.year_month;

-- ============================================================================
-- 7. PAYMENT ANALYSIS
-- ============================================================================

-- Revenue by Payment Type
SELECT 
  f.payment_type,
  COUNT(DISTINCT f.order_id) AS orders,
  SUM(f.total_revenue) AS total_revenue,
  AVG(f.total_revenue) AS avg_order_value,
  AVG(f.payment_installments) AS avg_installments,
  SUM(f.total_revenue) * 100.0 / SUM(SUM(f.total_revenue)) OVER () AS revenue_share_pct
FROM fact_sales f
GROUP BY f.payment_type
ORDER BY total_revenue DESC;

-- ============================================================================
-- 8. REVIEW SENTIMENT
-- ============================================================================

-- Review Score Distribution
SELECT 
  f.review_score,
  COUNT(*) AS review_count,
  COUNT(*) * 100.0 / SUM(COUNT(*)) OVER () AS review_pct,
  f.review_sentiment,
  AVG(f.total_revenue) AS avg_order_value
FROM fact_sales f
WHERE f.review_score IS NOT NULL
GROUP BY f.review_score, f.review_sentiment
ORDER BY f.review_score DESC;

-- Sentiment Trend Over Time
SELECT 
  d.year_month,
  AVG(f.review_score) AS avg_score,
  SUM(CASE WHEN f.review_sentiment = 'Positive' THEN 1 ELSE 0 END) * 100.0 / 
    COUNT(*) AS positive_pct,
  SUM(CASE WHEN f.review_sentiment = 'Neutral' THEN 1 ELSE 0 END) * 100.0 / 
    COUNT(*) AS neutral_pct,
  SUM(CASE WHEN f.review_sentiment = 'Negative' THEN 1 ELSE 0 END) * 100.0 / 
    COUNT(*) AS negative_pct
FROM fact_sales f
JOIN dim_date d ON f.order_date_key = d.date_key
WHERE f.review_score IS NOT NULL
  AND d.date >= DATE_SUB(CURRENT_DATE(), 180)
GROUP BY d.year_month
ORDER BY d.year_month;

-- ============================================================================
-- 9. COHORT ANALYSIS
-- ============================================================================

-- Monthly Cohort Revenue
WITH first_purchase AS (
  SELECT 
    customer_key,
    MIN(DATE_TRUNC('month', order_date)) AS cohort_month
  FROM fact_sales
  GROUP BY customer_key
)
SELECT 
  DATE_FORMAT(fp.cohort_month, 'yyyy-MM') AS cohort,
  DATE_FORMAT(f.order_date, 'yyyy-MM') AS order_month,
  MONTHS_BETWEEN(f.order_date, fp.cohort_month) AS months_since_first,
  COUNT(DISTINCT f.customer_key) AS active_customers,
  SUM(f.total_revenue) AS cohort_revenue
FROM fact_sales f
JOIN first_purchase fp ON f.customer_key = fp.customer_key
WHERE fp.cohort_month >= DATE_SUB(CURRENT_DATE(), 365)
GROUP BY fp.cohort_month, DATE_TRUNC('month', f.order_date)
ORDER BY cohort, order_month;

-- ============================================================================
-- 10. BUSINESS HEALTH SCORECARD
-- ============================================================================

-- Overall Business Health Metrics
SELECT 
  'Revenue Growth' AS metric,
  CONCAT(
    FORMAT_NUMBER(
      (SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END) -
       SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 60) 
                 AND d.date < DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END)) * 100.0 /
      SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 60) 
               AND d.date < DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END), 1
    ), '%'
  ) AS value,
  CASE 
    WHEN (SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END) -
          SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 60) 
                    AND d.date < DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END)) * 100.0 /
         SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 60) 
                  AND d.date < DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END) > 10
    THEN '🟢 Excellent'
    WHEN (SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END) -
          SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 60) 
                    AND d.date < DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END)) * 100.0 /
         SUM(CASE WHEN d.date >= DATE_SUB(CURRENT_DATE(), 60) 
                  AND d.date < DATE_SUB(CURRENT_DATE(), 30) THEN f.total_revenue ELSE 0 END) > 0
    THEN '🟡 Good'
    ELSE '🔴 Needs Attention'
  END AS status
FROM fact_sales f
JOIN dim_date d ON f.order_date_key = d.date_key

UNION ALL

SELECT 
  'Customer Satisfaction' AS metric,
  CONCAT(FORMAT_NUMBER(AVG(f.review_score), 2), ' / 5.0') AS value,
  CASE 
    WHEN AVG(f.review_score) >= 4.0 THEN '🟢 Excellent'
    WHEN AVG(f.review_score) >= 3.5 THEN '🟡 Good'
    ELSE '🔴 Needs Attention'
  END AS status
FROM fact_sales f
WHERE f.review_score IS NOT NULL

UNION ALL

SELECT 
  'On-Time Delivery' AS metric,
  CONCAT(
    FORMAT_NUMBER(
      (COUNT(*) - SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)) * 100.0 / COUNT(*), 1
    ), '%'
  ) AS value,
  CASE 
    WHEN (COUNT(*) - SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)) * 100.0 / COUNT(*) >= 90
    THEN '🟢 Excellent'
    WHEN (COUNT(*) - SUM(CASE WHEN f.is_late_delivery THEN 1 ELSE 0 END)) * 100.0 / COUNT(*) >= 80
    THEN '🟡 Good'
    ELSE '🔴 Needs Attention'
  END AS status
FROM fact_sales f
WHERE f.is_delivered = TRUE;
