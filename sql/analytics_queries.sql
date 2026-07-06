-- ============================================================================
-- analytics_queries.sql — the business questions from the README, answered.
-- Run in the Databricks SQL editor (or point a dashboard / AI-BI Genie room here).
-- Every query reads only from governed Gold tables.
-- ============================================================================

USE CATALOG nordic_fashion;

-- Q1 [Merchandising] Top 10 trending categories by revenue, split by channel & country.
SELECT country, channel, category,
       revenue, units, margin_pct
FROM   gold.mart_product_trend
ORDER BY revenue DESC
LIMIT 10;

-- Q2 [CMO] Customer lifetime value by segment — where to spend marketing budget.
SELECT segment, customers, total_revenue, avg_clv, avg_order_value
FROM   gold.mart_customer_ltv
ORDER BY avg_clv DESC;

-- Q3 [Store ops] Online vs in-store: revenue share and discount dependency.
SELECT channel, orders, revenue, revenue_share_pct, avg_order_value, avg_discount
FROM   gold.mart_channel_performance
ORDER BY revenue DESC;

-- Q4 [Finance] Monthly revenue & margin trend (built live off the star schema).
SELECT d.year, d.month,
       ROUND(SUM(f.net_amount), 2)   AS revenue,
       ROUND(SUM(f.gross_profit), 2) AS gross_profit,
       ROUND(SUM(f.gross_profit) / SUM(f.net_amount) * 100, 1) AS margin_pct
FROM   gold.fact_sales f
JOIN   gold.dim_date d ON f.transaction_date = d.date
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- Q5 [Supply chain proxy] Best-selling products per country (demand signal).
SELECT country, style_name, category, units, revenue
FROM (
  SELECT s.country, p.style_name, p.category,
         SUM(f.quantity)   AS units,
         SUM(f.net_amount) AS revenue,
         ROW_NUMBER() OVER (PARTITION BY s.country ORDER BY SUM(f.quantity) DESC) AS rnk
  FROM   gold.fact_sales f
  JOIN   gold.dim_product p ON f.product_id = p.product_id
  JOIN   gold.dim_store   s ON f.store_id   = s.store_id
  GROUP BY s.country, p.style_name, p.category
)
WHERE rnk <= 3
ORDER BY country, units DESC;

-- Q6 [Sustainability] Revenue share of sustainable products by category.
SELECT p.category,
       ROUND(SUM(CASE WHEN p.sustainability_flag THEN f.net_amount ELSE 0 END)
             / SUM(f.net_amount) * 100, 1) AS sustainable_revenue_pct,
       ROUND(SUM(f.net_amount), 2)         AS total_revenue
FROM   gold.fact_sales f
JOIN   gold.dim_product p ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY sustainable_revenue_pct DESC;

-- Q7 [Data quality observability] How much did the Silver DQ layer catch?
SELECT
  (SELECT COUNT(*) FROM silver.sales)            AS clean_rows,
  (SELECT COUNT(*) FROM silver.sales_quarantine) AS quarantined_rows;
