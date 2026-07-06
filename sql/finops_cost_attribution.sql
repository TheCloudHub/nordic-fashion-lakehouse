-- FinOps cost attribution — run in the Databricks SQL editor after the pipeline runs.
-- Uses system.billing.usage (available on trial and paid tiers).
-- Screenshot the output for the interview — it's your "measurable outcomes" proof point.

-- 1. Total DBU spend by SKU for this workspace today
SELECT
  sku_name,
  usage_unit,
  ROUND(SUM(usage_quantity), 4) AS total_dbus,
  ROUND(SUM(usage_quantity * list_prices.default_unit_price), 2) AS estimated_usd
FROM system.billing.usage
LEFT JOIN system.billing.list_prices
  ON usage.sku_name = list_prices.sku_name
  AND usage.usage_start_time BETWEEN list_prices.price_start_time
      AND COALESCE(list_prices.price_end_time, CURRENT_TIMESTAMP())
WHERE DATE(usage_start_time) = CURRENT_DATE()
GROUP BY sku_name, usage_unit
ORDER BY estimated_usd DESC;

-- 2. Spend breakdown by job/pipeline run — tie cost to the medallion pipeline
SELECT
  usage_metadata.job_name,
  usage_metadata.run_name,
  sku_name,
  ROUND(SUM(usage_quantity), 4)  AS dbus,
  ROUND(SUM(usage_quantity * list_prices.default_unit_price), 2) AS estimated_usd
FROM system.billing.usage
LEFT JOIN system.billing.list_prices
  ON usage.sku_name = list_prices.sku_name
  AND usage.usage_start_time BETWEEN list_prices.price_start_time
      AND COALESCE(list_prices.price_end_time, CURRENT_TIMESTAMP())
WHERE DATE(usage_start_time) >= CURRENT_DATE() - 7
  AND usage_metadata.job_name IS NOT NULL
GROUP BY usage_metadata.job_name, usage_metadata.run_name, sku_name
ORDER BY estimated_usd DESC;

-- 3. Serverless SQL warehouse cost (analytics queries + dashboard)
SELECT
  DATE(usage_start_time) AS day,
  sku_name,
  ROUND(SUM(usage_quantity), 4)  AS dbus,
  ROUND(SUM(usage_quantity * list_prices.default_unit_price), 2) AS estimated_usd
FROM system.billing.usage
LEFT JOIN system.billing.list_prices
  ON usage.sku_name = list_prices.sku_name
  AND usage.usage_start_time BETWEEN list_prices.price_start_time
      AND COALESCE(list_prices.price_end_time, CURRENT_TIMESTAMP())
WHERE sku_name LIKE '%SERVERLESS_SQL%'
  AND DATE(usage_start_time) >= CURRENT_DATE() - 7
GROUP BY day, sku_name
ORDER BY day DESC;

-- 4. Cumulative spend vs $400 budget (the FinOps guardrail story)
SELECT
  ROUND(SUM(usage_quantity * list_prices.default_unit_price), 2) AS total_spent_usd,
  400.00                                                          AS budget_usd,
  ROUND(400.00 - SUM(usage_quantity * list_prices.default_unit_price), 2) AS remaining_usd,
  ROUND(SUM(usage_quantity * list_prices.default_unit_price) / 400.00 * 100, 1) AS pct_consumed
FROM system.billing.usage
LEFT JOIN system.billing.list_prices
  ON usage.sku_name = list_prices.sku_name
  AND usage.usage_start_time BETWEEN list_prices.price_start_time
      AND COALESCE(list_prices.price_end_time, CURRENT_TIMESTAMP());
