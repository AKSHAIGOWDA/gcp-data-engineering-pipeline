-- BigQuery Standard SQL transformation for analytics.daily_revenue_summary
CREATE OR REPLACE TABLE `analytics.daily_revenue_summary`
PARTITION BY order_date
CLUSTER BY region AS
SELECT
  DATE(order_date) AS order_date,
  region,
  COUNT(DISTINCT order_id) AS order_count,
  ROUND(SUM(amount_usd), 2) AS total_revenue_usd,
  CURRENT_TIMESTAMP() AS transformed_at
FROM `analytics.fact_orders`
WHERE status != 'CANCELLED'
GROUP BY 1, 2;
