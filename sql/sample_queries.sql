-- Example SQL queries that you would run on the gold Delta tables
-- in Databricks SQL or a BI tool.

-- 1. Total revenue by country
SELECT
  country,
  SUM(revenue) AS total_revenue
FROM delta.`s3://your-bucket/lakehouse/gold/sales_by_day`
GROUP BY country
ORDER BY total_revenue DESC;

-- 2. Revenue trend by day
SELECT
  order_day,
  SUM(revenue) AS total_revenue
FROM delta.`s3://your-bucket/lakehouse/gold/sales_by_day`
GROUP BY order_day
ORDER BY order_day;

-- 3. Top 10 products by revenue
SELECT
  product_id,
  product_name,
  category,
  revenue
FROM delta.`s3://your-bucket/lakehouse/gold/top_products`
ORDER BY revenue DESC
LIMIT 10;
