-- Databricks SQL (Unity Catalog / Hive metastore) or Snowflake. Reference only: not executed in this repo's tests.
-- Assumes the gold Delta tables are registered as gold.fact_sales, gold.dim_customer, gold.dim_product, gold.dim_date.
-- Registering the Delta folders on Databricks:  CREATE TABLE gold.fact_sales USING DELTA LOCATION 'abfss://lake@<account>.dfs.core.windows.net/gold/fact_sales';

CREATE OR REPLACE VIEW gold.v_sales_by_region_category AS
SELECT c.region,
       p.category,
       COUNT(DISTINCT f.order_id)  AS orders,
       SUM(f.quantity)             AS units,
       ROUND(SUM(f.revenue), 2)    AS revenue
FROM gold.fact_sales f
JOIN gold.dim_customer c ON c.customer_id = f.customer_id
JOIN gold.dim_product  p ON p.product_id  = f.product_id
WHERE f.counts_as_revenue                    -- cancelled orders are excluded from revenue
GROUP BY c.region, p.category;

CREATE OR REPLACE VIEW gold.v_daily_revenue AS
SELECT d.date, d.is_weekend, ROUND(SUM(f.revenue), 2) AS revenue, COUNT(DISTINCT f.order_id) AS orders
FROM gold.fact_sales f
JOIN gold.dim_date d ON d.date_key = f.date_key
WHERE f.counts_as_revenue
GROUP BY d.date, d.is_weekend;
