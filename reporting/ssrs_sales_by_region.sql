-- SSRS dataset query (T-SQL, SQL Server / Azure SQL). Reference only: not executed in this repo's tests.
-- Report parameters: @StartDate (date), @EndDate (date), @Region (nvarchar; allow multi-value with an IN list or STRING_SPLIT).
-- Assumes the gold tables were copied to the reporting database as dbo.fact_sales, dbo.dim_customer, dbo.dim_product, dbo.dim_date
-- (for example with an Azure Data Factory copy activity from the lake, or read through Synapse serverless / a Databricks SQL connection).
SELECT c.region,
       p.category,
       d.[date]                         AS order_date,
       COUNT(DISTINCT f.order_id)       AS orders,
       SUM(f.quantity)                  AS units,
       CAST(SUM(f.revenue) AS DECIMAL(18,2)) AS revenue
FROM dbo.fact_sales f
JOIN dbo.dim_customer c ON c.customer_id = f.customer_id
JOIN dbo.dim_product  p ON p.product_id  = f.product_id
JOIN dbo.dim_date     d ON d.date_key    = f.date_key
WHERE f.counts_as_revenue = 1
  AND d.[date] BETWEEN @StartDate AND @EndDate
  AND (@Region = N'All' OR c.region = @Region)
GROUP BY c.region, p.category, d.[date]
ORDER BY d.[date], c.region, p.category;
