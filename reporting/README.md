# Reporting layer (reference, not executed by tests or CI)

These files show how the **gold** tables are consumed by BI tools. The numbers they would produce are the same as the
"report query" in the demo output (section 6), which is computed from the same gold tables in Python.

| File | Tool | What it is |
|---|---|---|
| `databricks_sales_views.sql` | Databricks SQL / Snowflake | semantic views over the gold tables (revenue by region and category, daily trend) |
| `ssrs_sales_by_region.sql` | SSRS (SQL Server / Azure SQL) | a parameterised dataset query (`@StartDate`, `@EndDate`, `@Region`) for a paginated report |
| `powerbi_measures.dax` | Power BI | model relationships and DAX measures for the star schema |
