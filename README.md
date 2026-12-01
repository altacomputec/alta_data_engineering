# alta_data_engineering

Data engineering assets from the Databricks workspace.

## Contents

- `retail_sales_pipeline/` — Retail sales medallion pipeline (Spark Declarative Pipelines)
  - `transformations/bronze/` — raw ingestion from the `retail_sales_source_data` volume
  - `transformations/silver/` — cleaned, typed, deduplicated tables
  - `transformations/gold/` — BI-ready fact and aggregate tables
- `retail_sales_pipeline/dashboards/` — AI/BI (Lakeview) dashboard definition powering the Retail Sales Dashboard
