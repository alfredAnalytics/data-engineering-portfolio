
# Data Engineering Portfolio

I'm a BI developer and data analyst (SQL Server, Qlik Sense) moving into data engineering. This repo holds hands-on projects that build from SQL fundamentals to production-style pipelines on Databricks.

**Focus:** SQL · Python · PySpark · Databricks (Delta Lake, Lakeflow) · Azure

## Projects

| # | Project | What it shows | Tools | Status |
|---|---|---|---|---|
| 01 | [SCD Type 2 load](01-sql-scd2-load/) | Keeping history in a dimension, idempotent loads, data quality checks | T-SQL, stored procedures | ✅ Done |
| 02 | [Python ingestion](02-python-ingestion/) | Pulling all Calgary building permits from a public API with paging, fixing types, deduping, saving Parquet, with logging and automated tests. Next: incremental loads | Python, pandas, requests, Parquet, logging, pytest | 🚧 In progress |
| 03 | Medallion pipeline on Databricks | Bronze → silver → gold with Delta tables, MERGE, a scheduled job | PySpark, Spark SQL, Delta Lake, Lakeflow Jobs | ⏳ Planned |
| 04 | Incremental ingestion + data quality | Loading only new files, built-in data quality rules, SCD2 handled by the pipeline | Auto Loader, Lakeflow Declarative Pipelines | ⏳ Planned |
| 05 | CI/CD for the pipeline | Pipeline code deployed from Git, automated tests on every change | Databricks Asset Bundles, GitHub Actions | ⏳ Planned |
| 06 | End-to-end: pipeline to dashboard | Gold tables feeding a dashboard, combining data engineering with BI | Databricks, BI tool | ⏳ Planned |

## Data

All projects use public or made-up data. No employer data is used.

## Certifications

- Databricks Certified Data Engineer Associate (in progress)
