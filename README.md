
# Data Engineering Portfolio

I'm a BI developer and data analyst (SQL Server, Qlik Sense) moving into data engineering. This repo holds hands-on projects that build from SQL fundamentals to production-style pipelines on Databricks.

**Focus:** SQL · Python · PySpark · Databricks (Delta Lake, Lakeflow) · Azure

## Projects

| # | Project | What it shows | Tools | Status |
|---|---|---|---|---|
| 01 | [SCD Type 2 load](01-sql-scd2-load/) | Keeping history in a dimension, idempotent loads, data quality checks | T-SQL, stored procedures | ✅ Done |
| 02 | [Python ingestion](02-python-ingestion/) | Incremental load of Calgary building permits from a public API: watermark, paging, type fixes, merge where the newest version wins, Parquet output, logging and automated tests | Python, pandas, requests, Parquet, logging, pytest | ✅ Done |
| 03 | [Medallion pipeline on Databricks](03-databricks-medallion/) | Daily pipeline for Calgary building permits, built two ways: PySpark notebooks with Auto Loader and assert checks, then a Lakeflow Declarative Pipeline in SQL with streaming tables, materialized views and expectations. Scheduled as a Databricks job. | PySpark, Delta Lake, Auto Loader, Lakeflow Declarative Pipelines, Lakeflow Jobs | ✅ Done |
| 04 | [SCD Type 2 with a declarative pipeline](04-scd2-declarative/) | Full status history of every 2026 permit, kept automatically with AUTO CDC. Switched the fetch to the source's "last updated" column after measuring that 81% of status changes were being missed. | Lakeflow Declarative Pipelines (AUTO CDC), Socrata API | ✅ Done |
| 05 | CI/CD for the pipeline | Pipeline code deployed from Git, automated tests on every change | Databricks Asset Bundles, GitHub Actions | ⏳ Planned |
| 06 | End-to-end: pipeline to dashboard | Gold tables feeding a dashboard, combining data engineering with BI | Databricks, BI tool | ⏳ Planned |

## Reference notes

- [T-SQL → Spark SQL cheat sheet](docs/tsql-to-sparksql.md): the differences that matter when moving SQL Server code to Databricks

## Data

All projects use public or made-up data. No employer data is used.

## Certifications

- Databricks Certified Data Engineer Associate (in progress)
