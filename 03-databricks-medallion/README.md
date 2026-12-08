# 03: Medallion pipeline on Databricks

Loads City of Calgary building permits into Databricks as bronze, silver and gold Delta tables.

**Status:** in progress

- [x] Bronze: load the permits file into a Delta table, with ingest time and source file columns
- [ ] Silver: clean, flag odd rows, add data checks
- [ ] Gold: summary tables for reporting
- [ ] Run on a schedule

Built with Databricks Free Edition, PySpark and Delta Lake.
