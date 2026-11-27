# SCD Type 2 Load in SQL Server

A Slowly Changing Dimension (SCD) Type 2 load written in T-SQL. It keeps the full history of a unit's attributes (unit type and market rent). Instead of overwriting old values, it closes the old row and adds a new one.

Sample data is made up for practice.

## What it does

Every day, new unit data lands in a staging table. The load procedure runs once per day:

1. **Step 0: prepare.** Take only that day's rows from staging and remove exact duplicates.
2. **Step 1: close.** For any unit whose type or rent changed, end its current row (set `effective_to` to the load date and `is_current` to 0).
3. **Step 2: insert.** Add a new current row for every unit that has no current row. That covers both units that just changed and brand new units.

Steps 1 and 2 run inside a transaction, so a failed run is fully rolled back.

## Example result

| unit_id | market_rent | effective_from | effective_to | is_current |
|---|---|---|---|---|
| 101 | 1500 | 2026-12-01 | 9999-12-31 | 1 |
| 102 | 1450 | 2026-12-01 | 2026-12-02 | 0 |
| 102 | 1500 | 2026-12-02 | 9999-12-31 | 1 |
| 201 | 1250 | 2026-12-02 | 2026-12-03 | 0 |
| 201 | 1300 | 2026-12-03 | 9999-12-31 | 1 |

## Design choices

- **Surrogate key (`unit_key`):** each version of a unit gets its own key. The business key (`unit_id`) stays the same across versions.
- **Open end date `9999-12-31`:** marks the version that is still true.
- **`is_current` flag:** makes "current values" a simple filter.
- **Date ranges:** a row is valid from `effective_from` (inclusive) to `effective_to` (exclusive). Point-in-time lookups use `effective_from <= date AND effective_to > date`.
- **Idempotent:** running the same day twice changes nothing.
- **Dedupe before load:** duplicate rows in staging are removed first, so a unit never gets two current rows.

## Data quality checks

The script ends with checks that should return no rows:

- Each unit has exactly one current row.
- No gaps or overlaps between a unit's versions.

## How to run

1. Run the script in SQL Server (or SQL Server on dbfiddle.uk).
2. It creates the tables and sample data, creates the procedure, loads three days, re-runs day 3, and runs the checks.

To load a single day:

```sql
EXEC dbo.load_dim_unit_scd2 @load_date = '2026-12-03';
```

Days must be loaded in date order. Each day builds on the history from the day before.

## Known limitations / next steps

- The change check uses `<>`, which doesn't detect a change to or from `NULL`. A future version could compare with a row hash (`HASHBYTES`) or `EXCEPT`.
- Units missing from staging are left as they are (no soft delete). This assumes an incremental source.
- Next: rebuild the same load in Databricks with Delta Lake `MERGE INTO`.
