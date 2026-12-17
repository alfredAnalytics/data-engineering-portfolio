- [x] Bronze: fetch new permits from the City of Calgary API each run (watermark on issued date), land the raw JSON in a volume, and append it to a Delta table with every column as text
- [x] Silver: convert types (after checking no values are lost), keep the latest version of each permit, group statuses, flag odd rows, and run data checks
- [x] Gold: summary tables for reporting, checked against silver totals
- [x] Run daily as a Databricks job: bronze → silver → gold

## What I found when profiling the data

- No duplicate permit numbers, and no missing values in key columns.
- No impossible values: no zero or negative costs, and no permits issued before they were applied for.
- `totalsqft` is missing for 75% of permits. Only new buildings record it, and only about half of those do. Missing values are left blank, not set to 0, so averages stay correct.
- `permittypemapped` was dropped because it repeats `workclassgroup` exactly.
- 31 permits have an issued date but a status of "In Review". They're kept and flagged, not deleted.

## How bronze and silver work together

- Bronze is **append-only** and keeps the raw API response as it arrived, including all the columns silver doesn't use. Each run also saves the original JSON file, so every load can be traced back to its source.
- The fetch starts **on** the newest issued date already loaded, so permits added late to that day aren't missed. That means bronze can hold the same permit more than once.
- Silver keeps **one row per permit**: the most recently received copy (`QUALIFY ROW_NUMBER()` by ingest time). A status change between runs replaces the old row.
- Before converting types, silver checks that no filled-in value would turn NULL, so bad data can't be lost quietly.

## Silver checks (the notebook stops if any fail)

- Row count matches bronze
- One row per permit
- No missing permit numbers
- Every status maps to a group (new statuses go to "Unknown" and fail the check)
- No negative days from application to issue

## Gold tables

| Table | One row means | Answers |
|---|---|---|
| `gold.permits_monthly` | one issue month + work class + status group | How many permits each month, and how many finished |
| `gold.community_new_builds` | one community (new buildings only) | Where new housing is being built, and how long approvals take |

Both are checked against silver: the totals must match exactly (19,746 permits, 9,610 new buildings).

## What the data shows

- New housing comes from two kinds of places. Suburbs (Rangeview, Huxley) build many houses at about 1.5 units per permit, issued in about 25 days. Inner-city areas (Beltline, Downtown East Village) build a few apartment buildings at 75–300 units per permit, which take 4–7 months to approve.
- Manchester Industrial's 588 units from 2 permits looked odd, so I checked it against the detail: about $210,000 per unit, which fits a real apartment project.
- Permits are loaded by issued date, so some 2026 permits were applied for in 2025.

## Running as a job

The three notebooks run as one Lakeflow Job (`job.yml`). If a silver check fails, the job stops before gold, so reports keep the last good data. I tested this by breaking the status mapping on purpose: silver failed with `AssertionError: Unknown status`, gold was skipped, and after the fix a repair run re-ran only silver and gold.



## Version 2: Lakeflow Declarative Pipeline (current)

The pipeline now runs as a declarative pipeline (`v2-declarative/`). The notebook version above is kept for reference.

**Daily job:** `fetch` → `pipeline`
1. `01_fetch_permits.py` calls the City of Calgary API (watermark on issued date) and saves the raw JSON file to a volume.
2. `permits_declarative.sql` defines four tables, and Databricks works out the order from the queries:
   - `bronze_permits`: streaming table that loads only new JSON files (`read_files` = Auto Loader in SQL)
   - `silver_permits`: materialized view with types, one row per permit (`QUALIFY`) and status groups
   - `gold_permits_monthly` and `gold_community_new_builds`: summary tables

**Data quality with expectations on silver:**

| Rule | If broken |
|---|---|
| Permit number present | Stop the run |
| Issued on or after applied date | Drop the row |
| Known status | Keep the row, count it |
| Cost above zero (when filled in) | Keep the row, count it |

**Version 1 vs Version 2:**

| | Version 1 (notebooks) | Version 2 (declarative) |
|---|---|---|
| Code | 3 PySpark notebooks | 1 SQL file + a short fetch notebook |
| Order of tables | Set by hand in the job | Worked out from the queries |
| Loading new files | My own Auto Loader code and checkpoint | Handled by the streaming table |
| Data checks | `assert`: all or nothing | Expectations: stop, drop or warn, with results kept for every run |
| Unchanged tables | Rebuilt every run | Skipped ("No change") |

Checks after switching: the first run fetched 59 permits and bronze loaded exactly 59. Gold totals match silver (20,410 permits; 9,931 new buildings).
