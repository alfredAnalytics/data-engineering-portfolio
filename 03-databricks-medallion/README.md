- [x] Bronze: load the permits file into a Delta table, with ingest time and source file columns
- [x] Silver: rename columns, convert dates, group statuses, flag odd rows, and run data checks
- [ ] Gold: summary tables for reporting
- [ ] Run on a schedule

## What I found when profiling the data

- No duplicate permit numbers, and no missing values in key columns.
- No impossible values: no zero or negative costs, and no permits issued before they were applied for.
- `totalsqft` is missing for 75% of permits. Only new buildings record it, and only about half of those do. Missing values are left blank, not set to 0, so averages stay correct.
- `permittypemapped` was dropped because it repeats `workclassgroup` exactly.
- 31 permits have an issued date but a status of "In Review". They're kept and flagged, not deleted.

## Silver checks (the notebook stops if any fail)

- Row count matches bronze
- One row per permit
- No missing permit numbers
- Every status maps to a group (new statuses go to "Unknown" and fail the check)
- No negative days from application to issue
