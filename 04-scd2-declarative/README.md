# 04: SCD Type 2 with a declarative pipeline

Keeps the full status history of every City of Calgary building permit issued in 2026, using **AUTO CDC** in a Lakeflow Declarative Pipeline. It's the same pattern as the hand-written SCD2 load in [Project 01](../01-sql-scd2-load/), but the platform does the close-old-row and add-new-row work.

The code is part of the Project 03 pipeline:
- [`permits_declarative.sql`](../03-databricks-medallion/v2-declarative/permits_declarative.sql): the `permit_changes` view and the `silver_permits_history` table
- [`01_fetch_permits.py`](../03-databricks-medallion/v2-declarative/01_fetch_permits.py): fetches permits changed since the last run

## Why this was needed

The fetch used to ask for permits **issued** since the last run. A permit issued in March that became Completed in December was never fetched again, so its new status was missed.

I measured it before changing anything: of 692 permits that changed in two days, **561 (81%) were older permits** the fetch couldn't see.

**The fix:** the city's API has a hidden "last updated" column (`:updated_at`). The fetch now asks for permits **changed** since the last run. Only about 0.2% of permits change each day, so the daily fetch stays small.

## How the history works

| Setting | Value | Meaning |
|---|---|---|
| `KEYS` | `permitnum` | One history per permit |
| `SEQUENCE BY` | `fetched_at` (taken from the file name) | The copy fetched later is newer. Each fetch has its own time, so there are no ties. |
| `STORED AS` | `SCD TYPE 2` | Keep history: close the old row, add a new one |
| `TRACK HISTORY ON` | `statuscurrent` | Only a status change creates a new version. Re-fetching an unchanged permit adds nothing. |

`__START_AT` and `__END_AT` are the effective dates. `__END_AT IS NULL` marks the current row.

## Checks

- One current row per permit, and the current count matches silver
- The current status in the history matches silver for every permit
- No row ends before it starts
- Re-running the job adds no new versions when nothing changed

## What the history showed

The catch-up run found **460 status changes** the old fetch had missed:

| From | To | Permits |
|---|---|---|
| Issued Permit | Completed | 309 |
| Pre Backfill Phase | Completed | 106 |
| Pre Board Phase | Completed | 34 |
| Issued Permit | Cancelled | 4 |
| Others | | 7 |

Two permits went from **Pre Backfill Phase back to In Review**. This explains the "In Review" permits that silver flags: permits can go back to review after being issued, so they're real data, not errors.

## Limitations

- **History starts when collection started** (Dec 9, 2026). Changes before then aren't known.
- **Dates are when the change was fetched**, not the exact moment the city made it. The city publishes changes in one daily batch, so the gap is at most a day.
- **Times are in UTC.**
- Only permits **issued** in 2026 are followed. Applications not yet issued are picked up on the day they're issued.
