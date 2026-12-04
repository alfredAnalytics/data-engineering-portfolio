
# Python Ingestion Pipeline

Python scripts that pull data from a public API, clean it and save it as Parquet. The project started with a small CSV-cleaning script and grew into an API ingestion job.

## Scripts

| Script | What it does |
|---|---|
| `fetch_permits.py` | Incrementally loads City of Calgary building permits from the Open Data API: the first run loads everything since a start date, later runs fetch only what's new and merge it into a Parquet file |
| `test_fetch_permits.py` | Automatic tests for the cleaning and merge steps (pytest) |
| `clean_units_pandas.py` | Cleans a messy CSV file with pandas: fixes types, skips bad rows, removes duplicates |
| `clean_units.py` | The same cleaning written with plain Python loops (first version, kept for comparison) |

## fetch_permits.py

**Source:** [City of Calgary Open Data, Building Permits](https://data.calgary.ca/resource/c2es-76ed.json) (public API, no key needed)

Each run:

1. **Finds the watermark:** reads the newest `issueddate` from the saved Parquet file. On the first run there's no file, so it starts from a fixed date (Jan 1, 2026).
2. **Extracts:** requests permits issued on or after that date, newest first, 5,000 rows per request, and keeps asking for the next page (`$offset`) until a page comes back empty.
3. **Transforms:** keeps 10 useful columns, converts numbers and dates from text to real types (bad values become blank, with a warning), and removes duplicate permit numbers.
4. **Merges and loads:** adds the new rows to the saved ones. If a permit is in both, the new version wins. The result is saved back to Parquet.

Example logs from two runs back to back (also saved to `pipeline.log`):

**First run** (no file yet, so a full load):

```
2026-12-03 22:32:50,273 | INFO | Got 4746 rows (total so far: 19746)
2026-12-03 22:32:51,221 | INFO | Rows before:        0
2026-12-03 22:32:51,222 | INFO | Rows fetched:       19746
2026-12-03 22:32:51,222 | INFO | Rows added:         19746
2026-12-03 22:32:51,222 | INFO | Rows after:         19746
2026-12-03 22:32:51,224 | INFO | Issued dates:       2026-01-01 to 2026-12-01
2026-12-03 22:32:51,225 | INFO | Run finished
```

**Second run** (fetches only from the watermark):

```
2026-12-03 22:36:57,280 | INFO | Run started
2026-12-03 22:36:57,431 | INFO | Existing file found, fetching from newest issued date: 2026-12-01
2026-12-03 22:36:58,063 | INFO | Got 108 rows (total so far: 108)
2026-12-03 22:36:58,490 | INFO | Rows before:        19746
2026-12-03 22:36:58,491 | INFO | Rows fetched:       108
2026-12-03 22:36:58,491 | INFO | Rows added:         0
2026-12-03 22:36:58,491 | INFO | Rows after:         19746
2026-12-03 22:36:58,492 | INFO | Issued dates:       2026-01-01 to 2026-12-01
2026-12-03 22:36:58,492 | INFO | Run finished
```

The second run made one request instead of four, added nothing, and left the total unchanged, so the load is safe to re-run.

A failed run logs `Run failed` at ERROR level with the full error, and no `Run finished` line.

### Design choices

- **Incremental load with a watermark:** each run only fetches permits issued on or after the newest date already saved, instead of the whole year.
- **Overlap on purpose:** the fetch starts *on* the watermark date (`>=`), not the day after, so permits the city adds later on that same day aren't missed. The merge removes the repeats.
- **Newest version wins:** the merge stacks old rows then new rows and keeps the last copy of each permit, so a status change (e.g. Issued → Completed) replaces the old row.
- **Handles "nothing new":** if the API returns no rows, the run logs it and finishes cleanly instead of crashing.
- **Filter at the source:** the date filter and sort run on the API server (`$where`, `$order`), so only the needed rows are downloaded.
- **Stable paging:** results are sorted by `issueddate` with `permitnum` as a tiebreaker. Without a tiebreaker, rows with the same date could shift between pages and be skipped or repeated.
- **Fail loudly on bad requests:** `raise_for_status()` stops the run on an HTTP error, and every request has a timeout.
- **Settings in one place:** the URL, page size and column lists are at the top of the script.
- **Parquet output:** keeps column types, is smaller than CSV, and is the file format under Delta Lake tables.
- **Duplicate check:** `permitnum` is treated as the unique key and checked on every run.
- **Logging instead of print:** every message has a time and a level, and goes to both the terminal and `pipeline.log`, so there's a history of every run. Each run is marked with `Run started` and `Run finished`.
- **Bad values are flagged, not hidden:** if a number or date can't be converted, the value becomes blank and a WARNING says how many were affected. The run continues.
- **Failures are logged and still fail:** any error is written to the log with the full details, then raised again, so a scheduler sees the run as failed.

## Tests

`test_fetch_permits.py` checks the cleaning and merge steps on small, made-up data, without calling the API:

| Test | Checks that |
|---|---|
| `test_removes_duplicate_permits` | a repeated permit number is kept only once |
| `test_bad_cost_becomes_blank_and_good_cost_becomes_number` | a text cost like `N/A` becomes blank, and a valid cost becomes a number |
| `test_dates_are_converted_to_real_dates` | date columns become real dates, not text |
| `test_keeps_only_selected_columns` | columns the API sends but we don't need are dropped |
| `test_merge_keeps_new_version_and_adds_new_permits` | merging adds brand new permits, and a permit in both keeps the new version |

Run them with:

```
pytest
```

## clean_units_pandas.py and clean_units.py

Both read `units_raw.csv` (a small, made-up file with a duplicate, a text value and a blank value), then:

1. convert `market_rent` to a number, skipping rows that can't be converted, with a warning for each
2. keep only the first row for each `unit_id`
3. write `units_clean.csv` and print a summary (rows read, skipped, removed, written)

The two versions give the same result, which shows the same steps done with loops and with whole-table pandas operations.

## How to run

```
pip install -r requirements.txt
python fetch_permits.py
python clean_units_pandas.py
pytest
```

`requirements.txt` is at the top of the repo. Run the scripts from this folder.

## Next steps

- [x] Pull data from a public API (City of Calgary Open Data)
- [x] Use pandas for cleaning
- [x] Save output as Parquet
- [x] Replace `print` with proper logging
- [x] Add tests with pytest
- [x] Load only new permits on each run (incremental load) instead of the whole year
- [x] Keep the latest version of a permit when it appears again
- [ ] Also pick up changes to older permits (e.g. a January permit marked Completed in December). The watermark is based on `issueddate`, so those aren't re-fetched. A "last updated" column from the source would fix this.
- [ ] Run on a schedule
