
# Python Ingestion Pipeline

Python scripts that pull data from a public API, clean it and save it as Parquet. The project started with a small CSV-cleaning script and grew into an API ingestion job.

## Scripts

| Script | What it does |
|---|---|
| `fetch_permits.py` | Pulls all City of Calgary building permits issued since a given date from the Open Data API, cleans them and saves a Parquet file |
| `clean_units_pandas.py` | Cleans a messy CSV file with pandas: fixes types, skips bad rows, removes duplicates |
| `clean_units.py` | The same cleaning written with plain Python loops (first version, kept for comparison) |

## fetch_permits.py

**Source:** [City of Calgary Open Data, Building Permits](https://data.calgary.ca/resource/c2es-76ed.json) (public API, no key needed)

The script runs three steps:

1. **Extract:** requests permits issued since a start date, newest first, 5,000 rows per request. It keeps asking for the next page (`$offset`) until a page comes back empty.
2. **Transform:** keeps 10 useful columns, converts numbers and dates from text to real types (bad values become blank instead of crashing), and removes duplicate permit numbers.
3. **Load:** saves the result as a Parquet file.

Example run:

```
Got 5000 rows (total so far: 5000)
Got 5000 rows (total so far: 10000)
Got 5000 rows (total so far: 15000)
Got 4546 rows (total so far: 19546)
Rows fetched:       19546
Duplicates removed: 0
Rows saved:         19546
Issued dates:       2026-01-01 to 2026-11-29
```

### Design choices

- **Filter at the source:** the date filter and sort run on the API server (`$where`, `$order`), so only the needed rows are downloaded.
- **Stable paging:** results are sorted by `issueddate` with `permitnum` as a tiebreaker. Without a tiebreaker, rows with the same date could shift between pages and be skipped or repeated.
- **Fail loudly on bad requests:** `raise_for_status()` stops the run on an HTTP error, and every request has a timeout.
- **Settings in one place:** the URL, page size and column lists are at the top of the script.
- **Parquet output:** keeps column types, is smaller than CSV, and is the file format under Delta Lake tables.
- **Duplicate check:** `permitnum` is treated as the unique key and checked on every run.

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
```

`requirements.txt` is at the top of the repo. Run the scripts from this folder.

## Next steps

- [x] Pull data from a public API (City of Calgary Open Data)
- [x] Use pandas for cleaning
- [x] Save output as Parquet
- [ ] Replace `print` with proper logging
- [ ] Add tests with pytest
- [ ] Load only new permits on each run (incremental load) instead of the whole year
- [ ] Dedupe by latest record (needs a timestamp column) instead of first seen
