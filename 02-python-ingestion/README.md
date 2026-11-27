# Python Ingestion Pipeline

A small Python pipeline that reads a messy CSV file, cleans it, removes duplicates and writes a clean file. This is the first version; it will grow to pull real data from a public API and save it as Parquet.

## What it does

The script runs four steps in order:

1. **Read:** load the raw CSV into a list of rows.
2. **Clean:** convert `market_rent` to a number. Rows that can't be converted (text or blank values) are skipped with a warning, and the rest of the file is still processed.
3. **Dedupe:** keep only the first row for each `unit_id`.
4. **Write:** save the result to `units_clean.csv`.

At the end it prints a summary so problems are easy to spot:

```
Warning: skipping unit 202, bad market_rent: 'abc'
Warning: skipping unit 203, bad market_rent: ''
Rows read:          7
Bad rent skipped:   2
Duplicates removed: 1
Rows written:       4
```

## Design choices

- **One function per step:** each step does one job, so it's easy to read, fix and test.
- **Bad rows don't stop the run:** errors are caught per row, so one bad value doesn't stop the whole file or drop good rows.
- **Fixed output columns:** the output columns are set in the code, not taken from the data, so an empty input can't break the write step.
- **Run summary:** counts for rows in, skipped, removed and written make it easy to check each run.

## How to run

Requires Python 3 (no extra packages).

```
python clean_units.py
```

Run it from this folder, so it can find `units_raw.csv`.

## Next steps

- [ ] Pull data from the City of Calgary Open Data API instead of a local file
- [ ] Use pandas for cleaning
- [ ] Save output as Parquet
- [ ] Replace `print` with proper logging
- [ ] Add tests with pytest
- [ ] Dedupe by latest record (needs a timestamp column) instead of first seen
