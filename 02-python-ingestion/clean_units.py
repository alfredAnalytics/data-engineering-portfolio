import csv

FIELDNAMES = ["unit_id", "unit_type", "market_rent"]


def read_rows(path):
    """Read a CSV file and return a list of rows (dictionaries)."""
    rows = []
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append(row)
    return rows


def clean_rents(rows):
    """Convert market_rent to a number. Skip rows where that fails."""
    good_rows = []
    for row in rows:
        try:
            row["market_rent"] = float(row["market_rent"])
            good_rows.append(row)
        except ValueError:
            print(f"Warning: skipping unit {row['unit_id']}, bad market_rent: {row['market_rent']!r}")
    return good_rows


def remove_duplicates(rows):
    """Keep only the first row for each unit_id."""
    unique_rows = []
    seen_ids = []
    for row in rows:
        if row["unit_id"] not in seen_ids:
            unique_rows.append(row)
            seen_ids.append(row["unit_id"])
    return unique_rows


def write_rows(rows, path):
    """Write rows to a CSV file."""
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)


def main():
    raw = read_rows("units_raw.csv")
    cleaned = clean_rents(raw)
    unique = remove_duplicates(cleaned)
    write_rows(unique, "units_clean.csv")

    print(f"Rows read:          {len(raw)}")
    print(f"Bad rent skipped:   {len(raw) - len(cleaned)}")
    print(f"Duplicates removed: {len(cleaned) - len(unique)}")
    print(f"Rows written:       {len(unique)}")


main()
