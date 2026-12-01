import pandas as pd


def read_units(path):
    """Read the raw CSV into a table."""
    return pd.read_csv(path)


def clean_rents(df):
    """Convert market_rent to a number. Return the good rows and the skipped rows."""
    rent = pd.to_numeric(df["market_rent"], errors="coerce")
    skipped = df[rent.isna()]
    good = df[rent.notna()].copy()
    good["market_rent"] = rent[rent.notna()]
    return good, skipped


def remove_duplicates(df):
    """Keep only the first row for each unit_id."""
    return df.drop_duplicates(subset="unit_id", keep="first")


def write_units(df, path):
    """Write the table to a CSV file, without pandas' row numbers."""
    df.to_csv(path, index=False)


def main():
    raw = read_units("units_raw.csv")
    cleaned, skipped = clean_rents(raw)
    unique = remove_duplicates(cleaned)
    write_units(unique, "units_clean.csv")

    for row in skipped.itertuples():
        print(f"Warning: skipping unit {row.unit_id}, bad market_rent: {row.market_rent!r}")

    print(f"Rows read:          {len(raw)}")
    print(f"Bad rent skipped:   {len(skipped)}")
    print(f"Duplicates removed: {len(cleaned) - len(unique)}")
    print(f"Rows written:       {len(unique)}")


main()