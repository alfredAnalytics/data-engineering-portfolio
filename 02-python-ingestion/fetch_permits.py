import logging
import os

import pandas as pd
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("pipeline.log"),
    ],
)
logger = logging.getLogger(__name__)

URL = "https://data.calgary.ca/resource/c2es-76ed.json"
PAGE_SIZE = 5000
OUTPUT_PATH = "permits.parquet"
FIRST_RUN_DATE = "2026-01-01"

COLUMNS_TO_KEEP = [
    "permitnum", "statuscurrent", "applieddate", "issueddate",
    "permittypemapped", "workclassgroup", "communityname",
    "housingunits", "estprojectcost", "totalsqft",
]
NUMBER_COLUMNS = ["housingunits", "estprojectcost", "totalsqft"]
DATE_COLUMNS = ["applieddate", "issueddate"]


def get_start_date(path):
    """Find where to start fetching: the newest issued date we already have, or the first-run date."""
    if not os.path.exists(path):
        logger.info(f"No existing file, doing a full load from {FIRST_RUN_DATE}")
        return FIRST_RUN_DATE

    existing = pd.read_parquet(path, columns=["issueddate"])
    newest = existing["issueddate"].max().date()
    logger.info(f"Existing file found, fetching from newest issued date: {newest}")
    return str(newest)


def fetch_permits(since_date):
    """Get all permits issued on or after since_date from the API, one page at a time."""
    all_permits = []
    offset = 0

    while True:
        params = {
            "$where": f"issueddate >= '{since_date}T00:00:00'",
            "$order": "issueddate DESC, permitnum",
            "$limit": PAGE_SIZE,
            "$offset": offset,
        }
        response = requests.get(URL, params=params, timeout=30)
        response.raise_for_status()
        page = response.json()

        if len(page) == 0:
            break

        all_permits.extend(page)
        logger.info(f"Got {len(page)} rows (total so far: {len(all_permits)})")
        offset = offset + PAGE_SIZE

    return pd.DataFrame(all_permits)


def clean_permits(df):
    """Keep the useful columns, fix the types and remove duplicate permits."""
    df = df[COLUMNS_TO_KEEP].copy()

    for col in NUMBER_COLUMNS:
        converted = pd.to_numeric(df[col], errors="coerce")
        bad_count = (df[col].notna() & converted.isna()).sum()
        if bad_count > 0:
            logger.warning(f"{col}: {bad_count} values could not be converted to numbers")
        df[col] = converted

    for col in DATE_COLUMNS:
        converted = pd.to_datetime(df[col], errors="coerce")
        bad_count = (df[col].notna() & converted.isna()).sum()
        if bad_count > 0:
            logger.warning(f"{col}: {bad_count} values could not be converted to dates")
        df[col] = converted

    return df.drop_duplicates(subset="permitnum", keep="first")


def merge_permits(existing, new):
    """Add new permits to the existing ones. If a permit is in both, keep the new version."""
    combined = pd.concat([existing, new])
    return combined.drop_duplicates(subset="permitnum", keep="last")


def save_permits(df, path):
    """Save the table as a Parquet file."""
    df.to_parquet(path, index=False)


def main():
    logger.info("Run started")

    try:
        start_date = get_start_date(OUTPUT_PATH)
        raw = fetch_permits(start_date)

        if len(raw) == 0:
            logger.info("No new permits found")
            logger.info("Run finished")
            return

        new = clean_permits(raw)

        if os.path.exists(OUTPUT_PATH):
            existing = pd.read_parquet(OUTPUT_PATH)
        else:
            existing = new.iloc[0:0]

        combined = merge_permits(existing, new)
        save_permits(combined, OUTPUT_PATH)

        logger.info(f"Rows before:        {len(existing)}")
        logger.info(f"Rows fetched:       {len(new)}")
        logger.info(f"Rows added:         {len(combined) - len(existing)}")
        logger.info(f"Rows after:         {len(combined)}")
        logger.info(f"Issued dates:       {combined['issueddate'].min().date()} to {combined['issueddate'].max().date()}")
        logger.info("Run finished")

    except Exception:
        logger.exception("Run failed")
        raise


if __name__ == "__main__":
    main()
