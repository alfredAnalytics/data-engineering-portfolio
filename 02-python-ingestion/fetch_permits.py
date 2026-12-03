import logging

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

COLUMNS_TO_KEEP = [
    "permitnum", "statuscurrent", "applieddate", "issueddate",
    "permittypemapped", "workclassgroup", "communityname",
    "housingunits", "estprojectcost", "totalsqft",
]
NUMBER_COLUMNS = ["housingunits", "estprojectcost", "totalsqft"]
DATE_COLUMNS = ["applieddate", "issueddate"]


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


def save_permits(df, path):
    """Save the table as a Parquet file."""
    df.to_parquet(path, index=False)


def main():
    logger.info("Run started")

    try:
        raw = fetch_permits("2026-01-01")
        clean = clean_permits(raw)
        save_permits(clean, "permits_2026.parquet")

        logger.info(f"Rows fetched:       {len(raw)}")
        logger.info(f"Duplicates removed: {len(raw) - len(clean)}")
        logger.info(f"Rows saved:         {len(clean)}")
        logger.info(f"Issued dates:       {clean['issueddate'].min().date()} to {clean['issueddate'].max().date()}")
        logger.info("Run finished")

    except Exception:
        logger.exception("Run failed")
        raise


if __name__ == "__main__":
    main()
