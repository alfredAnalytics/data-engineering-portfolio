# Databricks notebook source
# MAGIC %md
# MAGIC settings and watermark

# COMMAND ----------

import json, os, requests
from datetime import datetime, timezone
from pyspark.sql import functions as F

URL = "https://data.calgary.ca/resource/c2es-76ed.json"
TABLE = "workspace.permits_pipeline.bronze_permits"
LANDING = "/Volumes/workspace/bronze/raw_files/permits_api"
START_DATE = "2026-01-01T00:00:00.000"
PAGE_SIZE = 5000

if spark.catalog.tableExists(TABLE):
    watermark = spark.table(TABLE).agg(F.max("issueddate")).first()[0]
else:
    watermark = START_DATE

print("Fetching permits issued on or after:", watermark)

# COMMAND ----------

# MAGIC %md
# MAGIC fetch

# COMMAND ----------

rows = []
offset = 0

while True:
    params = {
        "$where": f"issueddate >= '{watermark}'",
        "$order": "issueddate, permitnum",
        "$limit": PAGE_SIZE,
        "$offset": offset,
    }
    r = requests.get(URL, params=params, timeout=60)
    r.raise_for_status()
    page = r.json()
    if not page:
        break
    rows.extend(page)
    offset += PAGE_SIZE
    print(f"Got {len(page)} rows (total so far: {len(rows)})")

print("Rows fetched:", len(rows))

# COMMAND ----------

# MAGIC %md
# MAGIC land the raw file

# COMMAND ----------

os.makedirs(LANDING, exist_ok=True)
run_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
file_path = f"{LANDING}/permits_{run_ts}.json"

if rows:
    with open(file_path, "w") as f:
        json.dump(rows, f)
    print("Saved:", file_path)
else:
    print("Nothing new to save")