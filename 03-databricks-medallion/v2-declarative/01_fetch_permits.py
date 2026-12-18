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
ISSUED_SINCE = "2026-01-01"
START_UPDATED = "2000-01-01T00:00:00.000Z"
PAGE_SIZE = 5000

watermark = None
if spark.catalog.tableExists(TABLE) and "source_updated_at" in spark.table(TABLE).columns:
    watermark = spark.table(TABLE).agg(F.max("source_updated_at")).first()[0]

if watermark is None:
    watermark = START_UPDATED

print("Fetching permits updated on or after:", watermark)

# COMMAND ----------

# MAGIC %md
# MAGIC fetch

# COMMAND ----------

rows = []
offset = 0

while True:
    params = {
        "$select": "*, :updated_at",
        "$where": f":updated_at >= '{watermark}' AND issueddate >= '{ISSUED_SINCE}'",
        "$order": ":updated_at, permitnum",
        "$limit": PAGE_SIZE,
        "$offset": offset,
    }
    r = requests.get(URL, params=params, timeout=60)
    r.raise_for_status()
    page = r.json()
    if not page:
        break

    for row in page:
        row["source_updated_at"] = row.pop(":updated_at")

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
# Databricks notebook source
# MAGIC %md
# MAGIC settings and watermark

# COMMAND ----------

import json, os, requests
from datetime import datetime, timezone
from pyspark.sql import functions as F

URL = "https://data.calgary.ca/resource/c2es-76ed.json"
TABLE = "workspace.bronze.permits_raw"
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

# COMMAND ----------

# MAGIC %md
# MAGIC append to bronze - autoloader
# MAGIC

# COMMAND ----------

CHECKPOINT = "/Volumes/workspace/bronze/checkpoints/permits_raw"

rows_before = spark.table(TABLE).count()

stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("multiLine", True)
    .option("cloudFiles.schemaLocation", CHECKPOINT)
    .load(LANDING)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

query = (
    stream.writeStream
    .option("checkpointLocation", CHECKPOINT)
    .option("mergeSchema", True)
    .trigger(availableNow=True)
    .toTable(TABLE)
)

query.awaitTermination()

rows_after = spark.table(TABLE).count()
print("Rows before:", rows_before)
print("Rows added: ", rows_after - rows_before)
print("Rows after: ", rows_after)

files_in_folder = len(dbutils.fs.ls(LANDING))
files_in_table  = spark.table(TABLE).select("_source_file").distinct().count()
print("Files in folder:", files_in_folder, "| in table:", files_in_table)

assert files_in_table == files_in_folder, "Some files in the folder were not loaded"
