# Databricks notebook source
from pyspark.sql import functions as F

bronze = spark.table("workspace.bronze.permits_raw")
print("Bronze rows:", bronze.count())
print("Distinct permits:", bronze.select("permitnum").distinct().count())

# COMMAND ----------

bad = spark.sql("""
    SELECT
        count_if(applieddate    IS NOT NULL AND try_cast(substring(applieddate, 1, 10) AS DATE) IS NULL) AS bad_applied,
        count_if(issueddate     IS NOT NULL AND try_cast(substring(issueddate, 1, 10) AS DATE) IS NULL) AS bad_issued,
        count_if(housingunits   IS NOT NULL AND try_cast(housingunits AS DOUBLE) IS NULL) AS bad_units,
        count_if(estprojectcost IS NOT NULL AND try_cast(estprojectcost AS DOUBLE) IS NULL) AS bad_cost,
        count_if(totalsqft      IS NOT NULL AND try_cast(totalsqft AS DOUBLE) IS NULL) AS bad_sqft
    FROM workspace.bronze.permits_raw
""").first()

print(bad)
assert all(v == 0 for v in bad), "Some values won't convert, look before building silver"

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.silver.permits AS
# MAGIC WITH typed AS (
# MAGIC     SELECT
# MAGIC         permitnum                                              AS permit_id,
# MAGIC         statuscurrent                                          AS status,
# MAGIC         try_cast(substring(applieddate, 1, 10) AS DATE)        AS applied_date,
# MAGIC         try_cast(substring(issueddate, 1, 10) AS DATE)         AS issued_date,
# MAGIC         workclassgroup                                         AS work_class,
# MAGIC         communityname                                          AS community,
# MAGIC         CAST(try_cast(housingunits AS DOUBLE) AS INT)          AS housing_units,
# MAGIC         try_cast(estprojectcost AS DOUBLE)                     AS est_project_cost,
# MAGIC         try_cast(totalsqft AS DOUBLE)                          AS total_sqft,
# MAGIC         _ingested_at,
# MAGIC         _source_file
# MAGIC     FROM workspace.bronze.permits_raw
# MAGIC )
# MAGIC SELECT
# MAGIC     permit_id,
# MAGIC     status,
# MAGIC     applied_date,
# MAGIC     issued_date,
# MAGIC     work_class,
# MAGIC     community,
# MAGIC     housing_units,
# MAGIC     est_project_cost,
# MAGIC     total_sqft,
# MAGIC     CASE
# MAGIC         WHEN status = 'Completed'                         THEN 'Done'
# MAGIC         WHEN status IN ('Cancelled', 'Expired')           THEN 'Stopped'
# MAGIC         WHEN status = 'Hold'                              THEN 'On hold'
# MAGIC         WHEN status IN ('Issued Permit', 'Pre Backfill Phase', 'Pre Board Phase',
# MAGIC                         'Final Phase', 'In Review')       THEN 'In progress'
# MAGIC         ELSE 'Unknown'
# MAGIC     END                                                    AS status_group,
# MAGIC     datediff(issued_date, applied_date)                    AS days_to_issue,
# MAGIC     status = 'In Review'                                   AS flag_in_review_after_issue,
# MAGIC     _ingested_at
# MAGIC FROM typed
# MAGIC QUALIFY ROW_NUMBER() OVER (
# MAGIC     PARTITION BY permit_id
# MAGIC     ORDER BY _ingested_at DESC, _source_file DESC
# MAGIC ) = 1

# COMMAND ----------

s = spark.table("workspace.silver.permits")
distinct_permits = bronze.select("permitnum").distinct().count()

assert s.count() == distinct_permits, "Silver should have one row per permit in bronze"
assert s.count() == s.select("permit_id").distinct().count(), "Duplicate permit_id"
assert s.filter(F.col("permit_id").isNull()).count() == 0, "Missing permit_id"
assert s.filter(F.col("status_group") == "Unknown").count() == 0, "Unknown status"
assert s.filter(F.col("days_to_issue") < 0).count() == 0, "Issued before applied"
assert s.filter(F.col("est_project_cost") <= 0).count() == 0, "Zero or negative cost"
assert s.filter(F.col("issued_date") > F.current_date()).count() == 0, "Issued in the future"

print("All checks passed:", s.count(), "rows")