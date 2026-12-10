# Databricks notebook source
from pyspark.sql import functions as F

bronze = spark.table("workspace.bronze.permits")
print(bronze.count())

# COMMAND ----------

data_cols = [c for c in bronze.columns if not c.startswith("_")]

bronze.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c)
    for c in data_cols
]).show(vertical=True)

# COMMAND ----------

(
    bronze
    .groupBy("workclassgroup")
    .agg(
        F.count("*").alias("permits"),
        F.count("totalsqft").alias("has_sqft"),
    )
    .orderBy(F.col("permits").desc())
    .show(truncate=False)
)


# COMMAND ----------

(
    bronze
    .filter(F.col("workclassgroup") == "New")
    .groupBy("permittypemapped")
    .agg(
        F.count("*").alias("permits"),
        F.count("totalsqft").alias("has_sqft"),
    )
    .orderBy(F.col("permits").desc())
    .show(truncate=False)
)


# COMMAND ----------

bronze.select("permittypemapped").distinct().show()

# COMMAND ----------

(
    bronze
    .groupBy("workclassgroup", "permittypemapped")
    .count()
    .orderBy("workclassgroup")
    .show()
)

# COMMAND ----------

checks = {
    "cost zero or negative":   F.col("estprojectcost") <= 0,
    "sqft zero or negative":   F.col("totalsqft") <= 0,
    "housing units negative":  F.col("housingunits") < 0,
    "issued before applied":   F.col("issueddate") < F.col("applieddate"),
    "issued in the future":    F.col("issueddate") > F.current_timestamp(),
}

for name, rule in checks.items():
    print(f"{name}: {bronze.filter(rule).count()}")

# COMMAND ----------

(
    bronze
    .groupBy("permitnum")
    .count()
    .filter(F.col("count") > 1)
    .show()
)

# COMMAND ----------

silver = (
    bronze
    .select(
        F.col("permitnum").alias("permit_id"),
        F.col("statuscurrent").alias("status"),
        F.to_date("applieddate").alias("applied_date"),
        F.to_date("issueddate").alias("issued_date"),
        F.col("workclassgroup").alias("work_class"),
        F.col("communityname").alias("community"),
        F.col("housingunits").alias("housing_units"),
        F.col("estprojectcost").alias("est_project_cost"),
        F.col("totalsqft").alias("total_sqft"),
        "_ingested_at",
    )
    .withColumn(
        "status_group",
        F.when(F.col("status") == "Completed", "Done")
         .when(F.col("status").isin("Cancelled", "Expired"), "Stopped")
         .when(F.col("status") == "Hold", "On hold")
         .when(F.col("status").isin("Issued Permit", "Pre Backfill Phase",
                                    "Pre Board Phase", "Final Phase", "In Review"), "In progress")
         .otherwise("Unknown"),
    )
    .withColumn("days_to_issue", F.datediff("issued_date", "applied_date"))
    .withColumn("flag_in_review_after_issue", F.col("status") == "In Review")
    .dropDuplicates(["permit_id"])
)

silver.show(5, truncate=False)

# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
silver.write.mode("overwrite").saveAsTable("workspace.silver.permits")

# COMMAND ----------

s = spark.table("workspace.silver.permits")

assert s.count() == bronze.count(), "Row count changed"
assert s.count() == s.select("permit_id").distinct().count(), "Duplicate permit_id"
assert s.filter(F.col("permit_id").isNull()).count() == 0, "Missing permit_id"
assert s.filter(F.col("status_group") == "Unknown").count() == 0, "Unknown status"
assert s.filter(F.col("days_to_issue") < 0).count() == 0, "Negative days_to_issue"

print("All checks passed")

s.groupBy("status_group").count().orderBy(F.col("count").desc()).show()
