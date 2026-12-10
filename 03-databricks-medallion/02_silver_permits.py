# Databricks notebook source
from pyspark.sql import functions as F

bronze = spark.table("workspace.bronze.permits")
print(bronze.count())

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



# COMMAND ----------

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.silver")
silver.write.mode("overwrite").saveAsTable("workspace.silver.permits")

# COMMAND ----------

s = spark.table("workspace.silver.permits")

assert s.count() == bronze.count(), "Row count changed"
assert s.count() == s.select("permit_id").distinct().count(), "Duplicate permit_id"
assert s.filter(F.col("permit_id").isNull()).count() == 0, "Missing permit_id"
assert s.filter(F.col("status_group") == "Unknown").count() == 0, "Unknown status"
assert s.filter(F.col("days_to_issue") < 0).count() == 0, "Issued before applied"
assert s.filter(F.col("est_project_cost") <= 0).count() == 0, "Zero or negative cost"
assert s.filter(F.col("issued_date") > F.current_date()).count() == 0, "Issued in the future"

print("All checks passed:", s.count(), "rows")