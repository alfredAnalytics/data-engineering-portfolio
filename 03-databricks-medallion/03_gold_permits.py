# Databricks notebook source
from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.gold")
silver = spark.table("workspace.silver.permits")

# COMMAND ----------

monthly = (
    silver
    .withColumn("issued_month", F.trunc("issued_date", "month"))
    .groupBy("issued_month", "work_class", "status_group")
    .agg(
        F.count("*").alias("permit_count"),
        F.sum("housing_units").alias("housing_units"),
        F.sum("est_project_cost").alias("total_est_cost"),
        F.count("est_project_cost").alias("permits_with_cost"),
    )
)

monthly.write.mode("overwrite").saveAsTable("workspace.gold.permits_monthly")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.gold.community_new_builds AS
# MAGIC SELECT
# MAGIC     community,
# MAGIC     COUNT(*)                                AS new_build_permits,
# MAGIC     SUM(housing_units)                      AS new_housing_units,
# MAGIC     ROUND(AVG(est_project_cost), 0)         AS avg_est_cost,
# MAGIC     COUNT(est_project_cost)                 AS permits_with_cost,
# MAGIC     percentile_approx(days_to_issue, 0.5)   AS median_days_to_issue,
# MAGIC     ROUND(SUM(housing_units) / COUNT(*), 1)  AS units_per_permit
# MAGIC FROM workspace.silver.permits
# MAGIC WHERE work_class = 'New'
# MAGIC GROUP BY community

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.gold.community_new_builds LIMIT 5

# COMMAND ----------

g = spark.table("workspace.gold.permits_monthly")
c = spark.table("workspace.gold.community_new_builds")

total_monthly = g.agg(F.sum("permit_count")).first()[0]
total_new = c.agg(F.sum("new_build_permits")).first()[0]
silver_new = silver.filter(F.col("work_class") == "New").count()

assert total_monthly == silver.count(), "Monthly total doesn't match silver"
assert total_new == silver_new, "Community total doesn't match silver"

print("All checks passed:", total_monthly, total_new)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from workspace.gold.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   community,
# MAGIC   new_housing_units,
# MAGIC   new_build_permits,
# MAGIC   median_days_to_issue
# MAGIC FROM
# MAGIC   workspace.gold.community_new_builds
# MAGIC ORDER BY
# MAGIC   new_housing_units DESC
# MAGIC LIMIT 10

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT permit_id, housing_units, est_project_cost, issued_date
# MAGIC FROM workspace.silver.permits
# MAGIC WHERE community = 'MANCHESTER INDUSTRIAL' AND work_class = 'New'