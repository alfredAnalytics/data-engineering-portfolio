# Databricks notebook source
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.bronze")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.bronze.raw_files")

# COMMAND ----------

path = "/Volumes/workspace/bronze/raw_files/permits_upload.parquet"

permits = spark.read.parquet(path)

permits.printSchema()
print(permits.count())

# COMMAND ----------

from pyspark.sql import functions as F

bronze = (
    permits
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(path))
)

bronze.write.mode("overwrite").saveAsTable("workspace.bronze.permits")

print(spark.table("workspace.bronze.permits").count())

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.bronze.permits

# COMMAND ----------

(
    spark.table("workspace.bronze.permits")
    .groupBy("statuscurrent")
    .agg(F.count("*").alias("permit_count"))
    .orderBy(F.col("permit_count").desc())
    .show(truncate=False)
)
