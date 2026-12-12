# Databricks notebook source
# MAGIC %md
# MAGIC # Optimization lab - step 1: generate a large synthetic claims table
# MAGIC Builds `N` fake claims with `spark.range` (no files, no real data) so the tuning in the next notebook can be measured on a
# MAGIC table that is big enough for file layout and skew to matter. Default 50M rows; lower `rows` on a small cluster.

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("rows", "50000000")
catalog, rows = dbutils.widgets.get("catalog"), int(dbutils.widgets.get("rows"))

from pyspark.sql import functions as F

# COMMAND ----------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.perf_lab")

# policy_id is high-cardinality (about 5M distinct values); a few "hot" policies are over-represented to create skew
claims = (spark.range(rows).withColumnRenamed("id", "n")
    .withColumn("claim_id", F.concat(F.lit("CL"), F.lpad(F.col("n").cast("string"), 10, "0")))
    .withColumn("policy_id", F.when(F.rand(7) < 0.02, F.concat(F.lit("P"), F.lit("HOT"), (F.rand(8) * 20).cast("int").cast("string")))
                              .otherwise(F.concat(F.lit("P"), F.lpad((F.rand(9) * 5_000_000).cast("long").cast("string"), 8, "0"))))
    .withColumn("claim_date", F.date_add(F.lit("2023-01-01").cast("date"), (F.rand(10) * 1095).cast("int")))
    .withColumn("claim_type", F.element_at(F.array(*[F.lit(x) for x in ("COLLISION", "THEFT", "FIRE", "SURGERY", "OUTPATIENT")]), (F.rand(11) * 5).cast("int") + 1))
    .withColumn("claimed_amount", F.round(F.rand(12) * 9000 + 200, 2))
    .withColumn("status", F.element_at(F.array(*[F.lit(x) for x in ("OPEN", "UNDER_REVIEW", "APPROVED", "REJECTED", "PAID")]), (F.rand(13) * 5).cast("int") + 1))
    .drop("n"))

# Written as many small files on purpose: the "before" state for OPTIMIZE
(claims.repartition(400).write.format("delta").mode("overwrite")
       .saveAsTable(f"{catalog}.perf_lab.claims_large"))

# COMMAND ----------
display(spark.sql(f"DESCRIBE DETAIL {catalog}.perf_lab.claims_large").select("numFiles", "sizeInBytes"))
