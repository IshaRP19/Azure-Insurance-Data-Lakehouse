# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze - Claims (JSON lines)

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("storage_root", "abfss://lakehouse@<storageaccount>.dfs.core.windows.net")
catalog, root = dbutils.widgets.get("catalog"), dbutils.widgets.get("storage_root")

from lakehouse.bronze import add_ingestion_metadata, read_autoloader, start_bronze_stream
from lakehouse.config import table

# COMMAND ----------
stream = add_ingestion_metadata(
    read_autoloader(spark, "json", f"{root}/landing/claims/", f"{root}/_schemas/bronze/claims"), "claims")
start_bronze_stream(stream, table("bronze", "claims", catalog), f"{root}/_checkpoints/bronze/claims")

# COMMAND ----------
print(spark.table(table("bronze", "claims", catalog)).count())
