# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze - Billing (invoices)

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("storage_root", "abfss://lakehouse@<storageaccount>.dfs.core.windows.net")
catalog, root = dbutils.widgets.get("catalog"), dbutils.widgets.get("storage_root")

from lakehouse.bronze import add_ingestion_metadata, read_autoloader, start_bronze_stream
from lakehouse.config import table

# COMMAND ----------
stream = add_ingestion_metadata(
    read_autoloader(spark, "csv", f"{root}/landing/billing/", f"{root}/_schemas/bronze/invoices"), "billing")
start_bronze_stream(stream, table("bronze", "invoices", catalog), f"{root}/_checkpoints/bronze/invoices")

# COMMAND ----------
print(spark.table(table("bronze", "invoices", catalog)).count())
