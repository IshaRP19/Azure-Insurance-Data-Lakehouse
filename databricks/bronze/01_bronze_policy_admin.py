# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze - Policy Administration (customers + policies)
# MAGIC Auto Loader picks up only the files that arrived since the last run, lands them **as received** (all strings) and adds
# MAGIC lineage columns. New source columns are added automatically; values that do not fit go to `_rescued_data`.

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("storage_root", "abfss://lakehouse@<storageaccount>.dfs.core.windows.net")
catalog, root = dbutils.widgets.get("catalog"), dbutils.widgets.get("storage_root")

from lakehouse.bronze import add_ingestion_metadata, read_autoloader, start_bronze_stream
from lakehouse.config import table

# COMMAND ----------
for entity, pattern in [("customers", "customers_*.csv"), ("policies", "policies_*.csv")]:
    stream = read_autoloader(spark, "csv", f"{root}/landing/policy_admin/", f"{root}/_schemas/bronze/{entity}",
                             file_glob=pattern)
    stream = add_ingestion_metadata(stream, "policy_admin")
    start_bronze_stream(stream, table("bronze", entity, catalog), f"{root}/_checkpoints/bronze/{entity}")

# COMMAND ----------
for entity in ("customers", "policies"):
    print(entity, spark.table(table("bronze", entity, catalog)).count())
