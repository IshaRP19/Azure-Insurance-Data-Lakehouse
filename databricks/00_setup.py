# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup
# MAGIC Creates the catalog and the four schemas used by the medallion layers and shows where the checkpoints / landing files live.
# MAGIC Run once per environment (dev / test / prod pass different widget values).

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("storage_root", "abfss://lakehouse@<storageaccount>.dfs.core.windows.net")
catalog = dbutils.widgets.get("catalog")
storage_root = dbutils.widgets.get("storage_root")

# COMMAND ----------
spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")
for schema in ("bronze", "silver", "gold", "quarantine"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

# COMMAND ----------
# MAGIC %md
# MAGIC ### Storage layout (ADLS Gen2 container `lakehouse`)
# MAGIC ```
# MAGIC landing/policy_admin/   customers_*.csv, policies_*.csv     <- written by Azure Data Factory
# MAGIC landing/claims/         claims_*.json
# MAGIC landing/billing/        invoices_*.csv
# MAGIC _checkpoints/<layer>/<entity>/    stream checkpoints (Auto Loader + Silver streams)
# MAGIC _schemas/<entity>/                Auto Loader schema tracking
# MAGIC ```

# COMMAND ----------
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
