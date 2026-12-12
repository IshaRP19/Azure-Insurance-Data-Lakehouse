# Databricks notebook source
# MAGIC %md
# MAGIC # Silver - invoices
# MAGIC Billing exports dates as `dd-MM-yyyy`; impossible dates such as `31-02-2026` are rejected, not rolled over.

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("storage_root", "abfss://lakehouse@<storageaccount>.dfs.core.windows.net")
catalog, root = dbutils.widgets.get("catalog"), dbutils.widgets.get("storage_root")

from lakehouse import silver
from lakehouse.config import table
from lakehouse.delta_io import run_silver_stream

# COMMAND ----------
run_silver_stream(spark, table("bronze", "invoices", catalog), table("silver", "invoices", catalog),
                  table("quarantine", "invoices", catalog), f"{root}/_checkpoints/silver/invoices",
                  silver.clean_invoices, "invoice_id", policy_table=table("silver", "policies", catalog))

# COMMAND ----------
print("silver:", spark.table(table("silver", "invoices", catalog)).count(),
      "| quarantine:", spark.table(table("quarantine", "invoices", catalog)).count())
