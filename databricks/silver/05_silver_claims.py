# Databricks notebook source
# MAGIC %md
# MAGIC # Silver - claims
# MAGIC Same pattern as policies, plus a referential check: a claim whose policy is not in `silver.policies` is quarantined as
# MAGIC `ORPHAN_POLICY` (replay it after the policy arrives).

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("storage_root", "abfss://lakehouse@<storageaccount>.dfs.core.windows.net")
catalog, root = dbutils.widgets.get("catalog"), dbutils.widgets.get("storage_root")

from lakehouse import silver
from lakehouse.config import table
from lakehouse.delta_io import run_silver_stream

# COMMAND ----------
run_silver_stream(spark, table("bronze", "claims", catalog), table("silver", "claims", catalog),
                  table("quarantine", "claims", catalog), f"{root}/_checkpoints/silver/claims",
                  silver.clean_claims, "claim_id", policy_table=table("silver", "policies", catalog))

# COMMAND ----------
print("silver:", spark.table(table("silver", "claims", catalog)).count(),
      "| quarantine:", spark.table(table("quarantine", "claims", catalog)).count())
