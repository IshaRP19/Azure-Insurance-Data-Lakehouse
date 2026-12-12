# Databricks notebook source
# MAGIC %md
# MAGIC # Silver - customers and policies
# MAGIC Schema validation, null checks, type casting and de-duplication (newest `updated_at` wins per key).
# MAGIC Rows that break a rule go to `quarantine.<entity>` with the original values and the list of broken rules.
# MAGIC The MERGE only replaces a stored row with one that is not older, so re-running a batch is safe.

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("storage_root", "abfss://lakehouse@<storageaccount>.dfs.core.windows.net")
catalog, root = dbutils.widgets.get("catalog"), dbutils.widgets.get("storage_root")

from lakehouse import silver
from lakehouse.config import ENTITIES, table
from lakehouse.delta_io import run_silver_stream

# COMMAND ----------
for entity, clean_fn in [("customers", silver.clean_customers), ("policies", silver.clean_policies)]:
    run_silver_stream(spark, table("bronze", entity, catalog), table("silver", entity, catalog),
                      table("quarantine", entity, catalog), f"{root}/_checkpoints/silver/{entity}",
                      clean_fn, ENTITIES[entity]["key"])

# COMMAND ----------
for entity in ("customers", "policies"):
    print(entity, "silver:", spark.table(table("silver", entity, catalog)).count(),
          "| quarantine:", spark.table(table("quarantine", entity, catalog)).count())

# COMMAND ----------
# MAGIC %md ### Why rows were rejected
# COMMAND ----------
display(spark.sql(f"""
  SELECT rule, COUNT(*) AS rows FROM (SELECT explode(dq_errors) AS rule FROM {table('quarantine', 'policies', catalog)})
  GROUP BY rule ORDER BY rows DESC"""))
