# Databricks notebook source
# MAGIC %md
# MAGIC # Gold - wide fact tables
# MAGIC One row per claim / invoice with the policy attributes joined in; Power BI and Synapse read these directly.

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("as_of", "")          # yyyy-MM-dd; empty = today
catalog = dbutils.widgets.get("catalog")

from datetime import date
from lakehouse import gold
from lakehouse.config import table

as_of = date.fromisoformat(dbutils.widgets.get("as_of")) if dbutils.widgets.get("as_of") else date.today()
policies = spark.table(table("silver", "policies", catalog))

# COMMAND ----------
(gold.build_fact_claims(spark.table(table("silver", "claims", catalog)), policies)
     .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table("gold", "fact_claims", catalog)))

(gold.build_fact_billing(spark.table(table("silver", "invoices", catalog)), policies, as_of)
     .write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table("gold", "fact_billing", catalog)))

# COMMAND ----------
for t in ("fact_claims", "fact_billing"):
    print(t, spark.table(table("gold", t, catalog)).count())
