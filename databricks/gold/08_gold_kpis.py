# Databricks notebook source
# MAGIC %md
# MAGIC # Gold - KPI aggregates
# MAGIC `claims_summary`, `policy_kpis`, `billing_collections`, `loss_ratio`. Small tables, rebuilt in full on every run.

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
dbutils.widgets.text("as_of", "")
catalog = dbutils.widgets.get("catalog")

from datetime import date
from lakehouse import gold
from lakehouse.config import table

as_of = date.fromisoformat(dbutils.widgets.get("as_of")) if dbutils.widgets.get("as_of") else date.today()
policies = spark.table(table("silver", "policies", catalog))
fact_claims = spark.table(table("gold", "fact_claims", catalog))
fact_billing = spark.table(table("gold", "fact_billing", catalog))

# COMMAND ----------
outputs = {
    "claims_summary": gold.claims_summary(fact_claims),
    "policy_kpis": gold.policy_kpis(policies, as_of),
    "billing_collections": gold.billing_collections(fact_billing),
    "loss_ratio": gold.loss_ratio(policies, fact_claims),
}
for name, df in outputs.items():
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table("gold", name, catalog))
    print(name, df.count())

# COMMAND ----------
display(spark.table(table("gold", "loss_ratio", catalog)))
