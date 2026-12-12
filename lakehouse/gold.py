"""Gold: business-ready tables for Power BI / Synapse SQL.

Two kinds of tables:
  * wide fact tables (fact_claims, fact_billing): one row per claim / invoice with policy attributes joined in
  * KPI aggregates: claims_summary, policy_kpis, billing_collections, loss_ratio
All functions take Silver DataFrames and return DataFrames; they are deterministic given `as_of`.
"""
from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import OPEN_CLAIM_STATUSES, PAID_CLAIM_STATUSES


def _ratio(num, den):
    """num / den rounded to 4 places, NULL when den is 0 (never a divide-by-zero)."""
    return F.when(den > 0, F.round(num / den, 4))


def build_fact_claims(claims: DataFrame, policies: DataFrame) -> DataFrame:
    p = policies.select("policy_id", "customer_id", "product_code", F.col("state").alias("policy_state"),
                        F.col("start_date").alias("policy_start_date"), "premium_amount",
                        F.col("status").alias("policy_status"))
    return (claims.join(p, "policy_id", "left")
            .withColumn("claim_month", F.trunc("claim_date", "month"))
            .withColumn("days_to_report", F.datediff("claim_date", "loss_date"))
            .select("claim_id", "policy_id", "customer_id", "product_code", "policy_state", "policy_status",
                    "claim_type", "status", "claim_date", "claim_month", "loss_date", "days_to_report",
                    "claimed_amount", "approved_amount", "adjuster_id"))


def build_fact_billing(invoices: DataFrame, policies: DataFrame, as_of: date) -> DataFrame:
    p = policies.select("policy_id", "customer_id", "product_code", F.col("state").alias("policy_state"))
    outstanding = F.greatest(F.col("amount_due") - F.col("amount_paid"), F.lit(0).cast("decimal(12,2)"))
    return (invoices.join(p, "policy_id", "left")
            .withColumn("invoice_month", F.trunc("invoice_date", "month"))
            .withColumn("outstanding_amount", outstanding)
            .withColumn("is_overdue", (F.col("due_date") < F.lit(as_of)) & (F.col("outstanding_amount") > 0))
            .select("invoice_id", "policy_id", "customer_id", "product_code", "policy_state", "payment_status",
                    "invoice_date", "invoice_month", "due_date", "payment_date", "amount_due", "amount_paid",
                    "outstanding_amount", "is_overdue"))


def claims_summary(fact_claims: DataFrame) -> DataFrame:
    return (fact_claims.groupBy("claim_month", "product_code", "policy_state")
            .agg(F.count("*").alias("claims_count"),
                 F.sum("claimed_amount").alias("total_claimed"),
                 F.sum("approved_amount").alias("total_approved"),
                 F.round(F.avg("days_to_report"), 1).alias("avg_days_to_report"),
                 F.sum(F.when(F.col("status").isin(OPEN_CLAIM_STATUSES), 1).otherwise(0)).alias("open_claims"))
            .withColumn("approval_ratio", _ratio(F.col("total_approved"), F.col("total_claimed")))
            .orderBy("claim_month", "product_code", "policy_state"))


def policy_kpis(policies: DataFrame, as_of: date) -> DataFrame:
    active = F.col("status") == "ACTIVE"
    expiring = active & F.col("end_date").between(F.lit(as_of), F.date_add(F.lit(as_of), 30))
    return (policies.groupBy("product_code", "state")
            .agg(F.sum(F.when(active, 1).otherwise(0)).alias("active_policies"),
                 F.count("*").alias("total_policies"),
                 F.sum(F.when(active, F.col("premium_amount")).otherwise(0)).alias("active_premium"),
                 F.round(F.avg("premium_amount"), 2).alias("avg_premium"),
                 F.sum(F.when(expiring, 1).otherwise(0)).alias("expiring_next_30d"))
            .withColumn("snapshot_date", F.lit(as_of))
            .orderBy("product_code", "state"))


def billing_collections(fact_billing: DataFrame) -> DataFrame:
    collected = F.least(F.col("amount_paid"), F.col("amount_due"))      # overpayments do not count as collected
    return (fact_billing.groupBy("invoice_month", "product_code")
            .agg(F.count("*").alias("invoices_count"),
                 F.sum("amount_due").alias("billed_amount"),
                 F.sum(collected).alias("collected_amount"),
                 F.sum(F.when(F.col("is_overdue"), F.col("outstanding_amount")).otherwise(0)).alias("overdue_amount"),
                 F.sum(F.when(F.col("is_overdue"), 1).otherwise(0)).alias("overdue_invoices"))
            .withColumn("collection_rate", _ratio(F.col("collected_amount"), F.col("billed_amount")))
            .orderBy("invoice_month", "product_code"))


def loss_ratio(policies: DataFrame, fact_claims: DataFrame) -> DataFrame:
    """Paid claims / premium written, by product and policy start year. (Simplified: uses premium written, not earned.)"""
    premium = (policies.withColumn("policy_year", F.year("start_date")).groupBy("product_code", "policy_year")
               .agg(F.sum("premium_amount").alias("premium_written")))
    paid = (fact_claims.join(policies.select("policy_id", F.year("start_date").alias("policy_year")), "policy_id")
            .filter(F.col("status").isin(PAID_CLAIM_STATUSES))
            .groupBy("product_code", "policy_year").agg(F.sum("approved_amount").alias("paid_claims")))
    return (premium.join(paid, ["product_code", "policy_year"], "left")
            .withColumn("paid_claims", F.coalesce("paid_claims", F.lit(0).cast("decimal(18,2)")))
            .withColumn("loss_ratio", _ratio(F.col("paid_claims"), F.col("premium_written")))
            .orderBy("product_code", "policy_year"))
