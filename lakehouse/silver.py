"""Silver: schema validation, null checks, type casting and de-duplication.

Every `clean_*` function takes the Bronze DataFrame (all strings) and returns (valid, quarantined):
  * valid        typed, trimmed, de-duplicated (latest version per key), with `dq_warnings` for soft problems
  * quarantined  rows that broke an ERROR rule, with the raw values and `dq_errors` (array of rule names)
Works on batches of any size (set-based, no Python loops), including 50k+ record files.
"""
from __future__ import annotations

from typing import Optional

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from .config import (CLAIM_STATUSES, EMAIL_REGEX, MIN_PLAUSIBLE_DOB, PAYMENT_STATUSES, POLICY_STATUSES, PRODUCT_CODES,
                     SOURCE_DATE_FORMATS)

META = ["_source_file", "_source_system", "_ingest_ts"]


# ---------------------------------------------------------------------------------------------------------------
# generic helpers
# ---------------------------------------------------------------------------------------------------------------
def trim_blank_to_null(df: DataFrame, skip: tuple = ("_ingest_ts",)) -> DataFrame:
    """Trim every string column; '' and the usual null tokens become NULL."""
    for name, dtype in df.dtypes:
        if dtype == "string" and name not in skip:
            t = F.trim(F.col(name))
            df = df.withColumn(name, F.when(F.upper(t).isin("", "NULL", "NONE", "NAN"), None).otherwise(t))
    return df


def to_dec(col: str, precision: int = 12, scale: int = 2) -> Column:
    return F.expr(f"try_cast(`{col}` as decimal({precision},{scale}))")


def to_dt(col: str, fmt: str) -> Column:
    """Strict date parse: wrong format or impossible dates (31-02-2026) give NULL (legacy parser would roll them over)."""
    return F.expr(f"try_to_timestamp(`{col}`, '{fmt}')").cast("date")


def to_ts(col: str) -> Column:
    return F.expr(f"try_to_timestamp(`{col}`)")


def _flags(rules: list[tuple[str, Column]]) -> Column:
    """array<string> of the names of the rules whose condition is true (NULL condition = rule not triggered)."""
    return F.filter(F.array(*[F.when(cond, F.lit(name)) for name, cond in rules]), lambda x: x.isNotNull())


def dedupe_latest(df: DataFrame, key: str, order_col: str = "updated_at") -> DataFrame:
    """Keep the newest version of each key (ties: later file, later ingest)."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc_nulls_last(), F.col("_source_file").desc(),
                                        F.col("_ingest_ts").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _split(df: DataFrame, key: str, raw: DataFrame, typed_cols: list[str], errors: list[tuple[str, Column]],
           warnings: list[tuple[str, Column]], order_col: str = "updated_at") -> tuple[DataFrame, DataFrame]:
    """Shared tail of every clean_* function: flag, quarantine bad rows, dedupe the good ones."""
    flagged = df.withColumn("dq_errors", _flags(errors)).withColumn("dq_warnings", _flags(warnings))
    bad = flagged.filter(F.size("dq_errors") > 0)
    good = dedupe_latest(flagged.filter(F.size("dq_errors") == 0), key, order_col)
    out_cols = typed_cols + META + ["dq_warnings"]
    valid = good.select(*out_cols).withColumn("_silver_ts", F.current_timestamp())
    # quarantine keeps the RAW strings (what the source actually sent) + reasons
    raw_cols = [c for c in raw.columns]
    quarantined = (bad.select(*[F.col(f"_raw_{c}").alias(c) for c in raw_cols], "dq_errors")
                   .withColumn("_quarantined_ts", F.current_timestamp()))
    return valid, quarantined


def _with_raw(df: DataFrame) -> DataFrame:
    """Snapshot the trimmed-but-untyped values as _raw_<col> before casting so quarantine can show the original value."""
    return df.select("*", *[F.col(c).alias(f"_raw_{c}") for c in df.columns])


# ---------------------------------------------------------------------------------------------------------------
# entities
# ---------------------------------------------------------------------------------------------------------------
def clean_customers(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    src = trim_blank_to_null(bronze)
    df = _with_raw(src).select(
        F.col("customer_id"), F.initcap("first_name").alias("first_name"), F.initcap("last_name").alias("last_name"),
        to_dt("dob", "yyyy-MM-dd").alias("dob"), F.lower("email").alias("email"), F.upper("state").alias("state"),
        to_ts("updated_at").alias("updated_at"), *META, *[F.col(f"_raw_{c}") for c in src.columns])
    errors = [
        ("MISSING_CUSTOMER_ID", F.col("customer_id").isNull()),
        ("INVALID_EMAIL", F.col("email").isNotNull() & ~F.col("email").rlike(EMAIL_REGEX)),
        ("INVALID_DOB", F.col("_raw_dob").isNotNull() & F.col("dob").isNull()),
        ("DOB_IN_FUTURE", F.col("dob") > F.current_date()),
        ("DOB_IMPLAUSIBLE", F.col("dob") < F.lit(MIN_PLAUSIBLE_DOB).cast("date")),
        ("MISSING_UPDATED_AT", F.col("updated_at").isNull()),
    ]
    warnings = [("MISSING_EMAIL", F.col("email").isNull())]
    return _split(df, "customer_id", src, ["customer_id", "first_name", "last_name", "dob", "email", "state", "updated_at"],
                  errors, warnings)


def clean_policies(bronze: DataFrame) -> tuple[DataFrame, DataFrame]:
    src = trim_blank_to_null(bronze)
    fmt = SOURCE_DATE_FORMATS["policy_admin"]
    df = _with_raw(src).select(
        "policy_id", "customer_id", F.upper("product_code").alias("product_code"),
        to_dt("start_date", fmt).alias("start_date"), to_dt("end_date", fmt).alias("end_date"),
        to_dec("premium_amount").alias("premium_amount"), F.upper("status").alias("status"), "agent_id",
        F.upper("state").alias("state"), to_ts("updated_at").alias("updated_at"), *META,
        *[F.col(f"_raw_{c}") for c in src.columns])
    errors = [
        ("MISSING_POLICY_ID", F.col("policy_id").isNull()),
        ("MISSING_CUSTOMER_ID", F.col("customer_id").isNull()),
        ("UNKNOWN_PRODUCT", ~F.col("product_code").isin(PRODUCT_CODES) | F.col("product_code").isNull()),
        ("INVALID_START_DATE", F.col("start_date").isNull()),
        ("INVALID_END_DATE", F.col("_raw_end_date").isNotNull() & F.col("end_date").isNull()),
        ("END_BEFORE_START", F.col("end_date") < F.col("start_date")),
        ("INVALID_PREMIUM", F.col("premium_amount").isNull()),
        ("NEGATIVE_PREMIUM", F.col("premium_amount") < 0),
        ("MISSING_UPDATED_AT", F.col("updated_at").isNull()),
    ]
    warnings = [("UNKNOWN_STATUS", ~F.col("status").isin(POLICY_STATUSES) | F.col("status").isNull())]
    return _split(df, "policy_id", src, ["policy_id", "customer_id", "product_code", "start_date", "end_date",
                                         "premium_amount", "status", "agent_id", "state", "updated_at"], errors, warnings)


def clean_claims(bronze: DataFrame, policy_ids: Optional[DataFrame] = None) -> tuple[DataFrame, DataFrame]:
    """`policy_ids`: DataFrame with a policy_id column (Silver policies). Claims pointing at an unknown policy are quarantined
    as ORPHAN_POLICY so they can be replayed once the policy arrives."""
    src = trim_blank_to_null(bronze)
    fmt = SOURCE_DATE_FORMATS["claims"]
    df = _with_raw(src).select(
        "claim_id", "policy_id", to_dt("claim_date", fmt).alias("claim_date"), to_dt("loss_date", fmt).alias("loss_date"),
        F.upper("claim_type").alias("claim_type"), to_dec("claimed_amount").alias("claimed_amount"),
        to_dec("approved_amount").alias("approved_amount"), F.upper("status").alias("status"), "adjuster_id",
        to_ts("updated_at").alias("updated_at"), *META, *[F.col(f"_raw_{c}") for c in src.columns])
    if policy_ids is not None:
        df = df.join(policy_ids.select("policy_id").distinct().withColumn("_policy_exists", F.lit(True)), "policy_id", "left")
        orphan = F.col("_policy_exists").isNull()
    else:
        df = df.withColumn("_policy_exists", F.lit(True))
        orphan = F.lit(False)
    errors = [
        ("MISSING_CLAIM_ID", F.col("claim_id").isNull()),
        ("MISSING_POLICY_ID", F.col("policy_id").isNull()),
        ("ORPHAN_POLICY", F.col("policy_id").isNotNull() & orphan),
        ("INVALID_CLAIM_DATE", F.col("claim_date").isNull()),
        ("INVALID_LOSS_DATE", F.col("_raw_loss_date").isNotNull() & F.col("loss_date").isNull()),
        ("LOSS_AFTER_CLAIM_DATE", F.col("loss_date") > F.col("claim_date")),
        ("INVALID_CLAIMED_AMOUNT", F.col("claimed_amount").isNull()),
        ("NEGATIVE_CLAIMED_AMOUNT", F.col("claimed_amount") < 0),
        ("MISSING_UPDATED_AT", F.col("updated_at").isNull()),
    ]
    warnings = [
        ("APPROVED_GT_CLAIMED", F.col("approved_amount") > F.col("claimed_amount")),
        ("UNKNOWN_STATUS", ~F.col("status").isin(CLAIM_STATUSES) | F.col("status").isNull()),
    ]
    return _split(df, "claim_id", src, ["claim_id", "policy_id", "claim_date", "loss_date", "claim_type", "claimed_amount",
                                        "approved_amount", "status", "adjuster_id", "updated_at"], errors, warnings)


def clean_invoices(bronze: DataFrame, policy_ids: Optional[DataFrame] = None) -> tuple[DataFrame, DataFrame]:
    src = trim_blank_to_null(bronze)
    fmt = SOURCE_DATE_FORMATS["billing"]
    df = _with_raw(src).select(
        "invoice_id", "policy_id", to_dt("invoice_date", fmt).alias("invoice_date"), to_dt("due_date", fmt).alias("due_date"),
        to_dec("amount_due").alias("amount_due"), to_dec("amount_paid").alias("amount_paid"),
        to_dt("payment_date", fmt).alias("payment_date"), F.upper("payment_status").alias("payment_status"),
        to_ts("updated_at").alias("updated_at"), *META, *[F.col(f"_raw_{c}") for c in src.columns])
    if policy_ids is not None:
        df = df.join(policy_ids.select("policy_id").distinct().withColumn("_policy_exists", F.lit(True)), "policy_id", "left")
        orphan = F.col("_policy_exists").isNull()
    else:
        orphan = F.lit(False)
    errors = [
        ("MISSING_INVOICE_ID", F.col("invoice_id").isNull()),
        ("MISSING_POLICY_ID", F.col("policy_id").isNull()),
        ("ORPHAN_POLICY", F.col("policy_id").isNotNull() & orphan),
        ("INVALID_INVOICE_DATE", F.col("invoice_date").isNull()),
        ("INVALID_DUE_DATE", F.col("due_date").isNull()),
        ("INVALID_AMOUNT_DUE", F.col("amount_due").isNull() | (F.col("amount_due") < 0)),
        ("INVALID_AMOUNT_PAID", F.col("amount_paid").isNull() | (F.col("amount_paid") < 0)),
        ("MISSING_UPDATED_AT", F.col("updated_at").isNull()),
    ]
    warnings = [
        ("OVERPAYMENT", F.col("amount_paid") > F.col("amount_due")),
        ("UNKNOWN_STATUS", ~F.col("payment_status").isin(PAYMENT_STATUSES) | F.col("payment_status").isNull()),
    ]
    return _split(df, "invoice_id", src, ["invoice_id", "policy_id", "invoice_date", "due_date", "amount_due", "amount_paid",
                                          "payment_date", "payment_status", "updated_at"], errors, warnings)
