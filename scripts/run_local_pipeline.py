"""Run Bronze -> Silver -> Gold on the synthetic files with a local Spark session (no Azure / Databricks needed).

    python scripts/run_local_pipeline.py                       # reads data/sample, writes out/
    python scripts/run_local_pipeline.py --publish docs/sample_output   # also keep the CSV results in the repo

Local mode reads files with the batch reader and writes Parquet/CSV. On Databricks the same functions run in the notebooks
under databricks/ with Auto Loader and Delta (see docs/architecture.md).
"""
from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession  # noqa: E402

from lakehouse import gold, silver  # noqa: E402
from lakehouse.bronze import add_ingestion_metadata, read_files_batch  # noqa: E402

SOURCES = {  # entity -> (source system, subfolder, file glob, format)
    "customers": ("policy_admin", "policy_admin", "customers_*.csv", "csv"),
    "policies": ("policy_admin", "policy_admin", "policies_*.csv", "csv"),
    "claims": ("claims", "claims", "claims_*.json", "json"),
    "invoices": ("billing", "billing", "invoices_*.csv", "csv"),
}


def spark_session() -> SparkSession:
    return (SparkSession.builder.master("local[2]").appName("insurance-lakehouse-local")
            .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false")
            .config("spark.sql.session.timeZone", "UTC").getOrCreate())


def bronze(spark, root: Path, entity: str):
    system, folder, pattern, fmt = SOURCES[entity]
    df = read_files_batch(spark, fmt, str(root / folder / pattern))
    return add_ingestion_metadata(df, system)


def run(spark, data_root: Path, as_of: date) -> dict:
    """Returns every table as a DataFrame, keyed 'bronze.x', 'silver.x', 'quarantine.x', 'gold.x'."""
    t = {}
    for e in SOURCES:
        t[f"bronze.{e}"] = bronze(spark, data_root, e).cache()

    t["silver.customers"], t["quarantine.customers"] = silver.clean_customers(t["bronze.customers"])
    t["silver.policies"], t["quarantine.policies"] = silver.clean_policies(t["bronze.policies"])
    t["silver.claims"], t["quarantine.claims"] = silver.clean_claims(t["bronze.claims"], t["silver.policies"])
    t["silver.invoices"], t["quarantine.invoices"] = silver.clean_invoices(t["bronze.invoices"], t["silver.policies"])

    fact_claims = gold.build_fact_claims(t["silver.claims"], t["silver.policies"])
    fact_billing = gold.build_fact_billing(t["silver.invoices"], t["silver.policies"], as_of)
    t["gold.fact_claims"], t["gold.fact_billing"] = fact_claims, fact_billing
    t["gold.claims_summary"] = gold.claims_summary(fact_claims)
    t["gold.policy_kpis"] = gold.policy_kpis(t["silver.policies"], as_of)
    t["gold.billing_collections"] = gold.billing_collections(fact_billing)
    t["gold.loss_ratio"] = gold.loss_ratio(t["silver.policies"], fact_claims)
    return t


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", type=Path, default=Path("data/sample"))
    ap.add_argument("--out", type=Path, default=Path("out"))
    ap.add_argument("--as-of", type=date.fromisoformat, default=date(2026, 1, 2))
    ap.add_argument("--publish", type=Path, help="also write small CSV results (quarantine + gold aggregates) here")
    a = ap.parse_args()

    spark = spark_session()
    spark.sparkContext.setLogLevel("ERROR")
    tables = run(spark, a.data, a.as_of)

    print(f"{'table':<28}{'rows':>8}")
    for name, df in tables.items():
        n = df.count()
        print(f"{name:<28}{n:>8}")
        df.write.mode("overwrite").parquet(str(a.out / name))

    if a.publish:
        a.publish.mkdir(parents=True, exist_ok=True)
        keep = [n for n in tables if n.startswith("gold.") and not n.startswith("gold.fact")] + \
               [n for n in tables if n.startswith("quarantine.")]
        for name in keep:
            df = tables[name]
            if "dq_errors" in df.columns:
                from pyspark.sql import functions as F
                df = df.withColumn("dq_errors", F.concat_ws(";", "dq_errors")).drop("_quarantined_ts", "_ingest_ts")
            df.toPandas().to_csv(a.publish / f"{name.replace('.', '_')}.csv", index=False)
        print(f"published {len(keep)} CSV files to {a.publish}/")
    spark.stop()


if __name__ == "__main__":
    main()
