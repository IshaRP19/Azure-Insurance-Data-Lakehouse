"""Delta Lake helpers. Needs a Databricks runtime (or delta-spark); not used by the local demo."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession


def upsert_delta(spark: SparkSession, df: DataFrame, target_table: str, key: str, order_col: str = "updated_at") -> None:
    """MERGE the batch into a Delta table. A row only replaces the stored one when it is not older, so re-running a batch
    or receiving a late file never overwrites newer data (idempotent)."""
    from delta.tables import DeltaTable

    if not spark.catalog.tableExists(target_table):
        df.limit(0).write.format("delta").saveAsTable(target_table)
    (DeltaTable.forName(spark, target_table).alias("t")
        .merge(df.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll(condition=f"s.{order_col} >= t.{order_col}")
        .whenNotMatchedInsertAll()
        .execute())


def append_quarantine(df: DataFrame, quarantine_table: str) -> None:
    """Rejected rows keep their raw values and the list of rules they broke, so they can be fixed and replayed."""
    if df.isEmpty():
        return
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(quarantine_table)


def run_silver_stream(spark: SparkSession, bronze_table: str, silver_table: str, quarantine_table: str, checkpoint: str,
                      clean_fn, key: str, policy_table: str | None = None) -> None:
    """Bronze Delta table -> clean_fn -> MERGE into Silver + append rejects to quarantine, one micro-batch at a time.
    Only new Bronze rows are read (stream checkpoint), so each run costs what the new data costs."""
    def process(batch_df: DataFrame, batch_id: int) -> None:
        extra = (spark.table(policy_table).select("policy_id"),) if policy_table else ()
        valid, rejected = clean_fn(batch_df, *extra)
        upsert_delta(spark, valid, silver_table, key)
        append_quarantine(rejected, quarantine_table)

    (spark.readStream.table(bronze_table).writeStream
        .foreachBatch(process)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start().awaitTermination())
