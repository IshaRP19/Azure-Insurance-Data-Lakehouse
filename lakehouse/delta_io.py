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
