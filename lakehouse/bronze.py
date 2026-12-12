"""Bronze: land source files as-is (all strings) plus ingestion metadata. No cleansing happens here."""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def read_autoloader(spark: SparkSession, fmt: str, source_path: str, schema_location: str,
                    file_glob: str | None = None) -> DataFrame:
    """Databricks Auto Loader stream: detects new files incrementally and tracks schema evolution.
    Types are NOT inferred (everything arrives as string) so a bad value can never break ingestion; unknown new columns are
    added automatically and values that do not fit land in _rescued_data. `file_glob` limits the stream to one entity's files."""
    reader = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", fmt)
              .option("cloudFiles.inferColumnTypes", "false")
              .option("cloudFiles.schemaLocation", schema_location)
              .option("cloudFiles.schemaEvolutionMode", "addNewColumns"))
    if fmt == "csv":
        reader = reader.option("header", "true")
    if file_glob:                       # several entities can share a folder; each gets its own schema
        reader = reader.option("pathGlobFilter", file_glob)
    return reader.load(source_path)


def read_files_batch(spark: SparkSession, fmt: str, source_path: str) -> DataFrame:
    """Batch equivalent used by the local demo and tests (no Auto Loader outside Databricks). Also all strings."""
    if fmt == "csv":
        return spark.read.option("header", "true").option("inferSchema", "false").csv(source_path)
    if fmt == "json":
        return spark.read.option("primitivesAsString", "true").json(source_path)
    raise ValueError(f"unsupported format {fmt}")


def add_ingestion_metadata(df: DataFrame, source_system: str) -> DataFrame:
    """Lineage columns: which file a row came from, which system, when it was ingested."""
    return (df.withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_source_system", F.lit(source_system))
              .withColumn("_ingest_ts", F.current_timestamp()))


def start_bronze_stream(df: DataFrame, target_table: str, checkpoint_path: str):
    """Append the stream to a Delta table. availableNow processes everything new, then stops: incremental loads with
    batch-style cost (run from a job, no always-on cluster). Returns the finished StreamingQuery."""
    q = (df.writeStream.format("delta")
         .option("checkpointLocation", checkpoint_path)
         .option("mergeSchema", "true")
         .trigger(availableNow=True)
         .toTable(target_table))
    q.awaitTermination()
    return q
