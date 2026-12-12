import sys
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[2]").appName("tests").config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
         .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def bronze_df(spark, rows: list[dict], file: str = "f1.csv"):
    """Build a Bronze-shaped DataFrame: all strings + the ingestion metadata columns."""
    cols = list(rows[0].keys())
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType
    schema = StructType([StructField(c, StringType(), True) for c in cols])   # explicit: an all-NULL column cannot be inferred
    df = spark.createDataFrame([tuple(str(r[c]) if r[c] is not None else None for c in cols) for r in rows], schema)
    return (df.withColumn("_source_file", F.lit(file)).withColumn("_source_system", F.lit("test"))
            .withColumn("_ingest_ts", F.lit(datetime(2026, 1, 2, 0, 0, 0)).cast("timestamp")))
