# Databricks notebook source
# MAGIC %md
# MAGIC # Optimization lab - step 2: AQE, Z-Ordering and Delta cache
# MAGIC Measures the same queries **before and after** each technique on `perf_lab.claims_large` and records the timings in
# MAGIC `perf_lab.benchmark_results`. Nothing here is a claim until you run it: copy your numbers into
# MAGIC `docs/performance_results.md`.
# MAGIC
# MAGIC | Technique | What it fixes | How it is measured here |
# MAGIC |---|---|---|
# MAGIC | Adaptive Query Execution (AQE) | wrong shuffle partition count, skewed join keys | join on `policy_id` (has hot keys) with AQE off vs on |
# MAGIC | `OPTIMIZE ... ZORDER BY` | many small files; point lookups scan everything | lookup by `policy_id`: files read / time before vs after |
# MAGIC | Delta cache (disk cache) | repeated reads from cloud storage | same aggregate, cold run vs warm run |

# COMMAND ----------
dbutils.widgets.text("catalog", "insurance")
catalog = dbutils.widgets.get("catalog")
T = f"{catalog}.perf_lab.claims_large"
RESULTS = f"{catalog}.perf_lab.benchmark_results"

import time
from pyspark.sql import functions as F

spark.sql(f"CREATE TABLE IF NOT EXISTS {RESULTS} (technique STRING, scenario STRING, seconds DOUBLE, files_read BIGINT, run_ts TIMESTAMP)")

def timed(technique: str, scenario: str, fn):
    """Run fn() (must trigger an action), store and return the wall-clock seconds."""
    t0 = time.time()
    fn()
    secs = round(time.time() - t0, 2)
    spark.createDataFrame([(technique, scenario, secs, None)], "technique string, scenario string, seconds double, files_read long") \
         .withColumn("run_ts", F.current_timestamp()).write.mode("append").saveAsTable(RESULTS)
    print(f"{technique:<14}{scenario:<34}{secs:>8.2f}s")
    return secs

# a second, smaller table to join against: one row per policy with a segment
policies = (spark.table(T).select("policy_id").distinct()
            .withColumn("segment", F.when(F.hash("policy_id") % 3 == 0, "PREMIUM").otherwise("STANDARD")))
policies.write.mode("overwrite").saveAsTable(f"{catalog}.perf_lab.policy_segments")
join_query = lambda: (spark.table(T).join(spark.table(f"{catalog}.perf_lab.policy_segments"), "policy_id")
                      .groupBy("segment", "claim_type").agg(F.sum("claimed_amount")).collect())

# COMMAND ----------
# MAGIC %md ## 1. Adaptive Query Execution

# COMMAND ----------
spark.conf.set("spark.databricks.io.cache.enabled", "false")      # keep the cache out of this comparison
spark.conf.set("spark.sql.adaptive.enabled", "false")
timed("AQE", "join, AQE off", join_query)

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
timed("AQE", "join, AQE on (coalesce + skew join)", join_query)

# COMMAND ----------
# MAGIC %md ## 2. Z-Ordering on high-cardinality columns
# MAGIC Z-order co-locates rows with similar `policy_id` / `claim_date` in the same files, so the data-skipping statistics in the
# MAGIC Delta log can prune most files for a lookup. (Partitioning on `policy_id` would create millions of tiny partitions: Z-order is the right tool for high cardinality.)

# COMMAND ----------
lookup = lambda: spark.table(T).filter("policy_id = 'P00012345'").select(F.sum("claimed_amount")).collect()
range_q = lambda: spark.table(T).filter("policy_id BETWEEN 'P00100000' AND 'P00100500' AND claim_date >= '2024-06-01'").count()

before = spark.sql(f"DESCRIBE DETAIL {T}").select("numFiles").first()[0]
timed("ZORDER", f"policy lookup, {before} files (before)", lookup)
timed("ZORDER", f"policy range, {before} files (before)", range_q)

spark.sql(f"OPTIMIZE {T} ZORDER BY (policy_id, claim_date)")

after = spark.sql(f"DESCRIBE DETAIL {T}").select("numFiles").first()[0]
timed("ZORDER", f"policy lookup, {after} files (after)", lookup)
timed("ZORDER", f"policy range, {after} files (after)", range_q)

# COMMAND ----------
# MAGIC %md ## 3. Delta cache
# MAGIC First read pulls from cloud storage and fills the local NVMe cache; later reads are served from the cache,
# MAGIC which lowers latency and the number of storage transactions. Use cache-enabled worker types (e.g. `Standard_L8s`, `Standard_DS4_v2`).

# COMMAND ----------
spark.conf.set("spark.databricks.io.cache.enabled", "true")
agg = lambda: spark.table(T).groupBy("claim_type", "status").agg(F.sum("claimed_amount"), F.count("*")).collect()
timed("DELTA CACHE", "aggregate, cold read", agg)
timed("DELTA CACHE", "aggregate, warm read (cached)", agg)

# COMMAND ----------
display(spark.table(RESULTS).orderBy("run_ts"))
