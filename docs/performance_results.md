# Performance results

> **Status: template.** The numbers below have to be produced on your own Databricks workspace; they are intentionally empty
> because they cannot be measured from this repository's local tests. Do not publish figures you have not measured.

## How to run

1. `databricks/optimization/01_generate_large_claims.py`: builds `perf_lab.claims_large` (default 50M synthetic rows, 400 small files, skewed `policy_id`).
2. `databricks/optimization/02_performance_tuning.py`: runs every scenario below and stores timings in `perf_lab.benchmark_results`.
3. Copy the results here, add the cluster type, DBR version and a Spark UI screenshot (`docs/images/`).

Run each scenario at least 3 times and report the median; keep cluster size and data size identical between "before" and "after".

## Environment

| | |
|---|---|
| Databricks Runtime | _fill in_ |
| Node type / workers | _fill in_ |
| Rows in `claims_large` | _fill in_ |

## Results

| Technique | Scenario | Before (s) | After (s) | Change |
|---|---|---:|---:|---:|
| AQE (coalesce + skew join) | join `claims_large` with `policy_segments` on skewed `policy_id` | | | |
| Z-ORDER BY (policy_id, claim_date) | point lookup on `policy_id` | | | |
| Z-ORDER BY (policy_id, claim_date) | range filter on `policy_id` + `claim_date` | | | |
| Delta cache | repeated aggregate (cold vs warm) | | | |

Also record: files before/after `OPTIMIZE` (`DESCRIBE DETAIL`) and files scanned for the lookup (Spark UI > SQL > scan node).

## Why these techniques

* **AQE** re-plans a query at runtime from real shuffle statistics: it coalesces many tiny shuffle partitions and splits skewed join partitions (hot `policy_id`s).
* **Z-ORDER** colocates rows with similar values of high-cardinality columns in the same files, so Delta data-skipping statistics let the engine
  skip most files on filters (partitioning by such a column would create millions of tiny partitions).
* **Delta cache** keeps hot Parquet files on local NVMe, cutting repeated cloud-storage reads and their cost.
