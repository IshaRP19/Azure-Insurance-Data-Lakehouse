# Sample output

Real results of `python scripts/run_local_pipeline.py --publish docs/sample_output` on the synthetic files in `data/sample/`
(local Spark, `as_of` = 2026-01-02). All data is fake.

* `quarantine_*.csv`: rows rejected by Silver, with the original values and the rules they broke (`dq_errors`).
* `gold_*.csv`: the KPI aggregates (claims summary, policy KPIs, billing collections, loss ratio).

Regenerate after changing code or data; `tests/test_end_to_end.py` checks the same pipeline.
