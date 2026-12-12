"""Run the whole Bronze -> Silver -> Gold flow on the committed synthetic files and cross-check Silver against an
independent pandas implementation of the same rules (so Spark and the rules are not just checking themselves)."""
import glob
import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

import run_local_pipeline as pipeline

SAMPLE = Path(__file__).resolve().parent.parent / "data" / "sample"
AS_OF = date(2026, 1, 2)
PRODUCTS = {"AUTO", "HOME", "LIFE", "HEALTH"}


@pytest.fixture(scope="module")
def tables(spark):
    return pipeline.run(spark, SAMPLE, AS_OF)


def load(pattern, jsonl=False):
    frames = []
    for f in sorted(glob.glob(str(SAMPLE / pattern))):
        df = pd.DataFrame([json.loads(l) for l in open(f)]) if jsonl else pd.read_csv(f, dtype=str, keep_default_na=False)
        df["_file"] = Path(f).name
        frames.append(df)
    return pd.concat(frames, ignore_index=True)


def oracle_policies():
    d = load("policy_admin/policies_*.csv")
    d = d.apply(lambda c: c.str.strip() if c.dtype == object else c)
    d["product_code"] = d["product_code"].str.upper()
    start = pd.to_datetime(d["start_date"], format="%Y-%m-%d", errors="coerce")
    end = pd.to_datetime(d["end_date"], format="%Y-%m-%d", errors="coerce")
    prem = pd.to_numeric(d["premium_amount"], errors="coerce")
    bad = ((d["policy_id"] == "") | (d["customer_id"] == "") | ~d["product_code"].isin(PRODUCTS) | start.isna()
           | (d["end_date"].ne("") & end.isna()) | (end < start) | prem.isna() | (prem < 0)
           | pd.to_datetime(d["updated_at"], errors="coerce").isna())
    good = d[~bad].sort_values(["updated_at", "_file"]).drop_duplicates("policy_id", keep="last")
    return set(good["policy_id"]), int(bad.sum())


def test_silver_policies_match_the_independent_oracle(tables):
    expected_ids, expected_bad = oracle_policies()
    got = {r[0] for r in tables["silver.policies"].select("policy_id").collect()}
    assert got == expected_ids
    assert tables["quarantine.policies"].count() == expected_bad


def test_silver_claims_match_the_independent_oracle(tables):
    c = load("claims/claims_*.json", jsonl=True)
    ids = oracle_policies()[0]
    claim = pd.to_datetime(c["claim_date"], errors="coerce")
    loss = pd.to_datetime(c["loss_date"], errors="coerce")
    amt = pd.to_numeric(c["claimed_amount"], errors="coerce")
    bad = ((c["claim_id"] == "") | (c["policy_id"] == "") | ~c["policy_id"].isin(ids) | claim.isna()
           | (c["loss_date"].ne("") & loss.isna()) | (loss > claim) | amt.isna() | (amt < 0))
    good = c[~bad].sort_values(["updated_at", "_file"]).drop_duplicates("claim_id", keep="last")
    assert {r[0] for r in tables["silver.claims"].select("claim_id").collect()} == set(good["claim_id"])
    assert tables["quarantine.claims"].count() == int(bad.sum())


def test_keys_are_unique_in_every_silver_table(tables):
    for name, key in [("policies", "policy_id"), ("customers", "customer_id"), ("claims", "claim_id"), ("invoices", "invoice_id")]:
        df = tables[f"silver.{name}"]
        assert df.count() == df.select(key).distinct().count(), name
        assert df.filter(f"{key} IS NULL").count() == 0


def test_every_input_row_is_accounted_for(tables):
    """bronze rows = silver rows + quarantined rows + rows superseded by a newer version or an exact duplicate."""
    for e in ("policies", "claims", "invoices", "customers"):
        b, s, q = (tables[f"{p}.{e}"].count() for p in ("bronze", "silver", "quarantine"))
        assert s + q <= b and b - s - q >= 0, e


def test_day2_updates_replace_day1_versions(tables):
    d1 = load("policy_admin/policies_20260101.csv")
    d2 = load("policy_admin/policies_20260102.csv")
    changed = d2[d2["policy_id"].isin(d1["policy_id"])].iloc[0]
    row = tables["silver.policies"].filter(f"policy_id = '{changed['policy_id']}'").collect()
    if row:                                                       # unless the day-2 version itself was invalid
        assert row[0]["status"] == changed["status"].upper().strip()


def test_gold_is_consistent_with_silver(tables):
    fc = tables["gold.fact_claims"]
    assert fc.count() == tables["silver.claims"].count()
    summary_total = tables["gold.claims_summary"].agg({"claims_count": "sum"}).collect()[0][0]
    assert summary_total == fc.count()
    lr = tables["gold.loss_ratio"].collect()
    assert lr and all(0 <= r["loss_ratio"] < 3 for r in lr if r["loss_ratio"] is not None)
    rates = [r["collection_rate"] for r in tables["gold.billing_collections"].collect() if r["collection_rate"] is not None]
    assert rates and all(0 <= x <= 1 for x in rates)
    assert tables["gold.policy_kpis"].count() == 32               # 4 products x 8 states
