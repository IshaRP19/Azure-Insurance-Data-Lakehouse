import pytest
from pyspark.sql import functions as F

from conftest import bronze_df
from lakehouse import silver

POLICY = dict(policy_id="P1", customer_id="C1", product_code="AUTO", start_date="2025-03-01", end_date="2026-03-01",
              premium_amount="500.00", status="ACTIVE", agent_id="A1", state="MH", updated_at="2025-03-01T08:00:00")
CLAIM = dict(claim_id="CL1", policy_id="P1", claim_date="2025-06-10", loss_date="2025-06-01", claim_type="COLLISION",
             claimed_amount="1000.00", approved_amount="800.00", status="PAID", adjuster_id="ADJ1",
             updated_at="2025-06-11T10:00:00")
INVOICE = dict(invoice_id="INV1", policy_id="P1", invoice_date="01-04-2025", due_date="16-04-2025", amount_due="125.00",
               amount_paid="125.00", payment_date="10-04-2025", payment_status="PAID", updated_at="2025-04-01T06:00:00")
CUSTOMER = dict(customer_id="C1", first_name="isha", last_name="PATIL", dob="1990-04-12", email="Isha@Example.com",
                state="mh", updated_at="2025-01-01T08:00:00")


def run(fn, spark, rows, *args):
    valid, bad = fn(bronze_df(spark, rows), *args)
    return valid.collect(), bad.collect()


def errors(bad):
    return sorted({e for r in bad for e in r["dq_errors"]})


# ---- policies ---------------------------------------------------------------------------------------------------
def test_valid_policy_is_typed_trimmed_and_normalised(spark):
    row = {**POLICY, "status": " active ", "product_code": "auto", "state": "mh"}
    (v,), bad = run(silver.clean_policies, spark, [row])
    assert bad == []
    assert str(v["premium_amount"]) == "500.00" and str(v["start_date"]) == "2025-03-01"
    assert (v["status"], v["product_code"], v["state"]) == ("ACTIVE", "AUTO", "MH")
    assert v["dq_warnings"] == []


@pytest.mark.parametrize("change,expected", [
    ({"policy_id": ""}, "MISSING_POLICY_ID"),
    ({"policy_id": "NULL"}, "MISSING_POLICY_ID"),
    ({"customer_id": None}, "MISSING_CUSTOMER_ID"),
    ({"product_code": "XXXX"}, "UNKNOWN_PRODUCT"),
    ({"product_code": ""}, "UNKNOWN_PRODUCT"),
    ({"start_date": "2025-13-01"}, "INVALID_START_DATE"),
    ({"start_date": "01/03/2025"}, "INVALID_START_DATE"),
    ({"end_date": "2025-02-30"}, "INVALID_END_DATE"),
    ({"end_date": "2025-02-01"}, "END_BEFORE_START"),
    ({"premium_amount": "N/A"}, "INVALID_PREMIUM"),
    ({"premium_amount": "abc"}, "INVALID_PREMIUM"),
    ({"premium_amount": "-10.00"}, "NEGATIVE_PREMIUM"),
    ({"updated_at": "yesterday"}, "MISSING_UPDATED_AT"),
])
def test_policy_error_rules(spark, change, expected):
    valid, bad = run(silver.clean_policies, spark, [{**POLICY, **change}])
    assert valid == [] and expected in errors(bad)


def test_unknown_policy_status_is_a_warning_not_an_error(spark):
    (v,), bad = run(silver.clean_policies, spark, [{**POLICY, "status": "FROZEN"}])
    assert bad == [] and v["dq_warnings"] == ["UNKNOWN_STATUS"]


def test_quarantine_keeps_the_original_raw_values_and_lineage(spark):
    _, (q,) = run(silver.clean_policies, spark, [{**POLICY, "premium_amount": "N/A"}])
    assert q["premium_amount"] == "N/A" and q["policy_id"] == "P1" and q["_source_file"] == "f1.csv"
    assert list(q["dq_errors"]) == ["INVALID_PREMIUM"]


def test_a_row_can_break_several_rules(spark):
    _, bad = run(silver.clean_policies, spark, [{**POLICY, "product_code": "ZZ", "premium_amount": "-1"}])
    assert errors(bad) == ["NEGATIVE_PREMIUM", "UNKNOWN_PRODUCT"]


def test_latest_version_wins_and_exact_duplicates_collapse(spark):
    old = {**POLICY, "status": "ACTIVE", "updated_at": "2025-03-01T08:00:00"}
    new = {**POLICY, "status": "CANCELLED", "updated_at": "2025-08-01T08:00:00"}
    valid, bad = run(silver.clean_policies, spark, [old, new, old, old])
    assert bad == [] and [(r["policy_id"], r["status"]) for r in valid] == [("P1", "CANCELLED")]


def test_ties_on_updated_at_are_broken_by_the_later_file(spark):
    a = bronze_df(spark, [{**POLICY, "status": "ACTIVE"}], file="policies_20260101.csv")
    b = bronze_df(spark, [{**POLICY, "status": "LAPSED"}], file="policies_20260102.csv")
    valid, _ = silver.clean_policies(a.unionByName(b))
    assert [r["status"] for r in valid.collect()] == ["LAPSED"]


def test_each_key_is_deduplicated_independently(spark):
    rows = [{**POLICY, "policy_id": f"P{i}"} for i in range(5)] + [{**POLICY, "policy_id": "P0", "updated_at": "2025-09-01T00:00:00"}]
    valid, _ = run(silver.clean_policies, spark, rows)
    assert sorted(r["policy_id"] for r in valid) == ["P0", "P1", "P2", "P3", "P4"]


# ---- customers --------------------------------------------------------------------------------------------------
def test_customer_cleaning(spark):
    (v,), bad = run(silver.clean_customers, spark, [CUSTOMER])
    assert bad == [] and (v["first_name"], v["last_name"], v["email"], v["state"]) == ("Isha", "Patil", "isha@example.com", "MH")


@pytest.mark.parametrize("change,expected", [
    ({"customer_id": ""}, "MISSING_CUSTOMER_ID"),
    ({"email": "not-an-email"}, "INVALID_EMAIL"),
    ({"email": "a@b"}, "INVALID_EMAIL"),
    ({"dob": "2099-01-01"}, "DOB_IN_FUTURE"),
    ({"dob": "1800-05-05"}, "DOB_IMPLAUSIBLE"),
    ({"dob": "12/04/1990"}, "INVALID_DOB"),
])
def test_customer_error_rules(spark, change, expected):
    valid, bad = run(silver.clean_customers, spark, [{**CUSTOMER, **change}])
    assert valid == [] and expected in errors(bad)


def test_missing_email_is_only_a_warning(spark):
    (v,), bad = run(silver.clean_customers, spark, [{**CUSTOMER, "email": None}])
    assert bad == [] and v["dq_warnings"] == ["MISSING_EMAIL"]


# ---- claims -----------------------------------------------------------------------------------------------------
def policy_ids(spark, *ids):
    return spark.createDataFrame([(i,) for i in ids], ["policy_id"])


def test_valid_claim(spark):
    (v,), bad = run(silver.clean_claims, spark, [CLAIM], policy_ids(spark, "P1"))
    assert bad == [] and str(v["claimed_amount"]) == "1000.00" and str(v["loss_date"]) == "2025-06-01"


def test_claim_for_unknown_policy_is_quarantined_as_orphan(spark):
    valid, bad = run(silver.clean_claims, spark, [CLAIM, {**CLAIM, "claim_id": "CL2", "policy_id": "P404"}], policy_ids(spark, "P1"))
    assert [r["claim_id"] for r in valid] == ["CL1"] and errors(bad) == ["ORPHAN_POLICY"]


def test_orphan_check_is_skipped_without_a_policy_list(spark):
    valid, bad = run(silver.clean_claims, spark, [{**CLAIM, "policy_id": "P404"}])
    assert len(valid) == 1 and bad == []


@pytest.mark.parametrize("change,expected", [
    ({"claim_id": ""}, "MISSING_CLAIM_ID"),
    ({"claimed_amount": "-5"}, "NEGATIVE_CLAIMED_AMOUNT"),
    ({"claimed_amount": "n/a"}, "INVALID_CLAIMED_AMOUNT"),
    ({"claim_date": "2025-02-31"}, "INVALID_CLAIM_DATE"),
    ({"loss_date": "2025-07-01"}, "LOSS_AFTER_CLAIM_DATE"),
])
def test_claim_error_rules(spark, change, expected):
    valid, bad = run(silver.clean_claims, spark, [{**CLAIM, **change}], policy_ids(spark, "P1"))
    assert valid == [] and expected in errors(bad)


def test_approved_above_claimed_is_a_warning(spark):
    (v,), bad = run(silver.clean_claims, spark, [{**CLAIM, "approved_amount": "1500.00"}], policy_ids(spark, "P1"))
    assert bad == [] and v["dq_warnings"] == ["APPROVED_GT_CLAIMED"]


def test_claim_updates_replace_earlier_versions(spark):
    rows = [{**CLAIM, "status": "OPEN", "updated_at": "2025-06-11T10:00:00"}, {**CLAIM, "status": "PAID", "updated_at": "2025-07-01T10:00:00"}]
    (v,), _ = run(silver.clean_claims, spark, rows, policy_ids(spark, "P1"))
    assert v["status"] == "PAID"


# ---- invoices ---------------------------------------------------------------------------------------------------
def test_valid_invoice_parses_dd_mm_yyyy(spark):
    (v,), bad = run(silver.clean_invoices, spark, [INVOICE], policy_ids(spark, "P1"))
    assert bad == [] and str(v["invoice_date"]) == "2025-04-01" and str(v["payment_date"]) == "2025-04-10"


def test_impossible_calendar_date_is_rejected_not_rolled_over(spark):
    valid, bad = run(silver.clean_invoices, spark, [{**INVOICE, "due_date": "31-02-2026"}], policy_ids(spark, "P1"))
    assert valid == [] and errors(bad) == ["INVALID_DUE_DATE"]


def test_wrong_date_format_is_rejected(spark):
    _, bad = run(silver.clean_invoices, spark, [{**INVOICE, "invoice_date": "2025-04-01"}], policy_ids(spark, "P1"))
    assert errors(bad) == ["INVALID_INVOICE_DATE"]


def test_unpaid_invoice_without_payment_date_is_valid(spark):
    (v,), bad = run(silver.clean_invoices, spark, [{**INVOICE, "amount_paid": "0.00", "payment_date": "", "payment_status": "UNPAID"}], policy_ids(spark, "P1"))
    assert bad == [] and v["payment_date"] is None


def test_overpayment_is_a_warning(spark):
    (v,), bad = run(silver.clean_invoices, spark, [{**INVOICE, "amount_paid": "250.00"}], policy_ids(spark, "P1"))
    assert bad == [] and v["dq_warnings"] == ["OVERPAYMENT"]


def test_invoice_orphan_and_missing_id(spark):
    _, bad = run(silver.clean_invoices, spark, [{**INVOICE, "policy_id": "P404"}, {**INVOICE, "invoice_id": ""}], policy_ids(spark, "P1"))
    assert errors(bad) == ["MISSING_INVOICE_ID", "ORPHAN_POLICY"]


def test_empty_batch_returns_empty_results(spark):
    empty = bronze_df(spark, [POLICY]).filter("1 = 0")
    v, b = silver.clean_policies(empty)
    assert v.count() == 0 and b.count() == 0
