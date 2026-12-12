from datetime import date
from decimal import Decimal as D

from pyspark.sql import functions as F
from pyspark.sql.types import DateType, DecimalType, StringType, StructField, StructType

from lakehouse import gold

AS_OF = date(2026, 1, 2)
DEC = DecimalType(12, 2)


def df(spark, rows, fields):
    schema = StructType([StructField(n, {"s": StringType(), "d": DateType(), "m": DEC}[t], True) for n, t in fields])
    return spark.createDataFrame(rows, schema)


POLICY_FIELDS = [("policy_id", "s"), ("customer_id", "s"), ("product_code", "s"), ("start_date", "d"), ("end_date", "d"),
                 ("premium_amount", "m"), ("status", "s"), ("state", "s")]
CLAIM_FIELDS = [("claim_id", "s"), ("policy_id", "s"), ("claim_date", "d"), ("loss_date", "d"), ("claim_type", "s"),
                ("claimed_amount", "m"), ("approved_amount", "m"), ("status", "s"), ("adjuster_id", "s")]
INV_FIELDS = [("invoice_id", "s"), ("policy_id", "s"), ("invoice_date", "d"), ("due_date", "d"), ("payment_date", "d"),
              ("amount_due", "m"), ("amount_paid", "m"), ("payment_status", "s")]


def policies(spark):
    return df(spark, [
        ("P1", "C1", "AUTO", date(2025, 3, 1), date(2026, 3, 1), D("1000"), "ACTIVE", "MH"),
        ("P2", "C2", "AUTO", date(2025, 5, 1), date(2026, 1, 20), D("500"), "ACTIVE", "MH"),   # expires in 18 days
        ("P3", "C3", "AUTO", date(2025, 6, 1), date(2026, 6, 1), D("700"), "LAPSED", "KA"),
        ("P4", "C4", "HOME", date(2024, 2, 1), date(2025, 2, 1), D("0"), "EXPIRED", "KA"),     # zero premium
    ], POLICY_FIELDS)


def claims(spark):
    return df(spark, [
        ("CL1", "P1", date(2025, 6, 10), date(2025, 6, 1), "COLLISION", D("1000"), D("800"), "PAID", "A1"),
        ("CL2", "P1", date(2025, 6, 20), date(2025, 6, 15), "GLASS", D("200"), D("0"), "OPEN", "A1"),
        ("CL3", "P3", date(2025, 7, 5), date(2025, 7, 1), "THEFT", D("600"), D("300"), "PAID", "A2"),
        ("CL4", "P404", date(2025, 7, 5), date(2025, 7, 1), "THEFT", D("100"), D("0"), "OPEN", "A2"),  # no policy
    ], CLAIM_FIELDS)


def rows(frame, key):
    return {tuple(r[k] for k in key): r for r in frame.collect()}


def test_fact_claims_joins_policy_attributes_and_keeps_unmatched_claims(spark):
    f = gold.build_fact_claims(claims(spark), policies(spark))
    r = rows(f, ["claim_id"])
    assert r[("CL1",)]["product_code"] == "AUTO" and r[("CL1",)]["policy_state"] == "MH"
    assert r[("CL1",)]["days_to_report"] == 9 and str(r[("CL1",)]["claim_month"]) == "2025-06-01"
    assert r[("CL4",)]["product_code"] is None and f.count() == 4          # left join: orphan stays visible


def test_claims_summary_counts_amounts_and_ratio(spark):
    s = gold.claims_summary(gold.build_fact_claims(claims(spark), policies(spark)))
    r = rows(s, ["claim_month", "product_code", "policy_state"])
    june = r[(date(2025, 6, 1), "AUTO", "MH")]
    assert june["claims_count"] == 2 and june["total_claimed"] == D("1200.00") and june["total_approved"] == D("800.00")
    assert june["open_claims"] == 1 and june["approval_ratio"] == D("0.6667") and float(june["avg_days_to_report"]) == 7.0


def test_policy_kpis_active_premium_and_expiring(spark):
    k = rows(gold.policy_kpis(policies(spark), AS_OF), ["product_code", "state"])
    mh = k[("AUTO", "MH")]
    assert (mh["active_policies"], mh["total_policies"], mh["active_premium"], mh["expiring_next_30d"]) == (2, 2, D("1500.00"), 1)
    ka = k[("AUTO", "KA")]
    assert ka["active_policies"] == 0 and ka["active_premium"] == D("0.00") and str(ka["snapshot_date"]) == "2026-01-02"


def invoices(spark):
    return df(spark, [
        ("I1", "P1", date(2025, 10, 1), date(2025, 10, 16), date(2025, 10, 10), D("100"), D("100"), "PAID"),
        ("I2", "P1", date(2025, 10, 5), date(2025, 10, 20), None, D("100"), D("0"), "OVERDUE"),
        ("I3", "P2", date(2025, 10, 9), date(2025, 10, 24), date(2025, 10, 12), D("100"), D("150"), "PAID"),      # overpaid
        ("I4", "P2", date(2025, 10, 9), date(2026, 3, 1), None, D("100"), D("40"), "PARTIAL"),                  # not yet due
    ], INV_FIELDS)


def test_fact_billing_outstanding_and_overdue_flags(spark):
    f = rows(gold.build_fact_billing(invoices(spark), policies(spark), AS_OF), ["invoice_id"])
    assert f[("I2",)]["outstanding_amount"] == D("100.00") and f[("I2",)]["is_overdue"] is True
    assert f[("I3",)]["outstanding_amount"] == D("0.00") and f[("I3",)]["is_overdue"] is False   # overpayment is not negative
    assert f[("I4",)]["outstanding_amount"] == D("60.00") and f[("I4",)]["is_overdue"] is False  # due date still ahead


def test_billing_collections_caps_overpayment_and_totals_overdue(spark):
    fb = gold.build_fact_billing(invoices(spark), policies(spark), AS_OF)
    r = gold.billing_collections(fb).collect()
    assert len(r) == 1
    oct_auto = r[0]
    assert oct_auto["invoices_count"] == 4 and oct_auto["billed_amount"] == D("400.00")
    assert oct_auto["collected_amount"] == D("240.00")             # 100 + 0 + min(150,100) + 40
    assert oct_auto["overdue_amount"] == D("100.00") and oct_auto["overdue_invoices"] == 1
    assert oct_auto["collection_rate"] == D("0.6000")


def test_loss_ratio_uses_paid_claims_only_and_handles_zero_premium(spark):
    fc = gold.build_fact_claims(claims(spark), policies(spark))
    lr = rows(gold.loss_ratio(policies(spark), fc), ["product_code", "policy_year"])
    auto = lr[("AUTO", 2025)]
    assert auto["premium_written"] == D("2200.00") and auto["paid_claims"] == D("1100.00") and auto["loss_ratio"] == D("0.5000")
    home = lr[("HOME", 2024)]
    assert home["paid_claims"] == D("0.00") and home["loss_ratio"] is None       # zero premium -> NULL, not an error


def test_empty_inputs_produce_empty_outputs(spark):
    empty_claims = claims(spark).filter("1 = 0")
    fc = gold.build_fact_claims(empty_claims, policies(spark))
    assert fc.count() == 0 and gold.claims_summary(fc).count() == 0
