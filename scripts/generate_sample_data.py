"""Generate SYNTHETIC insurance source data (policy administration, claims, billing).

Everything here is fake: names are drawn from small word lists, ids are sequential, amounts are random.
The data is deterministic (seeded) and deliberately contains data-quality problems so the Silver layer has something
to catch: duplicates, nulls, negative amounts, bad dates, unknown codes, orphan keys.

    python scripts/generate_sample_data.py                         # small committed sample (data/sample)
    python scripts/generate_sample_data.py --policies 60000 --out data/generated   # >50k-row batch for scale tests
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from datetime import date, timedelta
from pathlib import Path

FIRST = ["Aarav", "Diya", "Rohan", "Isha", "Kabir", "Meera", "Arjun", "Sana", "Vihaan", "Anaya", "Neil", "Tara",
         "Omar", "Lena", "Mateo", "Zoe", "Liam", "Maya", "Noah", "Ava"]
LAST = ["Sharma", "Patil", "Iyer", "Khan", "Gupta", "Joshi", "Nair", "Reddy", "Singh", "Mehta", "Rao", "Das"]
STATES = ["MH", "KA", "DL", "TN", "GJ", "WB", "UP", "RJ"]
PRODUCTS = ["AUTO", "HOME", "LIFE", "HEALTH"]
PREMIUM_RANGE = {"AUTO": (300, 1800), "HOME": (250, 1500), "LIFE": (400, 4000), "HEALTH": (500, 3500)}
CLAIM_TYPES = {"AUTO": ["COLLISION", "THEFT", "GLASS"], "HOME": ["FIRE", "WATER_DAMAGE", "BURGLARY"],
               "LIFE": ["DEATH_BENEFIT", "ACCIDENTAL"], "HEALTH": ["HOSPITALISATION", "OUTPATIENT", "SURGERY"]}

DAY1, DAY2 = "20260101", "20260102"
BASE = date(2025, 1, 1)
CUTOFF = date(2025, 12, 31)   # nothing in the day-1 files happens after this date


def num(text, default: float) -> float:
    try:
        return abs(float(text))
    except (TypeError, ValueError):
        return default


def ts(d: date, hour: int = 8) -> str:
    return f"{d.isoformat()}T{hour:02d}:00:00"


def write_csv(path: Path, header: list[str], rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=header)
        w.writeheader()
        w.writerows(rows)


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def make_customers(rng: random.Random, n: int) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        first, last = rng.choice(FIRST), rng.choice(LAST)
        rows.append({
            "customer_id": f"C{i:06d}", "first_name": first, "last_name": last,
            "dob": (date(1950, 1, 1) + timedelta(days=rng.randint(0, 20000))).isoformat(),
            "email": f"{first}.{last}{i}@example.com".lower(), "state": rng.choice(STATES),
            "updated_at": ts(BASE + timedelta(days=rng.randint(0, 300)))})
    return rows


def make_policies(rng: random.Random, n: int, n_customers: int) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        product = rng.choice(PRODUCTS)
        start = BASE + timedelta(days=rng.randint(0, 270))
        lo, hi = PREMIUM_RANGE[product]
        status = rng.choices(["ACTIVE", "LAPSED", "CANCELLED", "EXPIRED"], [80, 8, 7, 5])[0]
        rows.append({
            "policy_id": f"P{i:07d}", "customer_id": f"C{rng.randint(1, n_customers):06d}", "product_code": product,
            "start_date": start.isoformat(), "end_date": (start + timedelta(days=365)).isoformat(),
            "premium_amount": f"{rng.uniform(lo, hi):.2f}", "status": status, "agent_id": f"A{rng.randint(1, 40):03d}",
            "state": rng.choice(STATES), "updated_at": ts(start)})
    return rows


def make_claims(rng: random.Random, policies: list[dict], n: int, cutoff: date = CUTOFF) -> list[dict]:
    rows = []
    for i in range(1, n + 1):
        p = rng.choice(policies)
        start = date.fromisoformat(p["start_date"])
        room = max(6, (cutoff - start).days - 20)          # keep loss + reporting lag before the cutoff
        loss = start + timedelta(days=rng.randint(5, room))
        reported = min(loss + timedelta(days=rng.randint(0, 20)), cutoff)
        claimed = round(rng.uniform(200, 9000), 2)
        status = rng.choices(["OPEN", "UNDER_REVIEW", "APPROVED", "REJECTED", "PAID"], [10, 15, 15, 10, 50])[0]
        approved = 0.0 if status in ("OPEN", "UNDER_REVIEW", "REJECTED") else round(claimed * rng.uniform(0.6, 1.0), 2)
        rows.append({
            "claim_id": f"CL{i:07d}", "policy_id": p["policy_id"], "claim_date": reported.isoformat(),
            "loss_date": loss.isoformat(), "claim_type": rng.choice(CLAIM_TYPES[p["product_code"]]),
            "claimed_amount": f"{claimed:.2f}", "approved_amount": f"{approved:.2f}", "status": status,
            "adjuster_id": f"ADJ{rng.randint(1, 25):03d}", "updated_at": ts(min(reported + timedelta(days=rng.randint(0, 1)), cutoff), 10)})
    return rows


def make_invoices(rng: random.Random, policies: list[dict], per_policy: float) -> list[dict]:
    rows, n = [], 0
    for p in policies:
        count = int(per_policy) + (1 if rng.random() < per_policy % 1 else 0)
        start = date.fromisoformat(p["start_date"])
        for k in range(count):
            n += 1
            inv = start + timedelta(days=30 * k)
            due = inv + timedelta(days=15)
            amount = round(float(p["premium_amount"]) / 4, 2)
            outcome = rng.choices(["PAID", "PARTIAL", "UNPAID", "OVERDUE"], [70, 8, 7, 15])[0]
            paid = {"PAID": amount, "PARTIAL": round(amount * 0.5, 2), "UNPAID": 0.0, "OVERDUE": 0.0}[outcome]
            pay_date = (due - timedelta(days=rng.randint(0, 10))).strftime("%d-%m-%Y") if paid else ""
            rows.append({
                "invoice_id": f"INV{n:08d}", "policy_id": p["policy_id"], "invoice_date": inv.strftime("%d-%m-%Y"),
                "due_date": due.strftime("%d-%m-%Y"), "amount_due": f"{amount:.2f}", "amount_paid": f"{paid:.2f}",
                "payment_date": pay_date, "payment_status": outcome, "updated_at": ts(inv, 6)})
    return rows


# --------------------------------------------------------------------------------------------------------------
# deliberate data-quality problems (deterministic: always the same row positions)
# --------------------------------------------------------------------------------------------------------------
def poison_customers(rows: list[dict]) -> None:
    rows[3]["customer_id"] = ""                         # missing key
    rows[7]["customer_id"] = ""
    rows[11]["email"] = "not-an-email"                  # bad email
    rows[12]["email"] = "missing-at-sign.example.com"
    rows[15]["dob"] = "2099-01-01"                      # future dob
    rows[16]["dob"] = "1800-05-05"                      # implausible age
    rows.append(dict(rows[20]))                         # exact duplicate row


def poison_policies(rows: list[dict]) -> None:
    for i in (2, 9, 31):
        rows[i]["policy_id"] = ""                       # missing key
    for i in (4, 5, 6, 40):
        rows[i]["premium_amount"] = f"-{rows[i]['premium_amount']}"   # negative premium
    for i in (13, 14):
        rows[i]["premium_amount"] = "N/A"               # not a number
    for i in (20, 21):
        rows[i]["end_date"] = (date.fromisoformat(rows[i]["start_date"]) - timedelta(days=10)).isoformat()  # end < start
    for i in (50, 51, 52):
        rows[i]["product_code"] = "XXXX"                # unknown product
    rows[60]["status"] = "active "                      # needs trimming / upper-casing
    for i in (70, 71, 72, 73, 74):
        rows.append(dict(rows[i]))                      # exact duplicates


def poison_claims(rows: list[dict]) -> None:
    for i in (1, 8, 22, 40):
        rows[i]["claim_id"] = ""
    for i in (5, 6, 7):
        rows[i]["policy_id"] = f"P9{i:06d}"             # orphan: policy does not exist
    for i in (10, 11, 12):
        rows[i]["claimed_amount"] = f"-{rows[i]['claimed_amount']}"
    for i in (30, 31):
        rows[i]["loss_date"] = (date.fromisoformat(rows[i]["claim_date"]) + timedelta(days=5)).isoformat()  # loss after report
    for i in (50, 51):
        rows[i]["approved_amount"] = f"{float(rows[i]['claimed_amount']) * 1.5:.2f}"  # approved > claimed (warning)
    rows[60]["status"] = "paid"
    rows.append(dict(rows[70]))


def poison_invoices(rows: list[dict]) -> None:
    for i in (3, 17, 90, 91):
        rows[i]["invoice_id"] = ""
    for i in (20, 21, 22, 23):
        rows[i]["due_date"] = "31-02-2026"              # impossible date
    for i in (30, 31, 32):
        rows[i]["policy_id"] = f"P9{i:06d}"             # orphan
    for i in (40, 41, 42):
        rows[i]["amount_paid"] = f"{float(rows[i]['amount_due']) * 2:.2f}"  # overpayment (warning)
    rows.append(dict(rows[100]))
    rows.append(dict(rows[101]))


def day2_updates(rng: random.Random, rows: list[dict], key: str, mutate, n_updates: int, new_rows: list[dict]) -> list[dict]:
    """Day-2 file = changed versions of existing rows (later updated_at) + brand-new rows."""
    out = []
    candidates = [r for r in rows if r[key]]
    for r in rng.sample(candidates, min(n_updates, len(candidates))):
        c = dict(r)
        mutate(c)
        out.append(c)
    return out + new_rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=Path("data/sample"))
    ap.add_argument("--customers", type=int, default=400)
    ap.add_argument("--policies", type=int, default=600)
    ap.add_argument("--claims", type=int, default=120)
    ap.add_argument("--invoices-per-policy", type=float, default=3.0)
    ap.add_argument("--seed", type=int, default=42)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    out = a.out

    customers = make_customers(rng, a.customers)
    policies = make_policies(rng, a.policies, a.customers)
    claims = make_claims(rng, policies, a.claims)
    invoices = make_invoices(rng, policies, a.invoices_per_policy)
    clean_policies = [dict(p) for p in policies]       # day-2 claims are generated from the un-poisoned list
    big = a.policies >= 1000                            # poison only the small demo set; big sets are for scale
    if not big:
        poison_customers(customers)
        poison_policies(policies)
        poison_claims(claims)
        poison_invoices(invoices)

    cust_hdr = ["customer_id", "first_name", "last_name", "dob", "email", "state", "updated_at"]
    pol_hdr = ["policy_id", "customer_id", "product_code", "start_date", "end_date", "premium_amount", "status",
               "agent_id", "state", "updated_at"]
    inv_hdr = ["invoice_id", "policy_id", "invoice_date", "due_date", "amount_due", "amount_paid", "payment_date",
               "payment_status", "updated_at"]
    write_csv(out / "policy_admin" / f"customers_{DAY1}.csv", cust_hdr, customers)
    write_csv(out / "policy_admin" / f"policies_{DAY1}.csv", pol_hdr, policies)
    write_jsonl(out / "claims" / f"claims_{DAY1}.json", claims)
    write_csv(out / "billing" / f"invoices_{DAY1}.csv", inv_hdr, invoices)

    # ---- day 2: changes to existing records + new records (exercises incremental load and "latest wins") ----
    d2 = date(2026, 1, 2)

    def bump(r):
        r["updated_at"] = ts(d2, 9)

    def pol_change(r):
        bump(r)
        r["status"] = rng.choice(["LAPSED", "CANCELLED", "ACTIVE"])
        r["premium_amount"] = f"{num(r['premium_amount'], 500.0) * 1.05:.2f}"

    new_pol = make_policies(random.Random(a.seed + 1), max(20, a.policies // 10), a.customers)
    for j, r in enumerate(new_pol):
        r["policy_id"] = f"P{a.policies + j + 1:07d}"
        r["updated_at"] = ts(d2, 7)
    pol2 = day2_updates(rng, policies, "policy_id", pol_change, max(30, a.policies // 7), new_pol)
    write_csv(out / "policy_admin" / f"policies_{DAY2}.csv", pol_hdr, pol2)

    def claim_change(r):
        bump(r)
        r["status"] = "PAID"
        r["approved_amount"] = f"{num(r['claimed_amount'], 100.0) * 0.9:.2f}"

    new_claims = make_claims(random.Random(a.seed + 2), clean_policies, max(40, a.claims // 5), cutoff=date(2026, 1, 2))
    for j, r in enumerate(new_claims):
        r["claim_id"] = f"CL{a.claims + j + 1:07d}"
        r["updated_at"] = ts(d2, 11)
    write_jsonl(out / "claims" / f"claims_{DAY2}.json", day2_updates(rng, claims, "claim_id", claim_change, max(20, a.claims // 15), new_claims))

    def inv_change(r):
        bump(r)
        r["amount_paid"] = r["amount_due"]
        r["payment_status"] = "PAID"
        r["payment_date"] = "02-01-2026"

    new_inv = make_invoices(random.Random(a.seed + 3), new_pol, 2)
    for j, r in enumerate(new_inv):
        r["invoice_id"] = f"INV9{j + 1:07d}"
        r["updated_at"] = ts(d2, 6)
    write_csv(out / "billing" / f"invoices_{DAY2}.csv", inv_hdr, day2_updates(rng, invoices, "invoice_id", inv_change, max(50, len(invoices) // 8), new_inv))

    print(f"wrote synthetic data to {out}/  (customers={len(customers)} policies={len(policies)} claims={len(claims)} invoices={len(invoices)})")


if __name__ == "__main__":
    main()
