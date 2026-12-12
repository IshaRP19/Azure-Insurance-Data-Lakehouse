"""Names, keys and business rules shared by every layer."""
from __future__ import annotations

CATALOG = "insurance"          # Unity Catalog catalog; notebooks take it as a widget

# entity -> business key and the column used to decide which version of a record is newest
ENTITIES = {
    "policies":  {"key": "policy_id",   "order": "updated_at"},
    "customers": {"key": "customer_id", "order": "updated_at"},
    "claims":    {"key": "claim_id",    "order": "updated_at"},
    "invoices":  {"key": "invoice_id",  "order": "updated_at"},
}


def table(layer: str, entity: str, catalog: str = CATALOG) -> str:
    """Three-level table name, e.g. insurance.silver.policies."""
    return f"{catalog}.{layer}.{entity}"


PRODUCT_CODES = ["AUTO", "HOME", "LIFE", "HEALTH"]
POLICY_STATUSES = ["ACTIVE", "LAPSED", "CANCELLED", "EXPIRED"]
CLAIM_STATUSES = ["OPEN", "UNDER_REVIEW", "APPROVED", "REJECTED", "PAID"]
PAYMENT_STATUSES = ["PAID", "PARTIAL", "UNPAID", "OVERDUE"]

# claim statuses that count as money paid out / still open (used by Gold)
PAID_CLAIM_STATUSES = ["PAID"]
OPEN_CLAIM_STATUSES = ["OPEN", "UNDER_REVIEW"]

SOURCE_DATE_FORMATS = {        # per source system; billing exports dd-MM-yyyy
    "policy_admin": "yyyy-MM-dd",
    "claims": "yyyy-MM-dd",
    "billing": "dd-MM-yyyy",
}
EMAIL_REGEX = r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$"
MIN_PLAUSIBLE_DOB = "1900-01-01"
