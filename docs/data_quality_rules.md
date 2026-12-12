# Data quality rules (Silver)

`ERROR` rows are quarantined (`insurance.quarantine.<entity>`: original values + `dq_errors`, an array of rule names).
`WARNING` rows are loaded and carry the rule names in `dq_warnings`. Rules live in `lakehouse/silver.py`.

| Entity | ERROR rules | WARNING rules |
|---|---|---|
| customers | `MISSING_CUSTOMER_ID`, `INVALID_EMAIL`, `INVALID_DOB`, `DOB_IN_FUTURE`, `DOB_IMPLAUSIBLE` (before 1900), `MISSING_UPDATED_AT` | `MISSING_EMAIL` |
| policies | `MISSING_POLICY_ID`, `MISSING_CUSTOMER_ID`, `UNKNOWN_PRODUCT`, `INVALID_START_DATE`, `INVALID_END_DATE`, `END_BEFORE_START`, `INVALID_PREMIUM`, `NEGATIVE_PREMIUM`, `MISSING_UPDATED_AT` | `UNKNOWN_STATUS` |
| claims | `MISSING_CLAIM_ID`, `MISSING_POLICY_ID`, `ORPHAN_POLICY`, `INVALID_CLAIM_DATE`, `INVALID_LOSS_DATE`, `LOSS_AFTER_CLAIM_DATE`, `INVALID_CLAIMED_AMOUNT`, `NEGATIVE_CLAIMED_AMOUNT` | `APPROVED_GT_CLAIMED`, `UNKNOWN_STATUS` |
| invoices | `MISSING_INVOICE_ID`, `MISSING_POLICY_ID`, `ORPHAN_POLICY`, `INVALID_INVOICE_DATE`, `INVALID_DUE_DATE`, `INVALID_AMOUNT_DUE`, `INVALID_AMOUNT_PAID` | `OVERPAYMENT`, `UNKNOWN_STATUS` |

Other behaviours:
* Strings are trimmed; `''`, `NULL`, `NONE`, `NAN` become real NULLs.
* Dates are parsed strictly: `31-02-2026` is rejected instead of rolling into March.
* Duplicates (exact copies or older versions of the same key) are collapsed to the newest version (`updated_at`, then later file, then later ingest).
* Claims/invoices whose policy is not in Silver are `ORPHAN_POLICY`. This includes children of policies that were themselves quarantined, so fixing and replaying a policy releases its claims and invoices on the next run.

## Problems planted in the synthetic data (`scripts/generate_sample_data.py`)

Missing keys, negative amounts, `N/A` in numeric fields, end date before start date, unknown product code, impossible dates, orphan
policy references, loss date after report date, approved above claimed, overpayments, exact duplicate rows, un-trimmed values.
See `docs/sample_output/quarantine_*.csv` for what the pipeline caught.
