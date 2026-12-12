# Data model

All data in this repository is synthetic. Domains mirror a typical insurance platform: **Policy Administration, Claims, Billing**.

## Source entities (Bronze/Silver)

| Entity | Key | Important columns |
|---|---|---|
| `customers` | `customer_id` | name, `dob`, `email`, `state` |
| `policies` | `policy_id` | `customer_id`, `product_code` (AUTO/HOME/LIFE/HEALTH), `start_date`, `end_date`, `premium_amount`, `status`, `agent_id`, `state` |
| `claims` | `claim_id` | `policy_id`, `claim_date`, `loss_date`, `claim_type`, `claimed_amount`, `approved_amount`, `status`, `adjuster_id` |
| `invoices` | `invoice_id` | `policy_id`, `invoice_date`, `due_date`, `amount_due`, `amount_paid`, `payment_date`, `payment_status` |

Every record has `updated_at`; the newest version of a key wins. Source formats differ on purpose: policy admin dates are `yyyy-MM-dd`,
billing dates are `dd-MM-yyyy`, claims arrive as JSON lines.

## Gold

* `fact_claims`, `fact_billing`: one row per claim / invoice, with `product_code`, `policy_state`, `customer_id` joined from Silver policies.
* `claims_summary`: by month x product x state: counts, claimed / approved amounts, approval ratio, average days to report, open claims.
* `policy_kpis`: by product x state: active policies, active premium, policies expiring in the next 30 days.
* `billing_collections`: by invoice month x product: billed, collected (overpayments capped at the amount due), collection rate, overdue amount.
* `loss_ratio`: paid claims / premium written by product and policy year (a simplification: premium written, not earned).
