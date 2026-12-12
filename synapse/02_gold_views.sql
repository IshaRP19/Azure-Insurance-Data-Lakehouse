-- Views over the Gold Delta tables. Serverless SQL reads the Delta transaction log, so views always show the latest
-- committed version. Gold tables are written by databricks/gold/*.py to
--   lakehouse/gold/<table>/   (use an external location / managed path that matches your catalog setup)
USE insurance_gold;
GO

CREATE OR ALTER VIEW gold.vw_fact_claims AS
SELECT * FROM OPENROWSET(BULK 'gold/fact_claims/', DATA_SOURCE = 'lakehouse', FORMAT = 'DELTA') AS r;
GO

CREATE OR ALTER VIEW gold.vw_fact_billing AS
SELECT * FROM OPENROWSET(BULK 'gold/fact_billing/', DATA_SOURCE = 'lakehouse', FORMAT = 'DELTA') AS r;
GO

CREATE OR ALTER VIEW gold.vw_claims_summary AS
SELECT * FROM OPENROWSET(BULK 'gold/claims_summary/', DATA_SOURCE = 'lakehouse', FORMAT = 'DELTA') AS r;
GO

CREATE OR ALTER VIEW gold.vw_policy_kpis AS
SELECT * FROM OPENROWSET(BULK 'gold/policy_kpis/', DATA_SOURCE = 'lakehouse', FORMAT = 'DELTA') AS r;
GO

CREATE OR ALTER VIEW gold.vw_billing_collections AS
SELECT * FROM OPENROWSET(BULK 'gold/billing_collections/', DATA_SOURCE = 'lakehouse', FORMAT = 'DELTA') AS r;
GO

CREATE OR ALTER VIEW gold.vw_loss_ratio AS
SELECT * FROM OPENROWSET(BULK 'gold/loss_ratio/', DATA_SOURCE = 'lakehouse', FORMAT = 'DELTA') AS r;
GO

-- A business-friendly view for Power BI: portfolio health per product in one row
CREATE OR ALTER VIEW gold.vw_product_scorecard AS
SELECT  p.product_code,
        SUM(p.active_policies)                                           AS active_policies,
        SUM(p.active_premium)                                            AS active_premium,
        SUM(p.expiring_next_30d)                                         AS expiring_next_30d,
        l.loss_ratio_all_years,
        c.collection_rate_all_months
FROM gold.vw_policy_kpis AS p
LEFT JOIN (SELECT product_code, SUM(paid_claims) / NULLIF(SUM(premium_written), 0) AS loss_ratio_all_years
           FROM gold.vw_loss_ratio GROUP BY product_code) AS l ON l.product_code = p.product_code
LEFT JOIN (SELECT product_code, SUM(collected_amount) / NULLIF(SUM(billed_amount), 0) AS collection_rate_all_months
           FROM gold.vw_billing_collections GROUP BY product_code) AS c ON c.product_code = p.product_code
GROUP BY p.product_code, l.loss_ratio_all_years, c.collection_rate_all_months;
GO

-- Example queries
-- Top 10 claim-heavy product/state combinations:
--   SELECT TOP 10 product_code, policy_state, SUM(claims_count) AS claims, SUM(total_approved) AS approved
--   FROM gold.vw_claims_summary GROUP BY product_code, policy_state ORDER BY claims DESC;
-- Overdue exposure by product:
--   SELECT product_code, SUM(overdue_amount) AS overdue FROM gold.vw_billing_collections GROUP BY product_code;
