-- ─────────────────────────────────────────────────────────────────────────────
--  Sample analytics queries for the etl_accounts database.
--  Run via beeline, HiveServer2, or spark.sql().
-- ─────────────────────────────────────────────────────────────────────────────

USE etl_accounts;


-- ━━━  1. Overall pipeline health snapshot  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    run_id,
    run_ts,
    total_records,
    dq_passed,
    dq_failed,
    ROUND(pass_rate_pct, 2) AS pass_rate_pct
FROM dq_metrics
ORDER BY run_ts DESC
LIMIT 10;


-- ━━━  2. Account distribution by country & type  ━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    country,
    account_type,
    COUNT(*)                        AS account_count,
    ROUND(AVG(balance), 2)          AS avg_balance,
    ROUND(SUM(balance) / 1e6, 2)   AS total_balance_M,
    ROUND(AVG(risk_score), 1)       AS avg_risk_score,
    SUM(CAST(is_overdrawn AS INT))  AS overdrawn_count
FROM accounts_clean
GROUP BY country, account_type
ORDER BY country, account_count DESC;


-- ━━━  3. Balance tier breakdown  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    balance_tier,
    COUNT(*)                      AS accounts,
    ROUND(100.0 * COUNT(*) /
          SUM(COUNT(*)) OVER(), 2) AS pct_of_total,
    ROUND(AVG(balance), 2)        AS avg_balance,
    ROUND(MIN(balance), 2)        AS min_balance,
    ROUND(MAX(balance), 2)        AS max_balance
FROM accounts_clean
GROUP BY balance_tier
ORDER BY
    CASE balance_tier
        WHEN 'NEGATIVE' THEN 0
        WHEN 'LOW'      THEN 1
        WHEN 'MID'      THEN 2
        WHEN 'HIGH'     THEN 3
        WHEN 'PREMIUM'  THEN 4
    END;


-- ━━━  4. Risk band analysis  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    risk_band,
    account_type,
    COUNT(*)                      AS accounts,
    ROUND(AVG(balance), 2)        AS avg_balance,
    SUM(CAST(is_overdrawn AS INT)) AS overdrawn_count,
    ROUND(AVG(account_age_days))  AS avg_age_days
FROM accounts_clean
WHERE risk_band != 'UNKNOWN'
GROUP BY risk_band, account_type
ORDER BY risk_band, account_type;


-- ━━━  5. Top 10 cities by total deposits (SAVINGS + CHECKING)  ━━━━━━━━━━━━━
SELECT
    city,
    country,
    COUNT(*)                     AS accounts,
    ROUND(SUM(balance) / 1e6, 2) AS total_deposits_M,
    ROUND(AVG(balance), 2)       AS avg_balance
FROM accounts_clean
WHERE account_type IN ('SAVINGS', 'CHECKING')
  AND balance > 0
GROUP BY city, country
ORDER BY total_deposits_M DESC
LIMIT 10;


-- ━━━  6. Overdrawn accounts summary  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    country,
    account_type,
    COUNT(*)                     AS overdrawn_count,
    ROUND(AVG(balance), 2)       AS avg_overdrawn_balance,
    ROUND(MIN(balance), 2)       AS worst_balance
FROM accounts_clean
WHERE is_overdrawn = TRUE
GROUP BY country, account_type
ORDER BY overdrawn_count DESC;


-- ━━━  7. KYC compliance by country  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    country,
    COUNT(*)                                     AS total_accounts,
    SUM(CAST(kyc_verified AS INT))               AS kyc_verified_count,
    COUNT(*) - SUM(CAST(kyc_verified AS INT))    AS not_verified_count,
    ROUND(100.0 * SUM(CAST(kyc_verified AS INT))
          / COUNT(*), 1)                         AS kyc_rate_pct
FROM accounts_clean
WHERE kyc_verified IS NOT NULL
GROUP BY country
ORDER BY kyc_rate_pct ASC;


-- ━━━  8. Monthly account openings trend  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    open_year,
    open_month,
    account_type,
    COUNT(*)               AS new_accounts,
    ROUND(AVG(balance), 2) AS avg_initial_balance
FROM accounts_clean
GROUP BY open_year, open_month, account_type
ORDER BY open_year, open_month, account_type;


-- ━━━  9. High-value customer concentration  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
-- Customers with PREMIUM or HIGH balance accounts and multiple accounts
SELECT
    customer_id,
    customer_account_count              AS total_accounts,
    COUNT(*)                            AS premium_accounts,
    ROUND(SUM(balance), 2)             AS total_balance,
    COLLECT_LIST(account_type)         AS account_types,
    COLLECT_LIST(country)              AS countries
FROM accounts_clean
WHERE balance_tier IN ('PREMIUM', 'HIGH')
GROUP BY customer_id, customer_account_count
HAVING COUNT(*) >= 2
ORDER BY total_balance DESC
LIMIT 20;


-- ━━━  10. DQ failure breakdown by rule  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    'dq_valid_account_id'      AS rule, SUM(CASE WHEN NOT dq_valid_account_id     THEN 1 ELSE 0 END) AS failures FROM accounts_quarantine
UNION ALL
SELECT 'dq_valid_customer_id',          SUM(CASE WHEN NOT dq_valid_customer_id    THEN 1 ELSE 0 END) FROM accounts_quarantine
UNION ALL
SELECT 'dq_valid_account_type',         SUM(CASE WHEN NOT dq_valid_account_type   THEN 1 ELSE 0 END) FROM accounts_quarantine
UNION ALL
SELECT 'dq_valid_account_status',       SUM(CASE WHEN NOT dq_valid_account_status THEN 1 ELSE 0 END) FROM accounts_quarantine
UNION ALL
SELECT 'dq_valid_balance',              SUM(CASE WHEN NOT dq_valid_balance         THEN 1 ELSE 0 END) FROM accounts_quarantine
UNION ALL
SELECT 'dq_valid_email',                SUM(CASE WHEN NOT dq_valid_email           THEN 1 ELSE 0 END) FROM accounts_quarantine
UNION ALL
SELECT 'dq_valid_open_date',            SUM(CASE WHEN NOT dq_valid_open_date       THEN 1 ELSE 0 END) FROM accounts_quarantine
UNION ALL
SELECT 'dq_valid_risk_score',           SUM(CASE WHEN NOT dq_valid_risk_score      THEN 1 ELSE 0 END) FROM accounts_quarantine
UNION ALL
SELECT 'dq_valid_currency',             SUM(CASE WHEN NOT dq_valid_currency        THEN 1 ELSE 0 END) FROM accounts_quarantine;


-- ━━━  11. Credit utilisation (CREDIT accounts)  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━
SELECT
    country,
    risk_band,
    COUNT(*)                               AS credit_accounts,
    ROUND(AVG(credit_limit), 0)            AS avg_credit_limit,
    ROUND(AVG(-balance), 0)               AS avg_utilised,
    ROUND(100.0 * AVG(-balance / NULLIF(credit_limit, 0)), 1) AS avg_util_pct
FROM accounts_clean
WHERE account_type = 'CREDIT'
  AND credit_limit > 0
GROUP BY country, risk_band
ORDER BY avg_util_pct DESC;


-- ━━━  12. Dormant account detection  ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
-- Accounts with status ACTIVE but no transaction in 365+ days
SELECT
    country,
    account_type,
    COUNT(*)               AS dormant_count,
    ROUND(AVG(balance), 2) AS avg_balance
FROM accounts_clean
WHERE account_status = 'ACTIVE'
  AND days_since_last_txn > 365
GROUP BY country, account_type
ORDER BY dormant_count DESC;
