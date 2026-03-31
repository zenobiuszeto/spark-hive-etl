-- ─────────────────────────────────────────────────────────────────────────────
--  Hive DDL — etl_accounts database
--  Run via: beeline -u jdbc:hive2://localhost:10000 -f sql/create_tables.sql
--           or spark.sql(<statement>)
-- ─────────────────────────────────────────────────────────────────────────────

CREATE DATABASE IF NOT EXISTS etl_accounts
  COMMENT 'ETL sample — accounts pipeline'
  LOCATION '/opt/hive/data/warehouse/etl_accounts.db';

USE etl_accounts;


-- ── 1. Enriched / clean accounts ────────────────────────────────────────────
--     Partitioned by country + open_year for efficient region/year scans.
--     Format: ORC + Snappy (columnar, compressed — best for Hive analytics)
-- ─────────────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS accounts_clean (
    account_id              STRING     COMMENT 'Unique UUID for each account',
    customer_id             STRING     COMMENT 'UUID linking account to customer',
    first_name              STRING,
    last_name               STRING,
    full_name               STRING     COMMENT 'Derived: first_name + last_name',
    email                   STRING,
    phone                   STRING,
    date_of_birth           DATE,
    account_type            STRING     COMMENT 'CHECKING|SAVINGS|CREDIT|LOAN|INVESTMENT',
    account_status          STRING     COMMENT 'ACTIVE|INACTIVE|SUSPENDED|CLOSED',
    balance                 DOUBLE     COMMENT 'Current account balance (USD)',
    credit_limit            DOUBLE     COMMENT 'Credit limit (CREDIT accounts only)',
    open_date               DATE,
    last_transaction        TIMESTAMP,
    state                   STRING,
    city                    STRING,
    zip_code                STRING,
    risk_score              INT        COMMENT '1-100 risk score',
    kyc_verified            BOOLEAN,
    currency                STRING,
    -- Derived columns
    account_age_days        INT        COMMENT 'Days since account opened',
    days_since_last_txn     INT        COMMENT 'Days since last transaction',
    balance_tier            STRING     COMMENT 'NEGATIVE|LOW|MID|HIGH|PREMIUM',
    risk_band               STRING     COMMENT 'UNKNOWN|LOW|MEDIUM|HIGH|CRITICAL',
    is_overdrawn            BOOLEAN,
    customer_account_count  INT        COMMENT 'Total accounts per customer',
    open_month              INT        COMMENT 'Month of account opening (1-12)',
    -- ETL metadata
    etl_run_id              STRING,
    etl_load_ts             TIMESTAMP
)
COMMENT 'DQ-passed, enriched account records'
PARTITIONED BY (
    country    STRING  COMMENT 'ISO-2 country code',
    open_year  INT     COMMENT 'Year account was opened'
)
STORED AS ORC
TBLPROPERTIES (
    'orc.compress'                    = 'SNAPPY',
    'transactional'                   = 'false',
    'auto.purge'                      = 'true'
);


-- ── 2. Quarantine / DQ-failed records ───────────────────────────────────────
CREATE TABLE IF NOT EXISTS accounts_quarantine (
    account_id              STRING,
    customer_id             STRING,
    first_name              STRING,
    last_name               STRING,
    email                   STRING,
    phone                   STRING,
    date_of_birth           STRING     COMMENT 'Raw string — may be unparseable',
    account_type            STRING,
    account_status          STRING,
    balance                 STRING     COMMENT 'Raw string — may be dirty',
    credit_limit            STRING,
    open_date               STRING,
    last_transaction        STRING,
    country                 STRING,
    state                   STRING,
    city                    STRING,
    zip_code                STRING,
    risk_score              STRING,
    kyc_verified            STRING,
    currency                STRING,
    -- DQ flags
    dq_valid_account_id     BOOLEAN,
    dq_valid_customer_id    BOOLEAN,
    dq_valid_account_type   BOOLEAN,
    dq_valid_account_status BOOLEAN,
    dq_valid_balance        BOOLEAN,
    dq_valid_email          BOOLEAN,
    dq_valid_open_date      BOOLEAN,
    dq_valid_risk_score     BOOLEAN,
    dq_valid_currency       BOOLEAN,
    dq_pass                 BOOLEAN,
    etl_run_id              STRING,
    etl_load_ts             TIMESTAMP
)
COMMENT 'DQ-failed records for investigation and reprocessing'
PARTITIONED BY (open_year INT)
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');


-- ── 3. DQ metrics history ────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dq_metrics (
    run_id          STRING     COMMENT 'Pipeline run identifier',
    run_ts          TIMESTAMP  COMMENT 'UTC timestamp of pipeline run',
    total_records   BIGINT,
    dq_passed       BIGINT,
    dq_failed       BIGINT,
    pass_rate_pct   DOUBLE
)
COMMENT 'DQ metrics appended each pipeline run'
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');


-- ── 4. Pre-aggregated summary ─────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS account_summary (
    country              STRING,
    account_type         STRING,
    balance_tier         STRING,
    risk_band            STRING,
    currency             STRING,
    account_count        BIGINT,
    total_balance        DOUBLE,
    avg_balance          DOUBLE,
    min_balance          DOUBLE,
    max_balance          DOUBLE,
    avg_risk_score       DOUBLE,
    avg_account_age_days DOUBLE,
    overdrawn_count      BIGINT,
    kyc_verified_count   BIGINT,
    summary_ts           TIMESTAMP
)
COMMENT 'Pre-aggregated rollup — refreshed on each ETL run'
STORED AS ORC
TBLPROPERTIES ('orc.compress' = 'SNAPPY');
