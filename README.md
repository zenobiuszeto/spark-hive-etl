# Spark + Hive ETL Sample App — 1M Accounts

A production-style **Extract → Transform → Load** pipeline built with **PySpark 3.5** and **Apache Hive 3.1**, processing ~1 million synthetic bank account records.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        ETL Pipeline                                  │
│                                                                       │
│  generate_data.py ──► CSV files (10 × 100k chunks)                  │
│         │                                                             │
│         ▼                                                             │
│  ┌─────────────┐   ┌───────────────────┐   ┌────────────────────┐   │
│  │   EXTRACT   │──►│    TRANSFORM      │──►│       LOAD         │   │
│  │  extract.py │   │   transform.py    │   │     load.py        │   │
│  │             │   │  1. Cleanse       │   │                    │   │
│  │ Read CSVs   │   │  2. Validate (DQ) │   │ accounts_clean     │   │
│  │ with schema │   │  3. Enrich        │   │ accounts_quarantine│   │
│  └─────────────┘   └───────────────────┘   │ account_summary   │   │
│                            │               │ dq_metrics        │   │
│                     ┌──────┴──────┐        └────────────────────┘   │
│                     │             │              (Hive / ORC)        │
│                  DQ Pass      DQ Fail                                │
│                (enriched)  (quarantine)                              │
└─────────────────────────────────────────────────────────────────────┘
```

## Docker Services

| Service | Port | Description |
|---|---|---|
| `postgres` | 5432 | Hive metastore backend |
| `hive-metastore` | 9083 | Thrift metastore service |
| `hiveserver2` | 10000, 10002 | JDBC server + Web UI |
| `spark-master` | 8080, 7077 | Spark Master + Web UI |
| `spark-worker` | 8081 | Spark Worker Web UI |
| `etl-runner` | — | One-shot ETL job container |

## Quick Start

### Option A — Docker Compose (full stack, recommended)

```bash
# 1. Start and run the full pipeline
bash scripts/run-pipeline.sh

# With a custom record count
bash scripts/run-pipeline.sh 500000

# Clean run (wipe Hive warehouse + Postgres)
bash scripts/run-pipeline.sh 1000000 --clean
```

### Option B — Local Spark (no Docker required)

```bash
# Prerequisites: Python 3.9+, Java 11+, SPARK_HOME set
pip install -r requirements.txt

# Run with 50k records (lighter for laptops)
bash scripts/run-local.sh 50000
```

### Option C — Step by step

```bash
# 1. Start infrastructure
docker compose up -d postgres hive-metastore hiveserver2 spark-master spark-worker

# 2. Generate synthetic data
docker compose run --rm etl-runner python src/generate_data.py

# 3. Run Spark ETL
docker compose run --rm etl-runner \
  /opt/bitnami/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.sql.catalogImplementation=hive \
    --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083 \
    src/pipeline.py

# 4. Query results in HiveServer2
docker compose exec hiveserver2 \
  beeline -u 'jdbc:hive2://localhost:10000' \
  -f /app/sql/analytics_queries.sql
```

---

## Project Structure

```
spark-hive-etl/
├── docker-compose.yml          # Full stack definition
├── requirements.txt
├── conf/
│   ├── hive-site.xml           # Hive + Metastore configuration
│   └── spark-defaults.conf     # Spark tuning knobs
├── src/
│   ├── generate_data.py        # Synthetic data generator (~1M accounts)
│   ├── extract.py              # E — Read CSVs into Spark DataFrame
│   ├── transform.py            # T — Cleanse → Validate → Enrich
│   ├── load.py                 # L — Write Hive tables (ORC, partitioned)
│   ├── pipeline.py             # Orchestrator (Docker / cluster mode)
│   └── pipeline_local.py       # Orchestrator (local / laptop mode)
├── sql/
│   ├── create_tables.sql       # Hive DDL (auto-created by pipeline)
│   └── analytics_queries.sql   # 12 sample analytics queries
├── scripts/
│   ├── run-pipeline.sh         # Docker Compose runner
│   └── run-local.sh            # Local Spark runner
└── data/                       # Created at runtime
    ├── raw/                    # Generated CSV files
    └── warehouse/              # Hive / Parquet tables (local mode)
```

---

## Data Model

### Raw synthetic data (20 columns, ~5% intentionally dirty)

| Column | Type | Notes |
|---|---|---|
| `account_id` | UUID | Unique per account |
| `customer_id` | UUID | Customers can own multiple accounts |
| `first_name / last_name` | String | May have whitespace noise |
| `email` | String | ~5% malformed |
| `phone` | String | Mixed formats |
| `date_of_birth` | String | 4 mixed date formats |
| `account_type` | String | CHECKING, SAVINGS, CREDIT, LOAN, INVESTMENT |
| `account_status` | String | ACTIVE, INACTIVE, SUSPENDED, CLOSED, NULL |
| `balance` | String | May include `$`, commas, or be NULL |
| `credit_limit` | String | CREDIT accounts only |
| `open_date` | String | ISO date |
| `last_transaction` | String | ISO datetime (8% NULL) |
| `country` | String | US, CA, GB, AU, DE, FR, IN, MX |
| `risk_score` | String | 1–100 (some out of range / null) |
| `kyc_verified` | String | Boolean variants: true/yes/1/FALSE/no |
| `currency` | String | USD, EUR, GBP, CAD, AUD |

### Hive tables (ORC, Snappy compressed)

| Table | Rows | Partition | Description |
|---|---|---|---|
| `etl_accounts.accounts_clean` | ~950k | `country, open_year` | Enriched, DQ-passed |
| `etl_accounts.accounts_quarantine` | ~50k | `open_year` | DQ-failed with flags |
| `etl_accounts.account_summary` | ~500 | — | Pre-aggregated rollup |
| `etl_accounts.dq_metrics` | 1/run | — | DQ run history |

### Derived / enriched columns

| Column | Description |
|---|---|
| `full_name` | Concatenated first + last name |
| `account_age_days` | Days since `open_date` |
| `days_since_last_txn` | Days since last transaction |
| `balance_tier` | NEGATIVE / LOW / MID / HIGH / PREMIUM |
| `risk_band` | LOW / MEDIUM / HIGH / CRITICAL |
| `is_overdrawn` | True for negative CHECKING/SAVINGS |
| `customer_account_count` | Window aggregation: accounts per customer |
| `open_year / open_month` | Partition columns |

---

## Transform Pipeline (DQ Rules)

| Rule | Mandatory? | Description |
|---|---|---|
| `dq_valid_account_id` | ✓ | Non-null, non-empty UUID |
| `dq_valid_customer_id` | ✓ | Non-null |
| `dq_valid_account_type` | ✓ | Must be in allowed enum set |
| `dq_valid_account_status` | ✓ | Must be in allowed enum set |
| `dq_valid_balance` | ✓ | Parseable as double |
| `dq_valid_open_date` | ✓ | Parseable as date |
| `dq_valid_email` | — | Valid RFC-5321 pattern |
| `dq_valid_risk_score` | — | 1–100 or null |
| `dq_valid_currency` | — | In allowed set |

---

## Sample Analytics

12 analytics queries are provided in `sql/analytics_queries.sql`:

1. Pipeline health snapshot (DQ metrics history)
2. Account distribution by country & type
3. Balance tier breakdown with percentages
4. Risk band analysis by account type
5. Top 10 cities by total deposits
6. Overdrawn accounts summary
7. KYC compliance rate by country
8. Monthly account openings trend
9. High-value customer concentration
10. DQ failure breakdown by rule
11. Credit utilisation analysis
12. Dormant account detection

---

## Web UIs

After starting:

| UI | URL |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |
| Spark Job UI | http://localhost:4040 (during job) |
| HiveServer2  | http://localhost:10002 |
# spark-hive-etl
