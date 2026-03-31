# Spark + Hive ETL Sample App — 1M Accounts

A production-style **Extract → Transform → Load** pipeline built with **PySpark 3.5** and **Apache Hive 3.1**, processing ~1 million synthetic bank account records. Includes a full-stack **web dashboard** for monitoring ingestion progress and running analytical queries interactively.

---

## Architecture

```
┌───────────────────────────────────────────────────────────────────────────┐
│                         ETL Pipeline                                       │
│                                                                             │
│  generate_data.py ──► CSV files (10 × 100k chunks, ~5% dirty)             │
│         │                                                                   │
│         ▼                                                                   │
│  ┌─────────────┐   ┌─────────────────────┐   ┌──────────────────────┐     │
│  │   EXTRACT   │──►│     TRANSFORM        │──►│        LOAD          │     │
│  │  extract.py │   │   transform.py       │   │      load.py         │     │
│  │             │   │  1. Cleanse          │   │                      │     │
│  │ Read CSVs   │   │  2. Validate (9 DQ)  │   │ accounts_clean       │     │
│  │ with schema │   │  3. Enrich           │   │ accounts_quarantine  │     │
│  └─────────────┘   └─────────────────────┘   │ account_summary      │     │
│                             │                 │ dq_metrics           │     │
│                      ┌──────┴──────┐          └──────────────────────┘     │
│                      │             │               (Hive ORC + Snappy)      │
│                   DQ Pass      DQ Fail                                      │
│                 (enriched)  (quarantine)                                    │
└───────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
         ┌──────────────────────────────────────────────────────┐
         │           ETL Dashboard  (port 5050)                  │
         │   Flask REST API  ←→  Chart.js Single-Page UI         │
         │                                                        │
         │  • Pipeline stage visualiser  • DQ metrics charts     │
         │  • Balance / Risk / KYC views • Interactive SQL runner │
         │  • Auto mock-data fallback when Hive is offline        │
         └──────────────────────────────────────────────────────┘
```

---

## Docker Services

| Service | Port(s) | Description |
|---|---|---|
| `postgres` | 5432 | PostgreSQL — Hive metastore backend |
| `hive-metastore` | 9083 | Thrift metastore service |
| `hiveserver2` | 10000, 10002 | JDBC/Thrift server + Web UI |
| `spark-master` | 8080, 7077 | Spark Master UI + cluster port |
| `spark-worker` | 8081 | Spark Worker Web UI |
| `etl-runner` | — | One-shot container: generates data + runs ETL |
| `dashboard` | **5050** | Flask REST API + Chart.js dashboard UI |

---

## Quick Start

### Option A — Full Docker stack (recommended)

```bash
# Start the full pipeline + dashboard
bash scripts/run-pipeline.sh

# With a custom record count
bash scripts/run-pipeline.sh 500000

# Fresh run (wipe Hive warehouse + Postgres volumes)
bash scripts/run-pipeline.sh 1000000 --clean
```

Then open the dashboard: **http://localhost:5050**

### Option B — Dashboard only (mock data, no Docker needed)

```bash
# Great for previewing the UI without running the full stack
docker compose up dashboard
# Serves realistic mock data when Hive is unreachable
```

Open: **http://localhost:5050**

### Option C — Local Spark mode (no Docker required)

```bash
# Prerequisites: Python 3.9+, Java 11+, SPARK_HOME set
pip install -r requirements.txt

# Run with 50k records (lighter for laptops)
bash scripts/run-local.sh 50000
```

### Option D — Step by step

```bash
# 1. Start infrastructure services
docker compose up -d postgres hive-metastore hiveserver2 spark-master spark-worker dashboard

# 2. Generate synthetic data
docker compose run --rm etl-runner python src/generate_data.py

# 3. Submit the Spark ETL job
docker compose run --rm etl-runner \
  /opt/bitnami/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.sql.catalogImplementation=hive \
    --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083 \
    src/pipeline.py

# 4. Explore results in Beeline
docker compose exec hiveserver2 \
  beeline -u 'jdbc:hive2://localhost:10000' \
  -f /app/sql/analytics_queries.sql
```

---

## Dashboard

The ETL dashboard (`dashboard/`) is a self-contained web application that connects to HiveServer2 via PyHive and exposes a REST API consumed by a Chart.js single-page UI.

### Views

| View | What it shows |
|---|---|
| **Overview** | KPI cards (total / passed / failed records), mini pipeline flow, DQ donut chart, balance tier bar, risk band polar chart |
| **Pipeline Stages** | Full E→T→L animated flow, per-stage detail cards (inputs, logic, outputs), run history table with pass-rate bars |
| **Data Quality** | 9-rule DQ reference table, failure counts with colour-coded bars, breakdown bar chart |
| **Accounts** | Account-type donut, monthly openings trend line (24 months), top-10 cities by deposits |
| **Risk & Balances** | KYC compliance by country, overdrawn accounts bar chart, detailed KYC table |
| **Geography** | Accounts-by-country donut, total balance by country bar, country summary table |
| **SQL Runner** | HiveQL editor with 7 preset queries, live result table, CSV export |

### REST API endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/health` | Hive connectivity ping; reports `connected` or `mock` |
| `GET` | `/api/pipeline/status` | Latest DQ run metrics + 5-run history |
| `GET` | `/api/analytics/<query>` | Execute a named analytics query (8 available) |
| `POST` | `/api/query` | Execute arbitrary HiveQL (SELECT only) |
| `GET` | `/api/tables` | List tables in `etl_accounts` database |

Named analytics queries: `account_distribution`, `balance_tier_breakdown`, `risk_distribution`, `monthly_trend`, `top_cities`, `kyc_compliance`, `overdrawn_accounts`, `dq_rule_failures`.

### Mock-data fallback

The dashboard automatically serves realistic synthetic data for all endpoints when HiveServer2 is not reachable. To force mock mode explicitly:

```yaml
# docker-compose.yml → dashboard service
environment:
  HIVE_MOCK: "true"
```

---

## Project Structure

```
spark-hive-etl/
├── docker-compose.yml              # Full 7-service stack definition
├── requirements.txt                # Python deps (PySpark, Faker)
├── conf/
│   ├── hive-site.xml               # Hive metastore + DataNucleus config
│   └── spark-defaults.conf         # Spark tuning (AQE, memory, ORC)
├── src/
│   ├── generate_data.py            # Synthetic data generator (~1M accounts)
│   ├── extract.py                  # E — Read CSVs → Spark DataFrame
│   ├── transform.py                # T — Cleanse → Validate (DQ) → Enrich
│   ├── load.py                     # L — Write Hive tables (ORC, partitioned)
│   ├── pipeline.py                 # Orchestrator (Docker / cluster mode)
│   └── pipeline_local.py           # Orchestrator (local / laptop mode)
├── dashboard/
│   ├── app.py                      # Flask REST API (7 endpoints, mock fallback)
│   ├── requirements.txt            # Flask, flask-cors, pyhive, thrift
│   └── static/
│       └── index.html              # Chart.js SPA (7 views, SQL runner)
├── sql/
│   ├── create_tables.sql           # Hive DDL (auto-created by pipeline)
│   └── analytics_queries.sql       # 12 sample HiveQL analytics queries
├── scripts/
│   ├── run-pipeline.sh             # Docker Compose runner (start + run ETL)
│   └── run-local.sh                # Local Spark runner (no Docker)
├── lib/
│   └── postgresql-42.7.4.jar       # JDBC driver for Hive metastore
└── data/                           # Created at runtime
    ├── raw/                        # Generated CSV partitions
    └── warehouse/                  # Hive / Parquet tables (local mode only)
```

---

## Data Model

### Raw synthetic data (20 columns, ~5% intentionally dirty)

| Column | Type | Notes |
|---|---|---|
| `account_id` | UUID string | Unique per account |
| `customer_id` | UUID string | Customers can own multiple accounts |
| `first_name / last_name` | String | May have leading/trailing whitespace |
| `email` | String | ~5% malformed (missing `@`, trailing dots, etc.) |
| `phone` | String | 4 mixed formats: `(xxx) xxx-xxxx`, `+1…`, digits-only |
| `date_of_birth` | String | 4 mixed date formats (`yyyy-MM-dd`, `MM/dd/yyyy`, etc.) |
| `account_type` | String | CHECKING, SAVINGS, CREDIT, LOAN, INVESTMENT |
| `account_status` | String | ACTIVE, INACTIVE, SUSPENDED, CLOSED, or NULL |
| `balance` | String | May include `$`/`€`/commas, or be NULL |
| `credit_limit` | String | Populated for CREDIT accounts only |
| `open_date` | String | ISO date |
| `last_transaction` | String | ISO datetime — ~8% NULL |
| `country` | String | US, CA, GB, AU, DE, FR, IN, MX |
| `risk_score` | String | 1–100 — some out-of-range, some NULL |
| `kyc_verified` | String | Mixed boolean variants: `true`, `yes`, `1`, `FALSE`, `no` |
| `currency` | String | USD, EUR, GBP, CAD, AUD |

### Hive tables (ORC format, Snappy compressed)

| Table | Est. Rows | Partition | Description |
|---|---|---|---|
| `etl_accounts.accounts_clean` | ~950 k | `country, open_year` | DQ-passed, enriched records |
| `etl_accounts.accounts_quarantine` | ~50 k | `open_year` | DQ-failed records with per-rule flags |
| `etl_accounts.account_summary` | ~500 | — | Pre-aggregated rollup (refreshed each run) |
| `etl_accounts.dq_metrics` | 1 / run | — | DQ run history (append-only) |

### Derived / enriched columns added by Transform

| Column | Description |
|---|---|
| `full_name` | Concatenated `first_name + last_name` |
| `account_age_days` | Integer days since `open_date` |
| `days_since_last_txn` | Integer days since `last_transaction` (nullable) |
| `balance_tier` | NEGATIVE / LOW / MID / HIGH / PREMIUM |
| `risk_band` | UNKNOWN / LOW / MEDIUM / HIGH / CRITICAL |
| `is_overdrawn` | `true` for CHECKING/SAVINGS accounts with `balance < 0` |
| `customer_account_count` | Window count of accounts per `customer_id` |
| `open_year` | Year of `open_date` — used as partition column |
| `open_month` | Month of `open_date` (1–12) |

---

## Transform Pipeline — DQ Rules

| Rule | Mandatory | Description | Action on Fail |
|---|---|---|---|
| `dq_valid_account_id` | ✓ | Non-null, non-empty string | Quarantine |
| `dq_valid_customer_id` | ✓ | Non-null | Quarantine |
| `dq_valid_account_type` | ✓ | In allowed enum set | Quarantine |
| `dq_valid_account_status` | ✓ | In allowed enum set | Quarantine |
| `dq_valid_balance` | ✓ | Parseable as DOUBLE after stripping `$`, `€`, `£`, `,` | Quarantine |
| `dq_valid_open_date` | ✓ | Parseable in at least one of 2 date formats | Quarantine |
| `dq_valid_email` | advisory | RFC-5321 regex pattern match | Flag only |
| `dq_valid_risk_score` | advisory | Integer 1–100 or NULL | Flag only |
| `dq_valid_currency` | advisory | In allowed set (USD / EUR / GBP / CAD / AUD) | Flag only |

Records that fail any **mandatory** rule are routed to `accounts_quarantine` with all nine DQ flags preserved. Records that fail only advisory rules are enriched and loaded to `accounts_clean`.

---

## Load Stage — Idempotency

Each write uses `_purge_managed_table()` before `saveAsTable` to drop any stale Hive metastore entry and delete orphaned warehouse directories. This ensures the pipeline is fully re-runnable without `LOCATION_ALREADY_EXISTS` errors from Spark 3.x.

---

## Sample Analytics

12 ready-to-run queries are in `sql/analytics_queries.sql`. The dashboard SQL Runner includes 7 of them as one-click presets:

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
11. Credit utilisation analysis (CREDIT accounts)
12. Dormant account detection (ACTIVE, no txn 365+ days)

---

## Web UIs

| Interface | URL | Notes |
|---|---|---|
| **ETL Dashboard** | http://localhost:5050 | Charts, DQ metrics, SQL runner |
| Spark Master | http://localhost:8080 | Cluster overview, active jobs |
| Spark Worker | http://localhost:8081 | Executor resource usage |
| Spark Job UI | http://localhost:4040 | Stage DAGs (available during job) |
| HiveServer2 | http://localhost:10002 | Query history, session info |

---

## Configuration

### `conf/hive-site.xml`

Key settings beyond the defaults:

- PostgreSQL JDBC connection for the Hive metastore
- `datanucleus.schema.autoCreateAll = true` — creates metastore schema on first run
- DataNucleus schema validation disabled (`validateTables`, `validateConstraints`, `validateColumns = false`) — avoids `pg_am.amcanorder` compatibility errors on PostgreSQL 11+
- Dynamic partitioning enabled in `nonstrict` mode

### `conf/spark-defaults.conf`

Key settings:

- `spark.sql.hive.metastore.jars = maven` — resolves Hive 3.1.3 jars at runtime
- Adaptive Query Execution (AQE) fully enabled — coalesce partitions + skew join handling
- ORC + Snappy compression as default for all writes
- `spark.sql.shuffle.partitions = 200` for production; reduce to `4` for local mode
