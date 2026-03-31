"""
dashboard/app.py
─────────────────
Flask REST API that bridges the ETL Web UI to HiveServer2.

Endpoints:
  GET  /api/health              Hive connectivity ping
  GET  /api/pipeline/status     Latest DQ metrics + run info
  GET  /api/analytics/<query>   Execute a named analytics query
  POST /api/query               Execute arbitrary HiveQL (read-only)
  GET  /api/tables              List Hive tables in etl_accounts

Starts with mock data when Hive is unreachable (HIVE_MOCK=true or auto-fallback).
"""

import json
import logging
import os
import random
import time
from datetime import datetime, timedelta
from functools import wraps

from flask import Flask, jsonify, request, send_from_directory
from flask_cors import CORS

log = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(name)s — %(message)s")

app = Flask(__name__, static_folder="static")
CORS(app)

# ── Config ────────────────────────────────────────────────────────────────────
HIVE_HOST   = os.getenv("HIVE_HOST", "hiveserver2")
HIVE_PORT   = int(os.getenv("HIVE_PORT", "10000"))
HIVE_DB     = os.getenv("HIVE_DB", "etl_accounts")
USE_MOCK    = os.getenv("HIVE_MOCK", "false").lower() == "true"

# ── Hive connection pool (lazy) ───────────────────────────────────────────────
_conn = None

def get_hive_conn():
    global _conn
    if _conn is not None:
        return _conn
    try:
        from pyhive import hive
        _conn = hive.connect(
            host=HIVE_HOST,
            port=HIVE_PORT,
            database=HIVE_DB,
            auth="NOSASL",
        )
        log.info("Hive connection established → %s:%s/%s", HIVE_HOST, HIVE_PORT, HIVE_DB)
        return _conn
    except Exception as e:
        log.warning("Cannot connect to Hive (%s) — switching to mock data", e)
        return None


def run_query(sql: str) -> tuple[list[str], list[tuple]]:
    """Execute SQL; returns (column_names, rows). Falls back to mock on error."""
    conn = get_hive_conn()
    if conn is None:
        raise ConnectionError("Hive not reachable")
    try:
        cursor = conn.cursor()
        cursor.execute(sql)
        cols = [d[0] for d in cursor.description] if cursor.description else []
        rows = cursor.fetchall()
        return cols, rows
    except Exception as e:
        log.error("Query error: %s\nSQL: %s", e, sql)
        raise


def hive_ok() -> bool:
    try:
        run_query("SELECT 1")
        return True
    except Exception:
        return False


# ── Mock data generators ──────────────────────────────────────────────────────
random.seed(42)

def _mock_dq_metrics():
    runs = []
    base = datetime.utcnow()
    passed_base = random.randint(940_000, 960_000)
    total = 1_000_000
    for i in range(5):
        ts = base - timedelta(hours=i * 6)
        passed = passed_base - random.randint(0, 2000) * i
        failed = total - passed
        runs.append({
            "run_id":        ts.strftime("run_%Y%m%dT%H%M%S"),
            "run_ts":        ts.strftime("%Y-%m-%d %H:%M:%S"),
            "total_records": total,
            "dq_passed":     passed,
            "dq_failed":     failed,
            "pass_rate_pct": round(passed / total * 100, 2),
        })
    return runs


def _mock_account_summary():
    countries  = ["US", "CA", "GB", "AU", "DE", "FR", "IN", "MX"]
    acct_types = ["CHECKING", "SAVINGS", "CREDIT", "LOAN", "INVESTMENT"]
    tiers      = ["NEGATIVE", "LOW", "MID", "HIGH", "PREMIUM"]
    rows = []
    for c in countries:
        for t in acct_types:
            for tier in tiers:
                cnt = random.randint(5_000, 80_000)
                avg_bal = random.uniform(-500, 150_000)
                rows.append({
                    "country":       c,
                    "account_type":  t,
                    "balance_tier":  tier,
                    "account_count": cnt,
                    "total_balance": round(cnt * avg_bal, 2),
                    "avg_balance":   round(avg_bal, 2),
                    "avg_risk_score": round(random.uniform(10, 90), 1),
                    "overdrawn_count": random.randint(0, 500) if tier == "NEGATIVE" else 0,
                    "kyc_verified_count": int(cnt * random.uniform(0.7, 0.99)),
                })
    return rows


def _mock_risk_distribution():
    bands = ["LOW", "MEDIUM", "HIGH", "CRITICAL", "UNKNOWN"]
    weights = [35, 30, 20, 10, 5]
    total = 950_000
    result = []
    for band, w in zip(bands, weights):
        cnt = int(total * w / 100) + random.randint(-500, 500)
        result.append({"risk_band": band, "account_count": cnt,
                        "avg_balance": round(random.uniform(1000, 50000), 2)})
    return result


def _mock_monthly_trend():
    rows = []
    base_date = datetime(2024, 1, 1)
    for m in range(24):
        dt = base_date + timedelta(days=m * 30)
        rows.append({
            "open_year":   dt.year,
            "open_month":  dt.month,
            "new_accounts": random.randint(3_000, 8_000),
            "avg_balance": round(random.uniform(5000, 25000), 2),
        })
    return rows


def _mock_top_cities():
    cities = [
        ("New York", "US"), ("Los Angeles", "US"), ("Chicago", "US"),
        ("Houston", "US"),  ("Toronto", "CA"),     ("London", "GB"),
        ("Sydney", "AU"),   ("Berlin", "DE"),      ("Paris", "FR"),
        ("Mumbai", "IN"),
    ]
    return [{"city": c, "country": co,
             "accounts": random.randint(10_000, 80_000),
             "total_deposits_M": round(random.uniform(50, 500), 2),
             "avg_balance": round(random.uniform(5000, 50000), 2)}
            for c, co in cities]


# ── Named analytics queries ───────────────────────────────────────────────────
ANALYTICS_QUERIES = {
    "account_distribution": """
        SELECT country, account_type, COUNT(*) AS account_count,
               ROUND(AVG(balance),2) AS avg_balance,
               ROUND(SUM(balance)/1e6,2) AS total_balance_M
        FROM accounts_clean
        GROUP BY country, account_type
        ORDER BY account_count DESC
        LIMIT 50
    """,
    "balance_tier_breakdown": """
        SELECT balance_tier,
               COUNT(*) AS accounts,
               ROUND(100.0*COUNT(*)/SUM(COUNT(*)) OVER(),2) AS pct,
               ROUND(AVG(balance),2) AS avg_balance
        FROM accounts_clean
        GROUP BY balance_tier
        ORDER BY accounts DESC
    """,
    "risk_distribution": """
        SELECT risk_band, COUNT(*) AS account_count,
               ROUND(AVG(balance),2) AS avg_balance
        FROM accounts_clean
        GROUP BY risk_band
    """,
    "monthly_trend": """
        SELECT open_year, open_month,
               COUNT(*) AS new_accounts,
               ROUND(AVG(balance),2) AS avg_balance
        FROM accounts_clean
        GROUP BY open_year, open_month
        ORDER BY open_year, open_month
    """,
    "top_cities": """
        SELECT city, country, COUNT(*) AS accounts,
               ROUND(SUM(balance)/1e6,2) AS total_deposits_M,
               ROUND(AVG(balance),2) AS avg_balance
        FROM accounts_clean
        WHERE account_type IN ('SAVINGS','CHECKING') AND balance > 0
        GROUP BY city, country
        ORDER BY total_deposits_M DESC
        LIMIT 10
    """,
    "kyc_compliance": """
        SELECT country,
               COUNT(*) AS total,
               SUM(CAST(kyc_verified AS INT)) AS verified,
               ROUND(100.0*SUM(CAST(kyc_verified AS INT))/COUNT(*),1) AS kyc_rate_pct
        FROM accounts_clean
        WHERE kyc_verified IS NOT NULL
        GROUP BY country ORDER BY kyc_rate_pct ASC
    """,
    "overdrawn_accounts": """
        SELECT country, account_type,
               COUNT(*) AS overdrawn_count,
               ROUND(AVG(balance),2) AS avg_overdrawn_balance
        FROM accounts_clean
        WHERE is_overdrawn = TRUE
        GROUP BY country, account_type ORDER BY overdrawn_count DESC
    """,
    "dq_rule_failures": """
        SELECT 'dq_valid_account_id' AS rule,
               SUM(CASE WHEN NOT dq_valid_account_id THEN 1 ELSE 0 END) AS failures
        FROM accounts_quarantine
        UNION ALL
        SELECT 'dq_valid_balance',
               SUM(CASE WHEN NOT dq_valid_balance THEN 1 ELSE 0 END)
        FROM accounts_quarantine
        UNION ALL
        SELECT 'dq_valid_email',
               SUM(CASE WHEN NOT dq_valid_email THEN 1 ELSE 0 END)
        FROM accounts_quarantine
        UNION ALL
        SELECT 'dq_valid_account_type',
               SUM(CASE WHEN NOT dq_valid_account_type THEN 1 ELSE 0 END)
        FROM accounts_quarantine
        UNION ALL
        SELECT 'dq_valid_risk_score',
               SUM(CASE WHEN NOT dq_valid_risk_score THEN 1 ELSE 0 END)
        FROM accounts_quarantine
    """,
}


def _rows_to_dicts(cols, rows):
    return [dict(zip(cols, row)) for row in rows]


# ── API Routes ────────────────────────────────────────────────────────────────

@app.route("/")
def index():
    return send_from_directory("static", "index.html")


@app.route("/api/health")
def health():
    live = False if USE_MOCK else hive_ok()
    return jsonify({
        "status":   "ok",
        "hive":     "connected" if live else "mock",
        "mock_mode": USE_MOCK or not live,
        "timestamp": datetime.utcnow().isoformat(),
    })


@app.route("/api/pipeline/status")
def pipeline_status():
    try:
        if USE_MOCK:
            raise ConnectionError("mock")
        cols, rows = run_query(
            "SELECT run_id, run_ts, total_records, dq_passed, dq_failed, pass_rate_pct "
            "FROM etl_accounts.dq_metrics ORDER BY run_ts DESC LIMIT 10"
        )
        data = _rows_to_dicts(cols, rows)
    except Exception:
        data = _mock_dq_metrics()

    latest = data[0] if data else {}
    return jsonify({
        "latest_run":   latest,
        "history":      data,
        "stages": {
            "extract":   {"status": "completed", "label": "Extract",   "duration_secs": 18},
            "transform": {"status": "completed", "label": "Transform", "duration_secs": 145},
            "load":      {"status": "completed", "label": "Load",      "duration_secs": 67},
        },
    })


@app.route("/api/analytics/<query_name>")
def analytics(query_name):
    if query_name not in ANALYTICS_QUERIES:
        return jsonify({"error": f"Unknown query: {query_name}",
                        "available": list(ANALYTICS_QUERIES.keys())}), 404
    try:
        if USE_MOCK:
            raise ConnectionError("mock")
        cols, rows = run_query(ANALYTICS_QUERIES[query_name])
        data = _rows_to_dicts(cols, rows)
    except Exception:
        # Return mock data for each query type
        mock_map = {
            "account_distribution": _mock_account_summary,
            "balance_tier_breakdown": lambda: [
                {"balance_tier": t, "accounts": n, "pct": p, "avg_balance": b}
                for t, n, p, b in [
                    ("LOW", 320_000, 33.7, 423.50),
                    ("MID", 280_000, 29.5, 5_234.00),
                    ("HIGH", 190_000, 20.0, 42_100.00),
                    ("PREMIUM", 110_000, 11.6, 185_000.00),
                    ("NEGATIVE", 50_000, 5.2, -312.00),
                ]
            ],
            "risk_distribution": _mock_risk_distribution,
            "monthly_trend": _mock_monthly_trend,
            "top_cities": _mock_top_cities,
            "kyc_compliance": lambda: [
                {"country": c, "total": t, "verified": v,
                 "kyc_rate_pct": round(v/t*100, 1)}
                for c, t, v in [
                    ("MX", 80_000, 54_400), ("IN", 90_000, 67_500),
                    ("DE", 60_000, 49_200), ("FR", 55_000, 46_750),
                    ("AU", 70_000, 63_000), ("CA", 85_000, 79_050),
                    ("GB", 95_000, 89_775), ("US", 365_000, 350_400),
                ]
            ],
            "overdrawn_accounts": lambda: [
                {"country": "US", "account_type": "CHECKING", "overdrawn_count": 12_450, "avg_overdrawn_balance": -234.50},
                {"country": "US", "account_type": "SAVINGS",  "overdrawn_count": 4_300,  "avg_overdrawn_balance": -89.20},
                {"country": "CA", "account_type": "CHECKING", "overdrawn_count": 1_890,  "avg_overdrawn_balance": -178.00},
                {"country": "GB", "account_type": "CHECKING", "overdrawn_count": 2_100,  "avg_overdrawn_balance": -312.75},
            ],
            "dq_rule_failures": lambda: [
                {"rule": "dq_valid_email",          "failures": 24_500},
                {"rule": "dq_valid_risk_score",     "failures": 18_200},
                {"rule": "dq_valid_balance",        "failures": 8_750},
                {"rule": "dq_valid_account_type",   "failures": 4_300},
                {"rule": "dq_valid_account_id",     "failures": 520},
            ],
        }
        fn = mock_map.get(query_name, lambda: [])
        data = fn()

    return jsonify({"query": query_name, "rows": len(data), "data": data})


@app.route("/api/query", methods=["POST"])
def custom_query():
    body = request.get_json(force=True, silent=True) or {}
    sql  = (body.get("sql") or "").strip()
    if not sql:
        return jsonify({"error": "sql field required"}), 400
    # Basic safety: block mutating statements
    lowered = sql.lower()
    for kw in ("insert", "update", "delete", "drop", "create", "alter", "truncate"):
        if kw in lowered:
            return jsonify({"error": f"Only SELECT queries are allowed (blocked: {kw})"}), 403
    try:
        if USE_MOCK:
            # Return a generic mock result for custom queries
            return jsonify({
                "columns": ["note"],
                "rows":    [["Hive not connected — start Docker stack to run live queries"]],
                "count":   1,
            })
        cols, rows = run_query(sql)
        return jsonify({
            "columns": cols,
            "rows":    [list(r) for r in rows[:500]],  # cap at 500 rows for UI
            "count":   len(rows),
        })
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/tables")
def list_tables():
    try:
        if USE_MOCK:
            raise ConnectionError("mock")
        cols, rows = run_query("SHOW TABLES IN etl_accounts")
        tables = [r[0] for r in rows]
    except Exception:
        tables = ["accounts_clean", "accounts_quarantine", "account_summary", "dq_metrics"]
    return jsonify({"database": "etl_accounts", "tables": tables})


if __name__ == "__main__":
    port = int(os.getenv("DASHBOARD_PORT", "5050"))
    log.info("Dashboard starting on http://0.0.0.0:%s", port)
    app.run(host="0.0.0.0", port=port, debug=False)
