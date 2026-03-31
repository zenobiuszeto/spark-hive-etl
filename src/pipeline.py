"""
pipeline.py  ── ETL Orchestrator
──────────────────────────────────
Entry point for the PySpark ETL job.  Coordinates Extract → Transform → Load
and prints a final summary report.

Run via spark-submit:
    spark-submit \\
        --master spark://spark-master:7077 \\
        --conf spark.sql.catalogImplementation=hive \\
        --conf spark.hadoop.hive.metastore.uris=thrift://hive-metastore:9083 \\
        src/pipeline.py

Environment variables (optional):
    ETL_RAW_DATA_DIR    path to raw CSV files   (default: /app/data/raw)
    ETL_NUM_ACCOUNTS    for logging only         (default: 1000000)
    ETL_PARALLELISM     spark.default.parallelism (default: 8)
    ETL_RUN_ID          override the run id      (default: timestamp)
"""

import logging
import os
import sys
import time
from datetime import datetime

# ── Ensure src/ is on the Python path ────────────────────────────────────────
sys.path.insert(0, os.path.dirname(__file__))

from pyspark.sql import SparkSession

from extract   import extract
from transform import transform
from load      import load

# ── Logging ──────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pipeline")

# ── Config ───────────────────────────────────────────────────────────────────
RAW_DATA_DIR  = os.getenv("ETL_RAW_DATA_DIR", "/app/data/raw")
NUM_ACCOUNTS  = int(os.getenv("ETL_NUM_ACCOUNTS", "1_000_000"))
PARALLELISM   = int(os.getenv("ETL_PARALLELISM", "8"))
RUN_ID        = os.getenv("ETL_RUN_ID", datetime.utcnow().strftime("%Y%m%dT%H%M%S"))
HIVE_METASTORE = os.getenv("HIVE_METASTORE_URI", "thrift://hive-metastore:9083")
WAREHOUSE_DIR  = os.getenv("HIVE_WAREHOUSE_DIR", "/opt/hive/data/warehouse")


# ─────────────────────────────────────────────────────────────────────────────
#  SparkSession factory
# ─────────────────────────────────────────────────────────────────────────────

def create_spark_session(app_name: str = "AccountsETL") -> SparkSession:
    log.info("Creating SparkSession — app=%s | run_id=%s", app_name, RUN_ID)
    spark = (
        SparkSession.builder
            .appName(app_name)
            # Hive integration
            .config("spark.sql.catalogImplementation",        "hive")
            .config("spark.hadoop.hive.metastore.uris",       HIVE_METASTORE)
            .config("spark.sql.warehouse.dir",                WAREHOUSE_DIR)
            # Adaptive query execution
            .config("spark.sql.adaptive.enabled",             "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.adaptive.skewJoin.enabled",    "true")
            # Parallelism
            .config("spark.default.parallelism",              str(PARALLELISM))
            .config("spark.sql.shuffle.partitions",           str(PARALLELISM * 4))
            # ORC / Parquet
            .config("spark.sql.orc.compression.codec",        "snappy")
            .config("spark.sql.parquet.compression.codec",    "snappy")
            # Dynamic partitioning
            .config("spark.hadoop.hive.exec.dynamic.partition",       "true")
            .config("spark.hadoop.hive.exec.dynamic.partition.mode",  "nonstrict")
            .config("spark.hadoop.hive.exec.max.dynamic.partitions",  "1000")
            # Schema auto-create
            .config("spark.hadoop.datanucleus.schema.autoCreateAll",  "true")
            .config("spark.hadoop.hive.metastore.schema.verification", "false")
            .enableHiveSupport()
            .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    log.info("SparkSession created — version=%s", spark.version)
    return spark


# ─────────────────────────────────────────────────────────────────────────────
#  Pipeline execution
# ─────────────────────────────────────────────────────────────────────────────

def run_pipeline() -> dict:
    total_start = time.time()
    all_metrics = {"run_id": RUN_ID, "stages": {}}

    log.info("=" * 70)
    log.info("  ACCOUNTS ETL PIPELINE — run_id=%s", RUN_ID)
    log.info("  target: ~%s accounts from %s", f"{NUM_ACCOUNTS:,}", RAW_DATA_DIR)
    log.info("=" * 70)

    spark = create_spark_session()

    # ── EXTRACT ──────────────────────────────────────────────────────────────
    log.info("")
    log.info("━━━  STAGE 1 / 3 : EXTRACT  ━━━")
    t0 = time.time()
    try:
        raw_df = extract(spark, RAW_DATA_DIR)
    except FileNotFoundError as e:
        log.error("Extract failed: %s", e)
        log.error("Hint: run `python src/generate_data.py` before spark-submit")
        sys.exit(1)

    extract_secs = round(time.time() - t0, 1)
    all_metrics["stages"]["extract"] = {
        "duration_secs": extract_secs,
        "records_read":  raw_df.count(),
    }
    log.info("  ✓ extract complete in %.1fs", extract_secs)

    # ── TRANSFORM ────────────────────────────────────────────────────────────
    log.info("")
    log.info("━━━  STAGE 2 / 3 : TRANSFORM  ━━━")
    t0 = time.time()
    enriched_df, quarantine_df, dq_metrics = transform(raw_df)
    transform_secs = round(time.time() - t0, 1)
    all_metrics["stages"]["transform"] = {
        "duration_secs": transform_secs,
        **dq_metrics,
    }
    log.info("  ✓ transform complete in %.1fs", transform_secs)

    # ── LOAD ─────────────────────────────────────────────────────────────────
    log.info("")
    log.info("━━━  STAGE 3 / 3 : LOAD  ━━━")
    t0 = time.time()
    load_metrics = load(spark, enriched_df, quarantine_df, dq_metrics, RUN_ID)
    load_secs = round(time.time() - t0, 1)
    all_metrics["stages"]["load"] = {
        "duration_secs": load_secs,
        **load_metrics,
    }
    log.info("  ✓ load complete in %.1fs", load_secs)

    # ── FINAL SUMMARY ────────────────────────────────────────────────────────
    total_secs = round(time.time() - total_start, 1)
    all_metrics["total_duration_secs"] = total_secs

    log.info("")
    log.info("=" * 70)
    log.info("  ETL PIPELINE COMPLETE")
    log.info("  run_id            : %s", RUN_ID)
    log.info("  total duration    : %.1f seconds", total_secs)
    log.info("  records extracted : %s", f"{all_metrics['stages']['extract']['records_read']:,}")
    log.info("  DQ passed         : %s (%.1f%%)",
             f"{dq_metrics['dq_passed']:,}", dq_metrics['pass_rate_pct'])
    log.info("  DQ failed         : %s",
             f"{dq_metrics['dq_failed']:,}")
    log.info("  Hive tables written:")
    log.info("    etl_accounts.accounts_clean      : %s rows",
             f"{load_metrics['accounts_clean']:,}")
    log.info("    etl_accounts.accounts_quarantine : %s rows",
             f"{load_metrics['accounts_quarantine']:,}")
    log.info("    etl_accounts.account_summary     : %s rows",
             f"{load_metrics['account_summary']:,}")
    log.info("    etl_accounts.dq_metrics          : 1 row appended")
    log.info("=" * 70)

    # ── Post-load analytics demo ─────────────────────────────────────────────
    log.info("")
    log.info("Sample analytics — running SQL on etl_accounts.account_summary ...")
    try:
        spark.sql("""
            SELECT
                country,
                balance_tier,
                account_count,
                ROUND(total_balance / 1e6, 2) AS total_balance_M,
                ROUND(avg_balance, 2)          AS avg_balance,
                ROUND(avg_risk_score, 1)       AS avg_risk,
                overdrawn_count,
                kyc_verified_count
            FROM etl_accounts.account_summary
            ORDER BY country, balance_tier
            LIMIT 30
        """).show(30, truncate=False)
    except Exception as e:
        log.warning("Analytics query failed (non-fatal): %s", e)

    spark.stop()
    log.info("SparkSession stopped. Pipeline finished.")
    return all_metrics


# ─────────────────────────────────────────────────────────────────────────────
#  Entry point
# ─────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    run_pipeline()
