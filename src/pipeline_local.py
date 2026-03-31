"""
pipeline_local.py
─────────────────
Variant of pipeline.py for LOCAL Spark mode (no Hive metastore required).
Uses in-memory SparkSQL catalog and writes Parquet to local filesystem.
Perfect for development & testing without Docker.

Usage:
    spark-submit --master "local[*]" src/pipeline_local.py [num_accounts]
"""

import logging
import os
import sys
import time
from datetime import datetime

sys.path.insert(0, os.path.dirname(__file__))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from extract   import extract
from transform import transform

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pipeline_local")

RAW_DATA_DIR  = os.getenv("ETL_RAW_DATA_DIR", "./data/raw")
WAREHOUSE_DIR = os.getenv("HIVE_WAREHOUSE_DIR", "./data/warehouse")
NUM_ACCOUNTS  = int(os.getenv("ETL_NUM_ACCOUNTS", "50000"))
RUN_ID        = datetime.utcnow().strftime("%Y%m%dT%H%M%S")


def create_local_spark() -> SparkSession:
    return (
        SparkSession.builder
            .appName("AccountsETL_Local")
            .master("local[*]")
            .config("spark.sql.catalogImplementation", "in-memory")
            .config("spark.sql.warehouse.dir",         WAREHOUSE_DIR)
            .config("spark.sql.adaptive.enabled",      "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.sql.shuffle.partitions",    "4")
            .config("spark.driver.memory",             "2g")
            .getOrCreate()
    )


def run_local():
    log.info("=" * 65)
    log.info("  ACCOUNTS ETL (LOCAL MODE) — run_id=%s", RUN_ID)
    log.info("=" * 65)

    spark = create_local_spark()
    spark.sparkContext.setLogLevel("WARN")

    # ── Extract ──────────────────────────────────────────────────────────────
    log.info("EXTRACT ...")
    raw_df = extract(spark, RAW_DATA_DIR)

    # ── Transform ────────────────────────────────────────────────────────────
    log.info("TRANSFORM ...")
    enriched_df, quarantine_df, dq_metrics = transform(raw_df)

    # ── Load (Parquet to local filesystem — no Hive needed) ──────────────────
    log.info("LOAD — writing Parquet files to %s ...", WAREHOUSE_DIR)
    os.makedirs(WAREHOUSE_DIR, exist_ok=True)

    t0 = time.time()

    (enriched_df
     .withColumn("etl_run_id",  F.lit(RUN_ID))
     .withColumn("etl_load_ts", F.current_timestamp())
     .write
     .mode("overwrite")
     .partitionBy("country", "open_year")
     .parquet(f"{WAREHOUSE_DIR}/accounts_clean"))

    (quarantine_df
     .withColumn("etl_run_id",  F.lit(RUN_ID))
     .withColumn("etl_load_ts", F.current_timestamp())
     .write
     .mode("overwrite")
     .parquet(f"{WAREHOUSE_DIR}/accounts_quarantine"))

    load_secs = round(time.time() - t0, 1)

    # ── Summary ──────────────────────────────────────────────────────────────
    clean_count = spark.read.parquet(f"{WAREHOUSE_DIR}/accounts_clean").count()
    quar_count  = spark.read.parquet(f"{WAREHOUSE_DIR}/accounts_quarantine").count()

    log.info("=" * 65)
    log.info("  LOCAL ETL COMPLETE")
    log.info("  records extracted : %s", f"{dq_metrics['total']:,}")
    log.info("  DQ passed         : %s (%.1f%%)",
             f"{dq_metrics['dq_passed']:,}", dq_metrics["pass_rate_pct"])
    log.info("  DQ failed         : %s", f"{dq_metrics['dq_failed']:,}")
    log.info("  accounts_clean    : %s rows (Parquet)", f"{clean_count:,}")
    log.info("  accounts_quarantine: %s rows (Parquet)", f"{quar_count:,}")
    log.info("  load time         : %.1f seconds", load_secs)
    log.info("  output dir        : %s", WAREHOUSE_DIR)
    log.info("=" * 65)

    # Quick analytics demo
    log.info("Sample analytics ...")
    enriched_view = spark.read.parquet(f"{WAREHOUSE_DIR}/accounts_clean")
    enriched_view.createOrReplaceTempView("accounts_clean")

    spark.sql("""
        SELECT country, account_type,
               COUNT(*) AS cnt,
               ROUND(AVG(balance), 2) AS avg_balance,
               ROUND(AVG(risk_score), 1) AS avg_risk
        FROM accounts_clean
        GROUP BY country, account_type
        ORDER BY cnt DESC
        LIMIT 15
    """).show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    if len(sys.argv) > 1:
        os.environ["ETL_NUM_ACCOUNTS"] = sys.argv[1]
    run_local()
