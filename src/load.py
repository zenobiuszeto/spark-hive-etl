"""
load.py  ── L in ETL
─────────────────────
Loads the enriched and quarantine DataFrames into Hive-managed tables.

Tables written:
  etl_accounts.accounts_clean      — enriched, DQ-passed records
                                     partitioned by (country, open_year)
                                     format: ORC + Snappy
  etl_accounts.accounts_quarantine — DQ-failed records with flags
                                     partitioned by (open_year)
  etl_accounts.dq_metrics          — one-row DQ run metrics per pipeline run
  etl_accounts.account_summary     — pre-aggregated summary table by
                                     country / account_type / balance_tier

All writes use OVERWRITE mode so the pipeline is re-runnable (idempotent).
"""

import logging
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, LongType, DoubleType, TimestampType,
)

log = logging.getLogger(__name__)

DATABASE   = "etl_accounts"
WAREHOUSE  = "/opt/hive/data/warehouse"


# ─────────────────────────────────────────────────────────────────────────────
#  Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _ensure_database(spark: SparkSession) -> None:
    log.info("LOAD — ensuring database '%s' exists", DATABASE)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE} "
              f"LOCATION '{WAREHOUSE}/{DATABASE}.db'")
    spark.sql(f"USE {DATABASE}")


def _repartition_for_write(df: DataFrame, partition_cols: list[str],
                            target_partitions: int = 8) -> DataFrame:
    """
    Repartition the DataFrame by the partition columns before writing.
    Reduces the number of small files Hive has to manage.
    """
    return df.repartition(target_partitions, *[F.col(c) for c in partition_cols])


def _purge_managed_table(spark: SparkSession, table: str) -> None:
    """
    Drop the Hive table (if it exists) and delete its warehouse directory.

    Needed because Spark 3.x raises LOCATION_ALREADY_EXISTS when saveAsTable
    tries to create a managed table whose warehouse directory already exists
    but has no matching metastore entry (left behind by a previously failed run).
    """
    full_name = f"{DATABASE}.{table}"
    spark.sql(f"DROP TABLE IF EXISTS {full_name}")
    # Also remove any orphaned physical directory that survived without a
    # metastore entry (DROP TABLE on a non-existent table is a no-op above).
    warehouse_dir = f"{WAREHOUSE}/{DATABASE}.db/{table}"
    try:
        jvm  = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        fs   = jvm.org.apache.hadoop.fs.FileSystem.get(conf)
        path = jvm.org.apache.hadoop.fs.Path(warehouse_dir)
        if fs.exists(path):
            fs.delete(path, True)
            log.debug("LOAD — removed orphaned warehouse directory: %s", warehouse_dir)
    except Exception as exc:  # noqa: BLE001
        log.warning("LOAD — could not remove warehouse dir %s: %s", warehouse_dir, exc)


# ─────────────────────────────────────────────────────────────────────────────
#  Table writers
# ─────────────────────────────────────────────────────────────────────────────

def _write_accounts_clean(df: DataFrame, run_id: str) -> int:
    """
    Write enriched accounts to accounts_clean, partitioned by country + open_year.
    Uses ORC format with Snappy compression (efficient for Hive).
    """
    log.info("LOAD — writing accounts_clean (ORC, partitioned by country/open_year)")

    # Purge any stale metastore entry + orphaned warehouse directory so that
    # saveAsTable always executes a clean CREATE TABLE AS SELECT.
    _purge_managed_table(_spark_ref, "accounts_clean")

    # Add run tracking column
    df = df.withColumn("etl_run_id",  F.lit(run_id)) \
           .withColumn("etl_load_ts", F.current_timestamp())

    write_df = _repartition_for_write(df, ["country", "open_year"])

    (write_df
     .write
     .mode("overwrite")
     .format("orc")
     .option("compression", "snappy")
     .partitionBy("country", "open_year")
     .saveAsTable(f"{DATABASE}.accounts_clean"))

    count = spark_count_table(None, f"{DATABASE}.accounts_clean")
    log.info("LOAD — accounts_clean written: %s rows", f"{count:,}")
    return count


def _write_accounts_quarantine(df: DataFrame, run_id: str) -> int:
    """Write DQ-failed records to the quarantine table."""
    log.info("LOAD — writing accounts_quarantine")

    _purge_managed_table(_spark_ref, "accounts_quarantine")

    df = df.withColumn("etl_run_id",  F.lit(run_id)) \
           .withColumn("etl_load_ts", F.current_timestamp())

    # Ensure open_year is available (it may not be parsed for bad records)
    if "open_year" not in df.columns:
        df = df.withColumn("open_year", F.lit(None).cast("int"))

    write_df = _repartition_for_write(df, ["open_year"], target_partitions=4)

    (write_df
     .write
     .mode("overwrite")
     .format("orc")
     .option("compression", "snappy")
     .partitionBy("open_year")
     .saveAsTable(f"{DATABASE}.accounts_quarantine"))

    count = spark_count_table(None, f"{DATABASE}.accounts_quarantine")
    log.info("LOAD — accounts_quarantine written: %s rows", f"{count:,}")
    return count


def _write_dq_metrics(spark: SparkSession, dq_metrics: dict, run_id: str) -> None:
    """Append DQ metrics for this run into a summary table."""
    log.info("LOAD — writing dq_metrics")

    schema = StructType([
        StructField("run_id",        StringType(),    False),
        StructField("run_ts",        TimestampType(), True),
        StructField("total_records", LongType(),      True),
        StructField("dq_passed",     LongType(),      True),
        StructField("dq_failed",     LongType(),      True),
        StructField("pass_rate_pct", DoubleType(),    True),
    ])

    rows = [(
        run_id,
        datetime.utcnow(),
        int(dq_metrics.get("total", 0)),
        int(dq_metrics.get("dq_passed", 0)),
        int(dq_metrics.get("dq_failed", 0)),
        float(dq_metrics.get("pass_rate_pct", 0.0)),
    )]

    metrics_df = spark.createDataFrame(rows, schema=schema)

    (metrics_df
     .write
     .mode("append")
     .format("orc")
     .saveAsTable(f"{DATABASE}.dq_metrics"))

    log.info("LOAD — dq_metrics appended for run_id=%s", run_id)


def _write_account_summary(df: DataFrame) -> int:
    """
    Write a pre-aggregated summary table (materialised rollup).
    Useful for BI tools and fast dashboards without scanning the full table.
    """
    log.info("LOAD — computing and writing account_summary")

    _purge_managed_table(_spark_ref, "account_summary")

    summary = (
        df.groupBy("country", "account_type", "balance_tier", "risk_band", "currency")
          .agg(
              F.count("account_id").alias("account_count"),
              F.sum("balance").alias("total_balance"),
              F.avg("balance").alias("avg_balance"),
              F.min("balance").alias("min_balance"),
              F.max("balance").alias("max_balance"),
              F.avg("risk_score").alias("avg_risk_score"),
              F.avg("account_age_days").alias("avg_account_age_days"),
              F.sum(F.col("is_overdrawn").cast("int")).alias("overdrawn_count"),
              F.sum(F.when(F.col("kyc_verified") == True, 1).otherwise(0)).alias("kyc_verified_count"),  # noqa: E712
          )
          .withColumn("summary_ts", F.current_timestamp())
    )

    (summary
     .write
     .mode("overwrite")
     .format("orc")
     .option("compression", "snappy")
     .saveAsTable(f"{DATABASE}.account_summary"))

    count = summary.count()
    log.info("LOAD — account_summary written: %s rows (aggregated)", f"{count:,}")
    return count


# Lazy spark ref (pipeline.py passes it in via load())
_spark_ref: SparkSession | None = None


def spark_count_table(spark: SparkSession | None, table: str) -> int:
    """Count rows in a Hive table using a cached spark session."""
    s = spark or _spark_ref
    if s is None:
        return -1
    return s.table(table).count()


# ─────────────────────────────────────────────────────────────────────────────
#  Public entry point
# ─────────────────────────────────────────────────────────────────────────────

def load(
    spark: SparkSession,
    enriched_df: DataFrame,
    quarantine_df: DataFrame,
    dq_metrics: dict,
    run_id: str | None = None,
) -> dict:
    """
    Full Load stage — writes all tables to Hive.

    Args:
        spark:          Active SparkSession
        enriched_df:    DQ-passed, enriched accounts
        quarantine_df:  DQ-failed accounts
        dq_metrics:     Validation metrics dict from transform stage
        run_id:         Optional unique run identifier (default: ISO timestamp)

    Returns:
        dict with table row counts
    """
    global _spark_ref
    _spark_ref = spark

    if run_id is None:
        run_id = datetime.utcnow().strftime("%Y%m%dT%H%M%S")

    log.info("LOAD — starting (run_id=%s)", run_id)

    # Ensure the Hive database exists
    _ensure_database(spark)

    # ── Write each table ────────────────────────────────────────────────────
    clean_count      = _write_accounts_clean(enriched_df, run_id)
    quarantine_count = _write_accounts_quarantine(quarantine_df, run_id)
    _write_dq_metrics(spark, dq_metrics, run_id)
    summary_count    = _write_account_summary(enriched_df)

    load_metrics = {
        "run_id":            run_id,
        "accounts_clean":    clean_count,
        "accounts_quarantine": quarantine_count,
        "account_summary":   summary_count,
    }

    log.info(
        "LOAD — complete | clean=%s | quarantine=%s | summary=%s",
        f"{clean_count:,}", f"{quarantine_count:,}", f"{summary_count:,}",
    )

    # ── Run validation query ────────────────────────────────────────────────
    log.info("LOAD — final verification query on accounts_clean")
    spark.sql(f"""
        SELECT
            country,
            account_type,
            COUNT(*)          AS cnt,
            ROUND(AVG(balance), 2) AS avg_balance,
            ROUND(AVG(risk_score), 1) AS avg_risk
        FROM {DATABASE}.accounts_clean
        GROUP BY country, account_type
        ORDER BY cnt DESC
        LIMIT 20
    """).show(truncate=False)

    return load_metrics
