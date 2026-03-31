"""
transform.py  ── T in ETL
──────────────────────────
Applies a multi-stage transformation pipeline to the raw account DataFrame:

  Stage 1 – Cleanse
      • Trim whitespace from string columns
      • Normalise NULL representations
      • Strip non-numeric characters from balance / credit_limit
      • Standardise boolean-like fields (kyc_verified)
      • Normalise mixed date formats to ISO 8601

  Stage 2 – Validate
      • Tag records with data-quality flags
      • Compute dq_pass (True if all mandatory fields valid)
      • Split into dq_passed / dq_failed DataFrames

  Stage 3 – Enrich
      • Cast columns to correct data types (DoubleType, DateType, etc.)
      • Derive computed columns:
          – account_age_days
          – balance_tier  (LOW / MID / HIGH / PREMIUM)
          – risk_band     (LOW / MEDIUM / HIGH / CRITICAL)
          – is_overdrawn  (balance < 0 for CHECKING/SAVINGS)
          – customer_account_count  (per-customer window aggregation)
          – full_name
      • Standardise enum columns (uppercase)
"""

import logging
import re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import DoubleType, DateType, IntegerType

log = logging.getLogger(__name__)

# ── Constants ────────────────────────────────────────────────────────────────
VALID_ACCOUNT_TYPES   = {"CHECKING", "SAVINGS", "CREDIT", "LOAN", "INVESTMENT"}
VALID_ACCOUNT_STATUSES = {"ACTIVE", "INACTIVE", "SUSPENDED", "CLOSED"}
VALID_CURRENCIES      = {"USD", "EUR", "GBP", "CAD", "AUD"}
VALID_COUNTRIES       = {"US", "CA", "GB", "AU", "DE", "FR", "IN", "MX"}

MANDATORY_COLS = [
    "account_id", "customer_id", "account_type",
    "account_status", "balance_clean", "open_date",
]


# ─────────────────────────────────────────────────────────────────────────────
#  Stage 1 – Cleanse
# ─────────────────────────────────────────────────────────────────────────────

def _trim_strings(df: DataFrame) -> DataFrame:
    """Trim leading/trailing whitespace from all string columns."""
    string_cols = [f.name for f in df.schema.fields
                   if f.dataType.typeName() == "string"]
    for col in string_cols:
        df = df.withColumn(col, F.trim(F.col(col)))
    return df


def _normalise_nulls(df: DataFrame) -> DataFrame:
    """Convert common null-like strings ('N/A', 'null', 'none', '') to NULL."""
    null_tokens = ["N/A", "n/a", "null", "NULL", "None", "NONE", ""]
    string_cols = [f.name for f in df.schema.fields
                   if f.dataType.typeName() == "string"]
    for col in string_cols:
        df = df.withColumn(
            col,
            F.when(F.col(col).isin(null_tokens), None).otherwise(F.col(col))
        )
    return df


def _clean_numeric(df: DataFrame) -> DataFrame:
    """
    Strip currency symbols ($, €, £) and commas from balance / credit_limit,
    producing *_clean columns as strings ready for casting.
    """
    def strip_currency(c):
        # Remove $, €, £, commas, then trim
        return F.trim(F.regexp_replace(F.col(c), r"[$€£,]", ""))

    df = (df
          .withColumn("balance_clean",      strip_currency("balance"))
          .withColumn("credit_limit_clean", strip_currency("credit_limit")))
    return df


def _clean_kyc(df: DataFrame) -> DataFrame:
    """Standardise kyc_verified to 'true' / 'false' / NULL."""
    true_vals  = ["true", "TRUE", "True", "yes", "YES", "1"]
    false_vals = ["false", "FALSE", "False", "no", "NO", "0"]
    df = df.withColumn(
        "kyc_verified",
        F.when(F.col("kyc_verified").isin(true_vals), "true")
         .when(F.col("kyc_verified").isin(false_vals), "false")
         .otherwise(None)
    )
    return df


def _normalise_dates(df: DataFrame) -> DataFrame:
    """
    Try multiple date formats for date_of_birth; output a normalised string.
    Spark's to_date() returns NULL for non-matching patterns, so we coalesce.
    """
    dob_clean = F.coalesce(
        F.to_date(F.col("date_of_birth"), "yyyy-MM-dd"),
        F.to_date(F.col("date_of_birth"), "MM/dd/yyyy"),
        F.to_date(F.col("date_of_birth"), "dd-MM-yyyy"),
        F.to_date(F.col("date_of_birth"), "yyyyMMdd"),
    )
    df = df.withColumn("dob_parsed", dob_clean)

    open_clean = F.coalesce(
        F.to_date(F.col("open_date"), "yyyy-MM-dd"),
        F.to_date(F.col("open_date"), "MM/dd/yyyy"),
    )
    df = df.withColumn("open_date_parsed", open_clean)

    return df


def _uppercase_enums(df: DataFrame) -> DataFrame:
    enum_cols = ["account_type", "account_status", "currency", "country"]
    for col in enum_cols:
        df = df.withColumn(col, F.upper(F.col(col)))
    return df


def cleanse(df: DataFrame) -> DataFrame:
    """Apply all cleansing transformations."""
    log.info("TRANSFORM/cleanse — starting")
    df = _trim_strings(df)
    df = _normalise_nulls(df)
    df = _clean_numeric(df)
    df = _clean_kyc(df)
    df = _normalise_dates(df)
    df = _uppercase_enums(df)
    log.info("TRANSFORM/cleanse — complete")
    return df


# ─────────────────────────────────────────────────────────────────────────────
#  Stage 2 – Validate  (DQ checks)
# ─────────────────────────────────────────────────────────────────────────────

def validate(df: DataFrame) -> tuple[DataFrame, DataFrame, dict]:
    """
    Tag each record with individual DQ flags, then split into
    passed / failed DataFrames.

    Returns:
        (dq_passed_df, dq_failed_df, dq_metrics_dict)
    """
    log.info("TRANSFORM/validate — applying DQ rules")

    # ── Individual DQ flags ──────────────────────────────────────────────────
    df = df.withColumn(
        "dq_valid_account_id",
        F.col("account_id").isNotNull() &
        (F.length(F.col("account_id")) > 0)
    )
    df = df.withColumn(
        "dq_valid_customer_id",
        F.col("customer_id").isNotNull()
    )
    df = df.withColumn(
        "dq_valid_account_type",
        F.col("account_type").isin(list(VALID_ACCOUNT_TYPES))
    )
    df = df.withColumn(
        "dq_valid_account_status",
        F.col("account_status").isin(list(VALID_ACCOUNT_STATUSES))
    )
    df = df.withColumn(
        "dq_valid_balance",
        F.col("balance_clean").isNotNull() &
        F.col("balance_clean").cast(DoubleType()).isNotNull()
    )
    df = df.withColumn(
        "dq_valid_email",
        F.col("email").isNotNull() &
        F.col("email").rlike(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")
    )
    df = df.withColumn(
        "dq_valid_open_date",
        F.col("open_date_parsed").isNotNull()
    )
    df = df.withColumn(
        "dq_valid_risk_score",
        F.col("risk_score").isNull() |
        (
            F.col("risk_score").cast(IntegerType()).isNotNull() &
            (F.col("risk_score").cast(IntegerType()) >= 1) &
            (F.col("risk_score").cast(IntegerType()) <= 100)
        )
    )
    df = df.withColumn(
        "dq_valid_currency",
        F.col("currency").isin(list(VALID_CURRENCIES))
    )

    # ── Overall DQ pass flag ─────────────────────────────────────────────────
    mandatory_dq_cols = [
        "dq_valid_account_id", "dq_valid_customer_id",
        "dq_valid_account_type", "dq_valid_account_status",
        "dq_valid_balance", "dq_valid_open_date",
    ]
    dq_pass_expr = F.lit(True)
    for c in mandatory_dq_cols:
        dq_pass_expr = dq_pass_expr & F.col(c)

    df = df.withColumn("dq_pass", dq_pass_expr)

    # ── Split ────────────────────────────────────────────────────────────────
    dq_passed = df.filter(F.col("dq_pass") == True)   # noqa: E712
    dq_failed = df.filter(F.col("dq_pass") == False)  # noqa: E712

    total   = df.count()
    passed  = dq_passed.count()
    failed  = dq_failed.count()

    # Per-rule failure counts
    rule_failures = {}
    for c in [col for col in df.columns if col.startswith("dq_valid_")]:
        fails = df.filter(F.col(c) == False).count()   # noqa: E712
        rule_failures[c] = fails

    metrics = {
        "total":          total,
        "dq_passed":      passed,
        "dq_failed":      failed,
        "pass_rate_pct":  round(passed / total * 100, 2) if total > 0 else 0.0,
        "rule_failures":  rule_failures,
    }

    log.info(
        "TRANSFORM/validate — pass=%s (%.1f%%) | fail=%s",
        f"{passed:,}", metrics["pass_rate_pct"], f"{failed:,}"
    )
    for rule, cnt in rule_failures.items():
        if cnt > 0:
            log.info("  rule failure %-35s = %s", rule, f"{cnt:,}")

    return dq_passed, dq_failed, metrics


# ─────────────────────────────────────────────────────────────────────────────
#  Stage 3 – Enrich
# ─────────────────────────────────────────────────────────────────────────────

def _cast_types(df: DataFrame) -> DataFrame:
    """Cast cleaned string columns to proper types."""
    df = (df
          .withColumn("balance",      F.col("balance_clean").cast(DoubleType()))
          .withColumn("credit_limit", F.col("credit_limit_clean").cast(DoubleType()))
          .withColumn("risk_score",   F.col("risk_score").cast(IntegerType()))
          .withColumn("kyc_verified", F.col("kyc_verified").cast("boolean"))
          .withColumn("open_date",    F.col("open_date_parsed"))
          .withColumn("date_of_birth", F.col("dob_parsed"))
          .withColumn("last_transaction",
                      F.to_timestamp(F.col("last_transaction"),
                                     "yyyy-MM-dd'T'HH:mm:ss"))
          )
    return df


def _derive_columns(df: DataFrame) -> DataFrame:
    """Compute derived / enriched columns."""

    today = F.current_date()

    # full_name
    df = df.withColumn(
        "full_name",
        F.concat_ws(" ", F.col("first_name"), F.col("last_name"))
    )

    # account_age_days
    df = df.withColumn(
        "account_age_days",
        F.datediff(today, F.col("open_date")).cast(IntegerType())
    )

    # days_since_last_transaction
    df = df.withColumn(
        "days_since_last_txn",
        F.when(
            F.col("last_transaction").isNotNull(),
            F.datediff(today, F.col("last_transaction").cast(DateType()))
        ).otherwise(None).cast(IntegerType())
    )

    # balance_tier  (based on absolute balance)
    df = df.withColumn(
        "balance_tier",
        F.when(F.col("balance") < 0,         "NEGATIVE")
         .when(F.col("balance") < 1_000,      "LOW")
         .when(F.col("balance") < 10_000,     "MID")
         .when(F.col("balance") < 100_000,    "HIGH")
         .otherwise("PREMIUM")
    )

    # risk_band
    df = df.withColumn(
        "risk_band",
        F.when(F.col("risk_score").isNull(),   "UNKNOWN")
         .when(F.col("risk_score") <= 25,      "LOW")
         .when(F.col("risk_score") <= 50,      "MEDIUM")
         .when(F.col("risk_score") <= 75,      "HIGH")
         .otherwise("CRITICAL")
    )

    # is_overdrawn
    df = df.withColumn(
        "is_overdrawn",
        (F.col("account_type").isin("CHECKING", "SAVINGS")) &
        (F.col("balance") < 0)
    )

    # customer_account_count  (window function)
    w = Window.partitionBy("customer_id")
    df = df.withColumn(
        "customer_account_count",
        F.count("account_id").over(w).cast(IntegerType())
    )

    # open_year / open_month for partitioning
    df = df.withColumn("open_year",  F.year(F.col("open_date")).cast(IntegerType()))
    df = df.withColumn("open_month", F.month(F.col("open_date")).cast(IntegerType()))

    return df


def _drop_temp_columns(df: DataFrame) -> DataFrame:
    """Remove intermediate helper columns."""
    temp = [
        "balance_clean", "credit_limit_clean",
        "open_date_parsed", "dob_parsed",
        "ingestion_ts", "source_file",
        # DQ flag columns (kept in quarantine table, not main table)
        "dq_valid_account_id", "dq_valid_customer_id", "dq_valid_account_type",
        "dq_valid_account_status", "dq_valid_balance", "dq_valid_email",
        "dq_valid_open_date", "dq_valid_risk_score", "dq_valid_currency",
        "dq_pass",
    ]
    existing_temp = [c for c in temp if c in df.columns]
    return df.drop(*existing_temp)


def enrich(df: DataFrame) -> DataFrame:
    """Apply type casting and derive enriched columns."""
    log.info("TRANSFORM/enrich — casting types and deriving columns")
    df = _cast_types(df)
    df = _derive_columns(df)
    df = _drop_temp_columns(df)
    log.info("TRANSFORM/enrich — complete; final schema has %s columns", len(df.columns))
    return df


# ─────────────────────────────────────────────────────────────────────────────
#  Public entry point
# ─────────────────────────────────────────────────────────────────────────────

def transform(df: DataFrame) -> tuple[DataFrame, DataFrame, dict]:
    """
    Full Transform stage:  cleanse → validate → enrich

    Args:
        df:  Raw DataFrame from extract stage

    Returns:
        (enriched_df, quarantine_df, dq_metrics_dict)
    """
    log.info("TRANSFORM — starting")

    # 1. Cleanse
    cleansed = cleanse(df)

    # 2. Validate → split
    dq_passed, dq_failed, dq_metrics = validate(cleansed)

    # 3. Enrich only the DQ-passed records
    enriched = enrich(dq_passed)

    # The quarantine table keeps all DQ flags for analysis
    # (we don't enrich quarantine records — just keep them as-is)
    quarantine = dq_failed.drop(
        "balance_clean", "credit_limit_clean",
        "open_date_parsed", "dob_parsed",
    )

    log.info(
        "TRANSFORM — complete. Enriched=%s | Quarantine=%s",
        f"{dq_metrics['dq_passed']:,}",
        f"{dq_metrics['dq_failed']:,}",
    )
    return enriched, quarantine, dq_metrics
