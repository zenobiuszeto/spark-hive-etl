"""
extract.py  ── E in ETL
───────────────────────
Reads raw CSV files from /app/data/raw/ into a Spark DataFrame.
Applies only schema/type casting — NO business logic here.
Returns the raw DataFrame for the Transform stage.
"""

import os
import logging

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, TimestampType,
)

log = logging.getLogger(__name__)

# ── Raw schema ────────────────────────────────────────────────────────────────
# All columns ingested as strings first; typing happens in transform.py
RAW_SCHEMA = StructType([
    StructField("account_id",       StringType(), True),
    StructField("customer_id",      StringType(), True),
    StructField("first_name",       StringType(), True),
    StructField("last_name",        StringType(), True),
    StructField("email",            StringType(), True),
    StructField("phone",            StringType(), True),
    StructField("date_of_birth",    StringType(), True),
    StructField("account_type",     StringType(), True),
    StructField("account_status",   StringType(), True),
    StructField("balance",          StringType(), True),
    StructField("credit_limit",     StringType(), True),
    StructField("open_date",        StringType(), True),
    StructField("last_transaction", StringType(), True),
    StructField("country",          StringType(), True),
    StructField("state",            StringType(), True),
    StructField("city",             StringType(), True),
    StructField("zip_code",         StringType(), True),
    StructField("risk_score",       StringType(), True),
    StructField("kyc_verified",     StringType(), True),
    StructField("currency",         StringType(), True),
])


def extract(spark: SparkSession, raw_data_path: str) -> DataFrame:
    """
    Extract raw CSV data into a Spark DataFrame.

    Args:
        spark:          Active SparkSession
        raw_data_path:  Path to the directory containing raw CSV files

    Returns:
        DataFrame with raw string columns + ingestion metadata
    """
    log.info("EXTRACT — reading CSV files from: %s", raw_data_path)

    if not os.path.exists(raw_data_path):
        raise FileNotFoundError(
            f"Raw data directory not found: {raw_data_path}. "
            "Run generate_data.py first."
        )

    raw_df = (
        spark.read
             .option("header", "true")
             .option("inferSchema", "false")       # We supply the schema
             .option("enforceSchema", "false")     # Tolerate extra columns
             .option("nullValue", "")              # Treat empty string as null
             .option("multiLine", "false")
             .option("escape", '"')
             .option("quote", '"')
             .schema(RAW_SCHEMA)
             .csv(raw_data_path)
    )

    # Add ingestion metadata columns
    raw_df = raw_df.withColumn(
        "ingestion_ts", F.current_timestamp()
    ).withColumn(
        "source_file",  F.input_file_name()
    )

    total = raw_df.count()
    log.info("EXTRACT — ingested %s records from %s", f"{total:,}", raw_data_path)

    # Quick stats
    null_account_id = raw_df.filter(F.col("account_id").isNull()).count()
    if null_account_id > 0:
        log.warning("EXTRACT — %s records have NULL account_id", null_account_id)

    return raw_df


def extract_with_metadata(spark: SparkSession, raw_data_path: str) -> dict:
    """
    Convenience wrapper that returns both the DataFrame and extraction metrics.

    Returns:
        dict with keys: dataframe, metrics
    """
    df = extract(spark, raw_data_path)

    file_count = (
        df.select("source_file")
          .distinct()
          .count()
    )

    metrics = {
        "total_records": df.count(),
        "source_files":  file_count,
        "columns":       len(df.columns),
        "extract_path":  raw_data_path,
    }

    log.info(
        "EXTRACT metrics — records=%s | files=%s | columns=%s",
        f"{metrics['total_records']:,}",
        metrics["source_files"],
        metrics["columns"],
    )

    return {"dataframe": df, "metrics": metrics}
