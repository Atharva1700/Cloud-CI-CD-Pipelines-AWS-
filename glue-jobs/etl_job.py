import sys
import hashlib
import logging
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# ── Glue passes arguments as sys.argv ────────────────────────────────────────
# We parse them manually for simplicity
# In real Glue you'd use awsglue.utils.getResolvedOptions
def get_args():
    args = {}
    for i, arg in enumerate(sys.argv):
        if arg.startswith("--"):
            key = arg[2:]
            val = sys.argv[i + 1] if i + 1 < len(sys.argv) else ""
            args[key] = val
    return args


# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# ── GDPR masking ──────────────────────────────────────────────────────────────
@F.udf(StringType())
def sha256_hash(value):
    """
    Same SHA-256 pseudonymization from Project 2.
    Consistent across projects — same rider_id produces
    same hash in both the Airflow ETL and the Glue ETL.
    This means you can join outputs from both pipelines.
    """
    if value is None:
        return None
    return hashlib.sha256(str(value).encode()).hexdigest()[:16]


def apply_gdpr_masking(df):
    logger.info("Applying GDPR masking...")

    # Hash identifiers — needed for analytics joins
    for col in ["rider_id", "driver_id"]:
        if col in df.columns:
            df = df.withColumn(col, sha256_hash(F.col(col)))
            logger.info(f"  HASHED: {col}")

    # Redact PII not needed for analytics
    for col in ["name", "email", "phone", "address"]:
        if col in df.columns:
            df = df.withColumn(col, F.lit("REDACTED"))
            logger.info(f"  REDACTED: {col}")

    # Truncate coordinates to city level
    for col in ["pickup_lat", "pickup_lon",
                "dropoff_lat", "dropoff_lon"]:
        if col in df.columns:
            df = df.withColumn(col, F.round(F.col(col), 2))
            logger.info(f"  TRUNCATED: {col}")

    return df


def validate_input(df, input_path):
    """
    Quick validation on the incoming file.
    If the file is empty or missing key columns — fail fast
    with a clear error message rather than writing empty output.
    """
    row_count = df.count()

    if row_count == 0:
        raise ValueError(f"Input file is empty: {input_path}")

    required_columns = ["ride_id", "city"]
    missing = [c for c in required_columns if c not in df.columns]

    if missing:
        raise ValueError(
            f"Input file missing required columns: {missing}. "
            f"Found columns: {df.columns}"
        )

    logger.info(f"Input validation passed — {row_count:,} rows")
    return row_count


def transform(df):
    """
    Core transformations applied to every incoming CSV.
    These run after GDPR masking and before writing output.
    """

    # Parse event_time string into proper timestamp
    if "event_time" in df.columns:
        df = df.withColumn(
            "event_ts",
            F.to_timestamp(F.col("event_time"))
        )
        # Extract date and hour for partitioning and analytics
        df = df.withColumn("event_date", F.to_date(F.col("event_ts")))
        df = df.withColumn("event_hour", F.hour(F.col("event_ts")))

    # Classify surge tier
    if "surge_multiplier" in df.columns:
        df = df.withColumn(
            "surge_tier",
            F.when(F.col("surge_multiplier") >= 2.5, "high")
             .when(F.col("surge_multiplier") >= 1.5, "medium")
             .otherwise("low")
        )

    # Add processing metadata
    df = df.withColumn(
        "processed_at",
        F.lit(datetime.utcnow().isoformat())
    )
    df = df.withColumn("pipeline", F.lit("glue-etl-v1"))

    return df


def write_output(df, processed_bucket, source_file):
    """
    Write transformed data as partitioned Parquet to S3.
    Partitioned by city and event_date so Athena queries
    only scan the relevant partition — not the whole dataset.
    """
    output_path = f"s3://{processed_bucket}/rides/"

    partition_cols = ["city"]
    if "event_date" in df.columns:
        partition_cols.append("event_date")

    logger.info(f"Writing output to {output_path}")
    logger.info(f"Partitioning by: {partition_cols}")

    (df.write
       .mode("append")           # append not overwrite
       .partitionBy(*partition_cols)
       .parquet(output_path))

    logger.info(f"Write complete — {df.count():,} records")


def main():
    args = get_args()

    input_path       = args.get("input_path", "")
    processed_bucket = args.get("processed_bucket", "ride-processed-data")
    source_file      = args.get("source_file", "unknown.csv")

    if not input_path:
        raise ValueError(
            "No --input_path argument provided. "
            "Lambda should pass this when starting the job."
        )

    logger.info("=" * 55)
    logger.info("GLUE ETL JOB STARTING")
    logger.info(f"  Input:  {input_path}")
    logger.info(f"  Output: s3://{processed_bucket}/rides/")
    logger.info("=" * 55)

    # Build Spark session
    # In real Glue this is provided automatically
    # Locally we create it ourselves
    spark = (
        SparkSession.builder
        .appName("GlueRideETL")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "10")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # ── Extract ───────────────────────────────────────────────────────────────
    logger.info("Reading input CSV...")
    df = (spark.read
              .option("header", True)
              .option("inferSchema", True)
              .csv(input_path))

    row_count = validate_input(df, input_path)

    # ── Transform ─────────────────────────────────────────────────────────────
    df = apply_gdpr_masking(df)
    df = transform(df)

    logger.info(f"After transforms: {df.count():,} rows, "
                f"{len(df.columns)} columns")

    # ── Load ──────────────────────────────────────────────────────────────────
    write_output(df, processed_bucket, source_file)

    logger.info("ETL job complete")
    spark.stop()


if __name__ == "__main__":
    main()