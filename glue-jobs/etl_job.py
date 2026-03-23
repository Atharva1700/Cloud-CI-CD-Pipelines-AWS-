import sys
import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


DATA_DIR   = "/opt/airflow/data/source"
OUTPUT_DIR = "/opt/airflow/data/output"


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def get_args():
    args = {}
    for i, arg in enumerate(sys.argv):
        if arg.startswith("--"):
            key = arg[2:]
            val = sys.argv[i + 1] if i + 1 < len(sys.argv) else ""
            args[key] = val
    return args


def apply_gdpr_masking(df):
    logger.info("Applying GDPR masking...")

    for col in ["rider_id", "driver_id"]:
        if col in df.columns:
            df = df.withColumn(
                col,
                F.substring(F.sha2(F.col(col).cast("string"), 256), 1, 16)
            )
            logger.info(f"  HASHED: {col}")

    for col in ["name", "email", "phone", "address"]:
        if col in df.columns:
            df = df.withColumn(col, F.lit("REDACTED"))
            logger.info(f"  REDACTED: {col}")

    for col in ["pickup_lat", "pickup_lon", "dropoff_lat", "dropoff_lon"]:
        if col in df.columns:
            df = df.withColumn(col, F.round(F.col(col), 2))
            logger.info(f"  TRUNCATED: {col}")

    return df


def validate_input(df, input_path):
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
    if "event_time" in df.columns:
        df = df.withColumn(
            "event_ts",
            F.to_timestamp(F.col("event_time"))
        )
        df = df.withColumn("event_date", F.to_date(F.col("event_ts")))
        df = df.withColumn("event_hour", F.hour(F.col("event_ts")))

    if "surge_multiplier" in df.columns:
        df = df.withColumn(
            "surge_tier",
            F.when(F.col("surge_multiplier") >= 2.5, "high")
             .when(F.col("surge_multiplier") >= 1.5, "medium")
             .otherwise("low")
        )

    df = df.withColumn(
        "processed_at",
        F.lit(datetime.now(timezone.utc).isoformat())
    )
    df = df.withColumn("pipeline", F.lit("glue-etl-v1"))

    return df


def write_output(df, processed_bucket, source_file):
    output_path = f"s3://{processed_bucket}/rides/"

    partition_cols = ["city"]
    if "event_date" in df.columns:
        partition_cols.append("event_date")

    logger.info(f"Writing output to {output_path}")

    (df.write
       .mode("append")
       .partitionBy(*partition_cols)
       .parquet(output_path))

    logger.info(f"Write complete — {df.count():,} records")


def main():
    args = get_args()

    input_path       = args.get("input_path", "")
    processed_bucket = args.get("processed_bucket", "ride-processed-data")
    source_file      = args.get("source_file", "unknown.csv")

    if not input_path:
        raise ValueError("No --input_path argument provided.")

    logger.info("=" * 55)
    logger.info("GLUE ETL JOB STARTING")
    logger.info(f"  Input:  {input_path}")
    logger.info(f"  Output: s3://{processed_bucket}/rides/")
    logger.info("=" * 55)

    spark = (
        SparkSession.builder
        .appName("GlueRideETL")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "10")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Reading input CSV...")
    df = (spark.read
              .option("header", True)
              .option("inferSchema", True)
              .csv(input_path))

    row_count = validate_input(df, input_path)

    df = apply_gdpr_masking(df)
    df = transform(df)

    logger.info(f"After transforms: {df.count():,} rows")

    write_output(df, processed_bucket, source_file)

    logger.info("ETL job complete")
    spark.stop()


if __name__ == "__main__":
    main()
    