import json
import os
import logging
import boto3
from botocore.config import Config

# ── Logging setup ─────────────────────────────────────────────────────────────
# CloudWatch picks up anything written to the logger
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# ── Read environment variables set by Terraform ───────────────────────────────
# These were defined in lambda.tf under environment { variables = {...} }
GLUE_JOB_NAME       = os.environ.get("GLUE_JOB_NAME",       "ride-etl-job")
PROCESSED_BUCKET    = os.environ.get("PROCESSED_BUCKET",    "ride-processed-data")
LOCALSTACK_ENDPOINT = os.environ.get("LOCALSTACK_ENDPOINT", "http://localstack:4566")


def get_glue_client():
    """
    Create a Glue client pointed at LocalStack.
    In real AWS: remove endpoint_url and it automatically
    talks to real AWS Glue. Zero code change needed.
    """
    return boto3.client(
        "glue",
        region_name="us-east-1",
        endpoint_url=LOCALSTACK_ENDPOINT,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        config=Config(retries={"max_attempts": 3}),
    )


def parse_s3_event(event):
    """
    Extract bucket name and file key from the S3 event.

    S3 sends an event that looks like this:
    {
      "Records": [{
        "s3": {
          "bucket": { "name": "ride-raw-data" },
          "object": { "key": "rides_2026_03_22.csv" }
        }
      }]
    }

    We pull out just the bucket name and file key.
    The key is URL-encoded by S3 — spaces become +, special chars become %XX.
    We decode it back to a normal string.
    """
    record = event["Records"][0]
    bucket = record["s3"]["bucket"]["name"]
    key    = record["s3"]["object"]["key"].replace("+", " ")
    return bucket, key


def lambda_handler(event, context):
    """
    Main function — AWS calls this when a file lands in S3.

    'event'   — contains the S3 notification (bucket, filename, size, etc.)
    'context' — contains Lambda metadata (function name, memory limit, etc.)
                We don't use context here but must accept it.
    """
    logger.info(f"Received S3 event: {json.dumps(event)}")

    # Step 1 — find out which file just arrived
    try:
        bucket, key = parse_s3_event(event)
    except (KeyError, IndexError) as e:
        logger.error(f"Could not parse S3 event: {e}")
        raise ValueError(f"Invalid S3 event format: {e}")

    logger.info(f"New file detected: s3://{bucket}/{key}")

    # Step 2 — only process CSV files
    # This is a safety check — S3 notification already filters by .csv
    # but defensive programming means we check again here
    if not key.endswith(".csv"):
        logger.info(f"Skipping non-CSV file: {key}")
        return {"statusCode": 200, "body": f"Skipped {key} — not a CSV"}

    # Step 3 — start the Glue ETL job
    glue = get_glue_client()

    try:
        response = glue.start_job_run(
            JobName=GLUE_JOB_NAME,
            Arguments={
                "--input_path":       f"s3://{bucket}/{key}",
                "--processed_bucket": PROCESSED_BUCKET,
                "--source_file":      key,
            }
        )

        run_id = response["JobRunId"]
        logger.info(f"Glue job started — JobRunId: {run_id}")

        return {
            "statusCode": 200,
            "body": json.dumps({
                "message":    "Glue job triggered successfully",
                "job_name":   GLUE_JOB_NAME,
                "job_run_id": run_id,
                "input_file": f"s3://{bucket}/{key}",
            })
        }

    except glue.exceptions.ConcurrentRunsExceededException:
        # Glue job is already running — don't start another one
        logger.warning(f"Glue job {GLUE_JOB_NAME} already running — skipping")
        return {
            "statusCode": 200,
            "body": json.dumps({"message": "Job already running — skipped"})
        }

    except Exception as e:
        logger.error(f"Failed to start Glue job: {e}")
        raise