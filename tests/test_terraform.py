import os
import pytest

TERRAFORM_DIR = os.path.join(os.path.dirname(__file__), "..", "terraform")


# ── Test 1 ────────────────────────────────────────────────────────────────────
def test_required_terraform_files_exist():
    """
    All 4 Terraform files must exist.
    Missing a file = entire infrastructure component missing.
    """
    required_files = [
        "main.tf",
        "variables.tf",
        "s3.tf",
        "lambda.tf",
    ]

    for filename in required_files:
        path = os.path.join(TERRAFORM_DIR, filename)
        assert os.path.exists(path), \
            f"Required Terraform file missing: {filename}"


# ── Test 2 ────────────────────────────────────────────────────────────────────
def test_main_tf_has_localstack_endpoints():
    """
    main.tf must contain LocalStack endpoint configuration.
    Without this, Terraform talks to real AWS instead of LocalStack.
    This would fail because we're using fake credentials.
    """
    main_tf_path = os.path.join(TERRAFORM_DIR, "main.tf")

    with open(main_tf_path, "r") as f:
        content = f.read()

    assert "localhost:4566" in content, \
        "main.tf must contain LocalStack endpoint (localhost:4566)"

    assert "endpoints" in content, \
        "main.tf must have an endpoints block"


# ── Test 3 ────────────────────────────────────────────────────────────────────
def test_variables_tf_has_required_variables():
    """
    variables.tf must define all variables that other
    .tf files reference. Missing variable = terraform plan fails.
    """
    variables_tf_path = os.path.join(TERRAFORM_DIR, "variables.tf")

    with open(variables_tf_path, "r") as f:
        content = f.read()

    required_variables = [
        "project_name",
        "raw_bucket_name",
        "processed_bucket_name",
        "glue_job_name",
        "lambda_function_name",
    ]

    for var in required_variables:
        assert f'variable "{var}"' in content, \
            f"variables.tf is missing required variable: {var}"


# ── Test 4 ────────────────────────────────────────────────────────────────────
def test_s3_tf_defines_raw_bucket():
    """
    s3.tf must define the raw data bucket.
    Lambda depends on this bucket existing — if it's missing,
    the S3 event notification has nowhere to attach.
    """
    s3_tf_path = os.path.join(TERRAFORM_DIR, "s3.tf")

    with open(s3_tf_path, "r") as f:
        content = f.read()

    assert "aws_s3_bucket" in content, \
        "s3.tf must define at least one S3 bucket"

    assert "raw_data" in content, \
        "s3.tf must define the raw_data bucket"

    assert "s3:ObjectCreated" in content, \
        "s3.tf must configure S3 event notification for new objects"


# ── Test 5 ────────────────────────────────────────────────────────────────────
def test_lambda_tf_defines_function_and_glue_job():
    """
    lambda.tf must define both the Lambda function
    and the Glue job. Lambda needs to know the Glue
    job name to trigger it — they must be in the same file.
    """
    lambda_tf_path = os.path.join(TERRAFORM_DIR, "lambda.tf")

    with open(lambda_tf_path, "r") as f:
        content = f.read()

    assert "aws_lambda_function" in content, \
        "lambda.tf must define a Lambda function"

    assert "aws_glue_job" in content, \
        "lambda.tf must define a Glue job"

    assert "aws_iam_role" in content, \
        "lambda.tf must define an IAM role for Lambda"

    assert "aws_lambda_permission" in content, \
        "lambda.tf must grant S3 permission to invoke Lambda"


# ── Test 6 ────────────────────────────────────────────────────────────────────
def test_lambda_code_file_exists():
    """
    The Lambda code file must exist before Terraform
    tries to zip and deploy it.
    Terraform's archive_file block will fail if trigger.py
    is missing — we catch that here first.
    """
    lambda_file = os.path.join(
        os.path.dirname(__file__), "..", "lambda", "trigger.py"
    )

    assert os.path.exists(lambda_file), \
        "lambda/trigger.py must exist before running terraform apply"


# ── Test 7 ────────────────────────────────────────────────────────────────────
def test_glue_script_exists():
    """
    The Glue ETL script must exist before deployment.
    s3.tf uploads this file to S3 — if it's missing,
    terraform apply fails with a file not found error.
    """
    glue_script = os.path.join(
        os.path.dirname(__file__), "..", "glue-jobs", "etl_job.py"
    )

    assert os.path.exists(glue_script), \
        "glue-jobs/etl_job.py must exist before running terraform apply"