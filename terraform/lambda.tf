resource "aws_iam_role" "lambda_role" {
  name = "${var.project_name}-lambda-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "lambda_policy" {
  name = "${var.project_name}-lambda-policy"
  role = aws_iam_role.lambda_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["glue:StartJobRun", "glue:GetJobRun"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:ListBucket"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "*"
      }
    ]
  })
}

data "archive_file" "lambda_zip" {
  type        = "zip"
  source_file = "../lambda/trigger.py"
  output_path = "../lambda/trigger.zip"
}

resource "aws_lambda_function" "s3_trigger" {
  filename         = data.archive_file.lambda_zip.output_path
  function_name    = var.lambda_function_name
  role             = aws_iam_role.lambda_role.arn
  handler          = "trigger.lambda_handler"
  runtime          = "python3.10"
  source_code_hash = data.archive_file.lambda_zip.output_base64sha256

  environment {
    variables = {
      GLUE_JOB_NAME       = var.glue_job_name
      PROCESSED_BUCKET    = var.processed_bucket_name
      LOCALSTACK_ENDPOINT = "http://localstack:4566"
    }
  }

  tags = {
    Name = "${var.project_name}-trigger"
  }
}

resource "aws_lambda_permission" "allow_s3" {
  statement_id  = "AllowS3Invoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.s3_trigger.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = aws_s3_bucket.raw_data.arn
}

resource "aws_glue_job" "etl_job" {
  name     = var.glue_job_name
  role_arn = aws_iam_role.lambda_role.arn

  command {
    name            = "glueetl"
    script_location = "s3://${var.project_name}-scripts/glue-jobs/etl_job.py"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"     = "python"
    "--processed_bucket" = var.processed_bucket_name
    "--enable-metrics"   = ""
  }

  max_retries  = 1
  timeout      = 60
  glue_version = "3.0"

  tags = {
    Name = "${var.project_name}-etl"
  }
}