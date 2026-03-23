resource "aws_s3_bucket" "raw_data" {
  bucket = var.raw_bucket_name

  tags = {
    Name    = "${var.project_name}-raw"
    Purpose = "Landing zone for incoming CSV ride data"
  }
}

resource "aws_s3_bucket" "processed_data" {
  bucket = var.processed_bucket_name

  tags = {
    Name    = "${var.project_name}-processed"
    Purpose = "Parquet output from Glue ETL job"
  }
}

resource "aws_s3_bucket" "scripts" {
  bucket = "${var.project_name}-scripts"

  tags = {
    Name    = "${var.project_name}-scripts"
    Purpose = "Glue ETL scripts uploaded by Jenkins"
  }
}

resource "aws_s3_object" "glue_script" {
  bucket = aws_s3_bucket.scripts.bucket
  key    = "glue-jobs/etl_job.py"
  source = "../glue-jobs/etl_job.py"

  depends_on = [aws_s3_bucket.scripts]
}

resource "aws_s3_bucket_notification" "raw_data_trigger" {
  bucket = aws_s3_bucket.raw_data.id

  lambda_function {
    lambda_function_arn = aws_lambda_function.s3_trigger.arn
    events              = ["s3:ObjectCreated:*"]
    filter_suffix       = ".csv"
  }

  depends_on = [aws_lambda_permission.allow_s3]
}