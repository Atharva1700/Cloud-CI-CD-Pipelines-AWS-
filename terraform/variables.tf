variable "project_name" {
  description = "Name prefix for all resources"
  type        = string
  default     = "ride-pipeline"
}

variable "region" {
  description = "AWS region"
  type        = string
  default     = "us-east-1"
}

variable "raw_bucket_name" {
  description = "S3 bucket where raw CSV files land"
  type        = string
  default     = "ride-raw-data"
}

variable "processed_bucket_name" {
  description = "S3 bucket where Glue writes Parquet output"
  type        = string
  default     = "ride-processed-data"
}

variable "glue_job_name" {
  description = "Name of the Glue ETL job"
  type        = string
  default     = "ride-etl-job"
}

variable "lambda_function_name" {
  description = "Name of the Lambda trigger function"
  type        = string
  default     = "ride-s3-trigger"
}