terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

# -----------------------------------------------------------------------------
# Variables
# -----------------------------------------------------------------------------

variable "project_name" {
  description = "Project prefix used for naming AWS resources."
  type        = string
  default     = "wego-gtfs"
}

variable "aws_region" {
  description = "AWS region for infrastructure resources."
  type        = string
  default     = "us-east-1"
}

# -----------------------------------------------------------------------------
# 1. S3 Buckets: Data Storage & Athena Query Outputs
# -----------------------------------------------------------------------------

# Storage for GTFS raw files, converted Parquet, and historical archives
resource "aws_s3_bucket" "gtfs_data" {
  bucket        = "${var.project_name}-data-storage"
  force_destroy = true
}

# Auto-delete raw partition files older than 7 days to eliminate storage bloat
resource "aws_s3_bucket_lifecycle_configuration" "gtfs_data_lifecycle" {
  bucket = aws_s3_bucket.gtfs_data.id

  rule {
    id     = "cleanup-old-raw-data"
    status = "Enabled"

    filter {}

    expiration {
      days = 7
    }
  }
}

# Storage for Athena execution results (CSV outputs)
resource "aws_s3_bucket" "athena_results" {
  bucket        = "${var.project_name}-athena-results"
  force_destroy = true
}

# Auto-delete Athena query output files after 3 days to eliminate storage bloat
resource "aws_s3_bucket_lifecycle_configuration" "athena_results_lifecycle" {
  bucket = aws_s3_bucket.athena_results.id

  rule {
    id     = "cleanup-query-results"
    status = "Enabled"

    filter {}

    expiration {
      days = 3
    }
  }
}


# -----------------------------------------------------------------------------
# 2. Athena Database & Workgroup
# -----------------------------------------------------------------------------

resource "aws_athena_workgroup" "gtfs_workgroup" {
  name = "${var.project_name}-workgroup"

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/query-results/"
    }
  }
}

resource "aws_athena_database" "gtfs_db" {
  name   = replace("${var.project_name}_db", "-", "_")
  bucket = aws_s3_bucket.gtfs_data.bucket
}

# -----------------------------------------------------------------------------
# 3. Athena DDL Named Queries: Raw Table + Daily Top Bus Insights Table
# -----------------------------------------------------------------------------

resource "aws_athena_named_query" "create_raw_vehicle_positions_table" {
  name      = "create-raw-vehicle-positions-table"
  workgroup = aws_athena_workgroup.gtfs_workgroup.id
  database  = aws_athena_database.gtfs_db.name
  query     = <<EOF
CREATE EXTERNAL TABLE IF NOT EXISTS raw_vehicle_positions (
  entity_id STRING,
  trip_id STRING,
  route_id STRING,
  vehicle_id STRING,
  vehicle_label STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  speed DOUBLE,
  bearing DOUBLE,
  vehicle_timestamp BIGINT
)
PARTITIONED BY (
  service_date STRING
)
STORED AS PARQUET
LOCATION 's3://${aws_s3_bucket.gtfs_data.bucket}/raw_vehicle_positions/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
EOF
}

resource "aws_athena_named_query" "create_daily_max_mileage_bus_insights_table" {
  name      = "create-daily-max-mileage-bus-insights-table"
  workgroup = aws_athena_workgroup.gtfs_workgroup.id
  database  = aws_athena_database.gtfs_db.name
  query     = <<EOF
CREATE EXTERNAL TABLE IF NOT EXISTS daily_max_mileage_bus_insights (
  service_date STRING,
  top_mileage_vehicle_id STRING,
  total_mileage_km DOUBLE,
  dominant_route_id STRING,
  ping_count BIGINT,
  avg_speed_mps DOUBLE,
  max_speed_mps DOUBLE
)
STORED AS PARQUET
LOCATION 's3://${aws_s3_bucket.gtfs_data.bucket}/daily_max_mileage_bus_insights/'
TBLPROPERTIES ('parquet.compression'='SNAPPY');
EOF
}


# -----------------------------------------------------------------------------
# Outputs
# -----------------------------------------------------------------------------

output "s3_data_bucket" {
  description = "S3 Bucket where GTFS data files should be uploaded."
  value       = aws_s3_bucket.gtfs_data.bucket
}

output "s3_athena_results_bucket" {
  description = "S3 Bucket storing Athena query outputs."
  value       = aws_s3_bucket.athena_results.bucket
}

output "athena_database_name" {
  description = "Glue Catalog database name for Athena queries."
  value       = aws_athena_database.gtfs_db.name
}

output "athena_workgroup_name" {
  description = "Athena Workgroup identifier."
  value       = aws_athena_workgroup.gtfs_workgroup.name
}