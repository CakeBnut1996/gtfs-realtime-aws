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

data "aws_caller_identity" "current" {}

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

variable "redshift_admin_username" {
  description = "Admin username for Redshift Serverless."
  type        = string
  default     = "awsuser"
}

variable "redshift_admin_password" {
  description = "Admin password for Redshift Serverless."
  type        = string
  sensitive   = true
}

variable "redshift_database_name" {
  description = "Database name in Redshift."
  type        = string
  default     = "wego_analytics"
}

# -----------------------------------------------------------------------------
# 1. S3 Raw Data Bucket
# -----------------------------------------------------------------------------

resource "aws_s3_bucket" "raw_data" {
  bucket        = "${var.project_name}-raw-data"
  force_destroy = true
}

resource "aws_s3_bucket_lifecycle_configuration" "raw_data_lifecycle" {
  bucket = aws_s3_bucket.raw_data.id

  rule {
    id     = "cleanup-old-raw-data"
    status = "Enabled"

    filter {}

    expiration {
      # 14 days: Retains raw data S3 objects for 14 days before auto-deleting them.
      # Cost Impact: Reduces S3 storage charges ($/GB/month) by automatically purging 
      # historical JSON files. Decreasing this reduces S3 bill; increasing retains data longer.
      days = 14
    }
  }
}

resource "aws_glue_catalog_database" "raw" {
  name = "${replace(var.project_name, "-", "_")}_raw"
}

resource "aws_glue_catalog_table" "vehicle_positions" {
  name          = "vehicle_positions"
  database_name = aws_glue_catalog_database.raw.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL       = "TRUE"
    classification = "parquet"
  }

  partition_keys {
    name = "year"
    type = "string"
  }

  partition_keys {
    name = "month"
    type = "string"
  }

  partition_keys {
    name = "day"
    type = "string"
  }

  partition_keys {
    name = "hour"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.raw_data.bucket}/raw_vehicle_positions/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"
    compressed    = true

    dynamic "columns" {
      for_each = {
        ingest_run_id         = "string"
        ingestion_ts          = "string"
        entity_id             = "string"
        trip_id               = "string"
        route_id              = "string"
        start_time            = "string"
        start_date            = "string"
        vehicle_id            = "string"
        vehicle_label         = "string"
        license_plate         = "string"
        current_stop_sequence = "int"
        stop_id               = "string"
        current_status        = "int"
        vehicle_timestamp     = "bigint"
        congestion_level      = "int"
        occupancy_status      = "int"
        latitude              = "double"
        longitude             = "double"
        bearing               = "double"
        speed                 = "double"
      }
      content {
        name = columns.key
        type = columns.value
      }
    }

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }
  }
}

# -----------------------------------------------------------------------------
# 2. Kinesis Data Stream & Firehose Delivery Stream
# -----------------------------------------------------------------------------

resource "aws_kinesis_stream" "gtfs_stream" {
  name = "${var.project_name}-stream"

  # 1 shard: Defines ingestion throughput (1 shard handles up to 1 MB/sec or 1,000 records/sec write).
  # Cost Impact: Direct hourly cost (~$0.015 per shard-hour in us-east-1). 
  # Increasing shard count scales stream capacity linearly and multiplies hourly costs.
  shard_count = 1

  # 24 hours: Data retention window in hours for consumer replaying/re-reading.
  # Cost Impact: 24 hours is included in base shard pricing. Extending beyond 24h 
  # (up to 8760 hours / 365 days) incurs extra hourly data retention charges per shard.
  retention_period = 24
}

resource "aws_kinesis_firehose_delivery_stream" "s3_delivery" {
  name        = "${var.project_name}-firehose-s3"
  destination = "extended_s3"

  kinesis_source_configuration {
    kinesis_stream_arn = aws_kinesis_stream.gtfs_stream.arn
    role_arn           = aws_iam_role.firehose_role.arn
  }

  extended_s3_configuration {
    role_arn   = aws_iam_role.firehose_role.arn
    bucket_arn = aws_s3_bucket.raw_data.arn

    # Format conversion requires at least a 64 MiB buffer. The 60-second
    # interval still flushes low-volume transit data promptly.
    buffering_size = 64

    # 60 seconds: Maximum buffer wait time in seconds (1 min) before flushing data to S3.
    # Cost Impact: Controls data latency vs cost. A shorter interval delivers fresher data to S3 
    # but creates more small files and increases S3 PUT request costs; longer intervals batch more data.
    buffering_interval = 60

    prefix              = "raw_vehicle_positions/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/"
    error_output_prefix = "errors/!{firehose:error-output-type}/"
    compression_format  = "UNCOMPRESSED"

    data_format_conversion_configuration {
      enabled = true

      input_format_configuration {
        deserializer {
          open_x_json_ser_de {}
        }
      }

      output_format_configuration {
        serializer {
          parquet_ser_de {
            compression = "SNAPPY"
          }
        }
      }

      schema_configuration {
        role_arn      = aws_iam_role.firehose_role.arn
        database_name = aws_glue_catalog_database.raw.name
        table_name    = aws_glue_catalog_table.vehicle_positions.name
        region        = var.aws_region
        version_id    = "LATEST"
      }
    }
  }
}

# IAM Role for Firehose to read from Kinesis and write to S3
resource "aws_iam_role" "firehose_role" {
  name = "${var.project_name}-firehose-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "firehose.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "firehose_policy" {
  name = "${var.project_name}-firehose-policy"
  role = aws_iam_role.firehose_role.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "s3:AbortMultipartUpload",
          "s3:GetBucketLocation",
          "s3:GetObject",
          "s3:ListBucket",
          "s3:ListBucketMultipartUploads",
          "s3:PutObject"
        ]
        Resource = [
          aws_s3_bucket.raw_data.arn,
          "${aws_s3_bucket.raw_data.arn}/*"
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "kinesis:GetRecords",
          "kinesis:GetShardIterator",
          "kinesis:DescribeStream",
          "kinesis:ListShards"
        ]
        Resource = aws_kinesis_stream.gtfs_stream.arn
      },
      {
        Effect = "Allow"
        Action = [
          "glue:GetDatabase",
          "glue:GetTable",
          "glue:GetTableVersion",
          "glue:GetTableVersions"
        ]
        Resource = [
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
          aws_glue_catalog_database.raw.arn,
          aws_glue_catalog_table.vehicle_positions.arn
        ]
      }
    ]
  })
}

# -----------------------------------------------------------------------------
# 3. Redshift Serverless
# -----------------------------------------------------------------------------

resource "aws_iam_role" "redshift_spectrum" {
  name = "${var.project_name}-redshift-spectrum-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "redshift.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "redshift_spectrum" {
  name = "${var.project_name}-redshift-spectrum-policy"
  role = aws_iam_role.redshift_spectrum.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket"]
        Resource = [aws_s3_bucket.raw_data.arn, "${aws_s3_bucket.raw_data.arn}/*"]
      },
      {
        Effect = "Allow"
        Action = [
          "glue:BatchCreatePartition",
          "glue:BatchGetPartition",
          "glue:GetDatabase",
          "glue:GetDatabases",
          "glue:GetPartition",
          "glue:GetPartitions",
          "glue:GetTable",
          "glue:GetTables"
        ]
        Resource = [
          "arn:aws:glue:${var.aws_region}:${data.aws_caller_identity.current.account_id}:catalog",
          aws_glue_catalog_database.raw.arn,
          aws_glue_catalog_table.vehicle_positions.arn
        ]
      }
    ]
  })
}

resource "aws_security_group" "redshift_sg" {
  name        = "${var.project_name}-redshift-sg"
  description = "Allow inbound connections to Redshift Serverless on port 5439"

  ingress {
    description = "Redshift access"
    from_port   = 5439
    to_port     = 5439
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_redshiftserverless_namespace" "wego" {
  namespace_name       = "${var.project_name}-namespace"
  db_name              = var.redshift_database_name
  admin_username       = var.redshift_admin_username
  admin_user_password  = var.redshift_admin_password
  default_iam_role_arn = aws_iam_role.redshift_spectrum.arn
  iam_roles            = [aws_iam_role.redshift_spectrum.arn]
}

resource "aws_redshiftserverless_workgroup" "wego" {
  workgroup_name = "${var.project_name}-workgroup"
  namespace_name = aws_redshiftserverless_namespace.wego.namespace_name

  # publicly_accessible = true: Allows external connections (like GitHub Actions & local dbt CLI) to connect over the internet to port 5439.
  publicly_accessible = true
  security_group_ids  = [aws_security_group.redshift_sg.id]

  # 8 RPUs: Base Redshift Processing Units (1 RPU = 16GB RAM compute block).
  # Cost Impact: Direct hourly compute cost (~$0.375 per RPU-hour in us-east-1 while queries execute).
  # 8 RPUs is the minimum allowed for Redshift Serverless (keeps compute cost low for dev/small workloads);
  # increasing RPUs provides more compute power and memory for heavy queries but increases per-second billing rate.
  base_capacity = 8
}

# -----------------------------------------------------------------------------
# Outputs
# -----------------------------------------------------------------------------

output "kinesis_stream_name" {
  description = "AWS Kinesis Data Stream name for real-time ingestion."
  value       = aws_kinesis_stream.gtfs_stream.name
}

output "s3_raw_bucket" {
  description = "S3 bucket storing hourly Parquet vehicle-position partitions."
  value       = aws_s3_bucket.raw_data.bucket
}

output "firehose_delivery_stream_name" {
  description = "Kinesis Firehose Delivery Stream name."
  value       = aws_kinesis_firehose_delivery_stream.s3_delivery.name
}

output "redshift_workgroup_endpoint" {
  description = "Redshift Serverless workgroup endpoint."
  value       = aws_redshiftserverless_workgroup.wego.endpoint[0].address
}

output "redshift_database_name" {
  description = "Redshift database name."
  value       = var.redshift_database_name
}

output "glue_database_name" {
  description = "Glue Data Catalog database exposed through Redshift Spectrum."
  value       = aws_glue_catalog_database.raw.name
}
