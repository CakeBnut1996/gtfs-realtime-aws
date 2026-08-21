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

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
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

variable "gtfs_realtime_url" {
  description = "WeGo GTFS-Realtime vehicle positions feed URL used by the ingestion service."
  type        = string
  sensitive   = true
}

variable "ingestion_poll_interval_seconds" {
  description = "Seconds between GTFS-Realtime snapshots in the continuous ingestion service."
  type        = number
  default     = 30

  validation {
    condition     = var.ingestion_poll_interval_seconds >= 10
    error_message = "ingestion_poll_interval_seconds must be at least 10 seconds."
  }
}

variable "ingestion_image_tag" {
  description = "ECR image tag used by the continuous ingestion ECS task."
  type        = string
  default     = "latest"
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

    cloudwatch_logging_options {
      enabled         = true
      log_group_name  = aws_cloudwatch_log_group.firehose.name
      log_stream_name = aws_cloudwatch_log_stream.firehose.name
    }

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
      },
      {
        Effect   = "Allow"
        Action   = ["logs:PutLogEvents"]
        Resource = aws_cloudwatch_log_stream.firehose.arn
      }
    ]
  })
}

# -----------------------------------------------------------------------------
# 3. Continuous Ingestion on ECS Fargate
# -----------------------------------------------------------------------------

resource "aws_ecr_repository" "ingestion" {
  name                 = "${var.project_name}-ingestion"
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "ingestion" {
  repository = aws_ecr_repository.ingestion.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the ten newest ingestion images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 10
      }
      action = { type = "expire" }
    }]
  })
}

resource "aws_secretsmanager_secret" "gtfs_realtime_url" {
  name                    = "${var.project_name}/gtfs-realtime-url"
  description             = "GTFS-Realtime feed URL for the continuous ingestion service."
  recovery_window_in_days = 7
}

resource "aws_secretsmanager_secret_version" "gtfs_realtime_url" {
  secret_id     = aws_secretsmanager_secret.gtfs_realtime_url.id
  secret_string = var.gtfs_realtime_url
}

resource "aws_cloudwatch_log_group" "ingestion" {
  name              = "/ecs/${var.project_name}-ingestion"
  retention_in_days = 14
}

resource "aws_cloudwatch_log_group" "firehose" {
  name              = "/aws/kinesisfirehose/${var.project_name}-firehose-s3"
  retention_in_days = 14
}

resource "aws_cloudwatch_log_stream" "firehose" {
  name           = "S3Delivery"
  log_group_name = aws_cloudwatch_log_group.firehose.name
}

resource "aws_ecs_cluster" "ingestion" {
  name = "${var.project_name}-cluster"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_iam_role" "ecs_task_execution" {
  name = "${var.project_name}-ecs-task-execution-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy_attachment" "ecs_task_execution" {
  role       = aws_iam_role.ecs_task_execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "ecs_task_execution_secrets" {
  name = "${var.project_name}-ecs-task-execution-secrets"
  role = aws_iam_role.ecs_task_execution.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue"]
      Resource = aws_secretsmanager_secret.gtfs_realtime_url.arn
    }]
  })
}

resource "aws_iam_role" "ingestion_task" {
  name = "${var.project_name}-ingestion-task-role"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "ingestion_task" {
  name = "${var.project_name}-kinesis-producer-policy"
  role = aws_iam_role.ingestion_task.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Action = [
        "kinesis:DescribeStreamSummary",
        "kinesis:PutRecord",
        "kinesis:PutRecords"
      ]
      Resource = aws_kinesis_stream.gtfs_stream.arn
    }]
  })
}

resource "aws_security_group" "ingestion" {
  name        = "${var.project_name}-ingestion-sg"
  description = "Outbound access for the continuous GTFS ingestion task."
  vpc_id      = data.aws_vpc.default.id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_ecs_task_definition" "ingestion" {
  family                   = "${var.project_name}-ingestion"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_task_execution.arn
  task_role_arn            = aws_iam_role.ingestion_task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "X86_64"
  }

  container_definitions = jsonencode([{
    name      = "ingestion"
    image     = "${aws_ecr_repository.ingestion.repository_url}:${var.ingestion_image_tag}"
    essential = true
    command   = ["python", "-m", "src.orchestration.run_pipeline", "--mode", "continuous"]

    environment = [
      { name = "AWS_REGION", value = var.aws_region },
      { name = "KINESIS_STREAM_NAME", value = aws_kinesis_stream.gtfs_stream.name },
      {
        name  = "POLL_INTERVAL_SECONDS"
        value = tostring(var.ingestion_poll_interval_seconds)
      }
    ]

    secrets = [{
      name      = "GTFS_REALTIME_URL"
      valueFrom = aws_secretsmanager_secret.gtfs_realtime_url.arn
    }]

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.ingestion.name
        awslogs-region        = var.aws_region
        awslogs-stream-prefix = "service"
      }
    }

    stopTimeout = 30
  }])
}

resource "aws_ecs_service" "ingestion" {
  name            = "${var.project_name}-ingestion"
  cluster         = aws_ecs_cluster.ingestion.id
  task_definition = aws_ecs_task_definition.ingestion.arn
  desired_count   = 1
  launch_type     = "FARGATE"

  # Avoid overlapping pollers during deployment; duplicate snapshots would
  # otherwise be published while the old and new tasks run together.
  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100

  network_configuration {
    subnets          = data.aws_subnets.default.ids
    security_groups  = [aws_security_group.ingestion.id]
    assign_public_ip = true
  }

  depends_on = [aws_iam_role_policy_attachment.ecs_task_execution]
}

resource "aws_cloudwatch_metric_alarm" "ingestion_task_not_running" {
  alarm_name          = "${var.project_name}-ingestion-task-not-running"
  alarm_description   = "The continuous GTFS ingestion ECS service has no running task."
  namespace           = "ECS/ContainerInsights"
  metric_name         = "RunningTaskCount"
  statistic           = "Average"
  period              = 60
  evaluation_periods  = 2
  comparison_operator = "LessThanThreshold"
  threshold           = 1
  treat_missing_data  = "breaching"

  dimensions = {
    ClusterName = aws_ecs_cluster.ingestion.name
    ServiceName = aws_ecs_service.ingestion.name
  }
}

resource "aws_cloudwatch_metric_alarm" "kinesis_no_incoming_records" {
  alarm_name          = "${var.project_name}-kinesis-no-incoming-records"
  alarm_description   = "No GTFS records reached Kinesis for ten minutes."
  namespace           = "AWS/Kinesis"
  metric_name         = "IncomingRecords"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 2
  comparison_operator = "LessThanThreshold"
  threshold           = 1
  treat_missing_data  = "breaching"

  dimensions = {
    StreamName = aws_kinesis_stream.gtfs_stream.name
  }
}

resource "aws_cloudwatch_dashboard" "pipeline" {
  dashboard_name = "${var.project_name}-pipeline"

  dashboard_body = jsonencode({
    widgets = [
      {
        type   = "metric"
        x      = 0
        y      = 0
        width  = 12
        height = 6
        properties = {
          title  = "Continuous ingestion service"
          region = var.aws_region
          period = 60
          metrics = [
            ["ECS/ContainerInsights", "RunningTaskCount", "ServiceName", aws_ecs_service.ingestion.name, "ClusterName", aws_ecs_cluster.ingestion.name],
            ["AWS/ECS", "CPUUtilization", "ServiceName", aws_ecs_service.ingestion.name, "ClusterName", aws_ecs_cluster.ingestion.name],
            [".", "MemoryUtilization", ".", ".", ".", "."]
          ]
        }
      },
      {
        type   = "metric"
        x      = 12
        y      = 0
        width  = 12
        height = 6
        properties = {
          title  = "Kinesis ingestion"
          region = var.aws_region
          period = 300
          metrics = [
            ["AWS/Kinesis", "IncomingRecords", "StreamName", aws_kinesis_stream.gtfs_stream.name, { stat = "Sum" }],
            [".", "PutRecords.Success", ".", ".", { stat = "Average", yAxis = "right" }],
            [".", "WriteProvisionedThroughputExceeded", ".", ".", { stat = "Sum" }]
          ]
        }
      },
      {
        type   = "metric"
        x      = 0
        y      = 6
        width  = 24
        height = 6
        properties = {
          title  = "Firehose delivery to S3"
          region = var.aws_region
          period = 300
          metrics = [
            ["AWS/Firehose", "IncomingRecords", "DeliveryStreamName", aws_kinesis_firehose_delivery_stream.s3_delivery.name, { stat = "Sum" }],
            [".", "DeliveryToS3.Records", ".", ".", { stat = "Sum" }],
            [".", "DeliveryToS3.Success", ".", ".", { stat = "Average", yAxis = "right" }],
            [".", "DeliveryToS3.DataFreshness", ".", ".", { stat = "Maximum", yAxis = "right" }]
          ]
        }
      }
    ]
  })
}

# -----------------------------------------------------------------------------
# 4. Redshift Serverless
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

output "ingestion_ecr_repository_url" {
  description = "ECR repository URL for the continuous ingestion container."
  value       = aws_ecr_repository.ingestion.repository_url
}

output "ingestion_ecs_cluster_name" {
  description = "ECS cluster running continuous ingestion."
  value       = aws_ecs_cluster.ingestion.name
}

output "ingestion_ecs_service_name" {
  description = "ECS service that maintains one continuous ingestion task."
  value       = aws_ecs_service.ingestion.name
}

output "pipeline_cloudwatch_dashboard" {
  description = "CloudWatch dashboard for ECS, Kinesis, and Firehose health."
  value       = aws_cloudwatch_dashboard.pipeline.dashboard_name
}
