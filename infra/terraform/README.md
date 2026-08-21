# Terraform Infrastructure Setup

This infrastructure provisions a real-time streaming pipeline and analytics warehouse on AWS:
1. **ECS Fargate**: Continuously polls the GTFS feed and publishes snapshots.
2. **Kinesis Data Stream**: Ingests real-time GTFS stream pings.
3. **Kinesis Firehose**: Converts JSON records to hourly Parquet partitions.
4. **S3 Raw Bucket**: Retains raw partitions with a 14-day lifecycle policy.
5. **AWS Glue**: Defines the external Parquet table and partitions.
6. **Redshift Serverless**: Queries S3 through Spectrum and stores hourly analytics.
7. **CloudWatch**: Stores ingestion and delivery logs, alarms, and a pipeline dashboard.

## 1. Prerequisites & AWS Credentials
Ensure AWS CLI is configured or export environment variables:
```bash
export AWS_ACCESS_KEY_ID="your_access_key_id"
export AWS_SECRET_ACCESS_KEY="your_secret_access_key"
export AWS_DEFAULT_REGION="us-east-1"
```

## 2. Deploy Infrastructure
```bash
cd infra/terraform
terraform init
terraform plan
terraform apply
```

The first deployment needs an ingestion image before ECS can start successfully:

```bash
# 1. Create the ECR repository.
terraform apply -target=aws_ecr_repository.ingestion

# 2. Run the GitHub Actions workflow "Deploy Continuous Ingestion" manually.
#    It pushes the first image and skips the ECS restart because the service
#    does not exist yet.

# 3. Create the remaining infrastructure and start the service.
terraform apply
```

Set both required sensitive values in the ignored `terraform.tfvars` before
applying:

```hcl
redshift_admin_password = "..."
gtfs_realtime_url       = "https://..."
```

## 3. Terraform Outputs
After applying, Terraform will output:
- `kinesis_stream_name`: Kinesis stream for ingestion.
- `s3_raw_bucket`: Raw S3 bucket path.
- `glue_database_name`: Glue catalog database exposed through Spectrum.
- `redshift_workgroup_endpoint`: Redshift Serverless host.
- `redshift_database_name`: Redshift database name.
- `ingestion_ecr_repository_url`: Container registry used by GitHub deployments.
- `ingestion_ecs_cluster_name`: ECS cluster running the poller.
- `ingestion_ecs_service_name`: Always-on ECS ingestion service.
- `pipeline_cloudwatch_dashboard`: ECS, Kinesis, and Firehose monitoring dashboard.
