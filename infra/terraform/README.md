# Terraform Infrastructure Setup

This infrastructure provisions a real-time streaming pipeline and analytics warehouse on AWS:
1. **Kinesis Data Stream**: Ingests real-time GTFS stream pings.
2. **Kinesis Firehose**: Delivers streaming data continuously to S3 raw storage in JSON format.
3. **S3 Raw Bucket**: Retains raw streamed pings with a 14-day lifecycle policy.
4. **Redshift Serverless**: Data warehouse hosting raw, staging, silver, and gold datasets.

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

## 3. Terraform Outputs
After applying, Terraform will output:
- `kinesis_stream_name`: Kinesis stream for ingestion.
- `s3_raw_bucket`: Raw S3 bucket path.
- `redshift_workgroup_endpoint`: Redshift Serverless host.
- `redshift_s3_role_arn`: IAM Role for Redshift to load data via `COPY` from S3.
