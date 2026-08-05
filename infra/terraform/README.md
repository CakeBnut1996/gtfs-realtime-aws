# Terraform Infrastructure Setup

## 1. Get AWS Keys from Console
1. Log in to the AWS Management Console.
2. Go to **IAM** -> **Users** -> select your username.
3. Open the **Security credentials** tab.
4. Under **Access keys**, click **Create access key**.
5. Select **Command Line Interface (CLI)** and copy your **Access Key ID** and **Secret Access Key**.

## 2. Set Credentials in Terminal
Run the following in your terminal:
```bash
export AWS_ACCESS_KEY_ID="your_access_key_id"
export AWS_SECRET_ACCESS_KEY="your_secret_access_key"
export AWS_DEFAULT_REGION="us-east-1"
```
*(Or run `aws configure` if AWS CLI is installed).*

## 3. Run Terraform
Execute these commands inside `infra/terraform`:
```bash
terraform init
terraform plan
terraform apply
```

To destroy resources:
```bash
terraform destroy
```
