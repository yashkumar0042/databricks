# **AWS Terraform Hands-on Lab: S3, Secrets Manager and KMS**

In this lab, we will start from scratch, install Terraform in AWS CloudShell, create AWS resources using Terraform code, verify the resources using AWS CLI commands, and finally destroy them.

Everything will be executed inside **AWS CloudShell**. You do not need to install Terraform, AWS CLI or any other software on your local machine.

The labs are designed for beginners learning cloud infrastructure provisioning, including infrastructure for Databricks data platforms.

## **1. What are we going to build?**

| AWS resource        | Purpose                        | Terraform resource                  |
| ------------------- | ------------------------------ | ----------------------------------- |
| Amazon S3           | Store raw files and datasets   | `aws_s3_bucket`                     |
| AWS Secrets Manager | Store credentials and API keys | `aws_secretsmanager_secret`         |
| Secret Version      | Store the secret value         | `aws_secretsmanager_secret_version` |
| AWS KMS             | Manage encryption keys         | `aws_kms_key`                       |
| KMS Alias           | Give a readable name to a key  | `aws_kms_alias`                     |

We will cover four practical labs:

- **Lab 1:** Create an S3 bucket.
- **Lab 2:** Create a secret in AWS Secrets Manager.
- **Lab 3:** Create a KMS encryption key and perform encryption and decryption.
- **Lab 4:** Integrate S3 and Secrets Manager with a customer-managed KMS key.

# **Part 1: Setting up Terraform in AWS CloudShell**

## **Step 1: Open AWS CloudShell**

1. Log in to the [AWS Management Console](https://console.aws.amazon.com/?utm_source=chatgpt.com).
2. Select the region **Asia Pacific (Mumbai) – ap-south-1**.
3. Click the CloudShell terminal icon in the AWS console toolbar.
4. Wait for the terminal to initialize.

Alternatively, open [AWS CloudShell directly](https://console.aws.amazon.com/cloudshell/home?region=ap-south-1\&utm_source=chatgpt.com).

AWS CloudShell is a browser-based terminal that comes with AWS CLI and automatically makes the credentials of your signed-in AWS identity available. Therefore, you normally do not need to run `aws configure` or create access keys.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

AWS CloudShell+1



**Prerequisite:** Your signed-in IAM identity must have sufficient permissions to create, read, update and delete S3, KMS and Secrets Manager resources. Use an authorized sandbox AWS account for these labs.

## **Step 2: Verify AWS CLI and AWS identity**

Execute the following commands:

```
aws --version
```

```
aws sts get-caller-identity
```

Expected output:

```
{
    "UserId": "EXAMPLEUSERID",
    "Account": "123456789012",
    "Arn": "arn:aws:iam::123456789012:user/trainer"
}
```

The actual account ID and ARN will be different.

Set the region for all our labs:

```
export AWS_REGION=ap-south-1
export AWS_DEFAULT_REGION=ap-south-1
export AWS_PAGER=""
```

Verify the region:

```
aws configure list
```

## **Step 3: Install Terraform**

First, verify the CloudShell operating system.

```
cat /etc/os-release
```

AWS CloudShell uses Amazon Linux 2023 in its standard environment. The following installation method uses HashiCorp's official Amazon Linux package repository.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://developer.hashicorp.com\&sz=32)

HashiCorp Developer+1



Execute:

```
sudo dnf install -y dnf-plugins-core
```

Add the HashiCorp repository:

```
sudo dnf config-manager --add-repo \
https://rpm.releases.hashicorp.com/AmazonLinux/hashicorp.repo
```

Install Terraform:

```
sudo dnf install -y terraform
```

Verify the installation:

```
terraform version
```

Expected output format:

```
Terraform v1.x.x
on linux_amd64
```

The exact version depends on the installed release.

### **Make Terraform available in future CloudShell sessions**

CloudShell persists files in your home directory, but software installed outside it may not survive environment recreation.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

AWS CloudShell



To retain the Terraform executable:

```
mkdir -p "$HOME/bin"

cp "$(command -v terraform)" "$HOME/bin/terraform"

export PATH="$HOME/bin:$PATH"

echo 'export PATH="$HOME/bin:$PATH"' >> ~/.bashrc
```

Verify again:

```
terraform version
```

## **Step 4: Create the project directory**

```
mkdir -p ~/terraform-aws-labs

cd ~/terraform-aws-labs

mkdir -p lab1-s3
mkdir -p lab2-secrets
mkdir -p lab3-kms
mkdir -p lab4-integration
```

Check the directories:

```
ls
```

Expected output:

```
lab1-s3  lab2-secrets  lab3-kms  lab4-integration
```

Our final project structure will look like:

```
terraform-aws-labs/
│
├── lab1-s3/
│   └── main.tf
│
├── lab2-secrets/
│   └── main.tf
│
├── lab3-kms/
│   └── main.tf
│
└── lab4-integration/
    └── main.tf
```

Each lab is independent and maintains its own Terraform state.

## **Step 5: Understand the Terraform workflow**

#### **01**

**terraform init**

Download and initialize the AWS provider.

#### **02**

**terraform fmt**

Format the Terraform configuration.

#### **03**

**terraform validate**

Validate the configuration syntax and structure.

#### **04**

**terraform plan**

Preview the infrastructure changes.

#### **05**

**terraform apply**

Create or modify actual AWS resources.

#### **06**

**terraform destroy**

Delete resources managed by the configuration.

Terraform uses a declarative approach. You describe the infrastructure you want, and Terraform determines the API calls required to provision it.

For example, rather than manually creating an S3 bucket using the AWS console, you define the bucket in a `.tf` file and run `terraform apply`.

## **Step 6: Configure a common Terraform AWS provider**

AWS CloudShell provides only 1 GB of persistent home-directory storage. Terraform provider binaries can be large, so we will use a shared temporary provider cache to avoid downloading and storing multiple copies.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

AWS CloudShell+1



```
mkdir -p /tmp/terraform-plugin-cache

export TF_PLUGIN_CACHE_DIR=/tmp/terraform-plugin-cache

cd ~/terraform-aws-labs
```

Create a common provider configuration:

```
cat > providers.tf <<'EOF'
terraform {
  required_version = ">= 1.11.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region = "ap-south-1"

  default_tags {
    tags = {
      Project     = "TerraformTraining"
      Environment = "Dev"
      ManagedBy   = "Terraform"
    }
  }
}

variable "lab_id" {
  type = string
}

data "aws_caller_identity" "current" {}
EOF
```

Create a unique ID for resource naming:

```
if [ ! -f lab.auto.tfvars ]; then
  LAB_ID=$(openssl rand -hex 6)
  echo "lab_id = \"$LAB_ID\"" > lab.auto.tfvars
fi

cat lab.auto.tfvars
```

Example output:

```
lab_id = "a1b2c3d4e5f6"
```

Copy the configuration into all four lab directories.

```
for LAB in lab1-s3 lab2-secrets lab3-kms lab4-integration
do
  cp providers.tf lab.auto.tfvars "$LAB/"
done
```

### **Understanding the configuration**

| Configuration         | Purpose                                        |
| --------------------- | ---------------------------------------------- |
| `required_version`    | Minimum supported Terraform version            |
| `required_providers`  | Specifies the required provider                |
| `hashicorp/aws`       | Official AWS Terraform provider                |
| `~> 6.0`              | Allows compatible AWS provider 6.x releases    |
| `region`              | AWS region where resources will be created     |
| `default_tags`        | Automatically adds tags to supported resources |
| `lab_id`              | Provides a unique suffix for resource names    |
| `aws_caller_identity` | Retrieves the current AWS account information  |

You do not need to change any account IDs, access keys, bucket names or passwords to execute these demo labs.

# **Lab 1: Create an Amazon S3 bucket using Terraform**

## **1.1 Objective**

Create an S3 bucket that:

- Has a globally unique bucket name.
- Blocks public access.
- Uses server-side encryption with S3-managed keys.
- Allows us to upload and download a sample CSV file.

### **Architecture**

## **1.2 Create the Terraform configuration**

Execute in CloudShell:

```
cd ~/terraform-aws-labs/lab1-s3
```

Create the `main.tf` file.

```
cat > main.tf <<'EOF'
resource "aws_s3_bucket" "demo" {
  bucket = "tf-lab-s3-${data.aws_caller_identity.current.account_id}-${var.lab_id}"

  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "demo" {
  bucket = aws_s3_bucket.demo.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "demo" {
  bucket = aws_s3_bucket.demo.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

output "bucket_name" {
  value = aws_s3_bucket.demo.bucket
}
EOF
```

Verify the file:

```
cat main.tf
```

### **Explanation of Terraform code**

| Code                    | Explanation                                                           |
| ----------------------- | --------------------------------------------------------------------- |
| `resource`              | Declares an infrastructure resource                                   |
| `aws_s3_bucket`         | AWS resource type                                                     |
| `demo`                  | Terraform's logical name for this resource                            |
| `bucket`                | Actual bucket name in AWS                                             |
| `force_destroy = true`  | Allows Terraform to delete the bucket and its contents during cleanup |
| `aws_s3_bucket.demo.id` | References the bucket created by Terraform                            |
| `AES256`                | Uses S3-managed server-side encryption (SSE-S3)                       |
| `output`                | Displays useful resource information after deployment                 |

**Important:** `force_destroy = true` is used for these disposable training buckets only. Avoid enabling it indiscriminately for production data buckets.

## **1.3 Initialize Terraform**

```
terraform init
```

Expected output:

```
Initializing the backend...
Initializing provider plugins...

- Finding hashicorp/aws versions matching "~> 6.0"...
- Installing hashicorp/aws v6.x.x...
- Installed hashicorp/aws v6.x.x

Terraform has been successfully initialized!
```

Terraform downloads the AWS provider plugin and creates the dependency lock file.

## **1.4 Format and validate Terraform code**

```
terraform fmt

terraform validate
```

Expected output:

```
Success! The configuration is valid.
```

## **1.5 Generate the execution plan**

```
terraform plan
```

Expected output summary:

```
Terraform will perform the following actions:

  # aws_s3_bucket.demo will be created
  + resource "aws_s3_bucket" "demo" {
      ...
    }

  # aws_s3_bucket_public_access_block.demo will be created
      ...

  # aws_s3_bucket_server_side_encryption_configuration.demo
  # will be created
      ...

Plan: 3 to add, 0 to change, 0 to destroy.
```

At this stage, Terraform has not created any AWS resources.

## **1.6 Create the S3 bucket**

```
terraform apply -auto-approve
```

Expected output:

```
Apply complete! Resources: 3 added, 0 changed, 0 destroyed.

Outputs:

bucket_name = "tf-lab-s3-123456789012-a1b2c3d4e5f6"
```

The actual bucket name will be different.

`-auto-approve` skips interactive confirmation. For production infrastructure, it is better to review and approve the execution plan explicitly.

## **1.7 Verify the bucket using AWS CLI**

Store the bucket name in a shell variable.

```
BUCKET_NAME=$(terraform output -raw bucket_name)

echo "$BUCKET_NAME"
```

Verify that the bucket exists:

```
aws s3api head-bucket --bucket "$BUCKET_NAME"
```

Verify encryption:

```
aws s3api get-bucket-encryption \
  --bucket "$BUCKET_NAME"
```

Expected output:

```
{
    "ServerSideEncryptionConfiguration": {
        "Rules": [
            {
                "ApplyServerSideEncryptionByDefault": {
                    "SSEAlgorithm": "AES256"
                }
            }
        ]
    }
}
```

This confirms that the bucket uses SSE-S3 encryption.

Verify public access settings:

```
aws s3api get-public-access-block \
  --bucket "$BUCKET_NAME"
```

Expected output:

```
{
    "PublicAccessBlockConfiguration": {
        "BlockPublicAcls": true,
        "IgnorePublicAcls": true,
        "BlockPublicPolicy": true,
        "RestrictPublicBuckets": true
    }
}
```

## **1.8 Upload a sample CSV file**

Create a sample customer dataset.

```
cat > customers.csv <<'EOF'
customer_id,customer_name,city
101,Rahul,Delhi
102,Priya,Mumbai
103,Amit,Bangalore
104,Neha,Pune
105,Rohit,Hyderabad
EOF
```

Display the file:

```
cat customers.csv
```

Upload it to S3:

```
aws s3 cp customers.csv \
  "s3://$BUCKET_NAME/raw/customers.csv"
```

Expected output:

```
upload: ./customers.csv to s3://tf-lab-s3-.../raw/customers.csv
```

List the uploaded files:

```
aws s3 ls "s3://$BUCKET_NAME/" --recursive
```

Expected output:

```
2026-12-11 07:30:00        125 raw/customers.csv
```

The timestamp and file size displayed are illustrative.

Read the file directly from S3:

```
aws s3 cp "s3://$BUCKET_NAME/raw/customers.csv" -
```

Expected output:

```
customer_id,customer_name,city
101,Rahul,Delhi
102,Priya,Mumbai
103,Amit,Bangalore
104,Neha,Pune
105,Rohit,Hyderabad
```

## **1.9 Verify Terraform state**

```
terraform state list
```

Expected output:

```
data.aws_caller_identity.current
aws_s3_bucket.demo
aws_s3_bucket_public_access_block.demo
aws_s3_bucket_server_side_encryption_configuration.demo
```

Terraform maintains information about these resources in:

```
terraform.tfstate
```

Check whether the infrastructure matches the configuration:

```
terraform plan
```

Expected output:

```
No changes. Your infrastructure matches the configuration.
```

This demonstrates Terraform's declarative and idempotent nature: running it again without configuration changes does not create duplicate resources.

The CSV file was uploaded using AWS CLI, not Terraform, so it is not individually tracked in Terraform state.

## **1.10 Verify from AWS Console**

[Enter title](https://images.openai.com/static-rsc-4/jgsv4EwvcP_oibMr41mn0Ca2PGKH6yhKKfx1F3XMm2CFrMwlMPREUxjqe2IcLrOK-NX3d4hdYkBoX1usPKhcKch_lo61VFlkS_6u4B_OTozk_nGwHRTvphB5eUPGKz-j35cbL3bBvQDwVmc69bKmite4l1uAkK8c9jpd0_jhpp4?purpose=inline)

[pages.awscloud.com](https://pages.awscloud.com/Tech-blog_Amazon-Fraud-Detector.html?utm_source=chatgpt.com)

Navigate to **AWS Console → S3 → General purpose buckets → Your bucket → raw/**.

You should see the `customers.csv` file.

### **Real-world Databricks use case**

This S3 bucket can be used as a raw data landing location for Databricks ingestion pipelines.

```
Source Systems
      |
      v
Amazon S3
  raw/customers.csv
      |
      v
Databricks Auto Loader
      |
      v
Bronze Delta Table
```

A Unity Catalog storage credential, IAM role and external location would additionally be required for a governed Databricks connection.

# **Lab 2: Create AWS Secrets Manager secrets using Terraform**

## **2.1 Objective**

Create a secret containing sample database credentials.

In real-world data engineering projects, Secrets Manager is used to store database passwords, REST API tokens, JDBC credentials and other sensitive configuration values.

### **Architecture**

## **2.2 Create Terraform configuration**

```
cd ~/terraform-aws-labs/lab2-secrets
```

Execute:

```
cat > main.tf <<'EOF'
resource "aws_secretsmanager_secret" "database" {
  name        = "terraform-lab/${var.lab_id}/database"
  description = "Sample database credentials for Terraform training"

  recovery_window_in_days = 0
}

resource "aws_secretsmanager_secret_version" "database" {
  secret_id = aws_secretsmanager_secret.database.id

  secret_string_wo = jsonencode({
    username = "demo_user"
    password = "DemoPassword123!"
    host     = "demo.example.com"
    port     = 5432
    database = "sales_db"
  })

  secret_string_wo_version = 1
}

output "secret_name" {
  value = aws_secretsmanager_secret.database.name
}

output "secret_arn" {
  value = aws_secretsmanager_secret.database.arn
}
EOF
```

### **Explanation of the code**

| Configuration                       | Purpose                                                                              |
| ----------------------------------- | ------------------------------------------------------------------------------------ |
| `aws_secretsmanager_secret`         | Creates the secret container and metadata                                            |
| `aws_secretsmanager_secret_version` | Stores the actual secret value                                                       |
| `secret_id`                         | Associates the value with the secret                                                 |
| `jsonencode()`                      | Converts Terraform objects into JSON strings                                         |
| `secret_string_wo`                  | Write-only argument that avoids storing the supplied secret value in Terraform state |
| `secret_string_wo_version`          | Version counter used to trigger updates to the secret value                          |
| `recovery_window_in_days = 0`       | Requests deletion without a recovery window during cleanup                           |

Modern Terraform versions support write-only secret arguments, which is why we specified Terraform 1.11 or later.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://raw.githubusercontent.com\&sz=32)

GitHub



**Security note:** These are fictional credentials for demonstration. Although the write-only argument protects the supplied value from Terraform state and plan persistence, the example password is still present in the source code. Never hardcode real production passwords this way.

## **2.3 Initialize, validate and deploy**

```
terraform init

terraform fmt

terraform validate

terraform plan

terraform apply -auto-approve
```

Expected output:

```
Apply complete! Resources: 2 added, 0 changed, 0 destroyed.

Outputs:

secret_name = "terraform-lab/a1b2c3d4e5f6/database"

secret_arn = "arn:aws:secretsmanager:ap-south-1:123456789012:secret:..."
```

## **2.4 Verify the secret**

```
SECRET_NAME=$(terraform output -raw secret_name)

echo "$SECRET_NAME"
```

Retrieve secret metadata:

```
aws secretsmanager describe-secret \
  --secret-id "$SECRET_NAME"
```

This displays information such as the secret ARN, name, description, tags and version information, without retrieving the password itself.

## **2.5 Retrieve the secret value**

```
aws secretsmanager get-secret-value \
  --secret-id "$SECRET_NAME" \
  --query SecretString \
  --output text
```

Expected output:

```
{"database":"sales_db","host":"demo.example.com","password":"DemoPassword123!","port":5432,"username":"demo_user"}
```

To format the output:

```
aws secretsmanager get-secret-value \
  --secret-id "$SECRET_NAME" \
  --query SecretString \
  --output text | python3 -m json.tool
```

Expected output:

```
{
    "database": "sales_db",
    "host": "demo.example.com",
    "password": "DemoPassword123!",
    "port": 5432,
    "username": "demo_user"
}
```

This demonstrates how an authorized application can dynamically retrieve database credentials.

Only display secret values in a controlled training environment using dummy credentials.

## **2.6 Update the secret using Terraform**

Suppose the database password has changed.

Execute:

```
sed -i \
  's/DemoPassword123!/DemoPassword456!/' \
  main.tf

sed -i \
  's/secret_string_wo_version = 1/secret_string_wo_version = 2/' \
  main.tf
```

Apply the configuration:

```
terraform plan

terraform apply -auto-approve
```

Retrieve the updated secret:

```
aws secretsmanager get-secret-value \
  --secret-id "$SECRET_NAME" \
  --query SecretString \
  --output text | python3 -m json.tool
```

Expected output:

```
{
    "database": "sales_db",
    "host": "demo.example.com",
    "password": "DemoPassword456!",
    "port": 5432,
    "username": "demo_user"
}
```

List all secret versions:

```
aws secretsmanager list-secret-version-ids \
  --secret-id "$SECRET_NAME"
```

You should see version staging labels similar to:

```
AWSCURRENT   → New password
AWSPREVIOUS  → Old password
```

AWS Secrets Manager maintains secret versions, allowing applications to retrieve the current version without changing the secret's name.

## **2.7 Verify from AWS Console**

[NextWork - Build a Security Monitoring System](https://images.openai.com/static-rsc-4/sI6EBLow8oH5H5saNEyGW7xxbHePB-baK9YP6ay-aPUZIS7wdMv2HEaDPQ4QgejQhI2CKW288i0m2uPTZvu-S5x3vvt1FRmvrKVOhCdqLplYxXX4gzmvVMpxUHLaFOoefvaOv62We-xe_YHdB9DlUA2zeSxMRuyo2uqtvyKFnBI?purpose=inline)

[learn.nextwork.org](https://learn.nextwork.org/projects/aws-security-monitoring?track=high\&utm_source=chatgpt.com)

Navigate to **AWS Console → Secrets Manager → Secrets → terraform-lab/.../database → Retrieve secret value**.

### **Real-world Databricks use case**

```
Databricks Data Pipeline
          |
          | Authorized secret retrieval
          v
AWS Secrets Manager
          |
          | Database credentials
          v
PostgreSQL / MySQL / REST API
```

In production, a Databricks workload could retrieve credentials using an appropriately authorized AWS identity and AWS SDK integration. This is distinct from Databricks-managed secret scopes.

# **Lab 3: Create AWS KMS keys using Terraform**

## **3.1 Objective**

Create a customer-managed symmetric KMS key and use it to encrypt and decrypt a sample message.

AWS KMS stands for Key Management Service. It provides centralized management of encryption keys and cryptographic operations.

## **3.2 Understand encryption and decryption**

## **3.3 Create Terraform configuration**

```
cd ~/terraform-aws-labs/lab3-kms
```

Execute:

```
cat > main.tf <<'EOF'
resource "aws_kms_key" "demo" {
  description             = "Terraform training encryption key"
  deletion_window_in_days = 7
  enable_key_rotation     = true

  key_usage                = "ENCRYPT_DECRYPT"
  customer_master_key_spec = "SYMMETRIC_DEFAULT"
}

resource "aws_kms_alias" "demo" {
  name          = "alias/terraform-lab-${var.lab_id}"
  target_key_id = aws_kms_key.demo.key_id
}

output "kms_key_id" {
  value = aws_kms_key.demo.key_id
}

output "kms_key_arn" {
  value = aws_kms_key.demo.arn
}

output "kms_alias" {
  value = aws_kms_alias.demo.name
}
EOF
```

### **Explanation of the code**

| Configuration                 | Description                                            |
| ----------------------------- | ------------------------------------------------------ |
| `aws_kms_key`                 | Creates a customer-managed KMS key                     |
| `description`                 | Describes the purpose of the key                       |
| `deletion_window_in_days = 7` | Schedules key deletion with a seven-day waiting period |
| `enable_key_rotation = true`  | Enables automatic key material rotation                |
| `ENCRYPT_DECRYPT`             | Allows encryption and decryption operations            |
| `SYMMETRIC_DEFAULT`           | Creates a symmetric encryption key                     |
| `aws_kms_alias`               | Creates a human-readable alias                         |
| `target_key_id`               | Associates the alias with the KMS key                  |

For simplicity, this lab uses the default KMS key policy. IAM permissions must still authorize the relevant operations.

## **3.4 Initialize and deploy**

```
terraform init

terraform fmt

terraform validate

terraform plan

terraform apply -auto-approve
```

Expected output:

```
Apply complete! Resources: 2 added, 0 changed, 0 destroyed.

Outputs:

kms_key_id = "12345678-abcd-1234-abcd-123456789012"

kms_key_arn = "arn:aws:kms:ap-south-1:123456789012:key/..."

kms_alias = "alias/terraform-lab-a1b2c3d4e5f6"
```

## **3.5 Verify the KMS key**

```
KEY_ID=$(terraform output -raw kms_key_id)

KEY_ALIAS=$(terraform output -raw kms_alias)

echo "$KEY_ID"

echo "$KEY_ALIAS"
```

Retrieve key information:

```
aws kms describe-key \
  --key-id "$KEY_ID" \
  --query 'KeyMetadata.{KeyId:KeyId,State:KeyState,Manager:KeyManager,Usage:KeyUsage,Spec:KeySpec}'
```

Expected output:

```
{
    "KeyId": "12345678-abcd-1234-abcd-123456789012",
    "State": "Enabled",
    "Manager": "CUSTOMER",
    "Usage": "ENCRYPT_DECRYPT",
    "Spec": "SYMMETRIC_DEFAULT"
}
```

Verify automatic rotation:

```
aws kms get-key-rotation-status \
  --key-id "$KEY_ID"
```

Expected output includes:

```
{
    "KeyRotationEnabled": true
}
```

## **3.6 Encrypt a sample message using KMS**

Create a plaintext file:

```
echo "Hello Databricks, this is confidential data." \
  > plaintext.txt
```

Read the original data:

```
cat plaintext.txt
```

Output:

```
Hello Databricks, this is confidential data.
```

Encrypt the data using AWS KMS.

```
aws kms encrypt \
  --key-id "$KEY_ID" \
  --plaintext fileb://plaintext.txt \
  --query CiphertextBlob \
  --output text | base64 --decode > encrypted.bin
```

Check the encrypted file:

```
ls -lh encrypted.bin
```

Display the encrypted binary in Base64 format:

```
base64 encrypted.bin
```

Expected output format:

```
AQICAHj7HkP9X2nm...
```

The actual ciphertext will be different. You can no longer read the original message directly from the encrypted file.

## **3.7 Decrypt the data using KMS**

```
aws kms decrypt \
  --key-id "$KEY_ID" \
  --ciphertext-blob fileb://encrypted.bin \
  --query Plaintext \
  --output text | base64 --decode > decrypted.txt
```

Read the decrypted file:

```
cat decrypted.txt
```

Expected output:

```
Hello Databricks, this is confidential data.
```

Compare the original and decrypted files:

```
cmp plaintext.txt decrypted.txt \
  && echo "Encryption and decryption successful"
```

Expected output:

```
Encryption and decryption successful
```

### **What happened internally?**

The original plaintext was sent to the KMS Encrypt API. AWS KMS performed the cryptographic operation using the selected key and returned ciphertext.

When we called the Decrypt API, KMS verified authorization and returned the original plaintext.

The KMS key material itself was not downloaded into CloudShell.

Direct encryption using a symmetric KMS key supports plaintext of up to 4 KB. For larger datasets, AWS services typically use envelope encryption.

## **3.8 Verify from AWS Console**

[Auto Rotate Keys | Vulnerability Database | Aqua Security](https://images.openai.com/static-rsc-4/5Mh9RiMN3GKWcsEFcXZM0sYtCdvtmLxPTI2I2OulPn2WkHl0CAffJaSdIb2lb2-Cvep8JL-aURgAKbHv0O2KxEd_0FhXVtjxIbcS4na9dUxrQu7Dg_DbOwqV_spyRj5BN24-qQZRg5xt1iko3xex5VP2SifuoF9xeN46I7OTbS0?purpose=inline)

[avd.aquasec.com](https://avd.aquasec.com/misconfig/aws/kms/avd-aws-0065/?utm_source=chatgpt.com)

Navigate to **AWS Console → Key Management Service → Customer managed keys**.

Select the key with the alias beginning with `terraform-lab-`.

# **Lab 4: Integrate S3 and Secrets Manager with AWS KMS**

This is the most important lab from a real-world cloud data platform perspective because it combines all three AWS services.

## **4.1 Objective**

Create the following infrastructure using a single Terraform configuration:

- Customer-managed KMS key.
- KMS alias.
- Private S3 bucket.
- S3 default encryption using the customer-managed KMS key.
- AWS Secrets Manager secret encrypted using the same KMS key.

## **4.2 Architecture**

## **4.3 Create the complete Terraform configuration**

```
cd ~/terraform-aws-labs/lab4-integration
```

Execute the entire following block:

```
cat > main.tf <<'EOF'
# ========================================
# 1. Create KMS encryption key
# ========================================

resource "aws_kms_key" "data_platform" {
  description             = "Encryption key for data platform"
  deletion_window_in_days = 7
  enable_key_rotation     = true
}

resource "aws_kms_alias" "data_platform" {
  name          = "alias/tf-data-platform-${var.lab_id}"
  target_key_id = aws_kms_key.data_platform.key_id
}

# ========================================
# 2. Create S3 bucket
# ========================================

resource "aws_s3_bucket" "raw_data" {
  bucket = "tf-data-platform-${data.aws_caller_identity.current.account_id}-${var.lab_id}"

  force_destroy = true
}

# ========================================
# 3. Block public access
# ========================================

resource "aws_s3_bucket_public_access_block" "raw_data" {
  bucket = aws_s3_bucket.raw_data.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ========================================
# 4. Configure KMS encryption for S3
# ========================================

resource "aws_s3_bucket_server_side_encryption_configuration" "raw_data" {
  bucket = aws_s3_bucket.raw_data.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.data_platform.arn
    }

    bucket_key_enabled = true
  }
}

# ========================================
# 5. Create Secrets Manager secret
# ========================================

resource "aws_secretsmanager_secret" "database" {
  name        = "tf-data-platform/${var.lab_id}/database"
  description = "KMS encrypted database credentials"

  kms_key_id              = aws_kms_key.data_platform.arn
  recovery_window_in_days = 0
}

# ========================================
# 6. Store the secret value
# ========================================

resource "aws_secretsmanager_secret_version" "database" {
  secret_id = aws_secretsmanager_secret.database.id

  secret_string_wo = jsonencode({
    username = "demo_admin"
    password = "DemoPlatform123!"
    host     = "demo.example.com"
    database = "customer_db"
  })

  secret_string_wo_version = 1
}

# ========================================
# 7. Terraform outputs
# ========================================

output "bucket_name" {
  value = aws_s3_bucket.raw_data.bucket
}

output "secret_name" {
  value = aws_secretsmanager_secret.database.name
}

output "kms_key_id" {
  value = aws_kms_key.data_platform.key_id
}

output "kms_key_arn" {
  value = aws_kms_key.data_platform.arn
}

output "kms_alias" {
  value = aws_kms_alias.data_platform.name
}
EOF
```

## **4.4 Understand the important configuration**

The S3 bucket is configured to use a specific customer-managed KMS key:

```
apply_server_side_encryption_by_default {
  sse_algorithm     = "aws:kms"
  kms_master_key_id = aws_kms_key.data_platform.arn
}
```

Secrets Manager uses the same key:

```
kms_key_id = aws_kms_key.data_platform.arn
```

These references also tell Terraform that the KMS key must exist before the dependent encryption configurations can be applied.

### **What is&#x20;**`bucket_key_enabled`**?**

```
bucket_key_enabled = true
```

Enables Amazon S3 Bucket Keys for SSE-KMS, which can reduce the number of requests made to AWS KMS and consequently reduce KMS request costs.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://registry.terraform.io\&sz=32)

Terraform Registry+1



## **4.5 Initialize and deploy**

```
terraform init

terraform fmt

terraform validate

terraform plan
```

Expected output:

```
Plan: 7 to add, 0 to change, 0 to destroy.
```

Create all the resources:

```
terraform apply -auto-approve
```

Expected output:

```
Apply complete! Resources: 7 added, 0 changed, 0 destroyed.

Outputs:

bucket_name = "tf-data-platform-123456789012-a1b2c3d4e5f6"

kms_alias = "alias/tf-data-platform-a1b2c3d4e5f6"

kms_key_arn = "arn:aws:kms:ap-south-1:123456789012:key/..."

kms_key_id = "12345678-abcd-1234-abcd-123456789012"

secret_name = "tf-data-platform/a1b2c3d4e5f6/database"
```

## **4.6 Understand Terraform dependency management**

Terraform automatically determines dependencies by examining resource references.

Arrows represent prerequisite relationships. Independent resources can be created in parallel.

We do not need to manually create the KMS key, copy its ARN and paste it into the S3 or Secrets Manager configuration.

Terraform handles that automatically.

Generate Terraform's dependency graph:

```
terraform graph > dependency.dot

head -30 dependency.dot
```

Optional: generate a visual dependency graph.

```
sudo dnf install -y graphviz

dot -Tpng dependency.dot -o dependency.png
```

You can download `dependency.png` using the CloudShell Actions menu if you want to use the architecture in a training session.

## **4.7 Verify all deployed resources**

Retrieve the Terraform outputs.

```
BUCKET_NAME=$(terraform output -raw bucket_name)

SECRET_NAME=$(terraform output -raw secret_name)

KEY_ID=$(terraform output -raw kms_key_id)

KEY_ARN=$(terraform output -raw kms_key_arn)
```

Display them:

```
echo "S3 Bucket : $BUCKET_NAME"

echo "Secret    : $SECRET_NAME"

echo "KMS Key   : $KEY_ARN"
```

## **4.8 Verify S3 KMS encryption**

```
aws s3api get-bucket-encryption \
  --bucket "$BUCKET_NAME"
```

Expected output:

```
{
    "ServerSideEncryptionConfiguration": {
        "Rules": [
            {
                "ApplyServerSideEncryptionByDefault": {
                    "SSEAlgorithm": "aws:kms",
                    "KMSMasterKeyID": "arn:aws:kms:ap-south-1:123456789012:key/..."
                },
                "BucketKeyEnabled": true
            }
        ]
    }
}
```

Notice that the encryption algorithm is now `aws:kms` instead of `AES256`, which we used in Lab 1.

## **4.9 Upload a file and verify its KMS encryption**

Create another CSV file.

```
cat > orders.csv <<'EOF'
order_id,customer_id,amount
1001,101,500
1002,102,1500
1003,103,2500
1004,104,700
EOF
```

Upload the file:

```
aws s3 cp orders.csv \
  "s3://$BUCKET_NAME/raw/orders.csv"
```

Notice that we have not explicitly passed any encryption parameters in the upload command.

The bucket's default encryption configuration will handle it.

Verify the uploaded object's encryption:

```
aws s3api head-object \
  --bucket "$BUCKET_NAME" \
  --key raw/orders.csv \
  --query '{Encryption:ServerSideEncryption,KMSKey:SSEKMSKeyId,BucketKeyEnabled:BucketKeyEnabled}'
```

Expected output:

```
{
    "Encryption": "aws:kms",
    "KMSKey": "arn:aws:kms:ap-south-1:123456789012:key/...",
    "BucketKeyEnabled": true
}
```

This confirms that the uploaded file is encrypted using the customer-managed KMS key.

## **4.10 Download the encrypted S3 file**

```
aws s3 cp \
  "s3://$BUCKET_NAME/raw/orders.csv" \
  downloaded-orders.csv
```

Display the file:

```
cat downloaded-orders.csv
```

Expected output:

```
order_id,customer_id,amount
1001,101,500
1002,102,1500
1003,103,2500
1004,104,700
```

### **Why did we get readable data even though S3 encrypted it?**

Because S3 performs server-side decryption transparently when an authorized user or application reads the file.

Simplified envelope encryption flow. S3 Bucket Keys can reduce direct KMS requests.

An authorized caller needs permission to read the object and use the relevant KMS key. Databricks does not need to download the KMS key material to read such a file.

## **4.11 Verify Secrets Manager KMS encryption**

```
aws secretsmanager describe-secret \
  --secret-id "$SECRET_NAME" \
  --query '{SecretName:Name,KMSKey:KmsKeyId}'
```

Expected output:

```
{
    "SecretName": "tf-data-platform/a1b2c3d4e5f6/database",
    "KMSKey": "arn:aws:kms:ap-south-1:123456789012:key/..."
}
```

Retrieve the secret:

```
aws secretsmanager get-secret-value \
  --secret-id "$SECRET_NAME" \
  --query SecretString \
  --output text | python3 -m json.tool
```

Expected output:

```
{
    "database": "customer_db",
    "host": "demo.example.com",
    "password": "DemoPlatform123!",
    "username": "demo_admin"
}
```

## **4.12 Confirm both services use the same KMS key**

```
S3_KEY=$(aws s3api get-bucket-encryption \
  --bucket "$BUCKET_NAME" \
  --query 'ServerSideEncryptionConfiguration.Rules[0].ApplyServerSideEncryptionByDefault.KMSMasterKeyID' \
  --output text)

SECRET_KEY=$(aws secretsmanager describe-secret \
  --secret-id "$SECRET_NAME" \
  --query 'KmsKeyId' \
  --output text)

echo "S3 KMS Key      : $S3_KEY"

echo "Secrets KMS Key : $SECRET_KEY"

if [ "$S3_KEY" = "$KEY_ARN" ] && [ "$SECRET_KEY" = "$KEY_ARN" ]; then
  echo "SUCCESS: Both services use the same KMS key"
else
  echo "Encryption keys are different"
fi
```

Expected output:

```
S3 KMS Key      : arn:aws:kms:ap-south-1:123456789012:key/...
Secrets KMS Key : arn:aws:kms:ap-south-1:123456789012:key/...

SUCCESS: Both services use the same KMS key
```

# **Part 2: Understand Terraform state management**

After completing the labs, inspect the files inside the integration directory.

```
cd ~/terraform-aws-labs/lab4-integration

ls -la
```

You will see files similar to:

```
.terraform/
.terraform.lock.hcl
main.tf
providers.tf
lab.auto.tfvars
terraform.tfstate
orders.csv
downloaded-orders.csv
```

| File                       | Purpose                                             |
| -------------------------- | --------------------------------------------------- |
| `main.tf`                  | Infrastructure resource definitions                 |
| `providers.tf`             | Provider configuration                              |
| `lab.auto.tfvars`          | Automatically loaded variable values                |
| `.terraform/`              | Provider and working-directory initialization files |
| `.terraform.lock.hcl`      | Locks provider versions and checksums               |
| `terraform.tfstate`        | Tracks deployed infrastructure                      |
| `terraform.tfstate.backup` | Previous state snapshot, if generated               |

### **How Terraform works internally**

Terraform compares the desired configuration with its state and actual AWS resource information to determine the necessary changes.

Execute:

```
terraform state list
```

Expected output:

```
data.aws_caller_identity.current
aws_kms_alias.data_platform
aws_kms_key.data_platform
aws_s3_bucket.raw_data
aws_s3_bucket_public_access_block.raw_data
aws_s3_bucket_server_side_encryption_configuration.raw_data
aws_secretsmanager_secret.database
aws_secretsmanager_secret_version.database
```

Inspect a particular resource:

```
terraform state show aws_kms_key.data_platform
```

Display all Terraform outputs:

```
terraform output
```

Verify that no additional changes are required:

```
terraform plan
```

Expected output:

```
No changes. Your infrastructure matches the configuration.
```

**Production best practice:** Do not commit Terraform state files to Git. Production infrastructure should generally use a secure remote state backend with encryption, access control, versioning and state locking.

# **Part 3: Destroy all AWS resources**

Always clean up training resources after completing the labs to avoid unnecessary AWS charges.

## **Destroy Lab 1**

```
cd ~/terraform-aws-labs/lab1-s3

terraform init

terraform destroy -auto-approve
```

Expected output:

```
Destroy complete! Resources: 3 destroyed.
```

The S3 bucket and uploaded sample files will be deleted.

## **Destroy Lab 2**

```
cd ~/terraform-aws-labs/lab2-secrets

terraform init

terraform destroy -auto-approve
```

Expected output:

```
Destroy complete! Resources: 2 destroyed.
```

The secret is requested to be deleted without a recovery window. Actual permanent deletion is asynchronous.

## **Destroy Lab 3**

```
cd ~/terraform-aws-labs/lab3-kms

terraform init

terraform destroy -auto-approve
```

Expected output:

```
Destroy complete! Resources: 2 destroyed.
```

The alias will be deleted, and the KMS key will be scheduled for deletion.

## **Destroy Lab 4**

```
cd ~/terraform-aws-labs/lab4-integration

terraform init

terraform destroy -auto-approve
```

Expected output:

```
Destroy complete! Resources: 7 destroyed.
```

### **Important: KMS key deletion behavior**

AWS KMS does not allow immediate deletion of customer-managed keys. It requires a waiting period of between 7 and 30 days.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

AWS Key Management Service



Because we configured:

```
deletion_window_in_days = 7
```

The KMS key will enter the `PendingDeletion` state.

AWS does not charge for customer-managed KMS keys while they are scheduled for deletion.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://aws.amazon.com\&sz=32)

AWS Key Management Service (KMS)



Do not delete the local Terraform state or project directories before confirming that the cleanup operations have succeeded.

# **Part 4: Common errors and troubleshooting**

| Error                                   | Possible reason                              | Solution                                                 |
| --------------------------------------- | -------------------------------------------- | -------------------------------------------------------- |
| `terraform: command not found`          | Terraform not installed or PATH missing      | Reinstall Terraform or add `$HOME/bin` to PATH           |
| `AccessDenied`                          | Missing IAM permissions                      | Check the permissions of the signed-in AWS identity      |
| `BucketAlreadyExists`                   | S3 bucket name already taken                 | Use a different unique lab ID for a new deployment       |
| `No space left on device`               | CloudShell storage limit                     | Use the temporary provider cache                         |
| `InvalidClientTokenId`                  | Invalid or expired AWS credentials           | Reopen CloudShell and verify AWS identity                |
| `KMS AccessDeniedException`             | Missing IAM or KMS key-policy permissions    | Review KMS authorization                                 |
| `Secret already scheduled for deletion` | A previous secret has not been fully deleted | Wait for deletion or use a new name for a new deployment |
| `Inconsistent dependency lock file`     | Provider initialization mismatch             | Run `terraform init`                                     |
| `Unsupported argument secret_string_wo` | Older Terraform or AWS provider              | Use Terraform 1.11+ and the specified AWS provider       |
| `BucketNotEmpty`                        | Bucket still contains objects                | Empty the dedicated lab bucket before deleting           |

### **If you reopen CloudShell in another session**

Execute:

```
export PATH="$HOME/bin:$PATH"

export AWS_REGION=ap-south-1

export AWS_DEFAULT_REGION=ap-south-1

export AWS_PAGER=""

mkdir -p /tmp/terraform-plugin-cache

export TF_PLUGIN_CACHE_DIR=/tmp/terraform-plugin-cache

cd ~/terraform-aws-labs/lab4-integration

terraform init
```

Your project files and Terraform state should remain in persistent CloudShell storage, subject to AWS CloudShell's retention policies. The temporary provider cache may need to be recreated.

# **Part 5: AWS resource cost considerations**

Illustrative monthly base charges for one key, one secret and 1 GB of S3 Standard storage, excluding requests and other charges.

AWS KMS key

$1.00

Secrets Manager secret

$0.40

S3 storage (1 GB)

$0.025

Illustrative monthly total

# **$1.43**

Actual charges depend on region, usage, applicable free-tier benefits and resource lifetime. Completing and destroying these small labs on the same day should incur much lower charges than leaving the resources running for an entire month.

Refer to [AWS KMS pricing](https://aws.amazon.com/kms/pricing/?utm_source=chatgpt.com), [Secrets Manager pricing](https://aws.amazon.com/secrets-manager/pricing/?utm_source=chatgpt.com) and [S3 pricing](https://aws.amazon.com/s3/pricing/?utm_source=chatgpt.com).

# **Part 6: Terraform command cheat sheet**

| Command                             | Purpose                                |
| ----------------------------------- | -------------------------------------- |
| `terraform version`                 | Check installed version                |
| `terraform init`                    | Initialize project and providers       |
| `terraform fmt`                     | Format Terraform files                 |
| `terraform validate`                | Validate configuration                 |
| `terraform plan`                    | Preview infrastructure changes         |
| `terraform apply`                   | Deploy infrastructure                  |
| `terraform apply -auto-approve`     | Deploy without interactive approval    |
| `terraform output`                  | Display resource outputs               |
| `terraform output -raw bucket_name` | Retrieve an output for shell scripting |
| `terraform state list`              | List tracked resources                 |
| `terraform state show RESOURCE`     | Inspect tracked resource               |
| `terraform graph`                   | Generate dependency graph              |
| `terraform plan -destroy`           | Preview resource deletion              |
| `terraform destroy`                 | Delete infrastructure                  |
| `terraform destroy -auto-approve`   | Delete without interactive approval    |

# **Part 7: Practical exercise checklist**

### **Hands-on lab progress**

0/14

Open AWS CloudShell

Verify AWS identity

Install Terraform

Configure the AWS provider

Create an S3 bucket

Upload and download a CSV file

Create a Secrets Manager secret

Retrieve and update the secret

Create a KMS key and alias

Encrypt and decrypt a sample file

Integrate S3 with KMS

Integrate Secrets Manager with KMS

Inspect Terraform state

Destroy all AWS resources

Reset checklist

# **Part 8: How this relates to Databricks**

In an enterprise Databricks environment, Terraform can provision the cloud infrastructure before the data engineering team starts developing pipelines.

| Component       | Real-world responsibility                                    |
| --------------- | ------------------------------------------------------------ |
| Terraform       | Automated and reproducible cloud infrastructure provisioning |
| S3              | Raw data landing and data lake storage                       |
| KMS             | Encryption key management                                    |
| Secrets Manager | Secure credential storage                                    |
| IAM             | Authentication and authorization                             |
| Unity Catalog   | Data access control and governance                           |
| Databricks      | Data ingestion, transformation and analytics                 |
| Delta Lake      | Reliable analytical table storage                            |

For production, the next step would be to extend this Terraform project to provision IAM roles, Unity Catalog storage credentials, external locations and environment-specific infrastructure.

**Lab assumptions and validation:** I selected the Mumbai region, AWS provider 6.x, local Terraform state and disposable training resources to keep the configuration simple. Lab 4 shares one KMS key for demonstration; production environments may require separate keys and stricter key policies. I verified the installation method and resource arguments against AWS and HashiCorp documentation, but I have not executed the deployments against a live AWS account. All displayed outputs are representative expected outputs, not captured execution results. Your AWS IAM permissions and organizational policies may affect execution.
