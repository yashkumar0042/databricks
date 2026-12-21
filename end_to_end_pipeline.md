# End-to-End Databricks Project – AWS S3 to Gold Layer Dashboard

We will implement this project from scratch using the **AWS Management Console and Databricks Free Trial workspace**.

First, we will complete the infrastructure setup manually through the UI. After that, we will implement the Databricks notebooks, transformations, automation and dashboard.

We will avoid Terraform, AWS CLI and CloudShell for the infrastructure setup so that you understand every configuration.

---

# 1. Project overview

## Business use case

Consider an e-commerce company receiving daily customer order files from multiple sales channels.

The source system periodically uploads CSV files into an AWS S3 bucket.

The data engineering team's responsibility is to:

- Automatically detect newly arriving files.
- Ingest raw data into the Bronze layer.
- Perform data quality checks.
- Separate valid and invalid records.
- Store rejected records with rejection reasons.
- Transform valid records into the Silver layer.
- Perform business aggregations in the Gold layer.
- Generate business dashboards.
- Automatically refresh dashboards when new data arrives.

## 1.1 Project architecture

```mermaid
flowchart TD
    A[Source System] --> B[AWS S3 Landing Bucket]
    B --> C[Databricks File Arrival Trigger]
    C --> D[Lakeflow Job]
    D --> E[Auto Loader]
    E --> F[Bronze Delta Table]
    F --> G[Data Quality Validation]
    G -->|Valid records| H[Silver Clean Table]
    G -->|Invalid records| I[Silver Rejected Table]
    H --> J[Business Transformations]
    J --> K[Gold Aggregated Table]
    K --> L[Databricks SQL Warehouse]
    L --> M[AI/BI Dashboard]

    N[Unity Catalog] -.-> E
    N -.-> F
    N -.-> H
    N -.-> K
```

## 1.2 Technologies used

| Technology | Purpose |
|---|---|
| AWS S3 | Raw file storage |
| AWS IAM | Authentication and authorization |
| Unity Catalog | Data governance |
| Storage Credential | AWS IAM role integration |
| External Location | Register S3 storage |
| External Volume | Access raw CSV files |
| Managed Volume | Store streaming checkpoints |
| Auto Loader | Incremental file ingestion |
| PySpark | Data processing |
| Spark SQL | Transformations and aggregations |
| Delta Lake | Transactional data storage |
| Lakeflow Jobs | Pipeline orchestration |
| File Arrival Trigger | Automatic execution |
| SQL Warehouse | Dashboard query execution |
| AI/BI Dashboard | Data visualization |

---

# 2. Complete project implementation roadmap

| Phase | Activity | Platform |
|---|---|---|
| 1 | Create AWS account | AWS |
| 2 | Create Databricks trial account | Databricks |
| 3 | Create S3 bucket | AWS |
| 4 | Create landing folder structure | AWS |
| 5 | Create IAM role | AWS |
| 6 | Configure IAM permissions | AWS |
| 7 | Create storage credential | Databricks |
| 8 | Update IAM trust relationship | AWS |
| 9 | Create external location | Databricks |
| 10 | Test S3 connectivity | Databricks |
| 11 | Create catalog and schema | Databricks |
| 12 | Create volumes | Databricks |
| 13 | Upload sample CSV | AWS |
| 14 | Create project notebooks | Databricks |
| 15 | Implement Bronze ingestion | Databricks |
| 16 | Implement data quality checks | Databricks |
| 17 | Implement Silver layer | Databricks |
| 18 | Implement Gold layer | Databricks |
| 19 | Create dashboard | Databricks |
| 20 | Create automated job | Databricks |
| 21 | Configure file arrival trigger | Databricks |
| 22 | Test incremental ingestion | Both |
| 23 | Monitoring and troubleshooting | Both |
| 24 | Resource cleanup | Both |

---

# PHASE 1 – AWS account setup

## Step 1.1 – Create an AWS account

Open [AWS Official Website](https://aws.amazon.com/).

1. Click **Create an AWS Account**.
2. Enter your email address.
3. Enter your AWS account name.
4. Verify your email address.
5. Create a password.
6. Enter contact information.
7. Complete payment verification.
8. Complete identity verification.
9. Select the appropriate account and support plan.
10. Sign in to the AWS Management Console.

If you already have an AWS account, use your existing account.

## Step 1.2 – Secure your AWS account

1. Enable MFA for your root account.
2. Use an authorized administrative identity for the lab.
3. Avoid using root credentials for regular activities.
4. Do not generate access keys for this project.

We will use IAM role-based authentication.

## Step 1.3 – Identify your AWS account ID

1. Open AWS Management Console.
2. Click your account name in the top-right corner.
3. Copy your 12-digit AWS account ID.

Example:

```text
123456789012
```

Save this value because it will be required during IAM configuration.

## Step 1.4 – Configure billing alerts

Navigate to:

**AWS Console → Billing and Cost Management → Budgets**

1. Click Create budget.
2. Select a budget template or customized cost budget.
3. Configure a small monthly budget.
4. Enter your email address.
5. Create the budget.

A budget alert helps monitor expenditure. It does not automatically stop resources.

---

# PHASE 2 – Databricks Free Trial account setup

## Step 2.1 – Create Databricks trial account

Open [Databricks Free Trial](https://www.databricks.com/try-databricks).

1. Select the business free trial option.
2. Enter your email address.
3. Complete registration.
4. Verify your email.
5. Choose AWS if prompted.
6. Complete workspace onboarding.
7. Open your Databricks workspace.

**Important:** Use an AWS Databricks Free Trial workspace that supports Unity Catalog external storage integration. Databricks Free Edition is a separate offering with additional limitations.

Databricks currently supports trial onboarding with a serverless workspace and default storage. [Databricks on AWS](https://docs.databricks.com/aws/en/getting-started/free-trial?utm_source=chatgpt.com)

## Step 2.2 – Understand the Databricks workspace

After logging in, identify the following options in the left navigation.

| Menu | Purpose |
|---|---|
| Workspace | Create folders and notebooks |
| Catalog | Manage tables, schemas and storage |
| SQL Editor | Execute SQL queries |
| SQL Warehouses | SQL compute |
| Jobs & Pipelines | Automate workloads |
| Dashboards | Create visualizations |
| Compute | Manage applicable compute resources |

## Step 2.3 – Verify Unity Catalog availability

1. Click **Catalog**.
2. Locate the available catalogs.
3. Click **Connect** or **External Data**, depending on your workspace UI.
4. Verify that the following options are available.

   - Credentials
   - External Locations
   - Storage Credentials

You need permission to create storage credentials and external locations.

If these options are missing, verify your workspace type and administrator privileges before proceeding.

## Step 2.4 – Identify the workspace region

Open the Databricks account console.

Navigate to:

**Workspaces → Your workspace → Workspace details**

Identify the cloud provider and region.

Example:

| Property | Value |
|---|---|
| Cloud | AWS |
| Region | ap-south-1 |
| Location | Mumbai |
| Compute | Serverless |

Prefer creating the S3 bucket in the same AWS region as your Databricks workspace.

---

# PHASE 3 – Create AWS S3 bucket

## Step 3.1 – Open Amazon S3

Navigate to:

[AWS S3 Console](https://console.aws.amazon.com/s3/)

1. Search for S3 in AWS Console.
2. Open Amazon S3.
3. Select **General purpose buckets**.
4. Click **Create bucket**.

## Step 3.2 – Configure bucket properties

Use the following configuration.

| Configuration | Value |
|---|---|
| Bucket type | General purpose |
| AWS Region | Same as Databricks workspace |
| Bucket name | `retail-databricks-lab-123456789012` |
| Object Ownership | ACLs disabled |
| Block all public access | Enabled |
| Bucket Versioning | Disabled for this lab |
| Default encryption | SSE-S3 |
| Object Lock | Disabled |

Replace `123456789012` with your AWS account ID or another unique suffix.

S3 bucket names must be unique. Keeping ACLs disabled simplifies ownership and permission management. [Amazon Simple Storage Service](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-ownership-new-bucket.html?utm_source=chatgpt.com)

## Step 3.3 – Create the bucket

1. Review the configuration.
2. Click **Create bucket**.
3. Confirm that the bucket appears in the bucket list.

Our example bucket URL is:

```text
s3://retail-databricks-lab-123456789012/
```

---

# PHASE 4 – Create S3 folder structure

## Step 4.1 – Create landing folder

1. Open your newly created S3 bucket.
2. Click **Create folder**.
3. Enter the folder name.

```text
landing
```

4. Keep encryption settings at their defaults.
5. Click Create folder.

## Step 4.2 – Create orders folder

1. Open the landing folder.
2. Click Create folder.
3. Enter:

```text
orders
```

4. Click Create folder.

## Step 4.3 – Verify folder structure

```mermaid
flowchart TD
    A[Retail S3 Bucket] --> B[landing]
    B --> C[orders]
    C --> D[first.csv]
    C --> E[second.csv]
    C --> F[Future CSV files]
```

The complete source location will be:

```text
s3://retail-databricks-lab-123456789012/landing/orders/
```

Do not upload files yet.

## Where will Bronze, Silver and Gold data be stored?

For this project, we will use Unity Catalog managed Delta tables.

| Data | Storage |
|---|---|
| Raw CSV files | Your AWS S3 bucket |
| Bronze table | Databricks managed storage |
| Silver clean table | Databricks managed storage |
| Silver rejected table | Databricks managed storage |
| Gold table | Databricks managed storage |
| Checkpoints | Unity Catalog managed volume |

This simplifies the IAM configuration because Databricks only needs read access to the source bucket.

It also prevents pipeline-generated files from repeatedly triggering the ingestion job.

---

# PHASE 5 – Understand AWS and Databricks authentication

Before creating an IAM role, understand how authentication works.

```mermaid
flowchart TD
    A[Databricks Workspace] --> B[Unity Catalog]
    B --> C[Storage Credential]
    C --> D[AWS STS AssumeRole]
    D --> E[AWS IAM Role]
    E --> F[IAM Permission Policy]
    F --> G[S3 Landing Folder]

    H[External ID] -.-> D
    I[Trust Relationship] -.-> E
```

## Important components

| Component | Description |
|---|---|
| IAM Role | AWS identity assumed by Databricks |
| Permission Policy | Defines permitted AWS operations |
| Trust Policy | Defines who can assume the role |
| External ID | Additional condition for secure role assumption |
| Storage Credential | Databricks object referencing the IAM role |
| External Location | Association between S3 path and storage credential |
| External Volume | Governed access to files in S3 |

### Why are we using manual configuration?

You previously encountered errors involving:

- Failed Assume Role
- Failed Self Assume Role
- External ID Condition
- AWS login redirecting to the Roles page

We will configure the authentication manually so that every permission can be verified.

---

# PHASE 6 – Create AWS IAM role

## Step 6.1 – Navigate to IAM

Open [AWS IAM Console](https://console.aws.amazon.com/iam/).

1. Click **Roles**.
2. Click **Create role**.
3. Select **Custom trust policy**.

## Step 6.2 – Configure the initial trust policy

The following JSON is an AWS configuration document required in the console. No executable scripts are needed.

Remove the existing JSON and paste the following.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": [
          "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"
        ]
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "0000"
        }
      }
    }
  ]
}
```

This is the commercial AWS Unity Catalog principal documented by Databricks. The temporary external ID will be replaced after creating the storage credential. [Databricks on AWS](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual?utm_source=chatgpt.com)

**Do not replace the Databricks account number `414351767826` with your AWS account number.**

## Step 6.3 – Continue role creation

1. Click Next.
2. On the permissions page, do not attach broad S3 policies.
3. Click Next.
4. Enter the role details.

| Property | Value |
|---|---|
| Role name | `DatabricksRetailS3Role` |
| Description | Databricks Unity Catalog access to retail landing data |

5. Click Create role.

## Step 6.4 – Copy IAM role ARN

Open the newly created role.

Copy the ARN.

Example:

```text
arn:aws:iam::123456789012:role/DatabricksRetailS3Role
```

Save this ARN.

---

# PHASE 7 – Configure IAM permission policy

The IAM role currently has a trust relationship. We must now authorize access to S3.

## Step 7.1 – Create inline policy

Navigate to:

**IAM → Roles → DatabricksRetailS3Role → Permissions**

1. Click Add permissions.
2. Select Create inline policy.
3. Select JSON.

## Step 7.2 – Paste the permission policy

Replace the bucket name and AWS account ID with your actual values.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListRetailBucket",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation"
      ],
      "Resource": [
        "arn:aws:s3:::retail-databricks-lab-123456789012"
      ]
    },
    {
      "Sid": "ReadLandingFiles",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": [
        "arn:aws:s3:::retail-databricks-lab-123456789012/landing/*"
      ]
    },
    {
      "Sid": "AllowSelfAssumeRole",
      "Effect": "Allow",
      "Action": [
        "sts:AssumeRole"
      ],
      "Resource": [
        "arn:aws:iam::123456789012:role/DatabricksRetailS3Role"
      ]
    }
  ]
}
```

## Step 7.3 – Save the policy

1. Click Next.
2. Enter the policy name.

```text
DatabricksRetailS3ReadPolicy
```

3. Click Create policy.

## Step 7.4 – Understand the permissions

| Permission | Purpose |
|---|---|
| `s3:ListBucket` | Identify available files |
| `s3:GetBucketLocation` | Identify bucket region |
| `s3:GetObject` | Read incoming CSV files |
| `sts:AssumeRole` | Allow the IAM role to assume itself |

We do not grant S3 write or delete permissions because the source is read-only.

---

# PHASE 8 – Create Databricks storage credential

Switch to the Databricks workspace.

## Step 8.1 – Open storage credentials

Navigate to:

**Catalog → Connect → Credentials**

Depending on your workspace layout, this may appear under External Data.

1. Click Create credential.
2. Select Storage credential if prompted.
3. Select **AWS IAM Role**.

## Step 8.2 – Enter credential details

| Configuration | Value |
|---|---|
| Credential name | `retail_read_cred` |
| Credential type | AWS IAM Role |
| IAM Role ARN | Your copied IAM role ARN |
| Comment | Retail S3 landing access |
| Limit to read-only use | Enabled |

Example role ARN:

```text
arn:aws:iam::123456789012:role/DatabricksRetailS3Role
```

4. Click Create.

## Step 8.3 – Copy the External ID

After creating the credential, Databricks provides an External ID.

Example:

```text
a12bc345-678d-90ef-1234-567890abcdef
```

Copy the actual value generated by your workspace.

**This is one of the most important steps in the entire project.**

The External ID is required to complete the AWS IAM trust relationship. [Databricks on AWS](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual?utm_source=chatgpt.com)

Initial role validation may fail because AWS still contains the temporary value `0000`.

Do not delete the credential. Continue to the next phase.

---

# PHASE 9 – Update AWS IAM trust relationship

Switch back to AWS.

## Step 9.1 – Open IAM role

Navigate to:

**IAM → Roles → DatabricksRetailS3Role**

1. Select Trust relationships.
2. Click Edit trust policy.

## Step 9.2 – Replace the existing trust policy

Replace the complete initial policy with the following.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": [
          "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL",
          "arn:aws:iam::123456789012:role/DatabricksRetailS3Role"
        ]
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "PASTE-YOUR-ACTUAL-EXTERNAL-ID"
        }
      }
    }
  ]
}
```

### Mandatory changes

| Placeholder | Replace with |
|---|---|
| `123456789012` | Your AWS account ID |
| `DatabricksRetailS3Role` | Your exact IAM role name |
| `PASTE-YOUR-ACTUAL-EXTERNAL-ID` | Databricks storage credential External ID |

Keep the first Databricks principal unchanged.

## Step 9.3 – Save the trust relationship

1. Click Update policy.
2. Wait a short time for IAM changes to propagate.
3. Reopen the trust relationship.
4. Verify both role ARNs are present.

## Why is self-assume required?

Unity Catalog requires the AWS IAM role to be able to assume itself.

We have configured this in two places.

| Configuration | Required entry |
|---|---|
| Permission policy | `sts:AssumeRole` on its own ARN |
| Trust relationship | Its own ARN as a trusted principal |

Missing either configuration can cause self-assume validation errors.

---

# PHASE 10 – Create Databricks external location

## Step 10.1 – Open external locations

Navigate to:

**Databricks → Catalog → Connect → External Locations**

1. Click Create external location.
2. Select **Manual**.
3. Click Next.

## Step 10.2 – Configure external location

| Configuration | Value |
|---|---|
| External location name | `retail_landing` |
| Storage type | S3 |
| URL | `s3://retail-databricks-lab-123456789012/landing/` |
| Storage credential | `retail_read_cred` |
| Read-only | Enabled |
| Fallback mode | Disabled |
| File events | Disabled for this lab |

### Important configuration for file events

Databricks may enable automatic file events by default.

For this initial project, we will use directory listing with Auto Loader. Disable managed file events where the UI permits.

Automatic managed file events require additional AWS SNS, SQS and S3 notification permissions. Our current IAM role intentionally does not include these permissions. [Databricks on AWS](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual?utm_source=chatgpt.com)

If the only warning concerns optional file-event configuration, you can proceed without file events where supported. Do not ignore failed S3 authentication or read permissions.

## Step 10.3 – Create the external location

1. Click Create.
2. Open the newly created external location.
3. Click **Test connection**.

## Step 10.4 – Verify the connection

Expected checks, depending on the workspace UI:

| Validation | Expected result |
|---|---|
| Assume Role | Passed |
| Self Assume Role | Passed |
| External ID Condition | Passed |
| List | Passed |
| Read | Passed where testable |
| Write | Unavailable or skipped for read-only |
| Delete | Unavailable or skipped for read-only |

At this stage, AWS S3 and Databricks authentication should be configured.

---

# PHASE 11 – Create the Unity Catalog structure

## Step 11.1 – Understand the hierarchy

```mermaid
flowchart TD
    A[Unity Catalog Metastore] --> B[retail_catalog]
    B --> C[retail_lab]
    C --> D[bronze_orders]
    C --> E[dq_orders]
    C --> F[silver_orders]
    C --> G[silver_rejected]
    C --> H[gold_daily_city]
    C --> I[orders_in Volume]
    C --> J[pipeline_state Volume]
```

For this project, we will use one schema and meaningful table prefixes to simplify deployment.

## Step 11.2 – Create a catalog

1. Open Catalog.
2. Click Create catalog.
3. Select a standard catalog.
4. Enter:

```text
retail_catalog
```

5. Select default managed storage where available.
6. Click Create.
7. Complete workspace access configuration if prompted.

If your trial does not permit creating another catalog without additional storage configuration, use your existing writable workspace catalog.

Your configuration notebook will support either option.

## Step 11.3 – Create schema

1. Open `retail_catalog`.
2. Click Create schema.
3. Enter:

```text
retail_lab
```

4. Keep inherited managed storage settings.
5. Click Create.

The namespace will be:

```text
retail_catalog.retail_lab
```

---

# PHASE 12 – Create Unity Catalog volumes

We require two volumes.

| Volume | Type | Purpose |
|---|---|---|
| `orders_in` | External | Read S3 CSV files |
| `pipeline_state` | Managed | Store Auto Loader checkpoints |

## Step 12.1 – Create external volume

Navigate to:

**Catalog → retail_catalog → retail_lab**

1. Click Create.
2. Select Create volume.
3. Select External volume.
4. Enter the following details.

| Property | Value |
|---|---|
| Volume name | `orders_in` |
| Volume type | External |
| External location | `retail_landing` |
| Storage path | `orders/` beneath the external location |

The resolved S3 location must be:

```text
s3://retail-databricks-lab-123456789012/landing/orders/
```

5. Click Create.

Your Databricks volume path will be:

```text
/Volumes/retail_catalog/retail_lab/orders_in/
```

External volumes allow Databricks to access existing cloud storage files under Unity Catalog governance. [Databricks on AWS](https://docs.databricks.com/aws/en/volumes/utility-commands?utm_source=chatgpt.com)

## Step 12.2 – Create managed volume

1. Open the same schema.
2. Click Create volume.
3. Select Managed volume.
4. Enter:

```text
pipeline_state
```

5. Click Create.

Its path will be:

```text
/Volumes/retail_catalog/retail_lab/pipeline_state/
```

## Step 12.3 – Understand checkpoint storage

The pipeline will use the following location:

```text
/Volumes/retail_catalog/retail_lab/pipeline_state/orders_v1/
```

The checkpoint maintains processing progress.

For example:

| File | Processing state |
|---|---|
| first.csv | Processed |
| second.csv | Processed |
| third.csv | Pending |

Never delete the checkpoint during normal pipeline execution. Doing so can cause previously processed files to be ingested again.

---

# PHASE 13 – Prepare and upload sample data

## Step 13.1 – Understand the source dataset

Our source CSV contains six columns.

| Column | Description |
|---|---|
| order_id | Unique order identifier |
| order_date | Order placement date |
| customer_id | Customer identifier |
| city | Customer city |
| quantity | Number of units |
| unit_price | Price per unit |

## Step 13.2 – First input file

**Filename — `first.csv`**

| order_id | order_date | customer_id | city | quantity | unit_price |
|---|---|---|---|---:|---:|
| 101 | 2026-01-01 | C1 | Bengaluru | 2 | 500 |
| 102 | 2026-01-01 | C2 | Delhi | 1 | 700 |
| 103 | 2026-01-02 | C3 | bengaluru | 3 | 100 |
| 104 | 2026-01-02 | C4 | Pune | 0 | 100 |
| 105 | 2026-02-30 | C5 | Delhi | 2 | 100 |
| 106 | 2026-01-02 | Empty | Pune | 1 | -10 |
| 107 | 2026-01-02 | C7 | Empty | abc | 90 |
| 108 | 2026-01-02 | C8 | Pune | 2 | 250 |

Some records intentionally contain errors to demonstrate data quality handling.

The sample files are available in the previously provided Retail_Lab.zip[Retail_Lab.zip](sandbox:/mnt/data/Retail_Lab.zip).

## Step 13.3 – Upload the file to AWS S3

1. Open AWS S3.
2. Open your retail bucket.
3. Open landing.
4. Open orders.
5. Click Upload.
6. Click Add files.
7. Select `first.csv`.
8. Click Upload.
9. Wait for the success message.

Upload only the first file at this stage.

## Step 13.4 – Verify from Databricks

Navigate to:

**Catalog → retail_catalog → retail_lab → Volumes → orders_in**

Confirm that `first.csv` is visible.

If the file appears, you have successfully connected Databricks to AWS S3 and verified file listing.

---

# PHASE 14 – Create the Databricks project workspace

## Step 14.1 – Create project folder

Navigate to:

**Workspace → Users → Your email address**

1. Click Create.
2. Select Folder.
3. Enter:

```text
Retail_End_To_End_Project
```

4. Click Create.

## Step 14.2 – Create notebooks

Inside the project folder, create Python notebooks.

| Notebook | Responsibility |
|---|---|
| `02_config` | Common configuration |
| `03_setup` | Infrastructure verification and creation |
| `04_pipeline` | Bronze, DQ, Silver and Gold processing |
| `05_verify` | Data validation and reconciliation |

For each notebook:

1. Click Create.
2. Select Notebook.
3. Enter the notebook name.
4. Select Python.
5. Select Serverless compute.
6. Save the notebook.

We will add the executable notebook cells during the scripting stage.

---

# PHASE 15 – Bronze layer implementation

## 15.1 Objective

The Bronze layer retains source records with minimal transformation.

We will use Databricks Auto Loader.

## 15.2 Processing architecture

```mermaid
flowchart LR
    A[S3 CSV Files] --> B[Auto Loader]
    B --> C[Bronze Delta Table]
    B --> D[Checkpoint Volume]
```

## 15.3 Processing steps

The Bronze notebook cells will perform the following operations.

1. Read configuration.
2. Identify the external volume path.
3. Initialize Auto Loader.
4. Configure CSV format.
5. Configure header handling.
6. Read source columns as strings.
7. Capture rescued data.
8. Add source file information.
9. Add ingestion timestamps.
10. Configure checkpoint location.
11. Append data into a Delta table.
12. Wait for ingestion completion.

## 15.4 Bronze table

```text
retail_catalog.retail_lab.bronze_orders
```

### Table structure

| Column | Data type |
|---|---|
| order_id | STRING |
| order_date | STRING |
| customer_id | STRING |
| city | STRING |
| quantity | STRING |
| unit_price | STRING |
| _rescued_data | STRING |
| source_file | STRING |
| ingested_at | TIMESTAMP |

### Why are source columns stored as strings?

Suppose a source system sends:

```text
quantity = abc
```

Keeping raw values as strings allows us to retain the invalid value and explain the rejection during data quality validation.

### Expected Bronze output

| Metric | Value |
|---|---:|
| Source records | 8 |
| Bronze records | 8 |
| Valid records retained | 4 |
| Invalid records retained | 4 |

---

# PHASE 16 – Data quality checks

## 16.1 Define business validation rules

| Rule ID | Column | Validation |
|---|---|---|
| DQ01 | order_id | Cannot be null or empty |
| DQ02 | order_date | Must be a valid date |
| DQ03 | customer_id | Cannot be null or empty |
| DQ04 | city | Cannot be null or empty |
| DQ05 | quantity | Must be numeric |
| DQ06 | quantity | Must be greater than zero |
| DQ07 | unit_price | Must be a valid decimal |
| DQ08 | unit_price | Must be greater than zero |
| DQ09 | order_id | Must be unique among accepted records |
| DQ10 | Schema | Rescued fields require rejection |

## 16.2 Data quality processing flow

```mermaid
flowchart TD
    A[Bronze Records] --> B[Parse Data Types]
    B --> C[Check Mandatory Fields]
    C --> D[Validate Business Rules]
    D --> E[Identify Duplicates]
    E --> F{All Checks Passed?}
    F -->|Yes| G[Clean Records]
    F -->|No| H[Rejected Records]
    H --> I[Capture Rejection Reasons]
```

## 16.3 Expected rejected records

| Order ID | Rejection reason |
|---|---|
| 104 | Quantity must be greater than zero |
| 105 | Invalid order date |
| 106 | Missing customer ID and negative price |
| 107 | Missing city and invalid quantity |

A single record can have multiple rejection reasons.

This is useful for production support teams because they can identify all known problems in a record.

---

# PHASE 17 – Silver layer implementation

The Silver layer contains two separate Delta tables.

## 17.1 Silver clean table

```text
retail_catalog.retail_lab.silver_orders
```

### Transformations

- Trim unnecessary spaces.
- Standardize city names.
- Convert order dates to DATE.
- Convert quantities to INTEGER.
- Convert prices to DECIMAL.
- Remove invalid records from the clean dataset.
- Identify duplicate orders.
- Calculate revenue.
- Preserve source file and ingestion information.

### Revenue formula

\[
Revenue = Quantity \times UnitPrice
\]

### Expected Silver clean output

| Order ID | Date | City | Quantity | Price | Revenue |
|---|---|---|---:|---:|---:|
| 101 | 2026-01-01 | Bengaluru | 2 | 500 | 1,000 |
| 102 | 2026-01-01 | Delhi | 1 | 700 | 700 |
| 103 | 2026-01-02 | Bengaluru | 3 | 100 | 300 |
| 108 | 2026-01-02 | Pune | 2 | 250 | 500 |

## 17.2 Silver rejected table

```text
retail_catalog.retail_lab.silver_rejected
```

This table retains:

- Original source columns.
- Source filename.
- Ingestion timestamp.
- Rejection reason.
- Rescued data.

## 17.3 Data reconciliation

The following condition must always hold for parsed Bronze records.

\[
Bronze = SilverClean + SilverRejected
\]

For our first file:

\[
8 = 4 + 4
\]

If reconciliation fails, the pipeline should fail before publishing updated Gold results.

---

# PHASE 18 – Gold layer implementation

## 18.1 Objective

The Gold layer provides business-ready aggregated data for reporting and analytics.

## 18.2 Gold table

```text
retail_catalog.retail_lab.gold_daily_city
```

## 18.3 Aggregation requirements

Group records by:

- Order date
- City

Calculate:

- Total orders
- Total units sold
- Total revenue

## 18.4 Expected Gold table output

| Order date | City | Orders | Units | Revenue |
|---|---|---:|---:|---:|
| 2026-01-01 | Bengaluru | 1 | 2 | ₹1,000 |
| 2026-01-01 | Delhi | 1 | 1 | ₹700 |
| 2026-01-02 | Bengaluru | 1 | 3 | ₹300 |
| 2026-01-02 | Pune | 1 | 2 | ₹500 |

### Business KPIs

| KPI | Result |
|---|---:|
| Total orders | 4 |
| Total units sold | 8 |
| Total revenue | ₹2,500 |
| Average order value | ₹625 |
| Highest revenue city | Bengaluru |

For trial-scale simplicity, Bronze ingestion will be incremental, while the downstream Silver and Gold tables will be rebuilt from the accumulated Bronze records.

---

# PHASE 19 – Create Databricks SQL Warehouse

## Step 19.1 – Open SQL Warehouses

Navigate to:

**Databricks → SQL Warehouses**

Check whether a starter warehouse already exists.

If available, use it.

Otherwise:

1. Click Create SQL warehouse.
2. Enter the configuration.

| Configuration | Recommended value |
|---|---|
| Name | `Retail_SQL_Warehouse` |
| Type | Serverless |
| Size | Smallest available |
| Minimum clusters | 1 |
| Maximum clusters | 1 |
| Auto stop | Shortest practical setting |

3. Click Create.
4. Start the warehouse.
5. Wait until it is running.

The SQL warehouse will execute dashboard queries against the Gold table.

---

# PHASE 20 – Create Databricks dashboard

Once the first pipeline execution has successfully created the Gold table, proceed with dashboard creation.

## Step 20.1 – Create dashboard

Navigate to:

**Databricks → Dashboards**

1. Click Create dashboard or New dashboard.
2. Enter the dashboard name.

```text
Retail Sales Analytics Dashboard
```

3. Select your SQL warehouse.
4. Open the Data tab.

## Step 20.2 – Add Gold dataset

1. Click Add dataset.
2. Select a table or create a dataset using SQL.
3. Choose:

```text
retail_catalog.retail_lab.gold_daily_city
```

4. Name the dataset:

```text
Daily Sales
```

5. Preview the records.

Databricks dashboards support datasets created from tables and SQL queries. [Databricks on AWS](https://docs.databricks.com/aws/en/dashboards/manage/data-modeling/datasets?utm_source=chatgpt.com)

## Step 20.3 – Create visualization 1

### Total revenue

1. Open Canvas.
2. Click Add visualization.
3. Draw a visualization area.
4. Select Daily Sales.
5. Select Counter.

| Setting | Value |
|---|---|
| Title | Total Revenue |
| Field | revenue_inr |
| Aggregation | SUM |
| Format | Currency |

Expected result:

## ₹2,500

## Step 20.4 – Create visualization 2

### Total orders

| Setting | Value |
|---|---|
| Visualization | Counter |
| Field | orders |
| Aggregation | SUM |
| Title | Total Orders |

Expected result — **4**

Use SUM rather than counting Gold rows because each aggregated row can represent multiple orders.

## Step 20.5 – Create visualization 3

### Total units sold

| Setting | Value |
|---|---|
| Visualization | Counter |
| Field | units |
| Aggregation | SUM |
| Title | Total Units Sold |

Expected result — **8**

## Step 20.6 – Create visualization 4

### City-wise revenue

| Setting | Value |
|---|---|
| Visualization | Bar chart |
| X-axis | city |
| Y-axis | revenue_inr |
| Aggregation | SUM |
| Sort | Revenue descending |

Expected data:

| City | Revenue |
|---|---:|
| Bengaluru | ₹1,300 |
| Delhi | ₹700 |
| Pune | ₹500 |

## Step 20.7 – Create visualization 5

### Daily revenue trend

| Setting | Value |
|---|---|
| Visualization | Line chart |
| X-axis | order_date |
| Y-axis | revenue_inr |
| Aggregation | SUM |
| Date granularity | Day |

Expected data:

| Date | Revenue |
|---|---:|
| 2026-01-01 | ₹1,700 |
| 2026-01-02 | ₹800 |

## Step 20.8 – Add dashboard filters

Add the following filters if desired.

- Order date range.
- City.

Connect the filters to the corresponding dataset columns and visualizations.

## Step 20.9 – Publish dashboard

1. Arrange counters across the top.
2. Place charts below the counters.
3. Click Publish.
4. Review dashboard permissions.
5. Keep the dashboard private for this lab.
6. Confirm publication.
7. Open the published dashboard.

---

# PHASE 21 – Create automated Databricks job

## 21.1 Job architecture

```mermaid
flowchart TD
    A[File Arrival Trigger] --> B[Execute Pipeline Notebook]
    B --> C[Bronze Ingestion]
    C --> D[Data Quality Checks]
    D --> E[Silver Processing]
    E --> F[Gold Aggregation]
    F --> G{Successful?}
    G -->|Yes| H[Refresh Dashboard]
    G -->|No| I[Failure Notification]
```

## Step 21.1 – Create job

Navigate to:

**Databricks → Jobs & Pipelines**

1. Click Create.
2. Select Job.
3. Enter the job name.

```text
Retail_End_To_End_ETL_Job
```

## Step 21.2 – Create pipeline task

Click Add task.

| Configuration | Value |
|---|---|
| Task name | `process_orders` |
| Type | Notebook |
| Source | Workspace |
| Notebook | `04_pipeline` |
| Compute | Serverless |
| Retry attempts | 1 |
| Retry interval | 60 seconds |
| Timeout | 30 minutes |

Save the task.

## Step 21.3 – Create dashboard refresh task

1. Click Add task.
2. Select Dashboard.
3. Configure the following.

| Configuration | Value |
|---|---|
| Task name | `refresh_sales` |
| Type | Dashboard |
| Dashboard | Retail Sales Analytics Dashboard |
| Depends on | process_orders |
| Run if | All succeeded |
| Warehouse | Retail_SQL_Warehouse, if prompted |

4. Save the task.

Databricks supports refreshing a published dashboard through a dashboard job task. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/tasks/dashboard?utm_source=chatgpt.com)

## Step 21.4 – Configure job settings

| Setting | Value |
|---|---|
| Maximum concurrent runs | 1 |
| Queueing | Enabled where available |
| Run as | Your authorized workspace identity |
| Failure notification | Your email address |

Keeping maximum concurrent runs at one prevents multiple executions from attempting to use the same streaming checkpoint simultaneously.

## Step 21.5 – Test the job manually

1. Click Run now.
2. Open the Runs tab.
3. Monitor both tasks.
4. Wait for successful completion.
5. Verify Bronze count remains eight.
6. Verify the dashboard still displays ₹2,500.

This also tests whether previously processed files are being ingested again.

---

# PHASE 22 – Configure automatic file arrival trigger

This is the most important automation step.

Whenever a new CSV file arrives in the S3 landing directory, Databricks should automatically start the pipeline.

## Step 22.1 – Create trigger

1. Open `Retail_End_To_End_ETL_Job`.
2. Locate Schedules & Triggers.
3. Click Add trigger.
4. Select **File arrival**.

## Step 22.2 – Configure storage location

Enter the external volume path.

```text
/Volumes/retail_catalog/retail_lab/orders_in/
```

Replace the catalog name if you used an existing workspace catalog.

## Step 22.3 – Configure advanced options

| Configuration | Value |
|---|---:|
| Minimum time between triggers | 60 seconds |
| Wait after last change | 30 seconds |
| Trigger status | Active |

Click Test connection and Save.

File arrival triggers support Unity Catalog external locations and volumes. Without managed file events, the monitored location is subject to a 10,000-file limit. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers?utm_source=chatgpt.com)

## How the trigger works

Suppose files arrive at the following times.

| Time | Event |
|---|---|
| 10:00:00 | orders_001.csv arrives |
| 10:00:10 | orders_002.csv arrives |
| 10:00:20 | orders_003.csv arrives |
| 10:00:50 | Thirty-second waiting period completes |
| After detection | Job starts |
| After processing | Dashboard refreshes |

Actual execution time depends on file detection and compute startup.

## Alternative if file arrival trigger is unavailable

Configure a scheduled trigger.

| Configuration | Value |
|---|---|
| Trigger type | Scheduled |
| Frequency | Every 15 minutes |
| Time zone | Asia/Kolkata or UTC |

Auto Loader will use its checkpoint to identify unprocessed files.

Use only one trigger for this lab.

---

# PHASE 23 – Test end-to-end automation

## Step 23.1 – Prepare the second CSV file

**Filename — `second.csv`**

| order_id | order_date | customer_id | city | quantity | unit_price |
|---|---|---|---|---:|---:|
| 101 | 2026-01-01 | C1 | Bengaluru | 2 | 500 |
| 109 | 2026-01-03 | C9 | Delhi | 2 | 600 |
| 110 | 2026-01-03 | C2 | Pune | 1 | 300 |
| 111 | 2026-01-03 | C3 | Delhi | 1 | free |

This file contains:

- Two valid records.
- One duplicate order.
- One invalid price.

## Step 23.2 – Upload second file to S3

Navigate to:

**AWS S3 → Retail bucket → landing → orders**

1. Click Upload.
2. Click Add files.
3. Select `second.csv`.
4. Click Upload.
5. Wait for successful upload.

**Do not manually run the Databricks job.**

## Step 23.3 – Monitor automatic execution

Navigate to:

**Databricks → Jobs & Pipelines → Retail_End_To_End_ETL_Job → Runs**

You should observe a new triggered execution.

Monitor:

1. Pipeline notebook execution.
2. Bronze ingestion.
3. DQ validation.
4. Silver processing.
5. Gold table refresh.
6. Dashboard refresh.

## Step 23.4 – Verify final output

| Metric | First file | Both files |
|---|---:|---:|
| Total source files | 1 | 2 |
| Bronze records | 8 | 12 |
| Silver clean records | 4 | 6 |
| Silver rejected records | 4 | 6 |
| Gold groups | 4 | 6 |
| Duplicate orders rejected | 0 | 1 |
| Units sold | 8 | 11 |
| Total revenue | ₹2,500 | ₹4,000 |

## Final city-wise revenue

| City | Revenue |
|---|---:|
| Delhi | ₹1,900 |
| Bengaluru | ₹1,300 |
| Pune | ₹800 |
| **Total** | **₹4,000** |

## Final daily revenue

| Date | Revenue |
|---|---:|
| 2026-01-01 | ₹1,700 |
| 2026-01-02 | ₹800 |
| 2026-01-03 | ₹1,500 |
| **Total** | **₹4,000** |

---

# PHASE 24 – Monitoring and troubleshooting

## Common errors and solutions

| Error | Resolution |
|---|---|
| Failed Assume Role | Verify IAM role ARN, Databricks principal and External ID |
| Failed Self Assume Role | Add the role ARN to both trust and permission policies |
| External ID Condition failed | Copy the exact credential External ID |
| S3 Access Denied | Verify bucket name, object path and IAM permissions |
| File events configuration failed | Disable optional managed file events for this lab |
| Cannot create external volume | Verify external location privileges and path overlap |
| CSV file unavailable | Check S3 prefix and external volume path |
| Job not triggering | Verify trigger status, new filename and storage permissions |
| Duplicate Bronze records | Check whether checkpoint was deleted or changed |
| Dashboard not refreshing | Verify publication, task dependencies and SQL warehouse |
| Permission denied on catalog | Check catalog and schema privileges |

## Production monitoring metrics

In an industrial implementation, monitor the following.

- Number of incoming files.
- Bronze record count.
- Accepted record count.
- Rejected record count.
- Data quality percentage.
- Duplicate record count.
- Pipeline execution duration.
- Last successful execution.
- Dashboard refresh time.
- Compute consumption.

### Data quality percentage

\[
DQ\ Percentage =
\frac{Clean\ Records}{Total\ Records}\times100
\]

For our example:

\[
\frac{6}{12}\times100=50\%
\]

The sample intentionally contains many invalid records for training purposes.

---

# PHASE 25 – Resource cleanup

After completing the demonstration:

## Databricks

1. Pause the file arrival trigger.
2. Allow active jobs to finish.
3. Delete the lab job if no longer required.
4. Delete the dashboard if no longer required.
5. Remove lab tables and volumes after confirming their contents.
6. Remove the external location.
7. Remove the storage credential.
8. Stop any dedicated SQL warehouse.

## AWS

1. Open the S3 bucket.
2. Verify that it contains only lab data.
3. Empty the bucket.
4. Delete the bucket.
5. Open IAM.
6. Remove the inline permission policy.
7. Delete `DatabricksRetailS3Role`.
8. Review AWS billing.

AWS resources can incur charges independently of Databricks trial credits.

---

# Final configuration reference

Keep this table available during implementation.

| Resource | Name |
|---|---|
| S3 bucket | `retail-databricks-lab-123456789012` |
| S3 source folder | `landing/orders/` |
| IAM role | `DatabricksRetailS3Role` |
| IAM policy | `DatabricksRetailS3ReadPolicy` |
| Storage credential | `retail_read_cred` |
| External location | `retail_landing` |
| Catalog | `retail_catalog` |
| Schema | `retail_lab` |
| External volume | `orders_in` |
| Managed volume | `pipeline_state` |
| Bronze table | `bronze_orders` |
| DQ table | `dq_orders` |
| Silver clean table | `silver_orders` |
| Silver rejected table | `silver_rejected` |
| Gold table | `gold_daily_city` |
| SQL warehouse | `Retail_SQL_Warehouse` |
| Job | `Retail_End_To_End_ETL_Job` |
| Dashboard | `Retail Sales Analytics Dashboard` |

**Recommended execution order:** Complete Phases 1–13 first and verify that `first.csv` is visible inside your Databricks external volume. That establishes the AWS and Databricks connectivity before implementing any PySpark processing.

The executable notebook scripts are reserved for the next implementation stage, as requested. The configuration steps above have been checked against official documentation, but have not been executed inside your AWS or Databricks accounts.
