# **Landing Data in Cloud Storage (AWS S3) as Raw Files**

## **Databricks – Real-World Ingestion Patterns**

These notes cover the architecture, theory, AWS S3 configuration, IAM authentication, Unity Catalog integration, and practical Databricks notebook exercises for building a raw data landing zone.

The configuration is based on the official AWS and Databricks documentation available as of **December 7, 2026**.

Since you previously encountered authentication issues with the automatic setup, we will use the **manual IAM role and Unity Catalog configuration approach**. This avoids dependency on the AWS automatic resource provisioning and temporary delegation workflow.

We will also avoid unnecessary configurations such as AWS access keys, DBFS mounts, custom cluster configurations, SQS, and SNS for the initial setup.

# **Part 1: Theory and architecture**

## **1. What is a raw data landing zone?**

A raw data landing zone is a centralized cloud storage location where data extracted from source systems is stored in its original or near-original format before further processing.

In AWS-based data engineering architectures, Amazon S3 is commonly used as the landing zone.

For example, an e-commerce organization may receive data from multiple sources:

| Source system       | Data                   | File format |
| ------------------- | ---------------------- | ----------- |
| REST API            | Customer orders        | JSON        |
| Salesforce          | Customer information   | CSV         |
| SAP                 | Financial transactions | CSV/XML     |
| MySQL               | Product information    | Parquet     |
| Application servers | Application logs       | JSON        |
| Banking systems     | Payment transactions   | CSV         |
| IoT devices         | Sensor readings        | JSON/Avro   |

Instead of directly processing these records into business tables, we first land the files in S3.

## **2. End-to-end data ingestion architecture**

Enterprise data ingestion from source systems through S3 into the Databricks Medallion architecture.

### **How does it work?**

1. The ingestion framework extracts data from the source system.
2. Extracted data is stored as files in AWS S3.
3. Databricks discovers and reads these files.
4. Raw records are ingested into Bronze Delta tables.
5. Silver tables contain cleaned, deduplicated and validated records.
6. Gold tables contain business-level aggregations and reporting data.

## **3. Why do we need a raw landing zone?**

| Benefit             | Description                                                      |
| ------------------- | ---------------------------------------------------------------- |
| Replayability       | Reprocess historical data if an ETL pipeline fails.              |
| Auditing            | Preserve the original data received from source systems.         |
| Decoupling          | Source extraction and data transformation operate independently. |
| Fault tolerance     | Data remains available even when Databricks processing fails.    |
| Scalability         | Store large volumes without maintaining storage servers.         |
| Schema flexibility  | Preserve incoming files even when the source schema changes.     |
| Disaster recovery   | Rebuild downstream tables from retained source files.            |
| Cost optimization   | Archive older source files using S3 lifecycle policies.          |
| Data reconciliation | Compare original source records with processed records.          |

### **Real-world example**

Suppose Amazon receives 10 lakh orders every day.

On December 7, the ingestion system successfully extracts all orders, but the Databricks transformation pipeline fails because of a schema mismatch.

**Without a landing zone:** The pipeline might have to connect to the source system and extract all records again.

**With a landing zone:** The original files are already available in S3. After correcting the transformation logic, Databricks can reprocess those files without contacting the original source again.

## **4. Raw landing zone vs Bronze layer**

These two layers are related but not necessarily the same.

| Feature            | S3 raw landing zone           | Bronze layer                      |
| ------------------ | ----------------------------- | --------------------------------- |
| Storage            | Cloud object storage          | Usually Delta Lake                |
| Format             | Original CSV, JSON, XML, etc. | Delta                             |
| Transformation     | None or minimal               | Minimal ingestion transformations |
| ACID transactions  | Not provided across raw files | Supported                         |
| Time travel        | Not Delta time travel         | Supported, subject to retention   |
| Schema enforcement | Not inherent                  | Supported                         |
| Purpose            | Preserve source files         | Provide queryable raw records     |
| Example            | `orders_001.json`             | `bronze_orders` table             |

An organization may combine the logical landing and Bronze layers, but keeping them separate is useful when preserving original files is a business requirement.

## **5. Recommended S3 directory structure**

```
s3://dbx-raw-landing-123456789012/
│
├── landing/
│   ├── ecommerce/
│   │   ├── orders/
│   │   │   ├── ingest_date=2026-12-07/
│   │   │   │   ├── orders_batch_001.json
│   │   │   │   └── orders_batch_002.json
│   │   │   └── ingest_date=2026-12-08/
│   │   └── customers/
│   ├── salesforce/
│   └── sap/
│
├── quarantine/
│
├── manifests/
│
└── pipeline-state/
    ├── checkpoints/
    └── schemas/
```

Technically, S3 uses object keys and prefixes rather than a traditional filesystem directory hierarchy.

### **Recommended file naming convention**

```
<entity>_<extraction_timestamp>_<batch_id>.<format>
```

Example:

```
orders_20261207T060000Z_batch001.json
```

Prefer immutable, uniquely named files rather than repeatedly overwriting a file named `orders.json`. This makes auditing, incremental ingestion and replay much easier.

# **Part 2: Understanding Databricks and S3 connectivity**

## **6. Recommended connection method**

The modern Databricks approach uses Unity Catalog to govern access to S3 through an AWS IAM role.

| Connection method              | Recommendation                                 |
| ------------------------------ | ---------------------------------------------- |
| Unity Catalog automated setup  | Suitable when AWS delegation works             |
| Unity Catalog manual setup     | Recommended for your current situation         |
| AWS access key and secret key  | Avoid for this use case                        |
| DBFS mounts                    | Legacy approach; avoid for new implementations |
| EC2 instance profiles          | Used in some classic compute architectures     |
| Unity Catalog external volumes | Recommended interface for accessing raw files  |

Databricks recommends using external volumes for file-based access and Unity Catalog table names for table-based access.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **7. Authentication architecture**

Logical authentication and authorization architecture. Databricks compute accesses S3 using temporary AWS credentials authorized through Unity Catalog.

## **8. Components involved**

| Component              | Purpose                                            |
| ---------------------- | -------------------------------------------------- |
| S3 bucket              | Physically stores the files.                       |
| IAM role               | AWS identity that Databricks assumes.              |
| IAM permissions policy | Defines which S3 operations are allowed.           |
| IAM trust policy       | Defines which identities can assume the IAM role.  |
| External ID            | Helps secure cross-account role assumption.        |
| Storage credential     | Unity Catalog object referencing the IAM role.     |
| External location      | Associates an S3 path with a storage credential.   |
| External volume        | Provides a governed interface for accessing files. |
| AWS STS                | Issues temporary security credentials.             |

### **Most important concept: Trust policy vs permissions policy**

**Trust policy**

Who can assume the role?

Databricks principal, External ID and self-assumption.

**Permissions policy**

What can the role do after assumption?

S3 ListBucket, GetObject, PutObject and other allowed operations.

Even if you attach `AmazonS3FullAccess` to an IAM role, Databricks cannot assume that role if the trust policy is incorrect.

This distinction is particularly important for the authentication error you encountered earlier.

# **Part 3: Prerequisites and configuration values**

## **9. Prerequisites**

### **AWS requirements**

- An active AWS account.
- Permission to create S3 buckets.
- Permission to create IAM roles and policies.
- Permission to modify IAM role trust relationships.
- A general-purpose S3 bucket.

### **Databricks requirements**

- Databricks workspace on AWS with Unity Catalog enabled.
- Serverless compute or Unity Catalog-compatible compute.
- `CREATE STORAGE CREDENTIAL` privilege.
- `CREATE EXTERNAL LOCATION` privilege on the metastore and storage credential.
- Permission to create schemas, volumes and tables in the selected catalog.

**Important for Databricks Free Edition:** Since you have previously used Community/Free Edition for training, check whether AWS IAM storage credential creation is available in your workspace. Free Edition has administrative, networking and commercial-use restrictions. If these prevent the connection, use a full Databricks trial or an appropriately licensed AWS workspace.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



## **10. Configuration values used throughout this lab**

We will use the following names consistently to minimize configuration changes.

| Configuration      | Value                          |
| ------------------ | ------------------------------ |
| AWS region         | `ap-south-1` (Mumbai)          |
| AWS account ID     | `123456789012`                 |
| S3 bucket          | `dbx-raw-landing-123456789012` |
| IAM policy         | `DatabricksRawS3Policy`        |
| IAM role           | `DatabricksRawS3Role`          |
| Storage credential | `raw_s3_credential`            |
| External location  | `raw_s3_location`              |
| Catalog            | `demo_catalog`                 |
| Schema             | `analytics`                    |
| External volume    | `raw_landing`                  |
| Bronze table       | `bronze_orders`                |

You can generate your customized IAM policies using the configuration tool below.

## **AWS IAM configuration generator**

Enter your own AWS details to generate the policies required in the following steps.AWS account ID

S3 bucket name

IAM role name

Databricks External ID (obtained in Step 5)

Generated IAM Role ARN

arn:aws:iam::058101181176:role/DatabricksRawS3Role

&#x20;Copy initial trust policy — Step 2 Copy S3 permissions policy — Step 3 Copy final trust policy — Step 6 Copy S3 URLThe Databricks principal is preconfigured for standard commercial AWS deployments. GovCloud uses different principals.

# **Part 4: AWS and Databricks manual connection setup**

### **Complete setup sequence**

1. Create S3 bucket in AWS
2. Create IAM role with temporary trust policy
3. Create IAM permissions policy
4. Attach permissions policy to IAM role
5. Create Databricks storage credential
6. Update IAM trust policy with External ID and self-assumption
7. Validate storage credential
8. Create external location
9. Create external volume
10. Test S3 read and write operations

# **Step 1: Create an AWS S3 bucket**

Open the [AWS S3 Console](https://s3.console.aws.amazon.com/s3/home?utm_source=chatgpt.com).

Navigate to:

```
AWS Console
  → S3
    → General purpose buckets
      → Create bucket
```

## **1.1 General configuration**

| Field               | Configuration                                 |
| ------------------- | --------------------------------------------- |
| AWS Region          | Mumbai `ap-south-1`, or your workspace region |
| Bucket type         | General purpose                               |
| Bucket name         | `dbx-raw-landing-123456789012`                |
| Object ownership    | Bucket owner enforced                         |
| ACLs                | Disabled                                      |
| Block public access | Block all public access                       |
| Bucket versioning   | Disabled for this lab                         |
| Default encryption  | SSE-S3                                        |
| Object Lock         | Disabled                                      |

## **Create bucket**

AWS Region

Asia Pacific (Mumbai) ap-south-1&#x20;

Bucket type

&#x20;General purpose

&#x20;Directory

Bucket name

dbx-raw-landing-123456789012

**Object Ownership**

&#x20;ACLs disabled (recommended)

**Block Public Access**

&#x20;Block all public access

**Default encryption**

&#x20;SSE-S3 (Amazon S3 managed keys)

Illustrative representation of the AWS bucket creation settings.

Click **Create bucket** in the AWS console.

AWS supports private, encrypted buckets by default, and there is no requirement to make your bucket public for Databricks.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

Amazon Simple Storage Service+2



### **Important precautions**

- The bucket name must be globally unique within the AWS partition.
- Do not use dots in the bucket name for this integration.
- Do not enable ACLs.
- Keep public access blocked.
- Select SSE-S3 for this lab to avoid additional KMS configuration.
- Prefer the same region as your Databricks compute to reduce cross-region transfer costs.

## **1.2 Create the landing prefix**

Open your newly created bucket.

```
S3
  → dbx-raw-landing-123456789012
    → Create folder
```

Folder name:

```
landing
```

Inside `landing`, optionally create:

```
ecommerce
```

You can also allow the Databricks notebook to create these prefixes during file writes.

# **Step 2: Create an AWS IAM role**

Open the [AWS IAM Roles Console](https://console.aws.amazon.com/iam/home?utm_source=chatgpt.com#/roles).

Navigate to:

```
IAM
  → Roles
    → Create role
```

Under Trusted entity type, select:

**Custom trust policy**

Do not select EC2, Lambda or another AWS service.

## **2.1 Initial trust policy**

Paste the following JSON.

```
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

This is the initial trust configuration for standard Databricks on AWS, using the principal documented by Databricks.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



## **2.2 Understanding the configuration**

| Parameter        | Description                          | Change required?     |
| ---------------- | ------------------------------------ | -------------------- |
| `Version`        | IAM policy language version          | No                   |
| `Principal.AWS`  | Databricks Unity Catalog master role | No, for standard AWS |
| `sts:AssumeRole` | Allows role assumption               | No                   |
| `sts:ExternalId` | Temporary placeholder                | Later                |

**Do not replace&#x20;**`414351767826`**&#x20;with your AWS account ID.** This is the AWS account in the documented Databricks Unity Catalog principal, not your own account.

The value `0000` is temporary. We will replace it after creating the storage credential.

## **2.3 Complete role creation**

1. Click Next.
2. Skip adding permission policies for now.
3. Click Next.
4. Enter the role name:

```
DatabricksRawS3Role
```

5. Click Create role.
6. Open the newly created role.
7. Copy its Role ARN.

Example:

```
arn:aws:iam::123456789012:role/DatabricksRawS3Role
```

Your customized role ARN

arn:aws:iam::058101181176:role/DatabricksRawS3Role

&#x20;Copy Role ARN

At this point, the IAM role exists but its authentication configuration is not complete.

# **Step 3: Create an IAM permissions policy**

Navigate to:

```
AWS IAM
  → Policies
    → Create policy
      → JSON
```

Delete the existing sample policy and paste the following.

## **3.1 S3 read/write and self-assumption permissions**

```
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "s3:ListBucket",
                "s3:GetBucketLocation",
                "s3:ListBucketMultipartUploads"
            ],
            "Resource": [
                "arn:aws:s3:::dbx-raw-landing-123456789012"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject",
                "s3:DeleteObject",
                "s3:ListMultipartUploadParts",
                "s3:AbortMultipartUpload"
            ],
            "Resource": [
                "arn:aws:s3:::dbx-raw-landing-123456789012/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "sts:AssumeRole"
            ],
            "Resource": [
                "arn:aws:iam::123456789012:role/DatabricksRawS3Role"
            ]
        }
    ]
}
```

This policy separates bucket-level and object-level permissions and includes the role's self-assumption permission required by the documented setup.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



### **Changes required**

| Placeholder value              | Replace with                 |
| ------------------------------ | ---------------------------- |
| `dbx-raw-landing-123456789012` | Your actual S3 bucket name   |
| `123456789012`                 | Your AWS account ID          |
| `DatabricksRawS3Role`          | Your role name, if different |

Do not change anything else for this SSE-S3 lab.

&#x20;Copy customized permissions policy

## **3.2 Understanding the IAM permissions**

| Permission                      | Purpose                         |
| ------------------------------- | ------------------------------- |
| `s3:ListBucket`                 | List objects in a bucket        |
| `s3:GetBucketLocation`          | Identify the bucket region      |
| `s3:GetObject`                  | Read raw files                  |
| `s3:PutObject`                  | Upload new files                |
| `s3:DeleteObject`               | Delete objects                  |
| `s3:ListBucketMultipartUploads` | List multipart uploads          |
| `s3:ListMultipartUploadParts`   | List uploaded file parts        |
| `s3:AbortMultipartUpload`       | Cancel incomplete uploads       |
| `sts:AssumeRole`                | Allow the role to assume itself |

The policy is scoped to one bucket rather than granting full access to every S3 bucket.

For production, narrow access further to approved prefixes and separate producer, reader and administrative roles. This demonstration role permits deletion, so it does not enforce raw-file immutability.

## **3.3 Save the policy**

Click Next and enter:

```
Policy name: DatabricksRawS3Policy
```

Click Create policy.

# **Step 4: Attach the IAM policy to the role**

Navigate to:

```
IAM
  → Roles
    → DatabricksRawS3Role
      → Permissions
        → Add permissions
          → Attach policies
```

Search for:

```
DatabricksRawS3Policy
```

Select it and click **Add permissions**.

## **DatabricksRawS3Role**

Permissions

Trust relationships

Tags

Permissions policies (1)

**DatabricksRawS3Policy**

Customer managed

Expected IAM role configuration after attaching the policy.

At this point:

- S3 bucket is created.
- IAM role is created.
- S3 permissions policy is attached.
- Initial trust policy is configured.

However, Databricks still cannot successfully assume the role until the final trust relationship is configured.

# **Step 5: Create a storage credential in Databricks**

Log in to your Databricks workspace.

Navigate to:

```
Databricks Workspace
  → Catalog
    → Connect
      → Credentials
        → Create credential
```

Depending on your workspace UI, Credentials may also appear under External Data.

## **5.1 Enter storage credential details**

## **Create credential**

Credential type

AWS IAM Role

Name

raw_s3_credential

IAM Role ARN

arn:aws:iam::058101181176:role/DatabricksRawS3Role

Comment

Storage credential for raw S3 landing zone

&#x20;Limit to read-only use

Leave read-only unchecked because this lab writes files to S3.

Click Create.

## **5.2 Copy the generated External ID**

After creating the credential, Databricks displays the External ID associated with it.

## **Credential created**

Credential name

**raw_s3_credential**

External ID

xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx

Illustrative credential dialog. Copy the actual External ID shown by your Databricks workspace.

**This is one of the most important steps.**

The External ID must come from the storage credential you just created. Do not use:

- Your AWS account ID.
- Your Databricks workspace ID.
- An External ID from an unrelated credential.
- A randomly generated UUID.
- The temporary value `0000`.

If you recreate the storage credential, check its External ID again before validating.

# **Step 6: Update the IAM role trust policy**

Return to the AWS IAM console.

Navigate to:

```
IAM
  → Roles
    → DatabricksRawS3Role
      → Trust relationships
        → Edit trust policy
```

Replace the initial trust policy completely with the following final trust policy.

## **6.1 Final trust policy**

```
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "AWS": [
                    "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL",
                    "arn:aws:iam::123456789012:role/DatabricksRawS3Role"
                ]
            },
            "Action": "sts:AssumeRole",
            "Condition": {
                "StringEquals": {
                    "sts:ExternalId": "REPLACE_WITH_DATABRICKS_EXTERNAL_ID"
                }
            }
        }
    ]
}
```

This follows the documented Databricks trust configuration, including explicit self-assumption.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



### **Only three values need your attention**

| Configuration                         | Action                                     |
| ------------------------------------- | ------------------------------------------ |
| `414351767826`                        | Keep unchanged for standard commercial AWS |
| `123456789012`                        | Replace with your AWS account ID           |
| `REPLACE_WITH_DATABRICKS_EXTERNAL_ID` | Paste your actual credential External ID   |

If you changed the IAM role name, update that as well.

### **Generate your final trust policy**

AWS account ID

IAM role name

External ID copied from Databricks

&#x20;Copy final trust policy

Click Update policy in AWS.

## **6.2 Why is self-assumption required?**

The IAM role must:

1. Trust the Databricks Unity Catalog principal.
2. Trust itself explicitly.
3. Have the required `sts:AssumeRole` permission.
4. Match the expected External ID.

Databricks blocks storage credentials backed by IAM roles that are not correctly configured for self-assumption.

# **Step 7: Validate the storage credential**

Return to Databricks.

Navigate to:

```
Catalog
  → Connect
    → Credentials
      → raw_s3_credential
        → Validate Configuration
```

## **Expected output**

## **Validate configuration**

Expected result

Assume Role

Passed

Self Assume Role

Passed

External ID Condition

Passed

All authentication checks should succeed before proceeding to external location creation.

Do not proceed until role authentication succeeds.

IAM updates may take a short time to propagate. If validation initially fails immediately after saving the trust policy, verify the configuration and retry.

# **Step 8: Create an external location**

Once the storage credential is validated, navigate to:

```
Catalog
  → Connect
    → External Locations
      → Create external location
```

Select:

```
Manual
```

Click Next.

## **8.1 External location configuration**

## **Create external location manually**

External location name

raw_s3_location

Storage type

AWS S3

URL

s3://dbx-raw-landing-123456789012/

Storage credential

raw_s3_credential

Advanced options

&#x20;Limit to read-only use

&#x20;Fallback mode

Click Create.

## **8.2 Important: File events configuration**

In newer Databricks versions, file events are enabled by default on newly created external locations.

File events require additional permissions for AWS resources such as:

- Amazon SQS
- Amazon SNS
- S3 event notifications

For this initial raw-file landing demonstration, we do not need these resources.

If the interface permits, disable file events for this external location. If the creation process reports only file-event permission failures, Databricks documents the option to force-create the external location when file events are not needed.

**Do not bypass failed storage authentication or S3 read/write checks.** File-event validation and core S3 authentication are different concerns.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+2



Later, when implementing production Auto Loader pipelines, you can configure managed file events separately.

## **8.3 Test connection**

Open:

```
Catalog
  → External Locations
    → raw_s3_location
      → Test connection
```

## **Expected connection test**

Assume Role

Passed

Self Assume Role

Passed

External ID Condition

Passed

List storage objects

Passed

Read storage objects

Passed

Write storage objects

Passed

Delete test objects

Passed

Illustrative results for core authentication and read/write permissions. Actual check labels depend on the workspace version.

## **8.4 Alternative: Create external location using SQL**

Instead of creating the external location through the UI, you can execute the following SQL after validating the storage credential.

```
%sql

CREATE EXTERNAL LOCATION IF NOT EXISTS raw_s3_location
URL 's3://dbx-raw-landing-123456789012/'
WITH (STORAGE CREDENTIAL raw_s3_credential)
COMMENT 'External location for raw S3 landing data';
```

Replace the bucket name before executing.

&#x20;Copy customized SQL

# **Part 5: Troubleshooting authentication issues**

## **11. Your previous authentication error**

Previously, your connection test showed:

```
Failed - Assume Role

Skipped - Self Assume Role

Skipped - External ID Condition

PERMISSION_DENIED:
Failed to get credentials:
The AWS IAM role in the Unity Catalog
credential is not configured correctly.
```

**Assume Role**

Failed

Self Assume Role

Skipped

External ID Condition

Skipped

This means the first authentication operation failed, so the remaining checks could not proceed. It does not establish whether the skipped configurations were correct or incorrect.

## **12. Troubleshooting decision tree**

## **13. Common errors and solutions**

| Error                         | Possible cause                                 | Solution                                     |
| ----------------------------- | ---------------------------------------------- | -------------------------------------------- |
| Assume Role failed            | Incorrect Databricks principal                 | Verify the master role ARN                   |
| Assume Role failed            | Incorrect External ID                          | Copy the ID from the storage credential      |
| Assume Role failed            | Incorrect IAM Role ARN                         | Copy ARN directly from AWS IAM               |
| Self Assume Role failed       | Role does not trust itself                     | Add its own ARN to the trust policy          |
| Self Assume Role failed       | Missing STS permission                         | Add `sts:AssumeRole` to the role permissions |
| Invalid principal             | Self-role referenced before creation           | Create role first, then update trust         |
| External ID failed            | Placeholder `0000` still present               | Replace it with the credential External ID   |
| S3 Access Denied              | Bucket or IAM policy denies access             | Verify S3 permissions                        |
| Write failed                  | Read-only setting enabled                      | Check credential and location settings       |
| KMS Access Denied             | Missing KMS permissions                        | Use SSE-S3 for this lab or configure KMS     |
| File-event validation failed  | Missing SQS/SNS permissions                    | Configure file events separately             |
| Permission denied in notebook | Missing Unity Catalog grants                   | Grant volume and schema privileges           |
| Location overlap              | Existing table, volume or location conflicts   | Use an appropriate non-overlapping path      |
| Serverless connection failed  | Network policy or private endpoint restriction | Review workspace networking                  |

## **14. Why automatic setup may redirect to the AWS IAM Roles page**

Automatic setup uses an AWS temporary delegation workflow. AWS authentication, approval and permissions must be completed before Databricks can automatically provision the required resources.

If you are redirected to the normal IAM Roles page instead of a delegation approval workflow, possible causes include:

- Incorrect AWS account session.
- Insufficient AWS administrator permissions.
- Expired delegation request.
- Browser session or redirect issue.
- Organization-level restrictions.
- An incomplete or rejected delegation workflow.

The redirect alone does not reveal the exact cause.

Using the manual procedure bypasses the automatic provisioning workflow, although the AWS IAM and Databricks administrative permissions are still required.

## **15. Is an S3 bucket policy mandatory?**

For this same-account S3 bucket and IAM role setup, a separate bucket policy is generally not required when the role's identity policy allows the requested operations and there are no overriding restrictions.

A bucket policy or other configuration may be required when:

- The role and bucket belong to different AWS accounts.
- An existing bucket policy restricts access.
- The bucket is restricted to particular VPC endpoints.
- Organization policies impose explicit denies.
- Customer-managed KMS encryption is used.

Never remove security controls or make the S3 bucket public simply to resolve Databricks authentication errors.

# **Part 6: External volumes in Databricks**

## **16. What is an external volume?**

An external volume is a Unity Catalog object that represents a directory or prefix in external cloud storage.

It allows Databricks users to access raw files using a governed filesystem path without managing AWS credentials themselves.

External volumes provide a logical, governed path to existing physical S3 storage.

## **17. Managed volume vs external volume**

| Feature               | Managed volume                | External volume              |
| --------------------- | ----------------------------- | ---------------------------- |
| Physical location     | Unity Catalog managed storage | Your specified cloud path    |
| Storage lifecycle     | Managed by Databricks         | Managed by the storage owner |
| Original source files | Supported                     | Particularly useful          |
| Dropping volume       | Files marked for deletion     | Underlying files retained    |
| Access path           | `/Volumes/...`                | `/Volumes/...`               |
| Recommended here      | No                            | Yes                          |

Databricks supports external volume creation through Catalog Explorer and SQL.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



# **Part 7: Ready-to-execute Databricks practical lab**

## **Lab objective**

We will perform the following operations:

- Create an external volume connected to S3.
- Generate sample e-commerce data.
- Land the data in S3 as raw JSON files.
- Preserve the original raw files.
- Read raw files using PySpark.
- Load data into Bronze Delta tables.
- Perform incremental ingestion.
- Validate the results.

Create a new Python notebook in Databricks and attach serverless or compatible compute.

**Notebook name:**

```
AWS_S3_Raw_Landing_Zone_Demo
```

The cells below assume that the AWS and Databricks connection setup has succeeded.

## **Cell 1: Check available catalogs**

```
%sql

SHOW CATALOGS;
```

### **Expected output**

| catalog      |
| ------------ |
| demo_catalog |
| system       |
| workspace    |

The actual catalog names will vary.

If `demo_catalog` does not exist and you have permission to create it:

```
%sql

CREATE CATALOG IF NOT EXISTS demo_catalog;
```

If catalog creation fails because managed storage is unavailable, use an existing writable Unity Catalog catalog and update the notebook paths accordingly.

## **Cell 2: Create schema**

```
%sql

CREATE SCHEMA IF NOT EXISTS demo_catalog.analytics;
```

### **Explanation**

The schema will contain our external volumes and Bronze tables.

## **Cell 3: Create the external volume**

```
%sql

CREATE EXTERNAL VOLUME IF NOT EXISTS
demo_catalog.analytics.raw_landing
LOCATION 's3://dbx-raw-landing-123456789012/landing/'
COMMENT 'Raw data landing zone in Amazon S3';
```

&#x20;Copy SQL with your bucket name

### **Explanation**

This creates a Unity Catalog volume referencing the S3 landing prefix. It does not copy existing raw data into a different storage location.

## **Cell 4: Verify external volume**

```
%sql

DESCRIBE VOLUME demo_catalog.analytics.raw_landing;
```

### **Expected output (simplified)**

| Field            | Value                                      |
| ---------------- | ------------------------------------------ |
| catalog          | demo_catalog                               |
| schema           | analytics                                  |
| name             | raw_landing                                |
| volume_type      | EXTERNAL                                   |
| storage_location | s3://dbx-raw-landing-123456789012/landing/ |

This confirms that the volume references your AWS S3 bucket.

## **Cell 5: Configure notebook variables**

```
catalog = "demo_catalog"schema = "analytics"volume = "raw_landing"base_path = f"/Volumes/{catalog}/{schema}/{volume}"orders_path = f"{base_path}/ecommerce/orders"customers_path = f"{base_path}/ecommerce/customers"print("Base path:", base_path)print("Orders path:", orders_path)print("Customers path:", customers_path)
```

### **Expected output**

```
Base path: /Volumes/demo_catalog/analytics/raw_landing

Orders path:
/Volumes/demo_catalog/analytics/raw_landing/ecommerce/orders

Customers path:
/Volumes/demo_catalog/analytics/raw_landing/ecommerce/customers
```

Notice that we are not providing AWS access keys or secret keys anywhere in the notebook.

## **Cell 6: Test connectivity**

```
display(dbutils.fs.ls(base_path))
```

### **Expected output**

If no objects exist in the volume yet:

```
No rows returned
```

Otherwise, existing files and directories are displayed.

Successful execution indicates that Databricks can list the files through the Unity Catalog volume.

## **Cell 7: Create landing directories**

```
dbutils.fs.mkdirs(orders_path)dbutils.fs.mkdirs(customers_path)display(dbutils.fs.ls(f"{base_path}/ecommerce"))
```

### **Expected output**

| name       | size |
| ---------- | ---- |
| customers/ | 0    |
| orders/    | 0    |

These directories correspond to S3 prefixes.

# **Part 8: Landing raw JSON files in AWS S3**

## **Cell 8: Simulate source system data**

Imagine that the following data is returned by a REST API from an e-commerce application.

```
orders = [    {        "order_id": 1001,        "customer_id": 101,        "product": "Laptop",        "quantity": 1,        "amount": 65000,        "order_date": "2026-12-07"    },    {        "order_id": 1002,        "customer_id": 102,        "product": "Mobile",        "quantity": 2,        "amount": 40000,        "order_date": "2026-12-07"    },    {        "order_id": 1003,        "customer_id": 103,        "product": "Keyboard",        "quantity": 3,        "amount": 4500,        "order_date": "2026-12-07"    },    {        "order_id": 1004,        "customer_id": 101,        "product": "Monitor",
```

### **Expected output**

```
Records extracted: 5
```

No business transformation has been applied.

## **Cell 9: Convert data into raw JSON Lines**

```
import jsonraw_json = "\n".join(    json.dumps(order)    for order in orders) + "\n"print(raw_json)
```

### **Expected output**

```
{"order_id": 1001, "customer_id": 101, "product": "Laptop", "quantity": 1, "amount": 65000, "order_date": "2026-12-07"}
{"order_id": 1002, "customer_id": 102, "product": "Mobile", "quantity": 2, "amount": 40000, "order_date": "2026-12-07"}
{"order_id": 1003, "customer_id": 103, "product": "Keyboard", "quantity": 3, "amount": 4500, "order_date": "2026-12-07"}
{"order_id": 1004, "customer_id": 101, "product": "Monitor", "quantity": 1, "amount": 18000, "order_date": "2026-12-07"}
{"order_id": 1005, "customer_id": 104, "product": "Mouse", "quantity": 2, "amount": 2400, "order_date": "2026-12-07"}
```

This is JSON Lines format, where every line represents a separate JSON object.

Spark can read this format directly.

In a real API ingestion pipeline, if exact preservation of the source payload is required, store the original response bytes separately rather than reserializing the response.

## **Cell 10: Land raw JSON file into AWS S3**

```
batch1_path = f"{orders_path}/batch_001"dbutils.fs.mkdirs(batch1_path)raw_file = f"{batch1_path}/orders_batch_001.json"dbutils.fs.put(    raw_file,    raw_json,    overwrite=False)print("Raw file successfully landed at:")print(raw_file)
```

### **Expected output**

```
Wrote ... bytes.

Raw file successfully landed at:

/Volumes/demo_catalog/analytics/raw_landing/
ecommerce/orders/batch_001/orders_batch_001.json
```

### **What happens internally?**

**Python**

JSON Lines

**Unity Catalog**

Authentication

**AWS S3**

Raw file

The data is physically written into your AWS S3 bucket through the external volume.

`overwrite=False` prevents accidental overwrites during normal reruns of this lab cell. If the file already exists, the write should fail rather than replace the previous batch. It is not a substitute for a production-grade immutability or concurrency control policy.

## **Cell 11: Verify files from Databricks**

```
display(dbutils.fs.ls(batch1_path))
```

### **Expected output**

| name                  | size               |
| --------------------- | ------------------ |
| orders_batch_001.json | File size in bytes |

## **Cell 12: Verify files in AWS S3**

Open the [AWS S3 console](https://s3.console.aws.amazon.com/s3/home?utm_source=chatgpt.com).

Navigate to:

```
dbx-raw-landing-123456789012
  → landing
    → ecommerce
      → orders
        → batch_001
          → orders_batch_001.json
```

**dbx-raw-landing-123456789012**

landing / ecommerce / orders / batch_001 /

**orders_batch_001.json**

JSON object · S3 Standard

Expected S3 object listing after a successful notebook write.

You should be able to download or view the object using your authorized AWS identity.

This proves that the external volume is actually connected to your AWS bucket.

# **Part 9: Reading raw S3 files using PySpark**

## **Cell 13: Read JSON with automatic schema inference**

```
raw_df = spark.read.json(raw_file)display(raw_df)
```

### **Expected output**

| order_id | customer_id | product  | quantity | amount | order_date |
| -------- | ----------- | -------- | -------- | ------ | ---------- |
| 1001     | 101         | Laptop   | 1        | 65000  | 2026-12-07 |
| 1002     | 102         | Mobile   | 2        | 40000  | 2026-12-07 |
| 1003     | 103         | Keyboard | 3        | 4500   | 2026-12-07 |
| 1004     | 101         | Monitor  | 1        | 18000  | 2026-12-07 |
| 1005     | 104         | Mouse    | 2        | 2400   | 2026-12-07 |

Spark converts the JSON records into a DataFrame.

Column and row ordering may differ unless explicitly selected and sorted.

## **Cell 14: Inspect inferred schema**

```
raw_df.printSchema()
```

### **Expected output**

```
root
 |-- amount: long (nullable = true)
 |-- customer_id: long (nullable = true)
 |-- order_date: string (nullable = true)
 |-- order_id: long (nullable = true)
 |-- product: string (nullable = true)
 |-- quantity: long (nullable = true)
```

Spark has inferred the data types from the source file.

## **Cell 15: Read raw data using an explicit schema**

```
from pyspark.sql.types import (    StructType,    StructField,    LongType,    StringType)order_schema = StructType([    StructField("order_id", LongType(), True),    StructField("customer_id", LongType(), True),    StructField("product", StringType(), True),    StructField("quantity", LongType(), True),    StructField("amount", LongType(), True),    StructField("order_date", StringType(), True)])orders_df = (    spark.read    .schema(order_schema)    .json(raw_file))display(orders_df)
```

### **Advantages of explicit schema**

- Predictable column types.
- Avoid unnecessary schema inference.
- Consistency between batches.
- Better control over schema changes.
- Easier downstream data quality validation.

## **Cell 16: Add ingestion metadata**

```
from pyspark.sql.functions import (    col,    current_timestamp,    lit)bronze_df = orders_df.select(    "*",    col("_metadata.file_path").alias("source_file"),    current_timestamp().alias("ingestion_timestamp"),    lit("ecommerce_api").alias("source_system"),    lit("batch_001").alias("batch_id"))display(bronze_df)
```

### **Expected output (selected columns)**

| order_id | product  | amount | source_system | batch_id  |
| -------- | -------- | ------ | ------------- | --------- |
| 1001     | Laptop   | 65000  | ecommerce_api | batch_001 |
| 1002     | Mobile   | 40000  | ecommerce_api | batch_001 |
| 1003     | Keyboard | 4500   | ecommerce_api | batch_001 |
| 1004     | Monitor  | 18000  | ecommerce_api | batch_001 |
| 1005     | Mouse    | 2400   | ecommerce_api | batch_001 |

Additional columns contain the source file path and ingestion timestamp.

### **Why do we add metadata?**

In enterprise pipelines, we need to answer questions such as:

- Which file contains a problematic record?
- When was the file ingested?
- Which source system produced the record?
- Which extraction batch does the record belong to?
- Can the original source file be replayed?

Ingestion metadata makes troubleshooting and auditing much easier.

# **Part 10: Loading S3 raw files into Bronze Delta tables**

There are three common ingestion approaches.

| Method       | Use case                               | Incremental tracking |
| ------------ | -------------------------------------- | -------------------- |
| `spark.read` | Custom batch processing                | Manually implemented |
| `COPY INTO`  | Incremental file-based batch ingestion | Built in             |
| Auto Loader  | Scalable incremental file ingestion    | Checkpoint based     |

For the next demonstration, we will use `COPY INTO` because it requires fewer configurations and is suitable for learning incremental S3 ingestion.

## **Cell 17: Create Bronze Delta table**

```
%sql

CREATE TABLE IF NOT EXISTS
demo_catalog.analytics.bronze_orders (
    order_id BIGINT,
    customer_id BIGINT,
    product STRING,
    quantity BIGINT,
    amount BIGINT,
    order_date STRING
)
USING DELTA;
```

### **Expected output**

The table is created successfully.

Note that the Bronze table is a separate Delta table; it does not modify the original JSON files stored in S3.

## **Cell 18: Load raw files using COPY INTO**

```
%sql

COPY INTO demo_catalog.analytics.bronze_orders

FROM '/Volumes/demo_catalog/analytics/raw_landing/ecommerce/orders/batch_001/'

FILEFORMAT = JSON;
```

### **Expected output**

```
Rows inserted: 5
```

The exact operation metrics displayed depend on the Databricks version.

## **Cell 19: Verify Bronze data**

```
%sql

SELECT *
FROM demo_catalog.analytics.bronze_orders
ORDER BY order_id;
```

### **Expected output**

| order_id | customer_id | product  | quantity | amount | order_date |
| -------- | ----------- | -------- | -------- | ------ | ---------- |
| 1001     | 101         | Laptop   | 1        | 65000  | 2026-12-07 |
| 1002     | 102         | Mobile   | 2        | 40000  | 2026-12-07 |
| 1003     | 103         | Keyboard | 3        | 4500   | 2026-12-07 |
| 1004     | 101         | Monitor  | 1        | 18000  | 2026-12-07 |
| 1005     | 104         | Mouse    | 2        | 2400   | 2026-12-07 |

## **Cell 20: Execute COPY INTO again**

```
%sql

COPY INTO demo_catalog.analytics.bronze_orders

FROM '/Volumes/demo_catalog/analytics/raw_landing/ecommerce/orders/batch_001/'

FILEFORMAT = JSON;
```

### **Expected output**

```
New rows inserted: 0
```

Verify:

```
%sql

SELECT COUNT(*) AS total_records
FROM demo_catalog.analytics.bronze_orders;
```

### **Expected output**

| total_records |
| ------------- |
| 5             |

`COPY INTO` normally skips files already loaded into the target table.

This provides file-level idempotency. It does not automatically prevent duplicate business records appearing in different files.

# **Part 11: Simulating incremental raw file ingestion**

## **Cell 21: Generate a second batch**

```
new_orders = [    {        "order_id": 1006,        "customer_id": 105,        "product": "Headphones",        "quantity": 2,        "amount": 6000,        "order_date": "2026-12-07"    },    {        "order_id": 1007,        "customer_id": 106,        "product": "Tablet",        "quantity": 1,        "amount": 25000,        "order_date": "2026-12-07"    }]new_raw_json = "\n".join(    json.dumps(order)    for order in new_orders) + "\n"batch2_path = f"{orders_path}/batch_002"dbutils.fs.mkdirs(batch2_path)dbutils.fs.put(    f"{batch2_path}/orders_batch_002.json",    new_raw_json,
```

### **S3 structure after the second batch**

```
landing/
└── ecommerce/
    └── orders/
        ├── batch_001/
        │   └── orders_batch_001.json
        └── batch_002/
            └── orders_batch_002.json
```

## **Cell 22: Load the second batch**

```
%sql

COPY INTO demo_catalog.analytics.bronze_orders

FROM '/Volumes/demo_catalog/analytics/raw_landing/ecommerce/orders/batch_002/'

FILEFORMAT = JSON;
```

## **Cell 23: Verify incremental ingestion**

```
%sql

SELECT COUNT(*) AS total_records,
       SUM(amount) AS total_amount
FROM demo_catalog.analytics.bronze_orders;
```

### **Expected output**

| total_records | total_amount |
| ------------- | ------------ |
| 7             | 160900       |

### **Incremental ingestion results**

First batch

# **5**

Second batch

# **+2**

Bronze total

# **7**

02468Before ingestionBatch 001Batch 001 rerunBatch 002

The raw source files remain available in S3 even after ingestion into the Bronze table.

# **Part 12: Using PySpark to land CSV files in S3**

## **Cell 24: Create sample customer data**

```
customers = [    (101, "Rahul", "Delhi"),    (102, "Amit", "Mumbai"),    (103, "Priya", "Bengaluru"),    (104, "Neha", "Pune"),    (105, "Rohit", "Hyderabad"),    (106, "Anjali", "Delhi")]customers_df = spark.createDataFrame(    customers,    ["customer_id", "customer_name", "city"])display(customers_df)
```

### **Expected output**

| customer_id | customer_name | city      |
| ----------- | ------------- | --------- |
| 101         | Rahul         | Delhi     |
| 102         | Amit          | Mumbai    |
| 103         | Priya         | Bengaluru |
| 104         | Neha          | Pune      |
| 105         | Rohit         | Hyderabad |
| 106         | Anjali        | Delhi     |

## **Cell 25: Write CSV files to S3**

```
customer_batch = f"{customers_path}/batch_001"(    customers_df    .write    .mode("errorifexists")    .option("header", "true")    .csv(customer_batch))
```

### **Explanation**

Spark writes a directory containing one or more CSV part files rather than creating a single file named `customers.csv`.

## **Cell 26: Verify generated files**

```
display(dbutils.fs.ls(customer_batch))
```

### **Illustrative output**

```
part-00000-xxxxxxxx.csv
part-00001-xxxxxxxx.csv
_SUCCESS
```

The actual number of files and generated names depend on Spark execution and configuration.

## **Cell 27: Read CSV files back from S3**

```
customer_raw_df = (    spark.read    .option("header", "true")    .option("inferSchema", "true")    .csv(customer_batch))display(customer_raw_df)
```

### **Explanation**

We have successfully demonstrated both JSON and CSV landing using the same S3 connection and Unity Catalog volume.

# **Part 13: Incremental ingestion using Auto Loader**

Auto Loader is suitable when large numbers of new files arrive continuously in S3.

## **Cell 28: Create separate volume for pipeline state**

```
%sql

CREATE EXTERNAL VOLUME IF NOT EXISTS
demo_catalog.analytics.pipeline_state
LOCATION 's3://dbx-raw-landing-123456789012/pipeline-state/';
```

Replace the S3 bucket name.

Always keep checkpoints outside the source ingestion directory.

## **Cell 29: Configure Auto Loader**

```
state_path = (    "/Volumes/demo_catalog/analytics/pipeline_state"    "/orders_autoloader")checkpoint_path = f"{state_path}/checkpoint"stream_df = (    spark.readStream    .format("cloudFiles")    .option("cloudFiles.format", "json")    .option("cloudFiles.useManagedFileEvents", "false")    .schema(order_schema)    .load(orders_path))
```

We are explicitly using directory listing rather than managed file events to avoid introducing SQS and SNS configurations into this initial lab.

For production workloads, Databricks generally recommends managed file events for better scalability and lower listing costs.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



## **Cell 30: Write incremental data into a Delta table**

```
query = (    stream_df.writeStream    .format("delta")    .outputMode("append")    .option("checkpointLocation", checkpoint_path)    .trigger(availableNow=True)    .toTable(        "demo_catalog.analytics.bronze_orders_autoloader"    ))query.awaitTermination()
```

### **Explanation**

| Configuration        | Purpose                            |
| -------------------- | ---------------------------------- |
| `cloudFiles`         | Auto Loader data source            |
| `checkpointLocation` | Tracks streaming progress          |
| `availableNow=True`  | Processes available data and stops |
| `append`             | Adds incoming records              |
| `toTable()`          | Writes into a Delta table          |

## **Cell 31: Validate Auto Loader output**

```
%sql

SELECT *
FROM demo_catalog.analytics.bronze_orders_autoloader
ORDER BY order_id;
```

### **Expected result**

All seven records from both raw JSON batches should be present in the Auto Loader target table on its first successful run.

Run Cell 30 again using the same checkpoint.

```
%sql

SELECT COUNT(*) AS total_records
FROM demo_catalog.analytics.bronze_orders_autoloader;
```

Expected output:

| total_records |
| ------------- |
| 7             |

The checkpoint allows Auto Loader to track previously processed input files.

# **Part 14: Unity Catalog access permissions**

In enterprise environments, users should not all be storage administrators.

An administrator creates the IAM role, storage credential, external location and volume. Data engineers then receive appropriate Unity Catalog permissions.

## **Grant permission to create an external volume**

```
GRANT CREATE EXTERNAL VOLUME
ON EXTERNAL LOCATION raw_s3_location
TO `data_engineers`;
```

## **Grant permission to access the catalog and schema**

```
GRANT USE CATALOG
ON CATALOG demo_catalog
TO `data_engineers`;
```

```
GRANT USE SCHEMA, CREATE VOLUME, CREATE TABLE
ON SCHEMA demo_catalog.analytics
TO `data_engineers`;
```

## **Grant permission to read and write volume files**

```
GRANT READ VOLUME, WRITE VOLUME
ON VOLUME demo_catalog.analytics.raw_landing
TO `data_engineers`;
```

The `data_engineers` group must already exist, or you must replace it with an actual user or group.

| Role                       | Recommended access                         |
| -------------------------- | ------------------------------------------ |
| Cloud administrator        | AWS IAM and S3 configuration               |
| Databricks administrator   | Storage credentials and external locations |
| Data engineer              | Read/write volume and table creation       |
| Data analyst               | SELECT on approved tables                  |
| Auditor                    | Read-only access to approved raw data      |
| Pipeline service principal | Minimum permissions needed for ingestion   |

Volume access also requires the relevant parent catalog and schema privileges.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



# **Part 15: Enterprise raw landing zone design**

## **18. Production architecture**

## **19. Manifest-based validation**

A manifest file contains information about the files produced by an extraction batch.

Example:

```
{
    "batch_id": "batch_001",
    "source_system": "ecommerce_api",
    "entity": "orders",
    "extraction_date": "2026-12-07",
    "expected_file_count": 1,
    "expected_record_count": 5,
    "files": [
        "orders_batch_001.json"
    ],
    "status": "COMPLETE"
}
```

Before promoting the data into the Bronze layer, the ingestion framework can validate the file count, record count and checksum.

### **Practical example**

```
expected_count = 5actual_count = (    spark.read    .schema(order_schema)    .json(raw_file)    .count())if actual_count == expected_count:    print("Validation successful")    print("Data is ready for ingestion")else:    raise ValueError(        f"Record count mismatch. "        f"Expected={expected_count}, "        f"Actual={actual_count}"    )
```

### **Expected output**

```
Validation successful
Data is ready for ingestion
```

In production, publish the completion manifest only after all expected objects have been successfully written.

## **20. Choosing the correct raw file format**

| Format     | Advantages                       | Suitable for               |
| ---------- | -------------------------------- | -------------------------- |
| CSV        | Simple, widely supported         | Enterprise exports         |
| JSON       | Flexible, nested structures      | REST APIs                  |
| JSON Lines | Easy distributed processing      | Logs and API records       |
| Parquet    | Compressed, columnar, typed      | Large analytical extracts  |
| Avro       | Schema-aware row-based format    | Event ingestion            |
| XML        | Supports hierarchical structures | SAP and legacy systems     |
| Binary     | Preserves original content       | Images, PDFs and documents |

Generally, preserve the format received from the source unless conversion is required by the ingestion contract.

# **Part 16: Production best practices**

## **21. Raw file immutability**

Do not overwrite or modify raw files unnecessarily.

Bad practice:

```
landing/orders/orders.json
```

The same file is overwritten every day.

Good practice:

```
landing/orders/ingest_date=2026-12-07/orders_001.json
landing/orders/ingest_date=2026-12-08/orders_001.json
landing/orders/ingest_date=2026-12-09/orders_001.json
```

For strict immutability requirements, evaluate S3 Object Lock, appropriate IAM controls and retention policies.

## **22. Separate different environments**

```
company-data-dev/
company-data-test/
company-data-prod/
```

Avoid giving development pipelines unrestricted write permissions to production raw storage.

## **23. Separate source data and pipeline state**

```
landing/           → Original source files
quarantine/        → Invalid or rejected data
manifests/         → Extraction metadata
pipeline-state/    → Auto Loader checkpoints
```

Do not store checkpoints in the directories monitored for new source files.

## **24. Retention and S3 lifecycle management**

An illustrative storage lifecycle policy:

1. **Day 0 – 30: S3 Standard**

   Frequently accessed raw files.
2. **Day 30 – 90: S3 Standard-IA**

   Occasionally accessed historical files.
3. **Day 90 – 365: Glacier storage class**

   Archived data for occasional recovery or auditing.
4. **After 365 days: Expiration**

   Delete only if permitted by business and regulatory retention requirements.

Select actual lifecycle transitions based on storage minimum durations, retrieval fees and replay requirements. Archive-class objects may require restoration before Databricks can process them.

## **25. Security best practices**

| Area                   | Recommended practice                                |
| ---------------------- | --------------------------------------------------- |
| Authentication         | AWS IAM role with STS                               |
| Authorization          | Unity Catalog privileges                            |
| Public access          | Keep blocked                                        |
| Encryption             | SSE-S3 or properly configured SSE-KMS               |
| Credentials            | Never hardcode AWS credentials                      |
| Auditing               | CloudTrail S3 data events and Databricks audit logs |
| Environment separation | Separate production and non-production access       |
| IAM policies           | Scope permissions to required buckets and prefixes  |
| Data protection        | Versioning or Object Lock when required             |
| PII                    | Restricted access and defined retention             |

## **26. Cost considerations**

The following AWS and Databricks operations can incur charges.

| Component          | Cost factor                                 |
| ------------------ | ------------------------------------------- |
| S3 storage         | Amount of data stored                       |
| PUT requests       | Number of uploaded files                    |
| GET requests       | Number of file reads                        |
| LIST requests      | File discovery operations                   |
| Data transfer      | Cross-region or eligible outbound transfers |
| SQS/SNS            | File-event notifications                    |
| Databricks compute | Processing duration and resources           |
| KMS                | Encryption key operations                   |
| CloudTrail         | Data event logging                          |

Avoid creating millions of extremely small files when the upstream ingestion system can safely produce appropriately sized batches.

# **Part 17: Interview questions and answers**

| Question                                           | Answer                                                                                                          |
| -------------------------------------------------- | --------------------------------------------------------------------------------------------------------------- |
| Why land raw files in S3 before processing?        | Replayability, auditing, decoupling and fault tolerance.                                                        |
| Is the raw landing zone the same as Bronze?        | Not necessarily. The landing zone preserves source files, while Bronze commonly stores queryable Delta records. |
| What is a storage credential?                      | A Unity Catalog object representing access to external cloud storage.                                           |
| What is an external location?                      | An association between a cloud storage path and a storage credential.                                           |
| What is an external volume?                        | A Unity Catalog object providing governed file access to an externally managed storage path.                    |
| Why use an External ID?                            | To help protect cross-account role assumption against confused-deputy risks.                                    |
| Why is self-assumption required?                   | It is required by Databricks for the IAM role backing this type of storage credential.                          |
| Do we need AWS access keys in notebooks?           | No, not when using the configured Unity Catalog integration.                                                    |
| Should S3 be public?                               | No. IAM-based access works with private buckets.                                                                |
| Can Databricks detect newly arriving files?        | Yes, using Auto Loader or incremental COPY INTO.                                                                |
| Does COPY INTO remove duplicate business records?  | No. It tracks previously loaded files, not business-level uniqueness.                                           |
| What happens if a Bronze ingestion pipeline fails? | The raw files remain available for replay, subject to retention.                                                |

# **Part 18: Final configuration checklist**

Use this interactive checklist while completing your AWS and Databricks integration.

## **Setup verification checklist**

## **0/20**

S3 bucket created with a unique name

S3 ACLs disabled

Block public access enabled

SSE-S3 encryption configured

IAM role created using Custom trust policy

S3 permissions policy created

Permissions policy attached to the role

IAM Role ARN copied into Databricks

Storage credential created

Actual External ID copied from Databricks

Final trust policy updated

IAM role added to its own trust policy

Self-assumption permission configured

Storage credential validation passed

External location created manually

Core S3 connection tests passed

External volume created

JSON file successfully written to S3

JSON object visible in AWS console

Bronze Delta table ingestion verified

Reset checklist

## **Official documentation references**

| Documentation                               | Link                                                                                                                                                                            |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Databricks manual S3 setup — most important | [Create storage credential and external location](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual?utm_source=chatgpt.com) |
| AWS S3 bucket creation                      | [Create a general purpose bucket](https://docs.aws.amazon.com/AmazonS3/latest/userguide/create-bucket-overview.html?utm_source=chatgpt.com)                                     |
| Databricks cloud storage governance         | [Unity Catalog cloud storage](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/?utm_source=chatgpt.com)                                                   |
| External volumes                            | [Create and manage volumes](https://docs.databricks.com/aws/en/volumes/utility-commands?utm_source=chatgpt.com)                                                                 |
| Auto Loader                                 | [Auto Loader documentation](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/?utm_source=chatgpt.com)                                              |
| COPY INTO                                   | [Configure ingestion access](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/copy-into/configure-data-access?utm_source=chatgpt.com)                          |
| Free Edition restrictions                   | [Databricks Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations?utm_source=chatgpt.com)                                       |

## **Final recommendation**

For your Databricks training, use the following architecture consistently:

AWS S3 bucket

AWS IAM role + Trust policy

Unity Catalog storage credential

External location

External volume

PySpark / COPY INTO / Auto Loader

Bronze Delta table

**For resolving your previous authentication issue, pay particular attention to Steps 2, 3, 5, 6 and 7.** The correct Databricks principal, actual External ID, self-assuming trust policy and STS permission are critical.

**Verification and limitations:** I verified the configuration against the current official AWS and Databricks documentation, but I have not executed these commands in your actual AWS account or Databricks workspace. The displayed outputs are expected lab results, and the console illustrations are schematic representations rather than live screenshots. I deliberately selected standard commercial AWS, same-account IAM and S3 resources, SSE-S3 encryption, manual provisioning and directory-listing ingestion to minimize setup dependencies. Existing organization policies, workspace restrictions or networking configurations may require additional changes.
