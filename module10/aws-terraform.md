# **Module 10: Cloud Infrastructure – AWS & Terraform for Databricks**

**Level:** Beginner to Advanced\
**Target audience:** Data Engineers, Databricks Developers, Cloud Engineers and working IT professionals\
**Suggested training duration:** 10–14 hours, including practical labs

This module focuses on how enterprise-grade Databricks infrastructure is designed, provisioned, secured, automated and maintained on AWS.

Rather than learning AWS services independently, we will understand how each service contributes to building a production-ready Databricks Lakehouse platform.

The module follows AWS, Databricks and HashiCorp documentation, including modern Unity Catalog integration and Terraform remote state management practices.

## **Learning objectives**

By the end of this module, students should be able to:

- Understand AWS infrastructure supporting Databricks.
- Design secure and scalable cloud-based data platforms.
- Configure S3, IAM, VPC, KMS and Secrets Manager.
- Understand cross-account access between Databricks and AWS.
- Provision cloud infrastructure using Terraform.
- Automate Databricks workspace and Unity Catalog setup.
- Manage development, staging and production environments.
- Implement reusable Terraform modules and remote state management.
- Design cost-efficient, secure and disaster-resilient data platforms.

# **Part 1: AWS infrastructure for Databricks**

## **1. AWS core services overview for data platforms**

### **1.1 What is AWS?**

Amazon Web Services (AWS) is a cloud computing platform that provides on-demand infrastructure and managed services, including compute, storage, networking, databases, security and analytics.

Instead of purchasing physical servers and storage systems, organizations provision these resources as required.

Databricks uses AWS infrastructure to store, process, secure and govern enterprise data.

### **1.2 Traditional data platform vs cloud data platform**

| Feature           | Traditional on-premises      | AWS cloud platform        |
| ----------------- | ---------------------------- | ------------------------- |
| Infrastructure    | Physical servers             | On-demand resources       |
| Storage           | Fixed-capacity disks         | Scalable object storage   |
| Scaling           | Manual hardware upgrades     | Elastic scaling           |
| Provisioning      | Days or weeks                | Minutes in many cases     |
| Maintenance       | Internal IT teams            | Shared responsibility     |
| Cost model        | Capital expenditure          | Usage-based expenditure   |
| Disaster recovery | Secondary data centre        | Multi-region architecture |
| Automation        | Scripts and manual processes | Terraform and cloud APIs  |

### **1.3 AWS and Databricks enterprise architecture**

End-to-end AWS and Databricks enterprise data platform.

### **1.4 Important AWS services for data engineering**

[Aws Redshift Logo PNG, AI, EPS, CDR, PDF, SVG - iconLogoVector](https://images.openai.com/static-rsc-4/hp3NkBEBiqvT1G9RjPynWRt2fUzqaH6VX7mR60MXSGB3sIcw-a5FKTzJBXk61Fd7b_gb2H3IVH_hcB-na6sEOq3Bs779Wqyik-8QJdmejbcPVhueSsYbt-O1NEqOLiND7Byw0Sgcl8sXOm93d7B07EmIniJnbmrVRuqhKTLtwRA?purpose=inline)

**Amazon S3 – Object storage**

Stores raw files, Delta tables, streaming checkpoints, archived datasets and other data lake assets.

[Amazon EC2 | Integrations | Opal Security](https://images.openai.com/static-rsc-4/HSk8YHPa6JA14sHlG7c1BIR-AlCKhBxVeJuwjDBuKFv0wCszN1hDGDjwq-Txab19tCqxYoocuiFOhFq8Yhd9R6oP21ruzP6QYOSMHqySIYkoYsG7EC9Pr3DNr6lmz8_MQY4secqbsHxSJ4GQEmd1TqjS70vkl5h_qgmZI58BL4I?purpose=inline)

**Amazon EC2 – Compute**

Provides virtual machines used by classic Databricks compute for Spark drivers and workers.

[Cost & Usage Governance with IAM :: INTRODUCTION TO AMAZON EC2.](https://images.openai.com/static-rsc-4/ESRXSaugCnboWRxnZjtY-kYyCqP-3cdZHqZelQIm-xDDt35F1einX84YCLOOEOuo0eqpi__LrhVZHtBcSogo5VG1Oyo5LIqKqgZVMS-b24fEztce_KxWHQyPjoIQwABDmLf8C9-sMFleZa0PbDbfo-GNyurTHTvVFOuI26pGLxQ?purpose=inline)

**AWS IAM – Identity and access management**

Defines who or what can access AWS resources and which operations are permitted.

[AWS VPC blue icon | Free SVG](https://images.openai.com/static-rsc-4/kOye6AgVe0dplBUAwhw3jxUIRS7sKephp67f7mL8b5C5szruzr_MIJhWEN8OtLJ1TU9ziAejYbfSd_4Tn7JI2ig2l2OFrveB7JVU7149Ll3m7g-SVzog5MGGxKOT8jrMaAfe-vGSs14Q2StQPliaVDkSQr-6zniYC77n7HeHOTk?purpose=inline)

**Amazon VPC – Networking**

Provides an isolated virtual network for classic Databricks compute, private subnets and network security controls.

[AWS Security Services Overview](https://images.openai.com/static-rsc-4/4WmevMyp9OQBlcSuVpk5YPWPBOiAefbAXcH0PMMj6w6TZoRQrsXSFvY8-zRoxrQqYVjT3wYnFm6SBIICw0FkwDvkGiRWzI7rUZGbX3dB9X2Q5xANKVkjwypldBiMA1_TI9QVKZ1z5SDdk5Cb403nKBaU1DbHJaY2U6h_38QvAuk?purpose=inline)

**AWS KMS – Encryption key management**

Manages cryptographic keys for protecting stored data.

[Cloud Icons | AWS Secrets Manager](https://images.openai.com/static-rsc-4/vG2uvOVKx4VSz2aZ-xOL1Cs_o81UfMbza3CXplJ8ksXHPGZTdIrl-so-YulKWsXX0eOIm7bL_NuQ2TLxPPj5TvtxxsBUKj7zUYKiBSBY9-F2Vu5osBX1nKfnHcO9Mm3OghWJ6X9INY1_mIrAoaMmKxBbjZ6nmnwDz2atSaRao7c?purpose=inline)

**AWS Secrets Manager – Credential storage**

Securely stores passwords, API keys and database credentials.

Other important services include:

| AWS service         | Data platform use case                        |
| ------------------- | --------------------------------------------- |
| AWS STS             | Temporary AWS credentials                     |
| Amazon RDS / Aurora | Relational source databases                   |
| Amazon DynamoDB     | NoSQL source systems and application metadata |
| Amazon Kinesis      | Real-time streaming ingestion                 |
| Amazon MSK          | Managed Apache Kafka                          |
| AWS Lambda          | Event-driven processing                       |
| Amazon SQS          | Message queuing and file event architectures  |
| Amazon SNS          | Event notifications                           |
| AWS Glue            | ETL and data catalog capabilities             |
| Amazon CloudWatch   | Infrastructure logs, alarms and monitoring    |
| AWS CloudTrail      | Auditing AWS API activity                     |
| AWS Budgets         | Cost monitoring and budget alerts             |
| AWS Organizations   | Multi-account governance                      |
| AWS PrivateLink     | Private connectivity to supported services    |

### **1.5 Databricks control plane vs compute plane**

This is an important architectural concept for cloud infrastructure engineers.

Conceptual architecture showing classic and serverless compute deployment models.

| Component                 | Control plane                          | Classic compute plane                     | Serverless compute plane       |
| ------------------------- | -------------------------------------- | ----------------------------------------- | ------------------------------ |
| Managed by                | Databricks                             | Databricks on customer AWS infrastructure | Databricks                     |
| Location                  | Databricks environment                 | Customer AWS account                      | Databricks-managed AWS account |
| Main responsibility       | Workspace management and orchestration | Data processing                           | Managed data processing        |
| Customer VPC management   | No                                     | Applicable                                | Not directly                   |
| EC2 management            | No                                     | Applicable                                | Abstracted                     |
| Infrastructure complexity | Low for customer                       | Higher                                    | Lower                          |

Classic workspace infrastructure and serverless workspace infrastructure have different provisioning requirements. Newer serverless workspace models can also use Databricks-managed default storage.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



**Trainer example:** When a user executes a PySpark notebook, the control plane coordinates execution, the compute plane processes the data, and the underlying storage holds the actual dataset.

## **2. Amazon S3: Buckets, storage classes and lifecycle policies**

### **2.1 What is Amazon S3?**

Amazon Simple Storage Service (S3) is an object storage service designed to store and retrieve large amounts of unstructured and structured data.

S3 is commonly used as the physical storage layer of a Databricks Lakehouse.

Unlike a traditional relational database, S3 stores data as objects rather than rows and columns.

### **2.2 S3 terminology**

| Terminology | Description                                      | Example                                |
| ----------- | ------------------------------------------------ | -------------------------------------- |
| Bucket      | Container for objects                            | `enterprise-datalake-dev`              |
| Object      | File and associated metadata                     | `orders.json`                          |
| Object key  | Complete identifier of an object within a bucket | `raw/orders/orders.json`               |
| Prefix      | Logical grouping of objects                      | `raw/orders/`                          |
| Region      | AWS geographical region                          | `ap-south-1`                           |
| Version ID  | Identifier of an object version                  | Generated by S3                        |
| ARN         | Amazon Resource Name                             | `arn:aws:s3:::enterprise-datalake-dev` |

S3 prefixes look like directories, but general-purpose S3 buckets use an object-based storage model.

### **2.3 S3 architecture in Databricks**

Logical storage layout. Production environments can use separate buckets rather than a single bucket with prefixes.

Example storage paths:

```
s3://enterprise-datalake-dev/
    raw/
        orders/
        customers/
        products/
    bronze/
        orders/
    silver/
        orders/
    gold/
        daily_sales/
    checkpoints/
    archive/
```

For Unity Catalog managed tables, Databricks manages the physical directory structure. The above layout is particularly useful when designing external storage and ingestion paths.

### **2.4 S3 storage classes**

S3 provides different storage classes depending on how frequently data is accessed and how quickly it needs to be retrieved.

Storage classes by typical access pattern

S3 Standard

Frequently accessed data

S3 Intelligent-Tiering

Changing or unpredictable access

S3 Standard-IA

Infrequently accessed data

S3 Glacier Instant Retrieval

Rare access, immediate retrieval

S3 Glacier Flexible Retrieval

Archived data, restore required

S3 Glacier Deep Archive

Long-term archival

Illustrative access-frequency scale, not actual pricing.

| Storage class              | Retrieval              | Databricks use case                     |
| -------------------------- | ---------------------- | --------------------------------------- |
| Standard                   | Milliseconds           | Active Delta tables and raw ingestion   |
| Intelligent-Tiering        | Depends on access tier | Unpredictable access patterns           |
| Standard-IA                | Milliseconds           | Infrequently accessed historical files  |
| One Zone-IA                | Milliseconds           | Re-creatable secondary data             |
| Glacier Instant Retrieval  | Milliseconds           | Rarely accessed archive                 |
| Glacier Flexible Retrieval | Minutes to hours       | Historical backups                      |
| Glacier Deep Archive       | Hours                  | Long-term compliance records            |
| Express One Zone           | Very low latency       | Specialized latency-sensitive workloads |

Different classes have different retrieval charges, durability characteristics and minimum storage durations.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

Amazon Simple Storage Service+1



### **2.5 S3 lifecycle policies**

A lifecycle policy automatically transitions or expires eligible objects according to configured rules.

Consider an e-commerce organization that generates 100 GB of raw transaction files every day.

Example lifecycle for raw files that are no longer required by active processing.

### **2.6 Practical lab: Create an S3 bucket using AWS Console**

**Step 1:** Open AWS Console → S3 → Create bucket.

**Step 2:** Configure the following:

| Configuration       | Value                                |
| ------------------- | ------------------------------------ |
| Bucket type         | General purpose                      |
| Bucket name         | `databricks-training-your-unique-id` |
| Region              | Same region as Databricks workspace  |
| Object ownership    | Bucket owner enforced                |
| Block public access | Enable all settings                  |
| Bucket versioning   | Enable                               |
| Default encryption  | SSE-S3 or SSE-KMS                    |
| Environment tag     | `dev`                                |
| Project tag         | `databricks-training`                |

**Step 3:** Create the bucket.

**Step 4:** Create prefixes such as `raw/`, `archive/` and `external/`.

[Accelerating the transformation of supply chain data from legacy systems into AWS Supply Chain | Amazon Supply Chain and Logistics](https://images.openai.com/static-rsc-4/AwZ_fM-aI54DXJJPc5LXEX0iMew7JWxJivmlYQldv6TMAuyVZrPOSVfdwuyAl8n9xIcPwue_kOOrWrQsGirvVuFXh4_lPBsdAGMvDsd7Q9NeSIQkiaGbb3heulB-JXsiVN6xI_hZ1j5k4yi89aC4GX7dUhIR27O85fo6ss1mA6E?purpose=inline)

[QA Learning Platform](https://images.openai.com/static-rsc-4/pBL3i223T611NhCkZreQ_XAC-zZutZ5U_-GKptJrOVVsgJXBoEncO3vbwKYyzOtCD5bchgWb2O52m_h0vXjIHgCyWOF3u4LHzKpziZNapxytZLQdzvrrgkZw7yZO3wyBH0wNlYpmAnsxkEmy-zBnaOHXxHP5kHsssMSBHBCt2Ok?purpose=inline)

[Implement an S3 Lifecycle Policy - DEV Community](https://images.openai.com/static-rsc-4/tovJgU51nNd2j__r6c6kuGUhW60Xk4mlggPIkVmFXoB3kCgkwuuGfQBZaaBurjnXzH0WU_lTvd-pB8XW-XtbBOVQsPvklZ8N2iGzLSD7W9P5GJ1A8smwCAq-EmLWte4Cdg1heWl5oGHvG_4Eyn9Kd1sY7hNZOcuYVJbOwRGmwh8?purpose=inline)

9

### **2.7 Practical lab: Configure lifecycle management**

Navigate to:

S3 → Bucket → Management → Create lifecycle rule.

| Configuration                            | Example value               |
| ---------------------------------------- | --------------------------- |
| Rule name                                | `raw-data-retention`        |
| Prefix filter                            | `raw/`                      |
| Transition to Standard-IA                | After 30 days               |
| Transition to Glacier Flexible Retrieval | After 90 days               |
| Current object expiration                | After 365 days, if approved |
| Incomplete multipart uploads             | Abort after 7 days          |

Lifecycle rules can also manage noncurrent object versions separately.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

Amazon Simple Storage Service



**Important Databricks production consideration:** Never apply generic expiration or archival rules to active Delta table directories, `_delta_log`, streaming checkpoints or Unity Catalog managed storage.

Deleting underlying objects directly from S3 can corrupt Delta tables. Use Delta Lake retention mechanisms, such as `VACUUM`, for removing obsolete Delta data files.

## **3. AWS IAM: Roles, policies and least privilege**

### **3.1 What is IAM?**

AWS Identity and Access Management controls authentication and authorization for AWS resources.

It answers three questions:

1. Who is requesting access?
2. Which resource is being accessed?
3. Which operation is permitted?

For example, Databricks might need permission to read objects from an S3 bucket without receiving permission to delete those objects.

### **3.2 IAM components**

| Component              | Description                                                 |
| ---------------------- | ----------------------------------------------------------- |
| IAM user               | Identity that can have persistent credentials               |
| IAM group              | Collection of IAM users                                     |
| IAM role               | Assumable identity commonly used with temporary credentials |
| IAM policy             | JSON document defining permissions                          |
| Trust policy           | Defines who can assume an IAM role                          |
| AWS STS                | Issues temporary security credentials                       |
| Permissions boundary   | Limits maximum identity-based permissions                   |
| Service Control Policy | Organization-level permissions guardrail                    |

### **3.3 IAM user vs IAM role**

| IAM user                                         | IAM role                             |
| ------------------------------------------------ | ------------------------------------ |
| Persistent identity                              | Assumable identity                   |
| Can have long-lived access keys                  | Normally uses temporary credentials  |
| Can represent a person or application            | Can represent services and workloads |
| Keys may require manual rotation                 | Sessions expire automatically        |
| Not preferred for modern workload authentication | Preferred for Databricks AWS access  |

### **3.4 How Databricks accesses S3 through IAM**

This architecture eliminates the need to hardcode AWS access keys into PySpark notebooks.

### **3.5 IAM policy structure**

```
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::enterprise-datalake-dev/raw/*"
    }
  ]
}
```

| Element   | Meaning                                           |
| --------- | ------------------------------------------------- |
| Version   | IAM policy language version                       |
| Statement | Collection of permission statements               |
| Effect    | Allow or Deny                                     |
| Action    | AWS API operations                                |
| Resource  | Resource ARN                                      |
| Condition | Optional conditions controlling access            |
| Principal | Identity to which a resource-based policy applies |

### **3.6 Least-privilege principle**

Least privilege means granting only the permissions necessary to perform a specific task.

Suppose the ingestion team needs to read raw order data.

A bad policy would grant:

```
{
  "Effect": "Allow",
  "Action": "s3:*",
  "Resource": "*"
}
```

This is excessively broad because it permits all S3 actions against all applicable resources.

A better read-only permissions policy is:

```
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ListRawPrefix",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::enterprise-datalake-dev",
      "Condition": {
        "StringLike": {
          "s3:prefix": ["raw", "raw/*"]
        }
      }
    },
    {
      "Sid": "ReadRawObjects",
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::enterprise-datalake-dev/raw/*"
    }
  ]
}
```

This illustrates scoped S3 access. It is not, by itself, a complete Unity Catalog storage credential permissions policy.

### **3.7 IAM trust policy vs permissions policy**

This distinction is particularly important when connecting Databricks to AWS.

| Trust policy               | Permissions policy                               |
| -------------------------- | ------------------------------------------------ |
| Who can assume the role?   | What can the assumed role do?                    |
| Defines trusted principals | Defines permitted AWS actions                    |
| Uses `sts:AssumeRole`      | Uses actions such as `s3:GetObject`              |
| Contains Principal         | Identity-based policies do not contain Principal |

### **3.8 Unity Catalog role self-assumption**

Databricks requires IAM roles used for Unity Catalog S3 storage credentials to be configured for self-assumption. The trust relationship must also use the appropriate external ID.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



Example final trust relationship for standard commercial AWS:

```
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": [
          "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL",
          "arn:aws:iam::<YOUR-AWS-ACCOUNT-ID>:role/DatabricksRawS3Role"
        ]
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "<STORAGE-CREDENTIAL-EXTERNAL-ID>"
        }
      }
    }
  ]
}
```

The corresponding role permissions must include self-assumption:

```
{
  "Sid": "SelfAssumeRole",
  "Effect": "Allow",
  "Action": "sts:AssumeRole",
  "Resource": "arn:aws:iam::<YOUR-AWS-ACCOUNT-ID>:role/DatabricksRawS3Role"
}
```

**Important:** The resource in the self-assumption permissions statement must be the IAM role ARN, not an S3 bucket ARN.

### **3.9 Manual integration sequence**

1. &#x20;Create an S3 bucket with public access blocked.
2. &#x20;Create an IAM role using the Databricks trust principal and temporary external ID.
3. &#x20;Attach the required S3 permissions and self-assumption permissions.
4. &#x20;Create a Unity Catalog storage credential using the role ARN.
5. &#x20;Retrieve the generated external ID from Databricks.
6. &#x20;Update the AWS trust relationship to include the actual external ID and the role itself.
7. &#x20;Validate the storage credential and create an external location.
8. &#x20;Grant appropriate Unity Catalog privileges to users or groups.

### **3.10 Common IAM errors**

| Error                        | Possible cause                           | Resolution                                    |
| ---------------------------- | ---------------------------------------- | --------------------------------------------- |
| Assume Role failed           | Incorrect trust principal                | Verify Databricks master role ARN             |
| Self Assume Role failed      | Role does not trust itself               | Update trust and permissions policies         |
| External ID condition failed | Incorrect external ID                    | Copy the correct credential external ID       |
| S3 AccessDenied              | Missing bucket or object permissions     | Review effective IAM and bucket policies      |
| KMS AccessDenied             | Missing KMS authorization                | Review key policy and role permissions        |
| UC PERMISSION_DENIED         | Missing Unity Catalog grants             | Grant appropriate data privileges             |
| Invalid principal            | Role ARN is wrong or role does not exist | Create the role before configuring self-trust |

This is one of the most important troubleshooting areas when configuring Databricks external storage.

## **4. VPC and network isolation basics**

### **4.1 What is a VPC?**

Amazon Virtual Private Cloud is a logically isolated network inside AWS where you can deploy resources such as EC2 instances, databases and network endpoints.

For classic Databricks compute, the VPC hosts compute resources and controls their network connectivity.

### **4.2 VPC components**

| Component         | Purpose                                              |
| ----------------- | ---------------------------------------------------- |
| CIDR block        | Defines the network IP address range                 |
| Subnet            | Subdivision of the VPC network                       |
| Availability Zone | Isolated infrastructure location within a region     |
| Public subnet     | Subnet with a route to an internet gateway           |
| Private subnet    | Subnet without a direct route to an internet gateway |
| Route table       | Controls network traffic routing                     |
| Internet gateway  | Internet connectivity for eligible VPC resources     |
| NAT gateway       | Outbound internet connectivity for private resources |
| Security group    | Stateful network firewall                            |
| Network ACL       | Stateless subnet-level firewall                      |
| VPC endpoint      | Private access to supported AWS services             |
| PrivateLink       | Private service connectivity                         |

### **4.3 Databricks VPC architecture**

Illustrative multi-AZ classic compute architecture. Control-plane connectivity can use approved public or private connectivity designs.

### **4.4 Public vs private subnets**

Example VPC configuration:

| Resource         | CIDR range     |
| ---------------- | -------------- |
| VPC              | `10.0.0.0/16`  |
| Public subnet A  | `10.0.1.0/24`  |
| Public subnet B  | `10.0.2.0/24`  |
| Private subnet A | `10.0.10.0/24` |
| Private subnet B | `10.0.20.0/24` |

The public subnets can host NAT gateways, while Spark compute instances run in private subnets.

For large Spark deployments, plan subnet IP capacity according to Databricks networking requirements and expected cluster sizes.

### **4.5 Security groups vs network ACLs**

| Feature        | Security group                                  | Network ACL                  |
| -------------- | ----------------------------------------------- | ---------------------------- |
| Level          | Network interface/resource                      | Subnet                       |
| Stateful       | Yes                                             | No                           |
| Rules          | Allow rules                                     | Allow and deny rules         |
| Return traffic | Automatically permitted for allowed connections | Explicit rules required      |
| Typical use    | Control service communication                   | Additional subnet guardrails |

### **4.6 NAT gateway vs VPC endpoint**

| NAT gateway                                       | VPC endpoint                                           |
| ------------------------------------------------- | ------------------------------------------------------ |
| General outbound connectivity                     | Service-specific private connectivity                  |
| Supports internet-bound traffic                   | Avoids public internet routing for supported services  |
| Hourly and data processing charges                | Pricing depends on endpoint type                       |
| Useful for package repositories and external APIs | Useful for S3, Secrets Manager, KMS and other services |

S3 supports gateway endpoints, while services such as Secrets Manager and KMS support interface endpoints.

### **4.7 Classic vs serverless networking**

| Feature              | Classic compute                       | Serverless compute                       |
| -------------------- | ------------------------------------- | ---------------------------------------- |
| Compute VPC          | Customer AWS infrastructure           | Databricks-managed infrastructure        |
| Subnets              | Configured for classic workspace      | Managed by Databricks                    |
| Security groups      | Customer network configuration        | Databricks-managed network controls      |
| Private connectivity | VPC endpoints and PrivateLink         | Network Connectivity Configuration (NCC) |
| VPC peering          | Possible with supported architectures | Not supported directly                   |

Serverless private connectivity uses Databricks network connectivity configurations and supported private endpoints.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+2



**Production consideration:** When restricting S3 access by VPC endpoint, ensure that legitimate Unity Catalog control-plane requests are also permitted. Otherwise, credential validation and catalog operations can fail even when compute-plane connectivity works.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



## **5. AWS KMS: Encryption at rest**

### **5.1 What is AWS KMS?**

AWS Key Management Service creates and manages cryptographic keys used to protect sensitive data.

For a Databricks platform, KMS can protect:

- S3 objects and Delta data files.
- EBS volumes used by compute resources.
- Database storage.
- Secrets Manager credentials.
- Terraform state files.
- Supported Databricks customer-managed encryption configurations.

### **5.2 Encryption at rest vs encryption in transit**

| Encryption at rest                                   | Encryption in transit                 |
| ---------------------------------------------------- | ------------------------------------- |
| Protects stored data                                 | Protects moving data                  |
| S3 objects, EBS, databases                           | API and network communications        |
| Uses encryption keys                                 | Commonly uses TLS/HTTPS               |
| Protects stored information from unauthorized access | Protects against network interception |

### **5.3 S3 encryption options**

| Encryption option                 | Key management                      | Typical use                         |
| --------------------------------- | ----------------------------------- | ----------------------------------- |
| SSE-S3                            | Amazon S3 managed                   | General-purpose storage             |
| SSE-KMS with AWS-managed key      | AWS KMS                             | Additional KMS integration          |
| SSE-KMS with customer-managed key | Customer controls key configuration | Enterprise governance               |
| DSSE-KMS                          | Dual-layer server-side encryption   | Specialized compliance requirements |

S3 encrypts new object uploads by default. Customer-managed KMS keys add greater control over key access and auditing.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

Amazon Simple Storage Service



### **5.4 Envelope encryption architecture**

In envelope encryption:

1. A data key is generated.
2. The plaintext data key encrypts the actual data.
3. The KMS key protects the data key.
4. Encrypted data and its encrypted data key are retained.
5. An authorized read operation decrypts the data key and then the data.

### **5.5 Practical lab: Create a KMS key**

Navigate to AWS Console → Key Management Service → Customer managed keys → Create key.

Configure:

| Setting            | Value                              |
| ------------------ | ---------------------------------- |
| Key type           | Symmetric                          |
| Key usage          | Encrypt and decrypt                |
| Alias              | `alias/databricks-datalake-dev`    |
| Key administrators | Authorized platform administrators |
| Key users          | Appropriate Databricks IAM role    |
| Key rotation       | Enable where supported             |

[Introducing Client-Side Field Level Encryption and MongoDB 5.0 API compatibility in Amazon DocumentDB | AWS Database Blog](https://images.openai.com/static-rsc-4/ogQTYujfW6C9AHFNOGL4cqboUU9XFW4F9IP21vajtVUJTL7nnzXkiBNrfJFsEWVbcd0ZpkaCY4UxCfD9DeGdYMZbGIRljxc-YcMICN4pQFQwHyZqdNUivyPie6v9E0Km8eZ0jtuDOmj6pTFru0Rj5Ra2cDeTbdPnYrKEmwRvdFc?purpose=inline)

[Modern data protection architecture on Amazon S3: Part 2 | AWS Storage Blog](https://images.openai.com/static-rsc-4/S5Fux15CdVtIkc0lU2cjSAyA0_dc2gTdHW0cfXRbaqGa4-sCcHTwAN-7UNoib0LrAhLYlu7sChtfEeu_KTCJ5ydI7JX6eI-m4WqHEvGAqk4Vy-CG3XhU-h1kO8OhIh7USV4_vD4D1J34rQjbq92dAA87PwV3tZKhI0gCG-z6hZU?purpose=inline)

[Import Ethereum private keys to AWS KMS | AWS Web3 Blog](https://images.openai.com/static-rsc-4/lxtKTbWRK5iTo4CGj9phtI7Qz-FMAUhnGHcWnj5HZ86iYiCFfOGKHmWLMhbRH6MKBbksoYy36KRr2x2n7fYlkaZy3THF80L9CRoBZ60Ra7oRR2JpqCKE_72ELK743R0IhZPo4d_37kF2p5gsz1J-TlVR9xbjtCA-jUzJhq09XmM?purpose=inline)

Next, navigate to S3 → Bucket → Properties → Default encryption.

Select SSE-KMS and choose the created key.

### **5.6 IAM permissions for KMS**

```
{
  "Effect": "Allow",
  "Action": [
    "kms:Decrypt",
    "kms:GenerateDataKey"
  ],
  "Resource": "arn:aws:kms:ap-south-1:<ACCOUNT-ID>:key/<KEY-ID>"
}
```

The KMS key policy must also permit the necessary authorization, including appropriate cross-account access where applicable.

**Production warning:** Disabling or deleting a KMS key can make the encrypted data inaccessible. Key deletion should be subject to strict approval and recovery procedures.

## **6. AWS Secrets Manager for credential storage**

### **6.1 What is Secrets Manager?**

AWS Secrets Manager provides encrypted storage and controlled retrieval of sensitive credentials.

Examples include database passwords, API tokens, application credentials and third-party service credentials.

### **6.2 Why not hardcode credentials?**

An insecure PySpark notebook might contain:

```
username = "dbadmin"password = "ExamplePassword123"
```

This creates risks because credentials can be exposed through Git repositories, notebook history, screenshots, job parameters and logs.

### **6.3 Secrets Manager architecture**

### **6.4 Practical lab: Create a secret**

AWS Console → Secrets Manager → Store a new secret.

Select **Other type of secret**.

Example training values:

```
{
  "username": "training_user",
  "password": "replace-with-demo-password",
  "host": "training-db.example.com",
  "port": 5432
}
```

Secret name:

```
databricks/dev/database/orders
```

[AWS Builder Center](https://images.openai.com/static-rsc-4/4-pJ4kop1TzNN9D4RLztE751Dr93RkoJqjqEPWerxFjY5ZJBfZEO9UZOYLEcwCnytVBz-SOO2x5mmtwEj1FdGuaDfWNCtlgkJSDkMY8kJRXfiwFLBCVMbk1OM3icKOxinIU9ZhCZAT40CR0e85oVmvArbTl-34US6lwZ00QZxFM?purpose=inline)

[builder.aws.com](https://builder.aws.com/content/2fiemtp5A1NuweZ3yD8wpj7oYqy/aws-parameters-and-secrets-lambda-extension-with-python-a-practical-example?utm_source=chatgpt.com)

### **6.5 IAM policy to retrieve a secret**

```
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": "secretsmanager:GetSecretValue",
      "Resource": "arn:aws:secretsmanager:ap-south-1:<ACCOUNT-ID>:secret:databricks/dev/database/orders-<SUFFIX>"
    }
  ]
}
```

Add `kms:Decrypt` authorization if the secret uses a customer-managed KMS key.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

AWS Secrets Manager+1



### **6.6 Databricks practical notebook: Retrieve AWS secret**

**Prerequisite:** The compute must have an authorized AWS identity through a supported authentication mechanism, along with network access to Secrets Manager. A Unity Catalog S3 storage credential does not automatically provide general-purpose AWS SDK credentials.

**Cell 1 – Import libraries**

```
import boto3import json
```

**Cell 2 – Initialize Secrets Manager client**

```
client = boto3.client(    "secretsmanager",    region_name="ap-south-1")
```

For supported Databricks Unity Catalog service credential configurations, an alternative session initialization is:

```
import boto3session = boto3.Session(    botocore_session=dbutils.credentials        .getServiceCredentialsProvider(            "aws_service_credential"        ))client = session.client(    "secretsmanager",    region_name="ap-south-1")
```

The service credential must already exist and be authorized for the user or job identity.

**Cell 3 – Retrieve credentials**

```
secret_name = "databricks/dev/database/orders"response = client.get_secret_value(    SecretId=secret_name)credentials = json.loads(    response["SecretString"])username = credentials["username"]password = credentials["password"]host = credentials["host"]print("Credentials retrieved successfully")
```

Expected output:

```
Credentials retrieved successfully
```

Do not print the actual secret value.

### **6.7 AWS Secrets Manager vs Databricks Secret Scopes**

| Feature            | AWS Secrets Manager                   | Databricks Secret Scopes                        |
| ------------------ | ------------------------------------- | ----------------------------------------------- |
| Managed by         | AWS                                   | Databricks                                      |
| Access control     | IAM and secret policies               | Scope ACLs                                      |
| Automatic rotation | Supported for applicable integrations | External rotation workflow generally required   |
| AWS SDK access     | Yes                                   | Not directly                                    |
| Notebook access    | Through authorized AWS authentication | `dbutils.secrets.get()`                         |
| Best use           | Central enterprise credential storage | Databricks application and notebook credentials |

Databricks Secret Scope example:

```
api_key = dbutils.secrets.get(    scope="training-scope",    key="api-key")print("API credential loaded")
```

The scope and secret must be created before executing this notebook.

# **Part 2: Infrastructure as Code and Terraform**

## **7. Introduction to Infrastructure as Code (IaC)**

### **7.1 What is Infrastructure as Code?**

Infrastructure as Code is the practice of defining, provisioning and managing infrastructure using machine-readable configuration files rather than manually creating resources through cloud consoles.

Infrastructure can include S3 buckets, IAM roles, VPCs, EC2 instances, Databricks workspaces, Unity Catalog metastores, catalogs and permissions.

### **7.2 Why do organizations need IaC?**

Imagine a company needs three independent Databricks environments:

| Infrastructure       | Development | Staging  | Production |
| -------------------- | ----------- | -------- | ---------- |
| VPC                  | 1           | 1        | 1          |
| S3 buckets           | 3           | 3        | 3          |
| IAM roles            | 5           | 5        | 5          |
| Databricks workspace | 1           | 1        | 1          |
| Catalogs             | 3           | 3        | 3          |
| Security policies    | Multiple    | Multiple | Multiple   |

Manually creating these resources introduces configuration inconsistencies, security risks and operational overhead.

With IaC, the organization defines reusable infrastructure and supplies environment-specific configuration.

### **7.3 Manual provisioning vs IaC**

| Manual provisioning                       | Infrastructure as Code              |
| ----------------------------------------- | ----------------------------------- |
| GUI-based configuration                   | Code-based configuration            |
| Difficult to reproduce                    | Repeatable deployments              |
| Configuration drift is difficult to track | Drift can be detected through plans |
| Limited change history                    | Git-based version history           |
| Higher chance of manual errors            | Automated validation                |
| Difficult disaster recovery               | Reproducible infrastructure         |
| Individual resource creation              | Dependency-aware provisioning       |

### **7.4 Declarative vs imperative infrastructure**

**Imperative approach:** Specify the sequence of operations required to achieve a result.

```
aws s3 mb s3://example-training-bucket
```

**Declarative approach:** Specify the desired final state of infrastructure.

```
resource "aws_s3_bucket" "training" {
  bucket = "example-training-bucket"
}
```

Terraform determines which operations are necessary to reconcile the current infrastructure with the desired configuration.

### **7.5 Popular IaC tools**

| Tool                                      | Description                                                        |
| ----------------------------------------- | ------------------------------------------------------------------ |
| Terraform                                 | Multi-cloud declarative infrastructure provisioning                |
| OpenTofu                                  | Open-source Terraform-derived IaC tool                             |
| AWS CloudFormation                        | AWS-native infrastructure provisioning                             |
| AWS CDK                                   | Define AWS infrastructure using programming languages              |
| Pulumi                                    | Multi-cloud infrastructure using programming languages             |
| Ansible                                   | Configuration management and automation                            |
| Databricks Declarative Automation Bundles | Deployment of Databricks jobs, pipelines and application resources |

Databricks recommends Terraform for foundational infrastructure and administrative resources, and Declarative Automation Bundles (formerly Databricks Asset Bundles) for deploying data and AI workloads.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



## **8. Terraform basics: Providers, resources and state**

### **8.1 What is Terraform?**

Terraform is an Infrastructure as Code tool developed by HashiCorp.

It uses HashiCorp Configuration Language (HCL) to describe infrastructure.

Terraform interacts with cloud and platform APIs through plugins called providers.

Terraform communicates with multiple platforms using provider plugins.

### **8.2 Terraform components**

| Component   | Purpose                                    | Example             |
| ----------- | ------------------------------------------ | ------------------- |
| Provider    | Connects Terraform to a platform           | AWS, Databricks     |
| Resource    | Creates or manages infrastructure          | S3 bucket           |
| Data source | Reads existing infrastructure              | Existing AWS VPC    |
| Variable    | Supplies configurable inputs               | AWS region          |
| Output      | Exposes deployment information             | Workspace URL       |
| Local value | Defines reusable expressions               | Common tags         |
| State       | Maps configuration to managed resources    | `terraform.tfstate` |
| Module      | Reusable group of Terraform configurations | S3 module           |
| Backend     | Determines where state is stored           | S3 remote backend   |

### **8.3 Terraform execution lifecycle**

1. **terraform init**

   Downloads providers, initializes modules and configures the backend.
2. **terraform fmt**

   Formats Terraform configuration files.
3. **terraform validate**

   Checks configuration syntax and internal consistency.
4. **terraform plan**

   Calculates proposed infrastructure changes.
5. **terraform apply**

   Executes approved infrastructure changes.
6. **terraform state**

   Inspects or performs controlled maintenance of state.
7. **terraform destroy**

   Plans and removes infrastructure managed by the current configuration and state.

### **8.4 Terraform plan symbols**

| Symbol | Operation                                              |
| ------ | ------------------------------------------------------ |
| `+`    | Create resource                                        |
| `~`    | Update resource in place                               |
| `-`    | Destroy resource                                       |
| `-/+`  | Destroy and recreate                                   |
| `+/-`  | Create replacement before destroying existing resource |
| `<=`   | Read data source during apply                          |

Always review resource replacements and deletions before executing an apply.

## **9. Practical lab 1: Provision AWS S3 using Terraform**

This lab provides a complete foundational Terraform example.

Terraform commands should be executed from a local terminal or CI/CD runner, not from a Databricks PySpark cell.

### **9.1 Prerequisites**

- AWS sandbox account.
- Terraform CLI.
- AWS CLI version 2.
- AWS credentials with permission to manage S3 and the associated configuration.
- A code editor such as VS Code.

Official installers:

- [Install Terraform](https://developer.hashicorp.com/terraform/install?utm_source=chatgpt.com)
- [Install AWS CLI](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html?utm_source=chatgpt.com)

For Windows, Terraform can also be installed using:

```
winget install --id Hashicorp.Terraform -e
```

Verify the installation:

```
terraform version
aws --version
```

### **9.2 Authenticate to AWS**

For an organization using AWS IAM Identity Center:

```
aws configure sso
```

```
aws sso login --profile databricks-training
```

PowerShell:

```
$env:AWS_PROFILE = "databricks-training"
```

Linux/macOS:

```
export AWS_PROFILE=databricks-training
```

Verify authentication:

```
aws sts get-caller-identity
```

Expected output format:

```
{
  "UserId": "EXAMPLE-USER-ID",
  "Account": "123456789012",
  "Arn": "arn:aws:sts::123456789012:assumed-role/ExampleRole/session"
}
```

### **9.3 Create a Terraform project**

```
databricks-aws-lab/
├── versions.tf
├── providers.tf
├── variables.tf
├── main.tf
├── outputs.tf
├── terraform.tfvars
└── .gitignore
```

### **File 1:&#x20;**`versions.tf`

```
terraform {
  required_version = ">= 1.10.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}
```

The version constraint selects a compatible provider release. Commit the generated `.terraform.lock.hcl` to make subsequent installations reproducible.

### **File 2:&#x20;**`providers.tf`

```
provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Environment = var.environment
      Project     = "DatabricksTraining"
      ManagedBy   = "Terraform"
    }
  }
}
```

### **File 3:&#x20;**`variables.tf`

```
variable "aws_region" {
  description = "AWS deployment region"
  type        = string
  default     = "ap-south-1"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"

  validation {
    condition = contains(
      ["dev", "staging", "prod"],
      var.environment
    )

    error_message = "Use dev, staging or prod."
  }
}

variable "bucket_name" {
  description = "Globally unique S3 bucket name"
  type        = string
}
```

### **File 4:&#x20;**`main.tf`

```
resource "aws_s3_bucket" "datalake" {
  bucket        = var.bucket_name
  force_destroy = false
}

resource "aws_s3_bucket_public_access_block" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_ownership_controls" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    id     = "raw-data-archive"
    status = "Enabled"

    filter {
      prefix = "raw/"
    }

    transition {
      days          = 30
      storage_class = "STANDARD_IA"
    }

    transition {
      days          = 90
      storage_class = "GLACIER"
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  depends_on = [
    aws_s3_bucket_versioning.datalake
  ]
}
```

This configuration creates a private, encrypted and versioned S3 bucket with lifecycle transitions scoped only to raw files. Automatic object expiration is deliberately omitted from this lab to avoid unintended data deletion.

### **File 5:&#x20;**`terraform.tfvars`

```
aws_region  = "ap-south-1"
environment = "dev"

bucket_name = "databricks-training-123456789012-dev"
```

Replace the example bucket name with a globally unique name.

### **File 6:&#x20;**`outputs.tf`

```
output "bucket_name" {
  value = aws_s3_bucket.datalake.id
}

output "bucket_arn" {
  value = aws_s3_bucket.datalake.arn
}

output "raw_data_path" {
  value = "s3://${aws_s3_bucket.datalake.id}/raw/"
}
```

### **File 7:&#x20;**`.gitignore`

```
.terraform/
*.tfstate
*.tfstate.*
*.tfplan
crash.log
crash.*.log
*.secret.tfvars
```

Do not put real credentials into committed variable files. Non-sensitive environment configuration files can be version controlled.

### **9.4 Execute Terraform**

```
terraform init
terraform fmt -recursive
terraform validate
terraform plan -out=deployment.tfplan
```

Illustrative plan output for the six declared resources:

```
Plan: 6 to add, 0 to change, 0 to destroy.
```

Review the plan and then execute:

```
terraform apply deployment.tfplan
```

Expected output format:

```
Apply complete! Resources: 6 added,
0 changed, 0 destroyed.

Outputs:

bucket_name = "databricks-training-123456789012-dev"

bucket_arn = "arn:aws:s3:::databricks-training-123456789012-dev"

raw_data_path = "s3://databricks-training-123456789012-dev/raw/"
```

### **9.5 Validate AWS infrastructure**

```
aws s3api get-bucket-versioning \
  --bucket databricks-training-123456789012-dev
```

Expected output:

```
{
  "Status": "Enabled"
}
```

```
aws s3api get-public-access-block \
  --bucket databricks-training-123456789012-dev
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

### **9.6 Demonstrate Terraform idempotency**

Execute the plan again:

```
terraform plan
```

Expected output if nothing changed:

```
No changes. Your infrastructure matches
the configuration.
```

Terraform does not create a duplicate bucket simply because the configuration is executed again.

### **9.7 Demonstrate infrastructure drift**

For a sandbox bucket only:

1. Open the bucket in AWS Console.
2. Add or modify a Terraform-managed tag.
3. Execute `terraform plan`.
4. Observe the proposed correction.
5. Apply the reviewed configuration to restore the desired state.

Terraform does not continuously repair infrastructure by itself; a plan and apply, or an automation workflow, is required.

### **9.8 Inspect Terraform state**

```
terraform state list
```

Example output:

```
aws_s3_bucket.datalake
aws_s3_bucket_lifecycle_configuration.datalake
aws_s3_bucket_ownership_controls.datalake
aws_s3_bucket_public_access_block.datalake
aws_s3_bucket_server_side_encryption_configuration.datalake
aws_s3_bucket_versioning.datalake
```

```
terraform state show aws_s3_bucket.datalake
```

State files can contain sensitive information. Do not publish them.

## **10. Terraform for Databricks workspace provisioning**

### **10.1 Why automate Databricks workspace creation?**

Enterprise organizations typically maintain multiple workspaces to isolate development, testing, production and different business units.

Terraform helps ensure that each workspace is deployed with consistent networking, security, encryption and governance settings.

### **10.2 Workspace provisioning architecture**

### **10.3 Required Terraform resources**

| Terraform resource                      | Purpose                                  |
| --------------------------------------- | ---------------------------------------- |
| `aws_vpc`                               | Create customer-managed network          |
| `aws_subnet`                            | Create compute subnets                   |
| `aws_security_group`                    | Define network firewall                  |
| `aws_iam_role`                          | Define cross-account deployment identity |
| `aws_s3_bucket`                         | Create workspace or data storage         |
| `databricks_mws_credentials`            | Register cross-account AWS credentials   |
| `databricks_mws_storage_configurations` | Register workspace root storage          |
| `databricks_mws_networks`               | Register VPC configuration               |
| `databricks_mws_workspaces`             | Create account-level workspace           |
| `databricks_metastore_assignment`       | Attach Unity Catalog metastore           |

These are primarily applicable to classic workspace deployment. Serverless workspace configurations have different infrastructure requirements.

### **10.4 Databricks account-level vs workspace-level provider**

This is an important Terraform design concept.

| Account-level provider                      | Workspace-level provider           |
| ------------------------------------------- | ---------------------------------- |
| Creates workspaces                          | Creates workspace resources        |
| Manages account identities                  | Creates jobs and compute policies  |
| Manages regional metastores and assignments | Manages most Unity Catalog objects |
| Account console URL                         | Individual workspace URL           |

Example provider configuration:

```
terraform {
  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}

provider "databricks" {
  alias = "account"

  host       = "https://accounts.cloud.databricks.com"
  account_id = var.databricks_account_id

  auth_type = "oauth-m2m"
}

provider "databricks" {
  alias = "workspace"

  host = var.workspace_url

  auth_type = "oauth-m2m"
}
```

Provide the service principal credentials through secure environment variables or an approved authentication configuration.

For production, maintain separate Terraform configurations or modules for workspace creation and resources inside the workspace, reducing provider initialization and lifecycle dependencies.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://registry.terraform.io\&sz=32)

Terraform Registry



## **11. Practical lab 2: Provision a Databricks workspace using Terraform**

For actual enterprise infrastructure provisioning, use the official Databricks-maintained template rather than constructing an incomplete workspace configuration manually.

The current Databricks deployment guide recommends a workspace and catalog template that can create a customer-managed VPC, IAM role, S3 root storage, workspace, metastore assignment and optional catalog infrastructure.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



### **11.1 Prerequisites**

| Requirement        | Description                                                |
| ------------------ | ---------------------------------------------------------- |
| AWS account        | Permission to provision IAM, VPC, S3 and related resources |
| Databricks account | Account-level workspace provisioning access                |
| Service principal  | Account administrator for this infrastructure deployment   |
| Terraform          | Installed locally                                          |
| Git                | Installed locally                                          |
| Databricks OAuth   | Client ID and client secret                                |
| AWS region         | Region supporting the intended deployment                  |

**Free Edition limitation:** A Databricks Free Edition or restricted training workspace generally does not provide the account-level AWS infrastructure provisioning permissions needed for this lab. Use a suitable Databricks on AWS account with the required administrative capabilities.

### **11.2 Obtain the Databricks account ID**

Open:

[Databricks Account Console](https://accounts.cloud.databricks.com/?utm_source=chatgpt.com)

Locate the account identifier in the account console.

Do not confuse the Databricks account ID with the 12-digit AWS account ID or the numeric Databricks workspace ID.

### **11.3 Configure a service principal**

In the Databricks account console, navigate to user management and service principals.

1. Create a service principal named `terraform-platform-deployment`.
2. Assign the appropriate account-level role.
3. Generate an OAuth secret.
4. Store the credentials securely.

[Authorize service principal access to Databricks with OAuth | Databricks on AWS](https://images.openai.com/static-rsc-4/Vb30_itoelVZUInZjB9-y-p2uIMg-S6mFJmFHNaNVeTAmVwLQf-yhZ-WQj57AdHIggZ6vvYRcDlFzJpIYstxy2EMXKRpyT5mDzbpIm9sLFxNqx_e8rJjlFjWnpsZKc2xhxzMaxeayYoKs9SQ9iLufz7jzfssRpzATgxYWuwBPdQ?purpose=inline)

[Exploring Terraform Sample Implementation for Managing Databricks Workspaces in Data Mesh Architecture | by Hiro Nakazato | Medium](https://images.openai.com/static-rsc-4/a5JiCOogFolwYS5x_38sxIBRQBVxqJLdPvegUB9AQ6ahsjMJupgDex0gx8hU7_l9V64v8-Y8rvhDymYjhyiGP35T7mf4peGD6rdCOkesgSLjlkMFcP9V2wekntNQZC0GJHMbY73QHPrLIjZkYP3xu2bO36c4ABjXMx4Qh4Z7bFs?purpose=inline)

[screenshot showing how to generate a new secret for the new Service Principal in the Databricks UI](https://images.openai.com/static-rsc-4/E6sfGTgCTQwmiUT4DEDO8smUn3j4OY0vJGUD2dXlpN_VfPaI4-8w2ReJpyXFejAdsVIGJoNFte11mb3Dfzs2IHkc2NpYp_D4DFi1EFH5XOJLO-GtplfoFPYHBnz9SGSSzPbX53XGEPFbxGzLcHrGwtzkLQtbkMbfAml57h9qWUQ?purpose=inline)

5

### **11.4 Configure authentication**

Linux/macOS example:

```
export DATABRICKS_CLIENT_ID="<APPLICATION-ID>"
export DATABRICKS_CLIENT_SECRET="<OAUTH-SECRET>"
export DATABRICKS_ACCOUNT_ID="<DATABRICKS-ACCOUNT-ID>"

export TF_VAR_databricks_account_id="$DATABRICKS_ACCOUNT_ID"
```

Windows PowerShell example:

```
$env:DATABRICKS_CLIENT_ID = "<APPLICATION-ID>"

$env:DATABRICKS_CLIENT_SECRET = "<OAUTH-SECRET>"

$env:DATABRICKS_ACCOUNT_ID = "<DATABRICKS-ACCOUNT-ID>"

$env:TF_VAR_databricks_account_id = $env:DATABRICKS_ACCOUNT_ID
```

These are illustrative environment-variable assignments. In production, inject the values through a secure credential store or workload identity federation rather than entering real secrets into saved scripts or shell history.

### **11.5 Download the official Terraform template**

```
git clone https://github.com/databricks-solutions/technical-services-solutions.git
```

```
cd technical-services-solutions/workspace-setup/terraform-examples/aws/aws-byovpc-uc
```

Official repository:

[Databricks AWS workspace and Unity Catalog Terraform template](https://github.com/databricks-solutions/technical-services-solutions/tree/main/workspace-setup/terraform-examples/aws/aws-byovpc-uc?utm_source=chatgpt.com)

### **11.6 Configure the variables**

Navigate to the Terraform configuration directory:

```
cd tf
```

Linux/macOS:

```
cp terraform.tfvars.example terraform.tfvars
```

Windows PowerShell:

```
Copy-Item terraform.tfvars.example terraform.tfvars
```

Open the `terraform.tfvars` file and configure the variables according to the template README.

Pay particular attention to:

| Configuration      | What to supply                                    |
| ------------------ | ------------------------------------------------- |
| Account identifier | Databricks account ID                             |
| AWS region         | Your deployment region                            |
| Resource prefix    | Unique environment-specific prefix                |
| VPC configuration  | Existing VPC details or new network configuration |
| Metastore          | Existing metastore or new regional metastore      |
| Catalog            | Environment-specific catalog configuration        |
| Compute validation | Enable only if needed                             |

Exact input names and defaults should be taken from the checked-out template because upstream templates can change.

### **11.7 Deploy the workspace**

```
terraform init
terraform validate
terraform plan -out=workspace.tfplan
```

Review all resources and expected costs, particularly NAT gateways, endpoints and optional compute resources.

```
terraform apply workspace.tfplan
```

After a successful deployment:

```
terraform output
```

The output should expose the workspace information defined by the template.

### **11.8 Verify the workspace**

1. Open the Databricks Account Console.
2. Navigate to Workspaces.
3. Confirm that the new workspace is running.
4. Open the workspace.
5. Navigate to Catalog Explorer.
6. Verify the metastore assignment and catalog.
7. Start supported compute if required.
8. Execute a test notebook.

### **Databricks verification notebook**

**Cell 1 – Test Spark execution**

```
display(spark.range(1, 6))
```

Expected output:

| id |
| -- |
| 1  |
| 2  |
| 3  |
| 4  |
| 5  |

**Cell 2 – Check Unity Catalog connectivity**

```
%sql
SHOW CATALOGS;
```

Expected result: The catalogs accessible to the notebook identity.

**Cell 3 – Identify the active catalog and schema**

```
%sql
SELECT
    current_catalog() AS catalog,
    current_schema() AS schema;
```

Expected result: The current catalog and schema names.

### **11.9 Understanding the underlying workspace resource**

The following is a teaching example illustrating how a classic workspace depends on already-created credentials, storage and networking configurations.

```
resource "databricks_mws_workspaces" "platform" {
  provider = databricks.account

  account_id     = var.databricks_account_id
  workspace_name = "enterprise-data-dev"
  aws_region     = var.aws_region

  credentials_id = (
    databricks_mws_credentials.cross_account.credentials_id
  )

  storage_configuration_id = (
    databricks_mws_storage_configurations.root.storage_configuration_id
  )

  network_id = (
    databricks_mws_networks.platform.network_id
  )
}
```

This snippet is not a standalone deployment. The referenced resources must exist in the same configuration or be supplied through module outputs.

## **12. Terraform for Unity Catalog metastore setup**

### **12.1 What is Unity Catalog?**

Unity Catalog is Databricks' centralized governance layer for data and AI assets.

It manages object-level permissions, metadata, data discovery, auditing and lineage.

### **12.2 Unity Catalog hierarchy**

Within a Databricks account, multiple workspaces in the same region can share a regional metastore. Creating a new metastore for every development, staging and production workspace is generally not the intended architecture.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



### **12.3 Unity Catalog components**

| Component          | Purpose                                                       |
| ------------------ | ------------------------------------------------------------- |
| Metastore          | Top-level regional metadata and governance container          |
| Catalog            | First level of data organization                              |
| Schema             | Logical collection of data assets                             |
| Table              | Structured dataset                                            |
| Volume             | Governed storage for non-tabular files                        |
| Storage credential | Cloud storage authentication configuration                    |
| External location  | Governed cloud storage path                                   |
| Service credential | Authentication configuration for external cloud services      |
| Workspace binding  | Restricts selected securable objects to designated workspaces |

### **12.4 Storage credential vs external location**

A storage credential defines how Databricks authenticates to storage, while an external location defines which cloud storage path is governed through that credential.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS



### **12.5 Terraform resources for Unity Catalog**

| Resource                           | Function                                              |
| ---------------------------------- | ----------------------------------------------------- |
| `databricks_metastore`             | Creates regional metastore                            |
| `databricks_metastore_data_access` | Configures metastore-level storage access when needed |
| `databricks_metastore_assignment`  | Assigns metastore to workspace                        |
| `databricks_storage_credential`    | Registers cloud storage credentials                   |
| `databricks_external_location`     | Registers governed cloud storage path                 |
| `databricks_catalog`               | Creates catalog                                       |
| `databricks_schema`                | Creates schema                                        |
| `databricks_grants`                | Manages grants for a securable object                 |

### **12.6 Metastore creation example**

Create a metastore only if one is not already available in that Databricks account and region.

```
resource "databricks_metastore" "regional" {
  provider = databricks.account

  name   = "enterprise-metastore"
  region = var.aws_region

  force_destroy = false
}
```

This example intentionally does not specify a metastore-wide storage root. Managed storage can instead be configured at the catalog level, or use supported Databricks-managed storage.

If using a customer-managed metastore storage root, configure its S3 path and associated `databricks_metastore_data_access` resource as required.

### **12.7 Assign an existing metastore to a workspace**

```
variable "metastore_id" {
  type = string
}

variable "workspace_id" {
  type = number
}

resource "databricks_metastore_assignment" "workspace" {
  provider = databricks.account

  metastore_id = var.metastore_id
  workspace_id = var.workspace_id
}
```

If the workspace already has the desired assignment, import and manage the existing assignment instead of creating a conflicting one.

Example import:

```
terraform import databricks_metastore_assignment.workspace \
  "<WORKSPACE-ID>|<METASTORE-ID>"
```

The assignment resource uses workspace ID and metastore ID as its import identifier.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://registry.terraform.io\&sz=32)

Terraform Registry



### **12.8 Create a storage credential and external location**

The following example assumes that the AWS IAM role has already been created, its trust relationship finalized using the credential's external ID, and its permissions validated through a bootstrap workflow.

```
resource "databricks_storage_credential" "raw" {
  provider = databricks.workspace

  name = "enterprise_raw_credential"

  aws_iam_role {
    role_arn = var.storage_role_arn
  }

  comment = "Credential for raw data storage"
}
```

```
resource "databricks_external_location" "raw" {
  provider = databricks.workspace

  name = "enterprise_raw_location"

  url = "s3://${var.bucket_name}/raw/"

  credential_name = databricks_storage_credential.raw.name

  comment = "External location for raw data"
}
```

For a brand-new credential and role, use the official bootstrap sequence or Databricks' maintained Unity Catalog Terraform template to handle the role trust relationship and external-ID dependency.

### **12.9 Provision a catalog and schemas**

Assume managed storage is configured at the metastore level, or a suitable catalog managed storage location is available.

```
resource "databricks_catalog" "enterprise" {
  provider = databricks.workspace

  name    = "enterprise_dev"
  comment = "Development data catalog"

  force_destroy = false
}

resource "databricks_schema" "medallion" {
  provider = databricks.workspace

  for_each = toset([
    "bronze",
    "silver",
    "gold"
  ])

  catalog_name = databricks_catalog.enterprise.name
  name         = each.value

  comment = "${each.value} medallion layer"
}
```

The `for_each` expression creates three independent schema resources from one resource definition.

If the catalog needs its own managed storage path, configure `storage_root` using an appropriately authorized external location dedicated to managed data.

### **12.10 Configure Unity Catalog permissions**

```
resource "databricks_grants" "catalog_access" {
  provider = databricks.workspace

  catalog = databricks_catalog.enterprise.name

  grant {
    principal = "data-engineers"
    privileges = ["USE_CATALOG"]
  }

  grant {
    principal = "data-analysts"
    privileges = ["USE_CATALOG"]
  }
}
```

Grant schema-level permissions separately:

```
resource "databricks_grants" "gold_access" {
  provider = databricks.workspace

  schema = databricks_schema.medallion["gold"].id

  grant {
    principal = "data-analysts"
    privileges = ["USE_SCHEMA", "SELECT"]
  }
}
```

The groups must exist in Databricks. The `databricks_grants` resource manages the grants on the specified securable authoritatively, so coordinate ownership carefully to avoid removing grants managed elsewhere.

### **12.11 Official Unity Catalog deployment template**

For a full S3, IAM and Unity Catalog deployment into an existing workspace, refer to:

- [Automate Unity Catalog setup using Terraform](https://docs.databricks.com/aws/en/dev-tools/terraform/automate-uc?utm_source=chatgpt.com)
- [Databricks Unity Catalog AWS Terraform template](https://github.com/databrickslabs/sandbox/tree/main/uc-quickstart/aws?utm_source=chatgpt.com)

These are particularly useful for handling the relationship between S3, IAM trust policies, storage credentials and external locations.

## **13. Practical lab 3: Validate Terraform infrastructure using Databricks notebooks**

### **Objective**

Connect the concepts learned in Modules 4, 5 and 6 with the AWS and Terraform infrastructure created in Module 10.

**Prerequisites:** The `enterprise_dev` catalog and its Bronze, Silver and Gold schemas must exist. The executing user must have suitable catalog, schema and table creation permissions.

For Free Edition training, students can substitute an existing writable catalog and create the required schemas there to practice the notebook portion independently.

### **Cell 1 – Verify catalog and schemas**

```
%sql
SHOW SCHEMAS IN enterprise_dev;
```

Expected output includes:

| databaseName       |
| ------------------ |
| bronze             |
| silver             |
| gold               |
| default            |
| information_schema |

### **Cell 2 – Generate sample order data**

```
orders = [    (101, "Laptop", 2, 50000.0),    (102, "Mobile", 1, 25000.0),    (103, "Laptop", 1, 50000.0),    (104, "Headphones", 3, 2000.0),    (105, "Mobile", 2, 25000.0)]columns = [    "order_id",    "product",    "quantity",    "unit_price"]df = spark.createDataFrame(    orders,    columns)display(df)
```

Expected output:

| order_id | product    | quantity | unit_price |
| -------- | ---------- | -------- | ---------- |
| 101      | Laptop     | 2        | 50000      |
| 102      | Mobile     | 1        | 25000      |
| 103      | Laptop     | 1        | 50000      |
| 104      | Headphones | 3        | 2000       |
| 105      | Mobile     | 2        | 25000      |

### **Cell 3 – Write data to the Bronze layer**

```
df.write \    .format("delta") \    .mode("overwrite") \    .saveAsTable(        "enterprise_dev.bronze.orders_demo"    )
```

Expected result: A managed Delta table is created in the Bronze schema.

### **Cell 4 – Transform data into the Silver layer**

```
from pyspark.sql.functions import colbronze_df = spark.table(    "enterprise_dev.bronze.orders_demo")silver_df = bronze_df \    .filter(col("quantity") > 0) \    .dropDuplicates(["order_id"]) \    .withColumn(        "total_amount",        col("quantity") * col("unit_price")    )silver_df.write \    .format("delta") \    .mode("overwrite") \    .saveAsTable(        "enterprise_dev.silver.orders_demo"    )display(silver_df)
```

Expected output:

| order_id | product    | quantity | unit_price | total_amount |
| -------- | ---------- | -------- | ---------- | ------------ |
| 101      | Laptop     | 2        | 50000      | 100000       |
| 102      | Mobile     | 1        | 25000      | 25000        |
| 103      | Laptop     | 1        | 50000      | 50000        |
| 104      | Headphones | 3        | 2000       | 6000         |
| 105      | Mobile     | 2        | 25000      | 50000        |

### **Cell 5 – Create Gold aggregation**

```
%sql
CREATE OR REPLACE TABLE
enterprise_dev.gold.product_sales_demo
USING DELTA
AS
SELECT
    product,
    SUM(quantity) AS total_quantity,
    SUM(total_amount) AS total_sales
FROM enterprise_dev.silver.orders_demo
GROUP BY product;
```

### **Cell 6 – Query Gold data**

```
%sql
SELECT *
FROM enterprise_dev.gold.product_sales_demo
ORDER BY total_sales DESC;
```

### **Product sales**

Total sales by product

Laptop

₹1,50,000

Mobile

₹75,000

Headphones

₹6,000

Total sales

**₹2,31,000**

### **Cell 7 – Verify physical storage**

```
%sql
DESCRIBE DETAIL
enterprise_dev.bronze.orders_demo;
```

Important output columns:

| Column           | Meaning                         |
| ---------------- | ------------------------------- |
| format           | Delta                           |
| location         | Physical table storage location |
| numFiles         | Number of current data files    |
| sizeInBytes      | Size of current data files      |
| partitionColumns | Configured partition columns    |

The exact storage path and file count depend on your workspace configuration.

### **Cell 8 – Verify transaction history**

```
%sql
DESCRIBE HISTORY
enterprise_dev.bronze.orders_demo;
```

Expected result: Delta transaction history, including table creation and subsequent writes.

### **Cell 9 – Demonstrate an external volume**

This requires a validated external location covering the specified S3 path and the necessary external volume creation privileges.

```
%sql
CREATE EXTERNAL VOLUME IF NOT EXISTS
enterprise_dev.bronze.raw_files_demo
LOCATION
's3://databricks-training-123456789012-dev/raw/volume_demo/';
```

Replace the bucket name with the actual Terraform-created bucket.

### **Cell 10 – Write a raw JSON file to S3 using the volume**

```
volume_path = (    "/Volumes/enterprise_dev/"    "bronze/raw_files_demo")raw_json = """{"order_id": 201, "product": "Monitor", "quantity": 2}{"order_id": 202, "product": "Keyboard", "quantity": 1}""".strip()dbutils.fs.put(    f"{volume_path}/orders.json",    raw_json,    True)
```

### **Cell 11 – Read files through the governed volume**

```
raw_df = spark.read.json(    f"{volume_path}/orders.json")display(raw_df)
```

Expected output:

| order_id | product  | quantity |
| -------- | -------- | -------- |
| 201      | Monitor  | 2        |
| 202      | Keyboard | 1        |

This demonstrates secure S3 data access without embedding AWS credentials in the notebook.

# **Part 3: Enterprise Terraform management**

## **14. Managing environments using Terraform workspaces and tfvars**

### **14.1 Why separate environments?**

Organizations separate environments to prevent testing activities from affecting production systems.

| Environment  | Purpose                            | Typical configuration                       |
| ------------ | ---------------------------------- | ------------------------------------------- |
| DEV          | Development and experimentation    | Small workloads and synthetic data          |
| QA / Staging | Integration and acceptance testing | Production-like configuration               |
| PROD         | Business-critical workloads        | Restricted access and high availability     |
| DR           | Disaster recovery                  | Recovery infrastructure and replicated data |

### **14.2 What are Terraform workspaces?**

Terraform CLI workspaces allow a single Terraform configuration to maintain multiple independent state instances.

Do not confuse these with Databricks workspaces.

| Terraform workspace                            | Databricks workspace                                |
| ---------------------------------------------- | --------------------------------------------------- |
| Separates Terraform state instances            | Provides a data and AI working environment          |
| Used by Terraform CLI                          | Used by data teams                                  |
| Logical infrastructure state context           | Contains notebooks, jobs and other resources        |
| Does not automatically isolate IAM permissions | Can have distinct network and access configurations |

### **14.3 Practical lab: Create Terraform workspaces**

```
terraform workspace list
```

Initial output:

```
* default
```

Create development:

```
terraform workspace new dev
```

Create staging:

```
terraform workspace new staging
```

Create production:

```
terraform workspace new prod
```

List workspaces:

```
terraform workspace list
```

Example output:

```
  default
  dev
* prod
  staging
```

Switch to development:

```
terraform workspace select dev
```

Verify:

```
terraform workspace show
```

Expected output:

```
dev
```

### **14.4 Dynamic infrastructure naming**

```
locals {
  environment = terraform.workspace
}

resource "aws_s3_bucket" "environment" {
  bucket = "enterprise-123456789012-${local.environment}"

  tags = {
    Environment = local.environment
    ManagedBy   = "Terraform"
  }
}
```

When the same configuration is applied in different Terraform workspaces, the resource names and state instances differ.

| Terraform workspace | S3 bucket                         |
| ------------------- | --------------------------------- |
| dev                 | `enterprise-123456789012-dev`     |
| staging             | `enterprise-123456789012-staging` |
| prod                | `enterprise-123456789012-prod`    |

Use this example in a separate Terraform directory so it does not interfere with Lab 1.

### **14.5 Environment-specific tfvars**

An alternative approach is to create environment-specific variable files.

```
terraform-project/
├── main.tf
├── variables.tf
├── providers.tf
└── environments/
    ├── dev.tfvars
    ├── staging.tfvars
    └── prod.tfvars
```

**dev.tfvars**

```
environment = "dev"
aws_region  = "ap-south-1"
bucket_name = "enterprise-123456789012-dev"
```

**staging.tfvars**

```
environment = "staging"
aws_region  = "ap-south-1"
bucket_name = "enterprise-123456789012-staging"
```

**prod.tfvars**

```
environment = "prod"
aws_region  = "ap-south-1"
bucket_name = "enterprise-123456789012-prod"
```

Example execution:

```
terraform workspace select dev

terraform plan \
  -var-file="environments/dev.tfvars"
```

```
terraform workspace select prod

terraform plan \
  -var-file="environments/prod.tfvars"
```

**Critical warning:** A `.tfvars` file changes input values, not the Terraform state location. Running production variables against development state can modify or replace existing development resources.

### **14.6 Recommended production environment architecture**

For production workloads, separate environment root configurations, state backends and AWS deployment identities are generally safer than relying only on Terraform CLI workspaces.

| Approach                           | Suitable use                                     |
| ---------------------------------- | ------------------------------------------------ |
| Terraform CLI workspaces           | Similar temporary or development environments    |
| Different tfvars files             | Environment-specific input configuration         |
| Separate root modules and backends | Strong production isolation                      |
| HCP Terraform workspaces           | Centralized runs, state and environment policies |

Terraform CLI workspaces provide separate state, but are not a complete security boundary.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://developer.hashicorp.com\&sz=32)

HashiCorp Developer



## **15. Terraform modules for reusability**

### **15.1 What is a Terraform module?**

A module is a reusable collection of Terraform configuration files designed to provision related infrastructure.

Think of a module as a reusable function for infrastructure.

Instead of writing S3 bucket creation logic repeatedly, define it once and call it for each environment.

### **15.2 Terraform module architecture**

### **15.3 Recommended enterprise project structure**

```
databricks-platform-iac/
│
├── modules/
│   ├── network/
│   ├── s3/
│   ├── iam/
│   ├── kms/
│   ├── databricks-workspace/
│   └── unity-catalog/
│
├── environments/
│   ├── dev/
│   │   ├── main.tf
│   │   ├── backend.tf
│   │   └── terraform.tfvars
│   ├── staging/
│   └── prod/
│
├── bootstrap/
│   └── remote-state/
│
├── .github/
│   └── workflows/
│
└── README.md
```

### **15.4 Practical lab: Build a reusable S3 module**

Create the directory:

```
modules/s3/
├── main.tf
├── variables.tf
└── outputs.tf
```

**modules/s3/variables.tf**

```
variable "bucket_name" {
  type        = string
  description = "Globally unique bucket name"
}

variable "tags" {
  type    = map(string)
  default = {}
}
```

**modules/s3/main.tf**

```
resource "aws_s3_bucket" "this" {
  bucket        = var.bucket_name
  force_destroy = false
  tags          = var.tags
}

resource "aws_s3_bucket_public_access_block" "this" {
  bucket = aws_s3_bucket.this.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "this" {
  bucket = aws_s3_bucket.this.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  bucket = aws_s3_bucket.this.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}
```

**modules/s3/outputs.tf**

```
output "bucket_name" {
  value = aws_s3_bucket.this.id
}

output "bucket_arn" {
  value = aws_s3_bucket.this.arn
}
```

### **15.5 Call the module from the root configuration**

Reuse the AWS provider configuration from Lab 1 in the root directory.

```
module "raw_storage" {
  source = "./modules/s3"

  bucket_name = "enterprise-123456789012-raw"

  tags = {
    Environment = "dev"
    DataLayer   = "raw"
    ManagedBy   = "Terraform"
  }
}

module "curated_storage" {
  source = "./modules/s3"

  bucket_name = "enterprise-123456789012-curated"

  tags = {
    Environment = "dev"
    DataLayer   = "curated"
    ManagedBy   = "Terraform"
  }
}
```

Replace the example bucket names with globally unique names.

### **15.6 Reference module outputs**

```
output "raw_bucket" {
  value = module.raw_storage.bucket_name
}

output "curated_bucket" {
  value = module.curated_storage.bucket_name
}
```

### **15.7 Execute**

```
terraform init
terraform validate
terraform plan
```

Expected plan for two module instances in a fresh configuration:

```
Plan: 8 to add, 0 to change, 0 to destroy.
```

Each module instance creates one bucket and three associated configuration resources.

### **15.8 Advantages of modules**

- Reuse infrastructure across multiple teams and environments.
- Enforce consistent security standards.
- Reduce duplicate code.
- Simplify testing and maintenance.
- Version infrastructure changes.
- Provide self-service provisioning for data engineering teams.

## **16. Terraform state file management and remote backends**

### **16.1 What is Terraform state?**

Terraform state is a record that connects Terraform resource definitions to actual deployed infrastructure.

For example:

```
resource "aws_s3_bucket" "datalake" {
  bucket = "enterprise-data-dev"
}
```

Terraform state maintains the relationship between `aws_s3_bucket.datalake` and the deployed AWS bucket.

### **16.2 Why does Terraform need state?**

Terraform uses state to identify previously managed resources, calculate changes, maintain resource relationships and avoid duplicate provisioning.

### **16.3 Local state vs remote state**

| Local state                      | Remote state                              |
| -------------------------------- | ----------------------------------------- |
| Stored on local machine          | Stored in remote backend                  |
| Difficult to share securely      | Centralized access                        |
| Risk of accidental loss          | Can use versioning and backups            |
| Local locking                    | Backend-specific locking                  |
| Suitable for individual learning | Suitable for collaborative infrastructure |

### **16.4 What is state locking?**

State locking prevents multiple concurrent Terraform operations from modifying the same state simultaneously.

Imagine two engineers deploying infrastructure at the same time. Without locking, conflicting updates could cause state inconsistency.

### **16.5 Modern S3 backend state locking**

Older Terraform tutorials commonly use an S3 bucket with a DynamoDB table for state locking.

Modern Terraform S3 backends support native S3 lock files using:

```
use_lockfile = true
```

HashiCorp has deprecated the DynamoDB-based locking option for the S3 backend. New projects should generally use the native S3 locking mechanism with a compatible Terraform version.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://developer.hashicorp.com\&sz=32)

HashiCorp Developer



### **16.6 Remote backend architecture**

### **16.7 Practical lab: Create a remote state backend**

Create a dedicated S3 bucket using a separate bootstrap Terraform configuration or the AWS Console.

Recommended settings:

| Setting             | Configuration                                            |
| ------------------- | -------------------------------------------------------- |
| Bucket name         | `enterprise-terraform-state-123456789012`                |
| Versioning          | Enabled                                                  |
| Block public access | Enabled                                                  |
| Encryption          | SSE-KMS preferred for enterprise                         |
| Access              | Restricted infrastructure deployment roles               |
| Lifecycle           | Retain state versions according to recovery requirements |

Do not configure lifecycle policies that delete active state or lock files unexpectedly.

### **16.8 Configure&#x20;**`backend.tf`

Add this file to the Lab 1 Terraform project:

```
terraform {
  backend "s3" {
    bucket = "enterprise-terraform-state-123456789012"

    key = "databricks/dev/terraform.tfstate"

    region       = "ap-south-1"
    encrypt      = true
    use_lockfile = true
  }
}
```

Replace the bucket name and region with the actual backend configuration.

The bucket must exist before Terraform initializes the backend.

If using a customer-managed KMS key, specify the appropriate `kms_key_id` and configure the required KMS authorization.

### **16.9 Migrate local state to S3**

```
terraform init -migrate-state
```

Approve the migration after reviewing the destination.

Next:

```
terraform plan
```

Expected result for unchanged infrastructure:

```
No changes. Your infrastructure matches
the configuration.
```

### **16.10 Remote state organization**

```
s3://enterprise-terraform-state/
├── databricks/
│   ├── dev/
│   │   └── terraform.tfstate
│   ├── staging/
│   │   └── terraform.tfstate
│   └── prod/
│       └── terraform.tfstate
```

With Terraform CLI workspaces, the S3 backend also uses workspace-specific state paths. The default path prefix for non-default workspaces is normally `env:`.

### **16.11 Important state commands**

| Command                  | Purpose                                                       |
| ------------------------ | ------------------------------------------------------------- |
| `terraform state list`   | List managed resources                                        |
| `terraform state show`   | Inspect one resource                                          |
| `terraform state pull`   | Retrieve current state                                        |
| `terraform state mv`     | Move resource mapping                                         |
| `terraform state rm`     | Remove resource from Terraform management without deleting it |
| `terraform import`       | Import existing infrastructure into state                     |
| `terraform force-unlock` | Remove an orphaned state lock                                 |

Never manually edit state unless performing a controlled recovery procedure. Only force-unlock when you have verified that no legitimate Terraform execution is still using that lock.

### **16.12 State management best practices**

- Enable bucket versioning and encryption.
- Restrict state access using IAM.
- Keep separate state files for environments.
- Avoid storing state in Git.
- Use state locking.
- Protect state backend infrastructure from accidental destruction.
- Treat saved plan files as sensitive.
- Never assume that marking a Terraform variable as `sensitive` prevents its value from being stored in state.

# **Part 4: Security, cost optimization and disaster recovery**

## **17. Security best practices for cloud data platforms**

### **17.1 Defense-in-depth architecture**

Defense in depth means implementing multiple independent layers of security so that failure of one security control does not automatically expose the entire platform.

### **17.2 Identity and access management**

Use centralized identity management instead of maintaining individual credentials across systems.

| Security practice    | Implementation                               |
| -------------------- | -------------------------------------------- |
| Single sign-on       | Integrate with enterprise identity provider  |
| MFA                  | Require multi-factor authentication          |
| Workload identity    | Service principals and temporary credentials |
| Least privilege      | Resource-specific IAM policies               |
| Group-based access   | Unity Catalog grants to account groups       |
| Credential rotation  | Rotate applicable OAuth and API secrets      |
| Production isolation | Separate AWS deployment identities           |

### **17.3 Unity Catalog access control**

Consider three teams:

| Team                | Bronze     | Silver               | Gold                   |
| ------------------- | ---------- | -------------------- | ---------------------- |
| Ingestion engineers | Read/write | No access by default | No access by default   |
| Data engineers      | Read       | Read/write           | Read/write as required |
| Business analysts   | No access  | No access by default | Read-only              |

Example:

```
GRANT USE CATALOG
ON CATALOG enterprise_dev
TO `data-analysts`;
```

```
GRANT USE SCHEMA
ON SCHEMA enterprise_dev.gold
TO `data-analysts`;
```

```
GRANT SELECT
ON TABLE enterprise_dev.gold.product_sales_demo
TO `data-analysts`;
```

The groups must exist, and the executing identity must be authorized to manage grants.

Verify permissions:

```
SHOW GRANTS ON TABLE
enterprise_dev.gold.product_sales_demo;
```

### **17.4 Secure S3 buckets**

Recommended controls include blocking public access, enabling encryption, restricting IAM access, using TLS, enabling versioning where appropriate and monitoring sensitive operations.

Example bucket policy enforcing HTTPS:

```
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DenyInsecureTransport",
      "Effect": "Deny",
      "Principal": "*",
      "Action": "s3:*",
      "Resource": [
        "arn:aws:s3:::enterprise-datalake-dev",
        "arn:aws:s3:::enterprise-datalake-dev/*"
      ],
      "Condition": {
        "Bool": {
          "aws:SecureTransport": "false",
          "aws:PrincipalIsAWSService": "false"
        }
      }
    }
  ]
}
```

The additional AWS service principal condition avoids unintentionally denying certain service-to-service requests where network-related context may be unavailable.

### **17.5 Terraform security**

| Security risk                      | Recommended control                               |
| ---------------------------------- | ------------------------------------------------- |
| Hardcoded credentials              | OAuth, federation or secure environment injection |
| Public S3 bucket                   | Mandatory public access block                     |
| Unrestricted IAM permissions       | Least-privilege policy review                     |
| State file leakage                 | Encrypted restricted remote backend               |
| Accidental infrastructure deletion | Reviewed plans and deletion protection            |
| Unauthorized deployments           | Protected branches and CI/CD approval             |
| Vulnerable modules                 | Reviewed and versioned module sources             |
| Configuration drift                | Scheduled Terraform plan checks                   |

Popular infrastructure security and validation tools include Checkov, Trivy, TFLint, AWS IAM Access Analyzer and Open Policy Agent.

### **17.6 Secure Terraform CI/CD architecture**

Production infrastructure changes should require appropriate review rather than automatically applying every pull request.

### **17.7 Security monitoring services**

| Monitoring tool                | Purpose                                        |
| ------------------------------ | ---------------------------------------------- |
| AWS CloudTrail                 | AWS API auditing                               |
| Amazon CloudWatch              | Logs, metrics and alarms                       |
| Amazon GuardDuty               | Threat detection                               |
| AWS Config                     | Resource configuration and compliance tracking |
| Amazon Macie                   | Sensitive data discovery in S3                 |
| AWS Security Hub               | Consolidated security findings                 |
| Databricks audit system tables | Audit activity within Databricks               |

### **Databricks notebook: Review audit logs**

```
%sql
SELECT
    event_time,
    user_identity.email AS user_email,
    service_name,
    action_name
FROM system.access.audit
WHERE event_date >= date_sub(current_date(), 7)
ORDER BY event_time DESC
LIMIT 50;
```

This requires access to the applicable audit system table.

Expected result structure:

| event_time | user_email    | service_name | action_name     |
| ---------- | ------------- | ------------ | --------------- |
| Timestamp  | User identity | Service      | Recorded action |

This can help platform administrators investigate access activity and administrative changes.

## **18. Cost tagging and resource tracking**

### **18.1 Why is cost management important?**

Databricks platforms can incur charges across multiple services.

A poorly optimized data pipeline might generate costs for compute, storage, network traffic, API requests and Databricks processing simultaneously.

### **18.2 Databricks cost components**

| Component         | Cost driver                                        |
| ----------------- | -------------------------------------------------- |
| Databricks DBUs   | Billable processing usage                          |
| AWS EC2           | Instance type and running time for classic compute |
| Amazon EBS        | Attached disk capacity and performance             |
| Amazon S3         | Storage, requests, retrieval and transfer          |
| NAT gateway       | Running time and processed traffic                 |
| Private endpoints | Endpoint and data processing charges               |
| AWS KMS           | Keys and applicable API requests                   |
| Secrets Manager   | Stored secrets and API calls                       |
| Data transfer     | Applicable cross-region or external transfers      |
| Logging           | Log ingestion and storage                          |

For classic Databricks compute, organizations typically receive AWS infrastructure charges separately from Databricks usage charges. Serverless compute has a different billing model in which compute infrastructure is generally reflected in the Databricks service charges.

### **18.3 Illustrative monthly cost breakdown**

Hypothetical classic Databricks development environment

# **$1,000/month**

Databricks usage

$350

35%

EC2 compute

$300

30%

S3 storage

$150

15%

Networking

$100

10%

EBS

$50

5%

Other services

$50

5%

Training example only. These are assumed amounts, not current AWS or Databricks pricing estimates.

### **18.4 Interactive Databricks cost estimation**

### **Classic compute monthly cost calculator**

Monthly running hours

Total EC2 nodes (driver + workers)

Average EC2 cost/node/hour ($)

Total cluster DBUs/hour

Cost per DBU ($)

Other monthly costs ($)

Estimated monthly cost

# **$284.00**

EC2 infrastructure

$144.00

Databricks DBUs

$90.00

Other services

$50.00

Uses simplified, user-supplied rates. Does not automatically account for discounts, taxes, autoscaling or changing usage rates.Reset example

### **18.5 What are AWS resource tags?**

Tags are key-value metadata assigned to AWS resources.

Example:

| Tag key            | Tag value         |
| ------------------ | ----------------- |
| Environment        | Production        |
| Project            | CustomerAnalytics |
| Owner              | DataEngineering   |
| CostCenter         | CC-1001           |
| Application        | Databricks        |
| DataClassification | Confidential      |
| ManagedBy          | Terraform         |

Tags help organizations identify resources, allocate costs, enforce operational policies and report usage by business unit.

### **18.6 Terraform default tags**

```
provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Environment = var.environment
      Project     = "CustomerAnalytics"
      Owner       = "DataEngineering"
      CostCenter  = "CC-1001"
      ManagedBy   = "Terraform"
    }
  }
}
```

These tags are automatically applied to supported taggable AWS resources managed by this provider.

Resource-specific example:

```
resource "aws_s3_bucket" "gold" {
  bucket = "enterprise-gold-123456789012"

  tags = {
    DataLayer = "Gold"
  }
}
```

### **18.7 Activate AWS cost allocation tags**

[비용 모니터링 - Amazon Monitron](https://images.openai.com/static-rsc-4/zbREUwJs14vyXqrjSh2jOXz056tddSHHAakdTqh2XIOcBVOMdyNDVGQOU3PF07Nek79IDLVPANzUxZkLbnRVbppSfOHI5TLoZzVc1_adNhcSUGYpTM8zbk1VDzvJvfA2bZWlFE4SD8ZOMnML-Md9LcqNp4xgs8RWG9ZyjwmUoEE?purpose=inline)

[より詳細なコスト可視化のためのタグ付け戦略の策定・適用の方法 | Amazon Web Services ブログ](https://images.openai.com/static-rsc-4/F1PxzHPpbqp8WMC0301qSG2h2lC3dCMKWBadP0NwqajWi2vB7ckeF-DlJboKZi_HiMdlw1oqbr17UBZ5arMe0x9EpBJ3rxgxXqI589hD0XvwPkqoUH8Y5K3JO-PAYodqTo5uEBEc4trWabAnFIl-jrXSXt1ahTmayZe1jWCpSPY?purpose=inline)

[Configurez une facturation granulaire pour obtenir une vue détaillée de l'utilisation de Connect Customer - Client Amazon Connect](https://images.openai.com/static-rsc-4/N4N6_dvcgDh2hErIzBnkjL2ZSfvBUC9WLCn1cENU414QrruajgMUbWzFmgGj1wqJTw1ZnyHp93GrZOrApJq0heoJh0Fx9PIhjlvzJer92-d37B41ErqV3za17xeZWgJit7YFgjVtK_gbpBDrFFYi5hrAWcLDDaEd-qDjaRz3LNA?purpose=inline)

9

Navigate to AWS Billing and Cost Management → Cost Allocation Tags.

Activate the user-defined tags required for billing analysis, then use AWS Cost Explorer or billing data exports to group and analyze costs.

### **18.8 Databricks compute tagging**

Databricks workloads can also use custom tags for cost attribution.

Example compute policy definition:

```
{
  "custom_tags.Environment": {
    "type": "fixed",
    "value": "dev"
  },
  "custom_tags.Project": {
    "type": "fixed",
    "value": "CustomerAnalytics"
  },
  "custom_tags.CostCenter": {
    "type": "fixed",
    "value": "CC-1001"
  },
  "autotermination_minutes": {
    "type": "fixed",
    "value": 20
  }
}
```

This example is intended for an applicable classic all-purpose compute policy.

Databricks records supported workload tags in its billing system tables, enabling project-level cost analysis.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



### **18.9 Databricks notebook: Analyze DBU usage**

**Cell 1 – View billable usage**

```
%sql
SELECT
    workspace_id,
    sku_name,
    usage_date,
    usage_quantity,
    usage_unit,
    custom_tags
FROM system.billing.usage
WHERE usage_date >= date_sub(current_date(), 30)
LIMIT 100;
```

**Cell 2 – Calculate DBU usage by project**

```
%sql
SELECT
    COALESCE(
        custom_tags['Project'],
        'Untagged'
    ) AS project,

    ROUND(
        SUM(usage_quantity),
        2
    ) AS total_dbus

FROM system.billing.usage

WHERE usage_date >= date_sub(current_date(), 30)
  AND usage_unit = 'DBU'

GROUP BY 1
ORDER BY total_dbus DESC;
```

Illustrative output:

Monthly DBU consumption by project

Customer Analytics

4,500 DBUs

Sales Analytics

3,200 DBUs

Fraud Detection

1,800 DBUs

Untagged

500 DBUs

**Cell 3 – Estimate cost using Databricks list prices**

```
%sql
SELECT
    COALESCE(
        u.custom_tags['Project'],
        'Untagged'
    ) AS project,

    p.currency_code,

    ROUND(
        SUM(
            u.usage_quantity *
            p.pricing.default
        ),
        2
    ) AS estimated_list_price_cost

FROM system.billing.usage AS u

JOIN system.billing.list_prices AS p
    ON u.sku_name = p.sku_name
   AND u.cloud = p.cloud
   AND u.usage_unit = p.usage_unit
   AND u.usage_end_time >= p.price_start_time
   AND (
       p.price_end_time IS NULL
       OR u.usage_end_time < p.price_end_time
   )

WHERE u.usage_date >= date_sub(current_date(), 30)

GROUP BY 1, 2
ORDER BY estimated_list_price_cost DESC;
```

This estimates cost using published list-price records. It does not necessarily equal your actual invoice after negotiated pricing, promotions, credits or additional infrastructure charges.

The billing system tables support usage monitoring across workspaces and tag-based attribution.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



### **18.10 Cost optimization strategies**

| Area                 | Optimization                                                     |
| -------------------- | ---------------------------------------------------------------- |
| Classic compute      | Right-size instances and enable appropriate autoscaling          |
| Interactive clusters | Configure auto-termination                                       |
| Batch pipelines      | Prefer suitable job compute instead of idle interactive clusters |
| Spot instances       | Use for fault-tolerant workloads where appropriate               |
| S3 raw archives      | Apply approved lifecycle transitions                             |
| Delta Lake           | Optimize file sizes and data layout                              |
| Networking           | Avoid unnecessary NAT and cross-region traffic                   |
| Streaming            | Select appropriate trigger frequency                             |
| SQL warehouses       | Configure suitable size and auto-stop                            |
| Observability        | Monitor expensive jobs and untagged resources                    |

**Trainer example:** Reducing an idle development cluster from running 24 hours a day to running 8 hours a day can reduce its time-based compute consumption by approximately two-thirds, assuming the same resources and rates while it is running.

## **19. Disaster recovery: Backup and replication**

### **19.1 What is disaster recovery?**

Disaster recovery (DR) is the process of restoring business-critical services and data after a significant failure.

Examples include AWS regional outages, accidental data deletion, infrastructure misconfiguration, credential compromise, application failures and storage corruption.

### **19.2 High availability vs disaster recovery**

| High availability                           | Disaster recovery                    |
| ------------------------------------------- | ------------------------------------ |
| Reduces service interruption                | Restores service after major failure |
| Often implemented across availability zones | Often implemented across regions     |
| Focuses on service continuity               | Focuses on restoration and failover  |
| Automatic recovery where supported          | Recovery workflow and orchestration  |
| Example: Multi-AZ infrastructure            | Example: Secondary AWS region        |

### **19.3 RPO and RTO**

**Recovery Point Objective (RPO):** Maximum acceptable amount of data loss, expressed as time.

**Recovery Time Objective (RTO):** Target maximum time required to restore the service after disruption.

### **19.4 Disaster recovery strategies**

| Strategy           | Description                                             | Relative cost  | Recovery speed      |
| ------------------ | ------------------------------------------------------- | -------------- | ------------------- |
| Backup and restore | Restore from retained backups                           | Low            | Slow                |
| Pilot light        | Maintain minimal recovery infrastructure                | Low to medium  | Moderate            |
| Warm standby       | Maintain scaled-down functional environment             | Medium to high | Faster              |
| Active-passive     | Primary deployment with standby deployment              | High           | Fast                |
| Active-active      | Multiple active deployments with coordinated processing | Very high      | Potentially fastest |

Select the strategy based on business requirements, workload criticality, data consistency and acceptable recovery objectives.

### **19.5 Databricks multi-region disaster recovery architecture**

Confirm Databricks feature availability, eligible region pairings and data residency requirements before selecting recovery regions.

### **19.6 S3 versioning**

S3 versioning preserves previous versions of objects when they are overwritten or deleted.

**orders.json – Version 1**

Original object

10:00 AM

**orders.json – Version 2**

Updated object

11:00 AM

**orders.json – Version 3**

Latest object

12:00 PM

**Delete marker**

Earlier versions remain recoverable unless removed

1:00 PM

Versioning protects against certain accidental overwrites and deletions but is not by itself a complete backup strategy.

### **19.7 S3 replication**

S3 supports:

| Replication type               | Purpose                                                |
| ------------------------------ | ------------------------------------------------------ |
| Same-Region Replication (SRR)  | Replicate objects to another bucket in the same region |
| Cross-Region Replication (CRR) | Replicate objects to another AWS region                |
| S3 Batch Replication           | Replicate eligible existing objects                    |

For standard replication configurations, versioning must be enabled on the source and destination buckets. The replication IAM role and appropriate KMS authorization must also be configured.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.aws.amazon.com\&sz=32)

Amazon Simple Storage Service



### **19.8 Practical lab: Configure S3 Cross-Region Replication**

[Setup Cross Region Replication in S3 | Cloud Blog Pro](https://images.openai.com/static-rsc-4/OYK6KhsjP9nd8OkUThuFUC31EFIlW5ENck2Bgi5uCWeP-h5Wztq-LBPlO3WJsbzqEVYyVyzh26bFaC-vO6VKdzm65lCCwe9TCOf-QHAshTKjNVtNCaSGiva3RbqvUi7rwlHyREH0QXERc2ccoqZ35Ce9lzUyXRauKCzMW7HuOkA?purpose=inline)

[Replicate Data within and between AWS Regions using Amazon S3 Replication - Replicate Data within and between AWS Regions](https://images.openai.com/static-rsc-4/nZSVNfkDRPwbvy9wMH9vhmQqV45ABl3GngIv0J4Y8iFkX6mneMlkYLoDSgBlPPOMB0yOriVZ_WKZfiVkByLCRrO0GMpAPyBsK_tnfMSuVg2Jps5hY2bdX56Bg8ZSk-yGmOOHlOzo0iCLfkAK0FYqHLIsPCihcw2ObmG670ZsRqA?purpose=inline)

[Modern data protection architecture on Amazon S3: Part 1 | AWS Storage Blog](https://images.openai.com/static-rsc-4/Jq50XrMlAsnLgDhI1ufb2YLO5a_yZ-R0tvwiEhfIYlwxIuR6eAtMHaqteM87eFY1lS3LO4993z3KgNBgMfzdluieeGUk9SvFFg5dF29ynk1F5rbS-CX5ce70F3jCHpH-KlXowJiDytsQ4TMdTWZVpLlFKlxscHxaw2ySBhFc_Lo?purpose=inline)

9

Step 1: Create the source bucket.

```
enterprise-primary-data-123456789012
Region: ap-south-1
```

Step 2: Create the destination bucket.

```
enterprise-dr-data-123456789012
Region: ap-south-2
```

Step 3: Enable versioning on both buckets.

Step 4: Open the source bucket → Management → Replication rules → Create replication rule.

Configure:

| Setting          | Value                           |
| ---------------- | ------------------------------- |
| Rule name        | `raw-data-dr-replication`       |
| Status           | Enabled                         |
| Source prefix    | `raw/`                          |
| Destination      | Recovery-region bucket          |
| IAM role         | Approved S3 replication role    |
| KMS replication  | Configure when using SSE-KMS    |
| Existing objects | Use Batch Replication if needed |

Step 5: Upload a sample raw file to the source bucket.

Step 6: Check the object's replication status and verify its presence in the destination bucket.

Replication is asynchronous, so do not assume immediate completion.

### **19.9 Delta Lake backup and recovery**

Delta Lake provides multiple recovery-related capabilities.

| Mechanism           | Purpose                                                        |
| ------------------- | -------------------------------------------------------------- |
| Time Travel         | Read a previous table version                                  |
| RESTORE TABLE       | Restore an earlier table state                                 |
| DEEP CLONE          | Create an independent copy of table data                       |
| SHALLOW CLONE       | Create a clone referencing source data                         |
| Storage replication | Replicate underlying objects                                   |
| Managed DR          | Replicate supported Databricks assets and orchestrate recovery |

Time Travel is not a long-term backup solution because retention policies and `VACUUM` can remove files required to reconstruct previous versions.

A shallow clone is also not an independent backup of the data.

### **19.10 Databricks practical notebook: Create and validate a Delta backup**

**Cell 1 – Create backup schema**

```
%sql
CREATE SCHEMA IF NOT EXISTS
enterprise_dev.backup;
```

**Cell 2 – Create an independent Delta table copy**

```
%sql
CREATE OR REPLACE TABLE
enterprise_dev.backup.orders_demo
DEEP CLONE
enterprise_dev.bronze.orders_demo;
```

**Cell 3 – Compare row counts**

```
%sql
SELECT
    'Source' AS table_type,
    COUNT(*) AS row_count
FROM enterprise_dev.bronze.orders_demo

UNION ALL

SELECT
    'Backup' AS table_type,
    COUNT(*) AS row_count
FROM enterprise_dev.backup.orders_demo;
```

Expected output:

| table_type | row_count |
| ---------- | --------- |
| Source     | 5         |
| Backup     | 5         |

**Cell 4 – Validate record-level differences**

```
%sql
SELECT *
FROM enterprise_dev.bronze.orders_demo

EXCEPT ALL

SELECT *
FROM enterprise_dev.backup.orders_demo;
```

Expected output:

```
0 rows
```

Perform the reverse comparison as well to confirm the backup contains no extra records.

**Cell 5 – Simulate source modification**

```
%sql
DELETE FROM enterprise_dev.bronze.orders_demo
WHERE order_id = 101;
```

**Cell 6 – Verify source and backup independence**

```
%sql
SELECT
    'Source' AS table_type,
    COUNT(*) AS row_count
FROM enterprise_dev.bronze.orders_demo

UNION ALL

SELECT
    'Backup' AS table_type,
    COUNT(*) AS row_count
FROM enterprise_dev.backup.orders_demo;
```

Expected output:

| table_type | row_count |
| ---------- | --------- |
| Source     | 4         |
| Backup     | 5         |

The backup retains the copied records even after the source table is modified.

**Cell 7 – Recover the missing record**

```
%sql
INSERT INTO enterprise_dev.bronze.orders_demo

SELECT b.*
FROM enterprise_dev.backup.orders_demo b

LEFT ANTI JOIN
enterprise_dev.bronze.orders_demo s

ON b.order_id = s.order_id;
```

**Cell 8 – Verify recovery**

```
%sql
SELECT COUNT(*) AS recovered_count
FROM enterprise_dev.bronze.orders_demo;
```

Expected output:

| recovered_count |
| --------------- |
| 5               |

This laboratory demonstrates an independent Delta data copy in the same environment. True regional disaster recovery requires storage and metadata recovery in a separate region.

### **19.11 Databricks managed disaster recovery**

Databricks also provides managed disaster recovery capabilities for supported deployments.

These can help replicate workspace resources, Unity Catalog metadata and supported managed-table data, as well as coordinate regional failover.

For unsupported assets or custom recovery requirements, organizations may need additional Terraform deployment, data replication and application recovery workflows.&#x20;

[image](https://www.google.com/s2/favicons?domain=https://docs.databricks.com\&sz=32)

Databricks on AWS+1



### **19.12 Why S3 replication alone is insufficient for Databricks DR**

Copying S3 files does not automatically recreate the entire Databricks platform.

| Component                 | Recovery mechanism                                           |
| ------------------------- | ------------------------------------------------------------ |
| Raw files                 | S3 replication or backup                                     |
| Delta managed tables      | Managed DR or supported Delta replication workflows          |
| Workspace infrastructure  | Terraform or managed DR                                      |
| Unity Catalog metadata    | Managed DR or controlled metadata recovery                   |
| Permissions               | Terraform or supported metadata replication                  |
| Notebooks and source code | Git repositories                                             |
| Jobs and pipelines        | Declarative Automation Bundles or Terraform                  |
| Secrets                   | Secure regional provisioning or supported secret replication |
| IAM roles and policies    | Terraform                                                    |
| KMS keys                  | Appropriate regional key strategy                            |
| Streaming progress        | Coordinated checkpoint recovery or replay                    |
| Terraform state           | Remote state versioning and recovery                         |

Copying active Delta table files asynchronously may leave the destination temporarily inconsistent with the transaction log. Use a supported, transaction-consistent replication or backup strategy and validate the recovered tables before activating workloads.

### **19.13 Disaster recovery runbook**

1. Detect the primary-region failure and assess its impact.
2. Declare a disaster according to the approved recovery policy.
3. Stop or fence primary writers where possible to avoid conflicting writes.
4. Verify data replication status and identify the latest consistent recovery point.
5. Activate or provision the recovery workspace.
6. Recover metadata, permissions, credentials and external locations.
7. Resume ingestion and transformation workloads using validated checkpoint or replay strategies.
8. Validate row counts, business totals and data quality.
9. Redirect consumers and downstream applications.
10. Document the achieved RPO and RTO and plan a controlled failback.

# **Part 5: End-to-end enterprise architecture**

## **20. Real-world case study: E-commerce Lakehouse platform**

### **20.1 Business requirements**

An e-commerce organization wants to build an AWS-based Databricks data platform that processes orders, customer information, product data, payment events and inventory records.

The organization requires isolated development and production environments, centralized governance, infrastructure automation, encrypted data storage, cost allocation and disaster recovery.

### **20.2 Proposed enterprise architecture**

### **20.3 Implementation sequence**

| Phase | Implementation                                       |
| ----- | ---------------------------------------------------- |
| 1     | Establish AWS accounts and IAM deployment roles      |
| 2     | Bootstrap Terraform remote state                     |
| 3     | Provision VPC, subnets and network endpoints         |
| 4     | Provision S3 buckets and KMS keys                    |
| 5     | Create Databricks workspace                          |
| 6     | Create or assign regional Unity Catalog metastore    |
| 7     | Configure storage credentials and external locations |
| 8     | Create catalogs and medallion schemas                |
| 9     | Apply groups, grants and compute policies            |
| 10    | Deploy ingestion and transformation workloads        |
| 11    | Configure auditing, monitoring and cost tagging      |
| 12    | Configure and test disaster recovery                 |

## **21. Common enterprise troubleshooting scenarios**

| Problem                              | Possible causes                                     | Troubleshooting approach                            |
| ------------------------------------ | --------------------------------------------------- | --------------------------------------------------- |
| Terraform cannot authenticate to AWS | Expired SSO session or wrong profile                | Run `aws sts get-caller-identity`                   |
| Databricks API returns 401           | Invalid OAuth credentials or incorrect host         | Check service principal authentication              |
| Databricks API returns 403           | Insufficient account or workspace privileges        | Review assigned roles                               |
| Workspace stuck in provisioning      | IAM, S3 or network configuration issues             | Check workspace deployment status and AWS resources |
| Classic cluster fails to start       | Subnet IP exhaustion, EC2 quota or networking issue | Inspect cluster event logs and AWS quotas           |
| S3 AssumeRole failure                | Incorrect principal or external ID                  | Validate IAM trust policy                           |
| Self-assumption failure              | Missing role self-trust                             | Update IAM trust and permissions                    |
| KMS access denied                    | Missing IAM or key-policy authorization             | Review KMS key configuration                        |
| Terraform state lock error           | Concurrent execution or orphaned lock               | Verify active executions before unlocking           |
| Resource already exists              | Resource was created outside the current state      | Import the existing resource                        |
| Terraform plans resource replacement | Immutable property changed                          | Review replacement impact                           |
| Catalog creation denied              | Missing Unity Catalog privileges                    | Grant `CREATE CATALOG` as appropriate               |
| Serverless cannot access S3          | IAM, bucket policy or network restriction           | Check storage credential and NCC configuration      |
| Unexpected cost increase             | Idle compute, data growth or network charges        | Inspect AWS and Databricks billing                  |
| Recovery data is inconsistent        | Incomplete replication or mismatched Delta snapshot | Validate and recover a consistent table version     |

## **22. Important interview questions and answers**

| Interview question                                                             | Expected answer                                                                                                          |
| ------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------ |
| Why does Databricks use S3?                                                    | To provide scalable, durable object storage for data and associated assets.                                              |
| Why is an IAM role preferred over access keys?                                 | Roles provide temporary credentials and reduce long-lived credential exposure.                                           |
| What is the difference between trust policy and permissions policy?            | Trust defines who can assume a role; permissions define what the role can do.                                            |
| What is an external ID?                                                        | A condition value used to protect third-party role assumption against confused-deputy risks.                             |
| What is an S3 gateway endpoint?                                                | Private network access to S3 through supported VPC routing.                                                              |
| What is the difference between SSE-S3 and SSE-KMS?                             | They use different key-management mechanisms; SSE-KMS provides KMS-based access control and auditing.                    |
| What is Terraform state?                                                       | The mapping between Terraform configuration and managed infrastructure.                                                  |
| What is infrastructure drift?                                                  | A difference between the desired configuration and actual infrastructure.                                                |
| What is Terraform state locking?                                               | Prevents concurrent modifications to the same state.                                                                     |
| What is the difference between Terraform plan and apply?                       | Plan previews changes; apply executes approved changes.                                                                  |
| What is a Terraform module?                                                    | A reusable collection of infrastructure configuration.                                                                   |
| Does tfvars isolate Terraform state?                                           | No. A separate workspace or backend configuration is required.                                                           |
| What is the difference between a Databricks workspace and Terraform workspace? | A Databricks workspace hosts platform activities; a Terraform CLI workspace separates state instances.                   |
| Can multiple Databricks workspaces share a metastore?                          | Yes, workspaces in the same account and region can share a regional metastore.                                           |
| What is a storage credential?                                                  | A Unity Catalog object representing cloud storage authentication.                                                        |
| What is an external location?                                                  | A governed cloud storage path associated with a storage credential.                                                      |
| Can S3 lifecycle policies delete active Delta files?                           | They technically can, but doing so may corrupt the table and must be avoided.                                            |
| What is RPO?                                                                   | Maximum acceptable data loss expressed as time.                                                                          |
| What is RTO?                                                                   | Target time to restore a service after disruption.                                                                       |
| Is Delta Time Travel a disaster recovery solution?                             | Not by itself; it depends on retained transaction history and data files.                                                |
| Why use Deep Clone for backup?                                                 | It creates an independent copy of table data.                                                                            |
| Is Terraform sufficient for backing up Databricks?                             | No. Terraform recreates declared infrastructure, but data, secrets and other runtime assets require recovery mechanisms. |

## **23. Recommended classroom training schedule**

| Session   | Topics                                              | Duration       |
| --------- | --------------------------------------------------- | -------------- |
| Session 1 | AWS fundamentals, S3, storage classes and lifecycle | 1.5 hours      |
| Session 2 | IAM, cross-account roles, Unity Catalog access      | 1.5 hours      |
| Session 3 | VPC, network isolation, KMS and Secrets Manager     | 1.5 hours      |
| Session 4 | IaC, Terraform fundamentals and S3 practical lab    | 2 hours        |
| Session 5 | Databricks workspace and Unity Catalog provisioning | 2 hours        |
| Session 6 | Environments, modules and remote state              | 1.5 hours      |
| Session 7 | Security, cost optimization and disaster recovery   | 1.5 hours      |
| Session 8 | End-to-end validation and interview scenarios       | 1 hour         |
| **Total** |                                                     | **12.5 hours** |

## **24. Student hands-on completion checklist**

## **Module 10 practical assignments**

0/16 completed

Create an encrypted S3 bucket with Terraform

Configure S3 versioning and lifecycle policies

Understand IAM trust and permissions policies

Configure an IAM role for Unity Catalog

Validate a storage credential and external location

Understand VPC and private endpoint architecture

Retrieve an authorized secret from Secrets Manager

Provision a Databricks workspace using Terraform

Assign a Unity Catalog metastore

Create Bronze, Silver and Gold schemas

Execute the end-to-end PySpark notebook

Create development and production Terraform configurations

Build a reusable S3 Terraform module

Migrate Terraform state to an S3 backend

Configure resource tags and analyze Databricks usage

Create and validate a Delta Deep Clone backup

&#x20;Copy checklist

## **25. Official documentation and reference materials**

| Topic                       | Official documentation                                                                                                                                                 |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Databricks AWS architecture | [High-level architecture](https://docs.databricks.com/aws/en/getting-started/high-level-architecture/?utm_source=chatgpt.com)                                          |
| AWS S3                      | [Amazon S3 User Guide](https://docs.aws.amazon.com/AmazonS3/latest/userguide/?utm_source=chatgpt.com)                                                                  |
| AWS IAM                     | [IAM User Guide](https://docs.aws.amazon.com/IAM/latest/UserGuide/introduction.html?utm_source=chatgpt.com)                                                            |
| AWS VPC                     | [Amazon VPC documentation](https://docs.aws.amazon.com/vpc/latest/userguide/?utm_source=chatgpt.com)                                                                   |
| AWS KMS                     | [KMS Developer Guide](https://docs.aws.amazon.com/kms/latest/developerguide/?utm_source=chatgpt.com)                                                                   |
| Secrets Manager             | [Secrets Manager documentation](https://docs.aws.amazon.com/secretsmanager/latest/userguide/?utm_source=chatgpt.com)                                                   |
| Terraform                   | [HashiCorp Terraform documentation](https://developer.hashicorp.com/terraform/docs?utm_source=chatgpt.com)                                                             |
| Databricks provider         | [Terraform Registry](https://registry.terraform.io/providers/databricks/databricks/latest/docs?utm_source=chatgpt.com)                                                 |
| Workspace provisioning      | [AWS workspace Terraform setup](https://docs.databricks.com/aws/en/getting-started/starter-journey/infra-setup/create-workspaces/aws/terraform?utm_source=chatgpt.com) |
| Unity Catalog               | [Automate Unity Catalog using Terraform](https://docs.databricks.com/aws/en/dev-tools/terraform/automate-uc?utm_source=chatgpt.com)                                    |
| Terraform remote state      | [S3 backend configuration](https://developer.hashicorp.com/terraform/language/backend/s3?utm_source=chatgpt.com)                                                       |
| Cost monitoring             | [Databricks billing system tables](https://docs.databricks.com/aws/en/admin/usage/system-tables?utm_source=chatgpt.com)                                                |
| Disaster recovery           | [Databricks DR documentation](https://docs.databricks.com/aws/en/admin/disaster-recovery?utm_source=chatgpt.com)                                                       |

## **Important implementation notes**

- The module uses a classic AWS Databricks workspace as the primary infrastructure-provisioning example, while explaining serverless differences separately.
- Since you have previously used Databricks Community/Free Edition for training, students without enterprise account access can practice the Terraform AWS labs and supported PySpark notebooks independently. Account-level Databricks provisioning requires additional access.
- The examples use Mumbai as the illustrative AWS deployment region. Account IDs, resource names, credentials and regions must be customized.
- The full workspace provisioning procedure follows the official Databricks deployment guide. I could verify that guide, but could not directly inspect the linked GitHub template files; therefore, exact template variables should be confirmed from its README after cloning.
- The configurations are documentation-based examples, not deployments I executed against a live AWS or Databricks account. Outputs are expected or illustrative.
- Use a dedicated sandbox for practical labs. Review costs before deploying NAT gateways, compute, KMS keys and other billable infrastructure, and never run destructive Terraform commands against production resources.

**Key takeaway for students:** A production Databricks platform is not simply Spark notebooks running on cloud infrastructure. It combines cloud storage, networking, identity management, data governance, infrastructure automation, security, cost management and disaster recovery into one integrated architecture.
