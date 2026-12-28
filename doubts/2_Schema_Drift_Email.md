# How to configure automatic email alerts in Databricks

Databricks provides built-in email notifications through **Lakeflow Jobs (Workflows)**. You don't need SMTP configuration, Gmail passwords, AWS SES or additional Python libraries for standard failure alerts.

For your schema validation scenario, we will configure an email whenever schema validation fails.

## 1. Architecture

```mermaid
flowchart TD
    A[Incoming CSV File] --> B[Schema Validation Notebook]
    B --> C{Schema Valid?}
    C -->|Yes| D[Execute ETL Pipeline]
    C -->|No| E[Raise Python Exception]
    E --> F[Databricks Task Fails]
    F --> G[Automatic Email Notification]
    G --> H[Data Engineering Team]
```

## 2. Create a notebook to test email notifications

Create a Python notebook named `01_Schema_Validation`.

Paste the following code.

```python
expected_columns = [
    "customer_id",
    "customer_name",
    "age",
    "salary"
]

actual_columns = [
    "customer_id",
    "customer_name",
    "salary",
    "email"
]

missing = set(expected_columns) - set(actual_columns)

additional = set(actual_columns) - set(expected_columns)

if missing or additional:

    raise Exception(
        f"""
        SCHEMA VALIDATION FAILED

        File Name: customers.csv
        Missing Columns: {missing}
        Additional Columns: {additional}

        Please contact the source team.
        """
    )

print("Schema validation successful")
```

This notebook will intentionally fail so that we can test the email notification.

## 3. Create a Databricks job

1. Open your Databricks workspace.
2. Click **Jobs & Pipelines** in the left sidebar.
3. Click **Create → Job**.
4. Enter the job name `Customer_ETL_Pipeline`.
5. Add a notebook task.

Configure the following settings.

| Setting | Value |
|---|---|
| Task name | Schema_Validation |
| Type | Notebook |
| Source | Workspace |
| Notebook path | 01_Schema_Validation |
| Compute | Serverless, if available |
| Retries | 0 for testing |

Save the task.

## 4. Configure email notifications

There are two ways to configure notifications.

### Method 1 — Job-level email notification

Use this when you want an email whenever the overall job fails.

1. Open `Customer_ETL_Pipeline`.
2. Locate the **Job details** panel on the right.
3. Scroll down to **Job notifications**.
4. Click **Edit notifications**.
5. Click **Add notification**.
6. Select **Email address** under Destination.
7. Enter your email address.
8. Select **Failure**.
9. Click **Save**.

Databricks requires `CAN MANAGE` or `IS OWNER` permission to configure job notifications. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/notifications?utm_source=chatgpt.com)

### Notification configuration

| Configuration | Selection |
|---|---|
| Destination | Email address |
| Email | yourname@gmail.com |
| Start | ☐ |
| Success | ☐ |
| Failure | ☑ |
| Duration warning | ☐ |
| Streaming backlog | ☐ |

You can add multiple email recipients using **Add notification**.

### Method 2 — Task-level email notification (Recommended)

Use this when you specifically want an alert for schema validation failure.

1. Open **Jobs & Pipelines**.
2. Select your job.
3. Open the **Tasks** tab.
4. Select the `Schema_Validation` task.
5. Locate **Notifications** in the task configuration.
6. Click **Add**.
7. Select **Email address**.
8. Enter your email address.
9. Select **Failure**.
10. Save the configuration.

Task-level notifications can also be configured to wait until the final retry before sending an alert. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/notifications?utm_source=chatgpt.com)

## 5. Test the email notification

1. Open your job.
2. Click **Run now**.
3. Wait for the notebook execution to complete.
4. The task should enter the **Failed** state.
5. Check your email inbox and spam folder.

### Expected email example

The following is an illustrative example. Databricks controls the actual email format.

```text
Subject: Databricks Job Failed - Customer_ETL_Pipeline

Job Name: Customer_ETL_Pipeline
Task Name: Schema_Validation
Status: FAILED

View Run: [Databricks Run Link]
```

Open the failed task run to inspect the detailed exception.

```text
SCHEMA VALIDATION FAILED

File Name: customers.csv
Missing Columns: {'age'}
Additional Columns: {'email'}

Please contact the source team.
```

**Important:** You must execute the notebook through the configured job to test job notifications. Manually clicking Run All inside the notebook will not trigger the job's email notification.

## 6. Schedule automatic execution

To run validation every morning at 6 AM:

1. Open your job.
2. Click **Add trigger**.
3. Select **Scheduled**.
4. Configure the following settings.

| Setting | Value |
|---|---|
| Frequency | Daily |
| Time | 06:00 AM |
| Time zone | Asia/Kolkata |
| Quartz Cron | `0 0 6 * * ?` |

5. Save the schedule.

Now Databricks will automatically execute validation and send an email if it fails.

## 7. Job-level vs. task-level notifications

| Feature | Job-level | Task-level |
|---|---|---|
| Overall pipeline failure | Yes | Specific task only |
| Schema validation failure | Depends on final job status | Yes |
| Individual retry failure | No | Configurable |
| Different recipients per task | No | Yes |
| Recommended for | Overall monitoring | Specific failure monitoring |

## 8. How to send customized emails?

If you want the email body itself to contain missing columns, file names, rejected record counts and other business details, consider these approaches.

| Approach | Custom email body | Setup complexity |
|---|---|---|
| Databricks built-in notification | Limited | Easy |
| AWS SES | Yes | Medium |
| SMTP using Python | Yes | Medium |
| AWS SNS with Lambda | Yes | Medium |
| Webhook with external service | Yes | Medium |

For your current practical lab, I recommend starting with **Databricks task-level failure notifications**.

If you are using a free trial and do not receive emails, also check whether your account administrator has restricted eligible notification recipients. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/notifications?utm_source=chatgpt.com)
