# Module 9: Databricks Orchestration & CI/CD

This module focuses on how data engineering teams move from manually executing Databricks notebooks to building **automated, reliable, monitored and production-ready data pipelines**.

We will cover all 16 topics from scratch, including theoretical concepts, architecture, industrial use cases, practical implementation, failure scenarios and interview-oriented understanding.

## Downloadable training materials

| Material | Download |
|---|---|
| Complete 28-page Word training manual | Module09_Manual.docx[Module09_Manual.docx](sandbox:/workspace/scratch/5cf273724f42/Module09_Manual.docx) |
| Six hands-on labs with Python, YAML and SQL | Module09_Labs.zip[Module09_Labs.zip](sandbox:/workspace/scratch/5cf273724f42/Module09_Labs.zip) |
| Additional end-to-end Bronze, Silver, Gold and audit notebook | Module09_Retail_Delta.py[Module09_Retail_Delta.py](sandbox:/workspace/scratch/5cf273724f42/Module09_Retail_Delta.py) |

The additional notebook demonstrates actual Delta table operations, duplicate prevention, data quality validation, business corrections and pipeline auditing.

The four local Python tests have passed. The Databricks-specific notebook has been syntax-checked, but execution against a live Databricks workspace is still required.

---

# Part 1: Understanding Orchestration

## 1. Databricks Workflows overview

### 1.1 What is orchestration?

Orchestration is the automated coordination, scheduling, execution and monitoring of multiple dependent processes to achieve a business objective.

Consider a data engineer who has developed five notebooks.

| Notebook | Responsibility |
|---|---|
| 01_Ingestion | Read CSV files from AWS S3 |
| 02_Bronze | Store raw data in Delta tables |
| 03_Silver | Clean data and remove duplicates |
| 04_Gold | Calculate business aggregations |
| 05_Reporting | Prepare data for dashboards |

During development, the engineer can execute these notebooks manually.

However, in production:

- Thousands of files might arrive every day.
- Different datasets might arrive at different times.
- Some notebooks might fail.
- Some tasks might execute in parallel.
- Business reports must be available before a specific deadline.
- Operations teams must receive notifications when failures occur.

Manually managing this process becomes impractical.

This is where orchestration becomes necessary.

### 1.2 What are Databricks Workflows?

Databricks Workflows, currently called **Lakeflow Jobs**, is the native orchestration capability of Databricks.

It allows data engineers to define, execute, schedule and monitor workflows containing multiple tasks.

A task can execute notebooks, Python scripts, SQL queries, pipelines and other supported workloads. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/?utm_source=chatgpt.com)

### 1.3 Real-world architecture

Consider an e-commerce organization.

```mermaid
flowchart TD
    A[AWS S3 Orders] --> D[Databricks Lakeflow Job]
    B[Customer Database] --> D
    C[Product REST API] --> D

    D --> E[Orders Ingestion]
    D --> F[Customer Ingestion]
    D --> G[Product Ingestion]

    E --> H[Bronze Delta Tables]
    F --> H
    G --> H

    H --> I[Data Quality Validation]

    I -->|Passed| J[Silver Tables]
    I -->|Failed| K[Quarantine and Alert]

    J --> L[Gold Aggregations]
    L --> M[Power BI Dashboard]
```

The orchestration engine determines:

- When ingestion should start.
- Which tasks can run simultaneously.
- Which tasks must wait.
- What happens when validation fails.
- Whether a task should be retried.
- Who should receive a failure notification.

### 1.4 Important terminology

| Term | Explanation |
|---|---|
| Job | Complete workflow definition |
| Task | Individual unit of work inside a job |
| Run | One execution of a job |
| Task run | Execution of an individual task |
| Trigger | Event that starts a job |
| Dependency | Relationship controlling task execution |
| DAG | Directed acyclic graph representing task relationships |
| Retry | Additional attempt after failure |
| Timeout | Maximum permitted execution duration |
| Repair run | Re-execution of selected failed or affected tasks |
| SLA | Service Level Agreement |
| Idempotency | Repeating an operation produces the same intended business result |

### 1.5 Databricks Job vs Spark Job

This is an important interview question.

| Feature | Databricks Job | Spark Job |
|---|---|---|
| Purpose | Workflow orchestration | Distributed data processing |
| Created by | User, API or bundle | Spark action |
| Contains | Workflow tasks | Spark stages |
| Scheduling | Lakeflow Jobs | Spark scheduler |
| Example | Execute five notebooks | Execute `df.count()` |
| Monitoring | Jobs & Pipelines | Spark UI, where available |

A single Databricks notebook task can generate multiple Spark jobs.

```mermaid
flowchart TD
    A[Databricks Job] --> B[Ingestion Notebook]
    A --> C[Transformation Notebook]

    B --> D[Spark Job 1]
    B --> E[Spark Job 2]

    D --> F[Stage 1]
    D --> G[Stage 2]

    F --> H[Spark Tasks]
    G --> I[Spark Tasks]
```

### 1.6 Alternatives to Databricks Workflows

| Tool | Suitable use case |
|---|---|
| Databricks Lakeflow Jobs | Databricks-centric workloads |
| Apache Airflow | Complex orchestration across multiple platforms |
| AWS Step Functions | AWS service orchestration |
| Azure Data Factory | Azure and hybrid data integration |
| Google Cloud Composer | Managed Apache Airflow |
| Control-M | Enterprise batch scheduling |

An organization using SAP, AWS Glue, Databricks, Snowflake and external APIs might use Airflow as the central orchestrator and Lakeflow Jobs for Databricks-specific processing.

---

# 2. Creating a job with multiple tasks

## 2.1 Why do we need multiple tasks?

Suppose we have one notebook containing 2,000 lines of code.

It performs:

1. File ingestion.
2. Schema validation.
3. Duplicate removal.
4. Business transformations.
5. Aggregation.
6. Data publishing.

If the final aggregation fails, rerunning the entire notebook could repeat expensive ingestion and transformation operations.

Splitting the pipeline into multiple tasks improves:

- Failure isolation.
- Maintainability.
- Parallel processing.
- Monitoring.
- Reusability.
- Recovery.
- Resource allocation.

## 2.2 Industrial use case — Retail sales pipeline

A retail company receives daily sales transactions.

### Business requirements

- Read sales transactions.
- Store raw records in Bronze.
- Identify invalid records.
- Remove duplicates.
- Calculate total sales.
- Publish the results to Gold.
- Alert the support team when processing fails.

### Workflow design

```mermaid
flowchart TD
    A[Task 1: Ingestion] --> B[Task 2: Bronze]
    B --> C[Task 3: Data Quality]
    C --> D{Quality Passed?}

    D -->|Yes| E[Task 4: Silver]
    D -->|No| F[Task 5: Quarantine]

    E --> G[Task 6: Gold]
    G --> H[Task 7: Reporting]

    F --> I[Notify Data Steward]
```

# Practical Lab 1 — Create a multi-task workflow

## Step 1: Create the notebooks

In Databricks:

1. Open **Workspace**.
2. Create a folder named `Module_09`.
3. Create the following Python notebooks.

| Notebook | Task name |
|---|---|
| 01_Bronze | bronze |
| 02_Validation | validation |
| 03_Silver | silver |
| 04_Gold | gold |

Use a disposable catalog and schema where you have permission to create tables.

The following example uses `workspace.default`. Replace these names consistently if your workspace uses a different catalog or schema.

## Notebook 1 — Bronze ingestion

### Cell 1: Create sample data

```python
from pyspark.sql import functions as F

data = [
    (101, "Laptop", 50000),
    (102, "Mobile", 20000),
    (103, "Keyboard", 1500),
    (104, "Mouse", -500),
    (105, "Monitor", 12000),
    (102, "Mobile", 20000)
]

columns = [
    "order_id",
    "product",
    "amount"
]

df = spark.createDataFrame(data, columns)

display(df)
```

### Expected output

| order_id | product | amount |
|---:|---|---:|
| 101 | Laptop | 50000 |
| 102 | Mobile | 20000 |
| 103 | Keyboard | 1500 |
| 104 | Mouse | -500 |
| 105 | Monitor | 12000 |
| 102 | Mobile | 20000 |

The dataset deliberately contains one negative transaction and one duplicate transaction.

### Cell 2: Add audit columns

```python
df_bronze = (
    df.withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )
    .withColumn(
        "source_system",
        F.lit("RETAIL")
    )
)

display(df_bronze)
```

### Cell 3: Write Bronze table

```python
(
    df_bronze.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.default.m09_bronze_orders"
    )
)

print("Bronze load completed")
```

### Expected output

```text
Bronze load completed
```

This example uses overwrite because it processes a complete training snapshot. An incremental production pipeline would require an appropriate append, MERGE or bounded replacement strategy.

---

## Notebook 2 — Data quality validation

### Cell 1: Read Bronze data

```python
from pyspark.sql import functions as F

df = spark.table(
    "workspace.default.m09_bronze_orders"
)

display(df)
```

### Cell 2: Perform data quality checks

```python
total_records = df.count()

invalid_records = df.filter(
    (F.col("amount") <= 0) |
    F.col("amount").isNull() |
    F.col("order_id").isNull()
).count()

duplicate_records = (
    total_records -
    df.dropDuplicates(["order_id"]).count()
)

print("Total records:", total_records)
print("Invalid records:", invalid_records)
print("Duplicate records:", duplicate_records)
```

### Expected output

```text
Total records: 6
Invalid records: 1
Duplicate records: 1
```

### Cell 3: Pass results to downstream tasks

```python
dbutils.jobs.taskValues.set(
    key="invalid_count",
    value=invalid_records
)

dbutils.jobs.taskValues.set(
    key="total_count",
    value=total_records
)
```

Task values allow one task to communicate small results to another task within the same job run. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/task-values?utm_source=chatgpt.com)

---

## Notebook 3 — Silver transformation

### Cell 1: Clean the data

```python
from pyspark.sql import functions as F

df = spark.table(
    "workspace.default.m09_bronze_orders"
)

df_silver = (
    df.filter(
        (F.col("amount") > 0) &
        F.col("order_id").isNotNull()
    )
    .dropDuplicates(["order_id"])
)

display(df_silver.orderBy("order_id"))
```

### Expected output

| order_id | product | amount |
|---:|---|---:|
| 101 | Laptop | 50000 |
| 102 | Mobile | 20000 |
| 103 | Keyboard | 1500 |
| 105 | Monitor | 12000 |

### Cell 2: Write Silver data

```python
(
    df_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.default.m09_silver_orders"
    )
)

print("Silver load completed")
```

In production, if duplicate order IDs have different amounts, use a deterministic business rule such as the most recent update timestamp.

---

## Notebook 4 — Gold aggregation

```python
from pyspark.sql import functions as F

df = spark.table(
    "workspace.default.m09_silver_orders"
)

df_gold = df.agg(
    F.count("*").alias("total_orders"),
    F.sum("amount").alias("total_revenue"),
    F.avg("amount").alias("average_order_value")
)

display(df_gold)
```

### Expected output

| total_orders | total_revenue | average_order_value |
|---:|---:|---:|
| 4 | 83500 | 20875.0 |

### Write Gold table

```python
(
    df_gold.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.default.m09_gold_sales"
    )
)

print("Gold load completed")
```

## Step 2: Create the Databricks job

1. Navigate to **Jobs & Pipelines**.
2. Select **Create → Job**.
3. Enter the job name `Retail_Daily_Sales`.
4. Select task type **Notebook**.
5. Select the first notebook.
6. Choose available serverless or compatible classic compute.
7. Save the task.
8. Add the remaining tasks.

### Task configuration

| Task | Notebook | Depends on |
|---|---|---|
| bronze | 01_Bronze | None |
| validation | 02_Validation | bronze |
| silver | 03_Silver | validation |
| gold | 04_Gold | silver |

Click **Run now** and inspect the task outputs.

This first lab follows a permissive quality policy where invalid records are removed. The next section demonstrates a stricter policy that blocks publication.

---

# 3. Task dependencies and conditional execution

## 3.1 What is a task dependency?

A dependency defines the execution relationship between tasks.

For example, a Gold aggregation should run only when the required Silver tables are available.

### Sequential execution

```mermaid
flowchart LR
    A[Bronze] --> B[Silver]
    B --> C[Gold]
    C --> D[Dashboard]
```

Each task waits for its predecessor.

### Parallel execution

```mermaid
flowchart TD
    A[Start] --> B[Orders]
    A --> C[Customers]
    A --> D[Products]

    B --> E[Build Sales Fact]
    C --> E
    D --> E

    E --> F[Publish Gold]
```

Independent ingestion tasks can run concurrently.

### Performance comparison

Assume the following processing durations.

| Task | Duration |
|---|---:|
| Orders ingestion | 20 minutes |
| Customer ingestion | 15 minutes |
| Product ingestion | 10 minutes |
| Final aggregation | 10 minutes |

Sequential execution:

\[
20+15+10+10=55\text{ minutes}
\]

Ideal parallel execution:

\[
\max(20,15,10)+10=30\text{ minutes}
\]

The ideal saving is approximately **45.45%**, before considering compute contention and startup overhead.

## 3.2 Run if conditions

Databricks supports different dependency conditions. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/run-if?utm_source=chatgpt.com)

| Condition | Meaning | Industrial use case |
|---|---|---|
| All succeeded | All required parents succeed | Gold processing |
| At least one succeeded | One or more parents succeed | Alternative data sources |
| None failed | No parents fail and at least one succeeds | Optional processing |
| All done | Dependencies finish | Audit and cleanup |
| At least one failed | A parent fails | Incident handling |
| All failed | Every parent fails | Disaster fallback |

Excluded conditional branches have special handling. A task whose dependencies are all excluded is also excluded.

## 3.3 If/else condition

An If/else task evaluates a value or expression.

For example:

- Invalid records equal zero → publish data.
- Invalid records greater than zero → quarantine data.

```mermaid
flowchart TD
    A[Validation Notebook] --> B{Invalid count = 0}
    B -->|True| C[Publish Silver]
    B -->|False| D[Quarantine]
    C --> E[Publish Gold]
    D --> F[Send Alert]
```

### Practical Lab 2 — Configure conditional execution

The validation notebook already saves `invalid_count`.

Add a new task using the **If/else condition** task type.

Configure the following.

| Setting | Value |
|---|---|
| Task name | quality_gate |
| Depends on | validation |
| Left operand | `{{tasks.validation.values.invalid_count}}` |
| Operator | `==` |
| Right operand | `0` |

Then attach Silver to the true branch and a quarantine notebook to the false branch.

Databricks supports numeric and string comparisons in conditional tasks. [docs.databricks.com](https://docs.databricks.com/aws/en/jobs/tasks/if-else?utm_source=chatgpt.com)

### Quarantine notebook

```python
from pyspark.sql import functions as F

df = spark.table(
    "workspace.default.m09_bronze_orders"
)

rejected = df.filter(
    (F.col("amount") <= 0) |
    F.col("amount").isNull() |
    F.col("order_id").isNull()
)

(
    rejected.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.default.m09_quarantine"
    )
)

display(rejected)
```

### Expected output

| order_id | product | amount |
|---:|---|---:|
| 104 | Mouse | -500 |

Since the dataset contains one invalid record, the false branch executes and Silver is excluded.

**Important industrial concept:** A job can complete successfully on the quarantine branch while the business report remains unpublished. This is why data quality monitoring must accompany job monitoring.

---

# 4. Job clusters vs. all-purpose clusters

## 4.1 What is a cluster?

A cluster is a collection of computing resources used to execute distributed workloads.

A typical Spark cluster contains a driver and worker nodes.

```mermaid
flowchart TD
    A[Spark Driver] --> B[Worker 1]
    A --> C[Worker 2]
    A --> D[Worker 3]

    B --> E[Executor]
    C --> F[Executor]
    D --> G[Executor]
```

## 4.2 All-purpose compute

All-purpose compute is commonly used for interactive development and exploration.

Developers can attach notebooks and execute commands interactively.

### Use cases

- Notebook development.
- Debugging.
- Data exploration.
- Ad hoc analysis.
- Testing transformations.

### Disadvantages for scheduled workloads

- Resource contention.
- Idle infrastructure costs.
- Dependency conflicts.
- Unpredictable performance when shared.
- Accidental interference from interactive users.

## 4.3 Classic jobs compute

Classic jobs compute is provisioned for running job workloads and terminates after the relevant workload completes.

Multiple tasks within a job can share compatible jobs compute.

## 4.4 Serverless jobs compute

Databricks manages the underlying infrastructure for supported workloads.

It reduces infrastructure configuration and is available as the default for supported tasks in eligible workspaces. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/compute?utm_source=chatgpt.com)

### Comparison

| Feature | All-purpose | Classic jobs | Serverless jobs |
|---|---|---|---|
| Interactive development | Excellent | Limited | Separate interactive offering |
| Scheduled processing | Possible | Suitable | Suitable |
| Infrastructure configuration | User-managed | User-configurable | Databricks-managed |
| Runtime control | High | High | More restricted |
| Resource isolation | Depends on configuration | Job-oriented | Managed |
| Idle cost exposure | Possible | Lower between runs | Usage-dependent |
| Typical use | Development | Customized production workloads | Supported automated workloads |

### Industrial example

Suppose a company processes 500 GB every night.

A development team might use all-purpose compute during the day and a dedicated jobs compute configuration for nightly processing.

For compatible workloads, the team could evaluate serverless compute against classic jobs compute using:

- Total execution cost.
- Startup latency.
- Processing duration.
- Network requirements.
- Library compatibility.
- SLA performance.

---

# 5. Scheduling with cron-based triggers

## 5.1 What is a trigger?

A trigger defines when a job should execute.

Examples include:

- Scheduled time.
- Manual execution.
- File arrival.
- Upstream job execution.
- External API invocation.

## 5.2 What is cron?

Cron is an expression-based mechanism for defining recurring execution schedules.

Databricks advanced scheduling uses Quartz cron syntax. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/scheduled?utm_source=chatgpt.com)

### Cron expression structure

```text
Seconds Minutes Hours Day-of-month Month Day-of-week
```

Example:

```text
0 30 6 * * ?
```

| Field | Value | Meaning |
|---|---|---|
| Seconds | 0 | At second zero |
| Minutes | 30 | At minute 30 |
| Hours | 6 | At 6 AM |
| Day of month | * | Every day |
| Month | * | Every month |
| Day of week | ? | Unspecified |

This executes every day at 6:30 AM in the configured time zone.

## 5.3 Common cron expressions

| Requirement | Quartz expression |
|---|---|
| Every 5 minutes | `0 0/5 * * * ?` |
| Every 15 minutes | `0 0/15 * * * ?` |
| Every hour | `0 0 * * * ?` |
| Every day at midnight | `0 0 0 * * ?` |
| Every day at 6 AM | `0 0 6 * * ?` |
| Every day at 9:30 AM | `0 30 9 * * ?` |
| Monday to Friday at 8 AM | `0 0 8 ? * MON-FRI` |
| Every Sunday at 2 AM | `0 0 2 ? * SUN` |
| First day of every month | `0 0 0 1 * ?` |

### Practical Lab 3

Open your job and configure a scheduled trigger.

| Configuration | Value |
|---|---|
| Schedule | Advanced |
| Cron expression | `0 30 6 ? * MON-FRI` |
| Time zone | Asia/Kolkata |
| Maximum concurrent runs | 1 |
| Initial status | Paused |

Verify the upcoming execution times before enabling the schedule.

### Industrial consideration

Suppose a pipeline runs every hour but requires 90 minutes to complete.

If overlapping runs are allowed, two executions might simultaneously update the same dataset.

Possible solutions include:

- Restrict concurrent runs.
- Enable appropriate queueing.
- Optimize processing.
- Process independent partitions.
- Implement idempotent writes.

---

# 6. Retry policies and timeout settings

## 6.1 What is a retry?

A retry automatically attempts to execute a failed task again.

### Transient failures

These failures might disappear after a short period.

- Temporary network interruption.
- API rate limiting.
- Temporary source unavailability.
- Intermittent infrastructure failure.

### Permanent or deterministic failures

These usually require intervention.

- Incorrect SQL syntax.
- Missing columns.
- Incorrect table names.
- Invalid permissions.
- Broken business logic.

Repeatedly executing the same incorrect SQL statement wastes resources.

## 6.2 Retry architecture

```mermaid
flowchart TD
    A[Execute Task] --> B{Success?}
    B -->|Yes| C[Next Task]
    B -->|No| D{Retries Remaining?}
    D -->|Yes| E[Wait]
    E --> A
    D -->|No| F[Mark Failed]
    F --> G[Notify Support]
```

## 6.3 Important settings

| Setting | Example | Meaning |
|---|---:|---|
| Maximum retries | 3 | Three additional attempts |
| Minimum retry interval | 60 seconds | Minimum wait between retries |
| Timeout | 600 seconds | Execution limit per attempt |
| Retry on timeout | Enabled | Retry timed-out attempts |

Serverless jobs can use automatic retry optimization, so verify the effective settings in your workspace. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/configure-task?utm_source=chatgpt.com)

## 6.4 Practical Lab 4 — Simulate failure

Create a notebook called `Retry_Demo`.

```python
print("Starting source extraction")

raise RuntimeError(
    "Simulated source connection failure"
)
```

Configure:

- Maximum retries = 2
- Minimum interval = 60 seconds
- Timeout = 300 seconds

### Expected behaviour

| Attempt | Result |
|---|---|
| Initial execution | Failed |
| Retry 1 | Failed |
| Retry 2 | Failed |
| Final state | Failed |

The exception is deliberate, so every attempt will fail under this configuration.

## 6.5 Retry calculation

Suppose:

- Timeout = 10 minutes.
- Maximum retries = 2.
- Retry interval = 2 minutes.
- Retry on timeout is enabled.

The planned execution budget is approximately:

\[
(3 \times 10)+(2 \times 2)=34\text{ minutes}
\]

This excludes additional scheduling and startup delays.

## 6.6 Why idempotency matters

Suppose a task writes 10,000 records successfully but fails immediately afterwards.

A retry using append could produce 20,000 records.

### Unsafe retry pattern for this scenario

```python
df.write.mode("append").saveAsTable(
    "daily_sales"
)
```

### Example of a retry-safe business-key strategy

```sql
MERGE INTO target_sales AS t
USING source_sales AS s
ON t.order_id = s.order_id

WHEN MATCHED THEN
    UPDATE SET t.amount = s.amount

WHEN NOT MATCHED THEN
    INSERT (order_id, amount)
    VALUES (s.order_id, s.amount);
```

The source must contain a deterministic record per business key.

The downloadable [Module09_Retail_Delta.py](sandbox:/workspace/scratch/5cf273724f42/Module09_Retail_Delta.py) notebook demonstrates this principle with real Delta operations.

---

# 7. Alerting — Email and Slack notifications

## 7.1 Why do we need alerts?

Consider a banking pipeline that generates a regulatory report at 5 AM.

If the job fails and nobody discovers the failure until 10 AM, the organization may miss an important reporting deadline.

Notifications reduce detection time.

## 7.2 Types of notifications

| Event | Purpose |
|---|---|
| Job started | Confirm execution started |
| Job succeeded | Confirm completion |
| Job failed | Notify operations team |
| Duration warning | Detect unusually slow processing |
| Task failure | Identify the failing component |

## 7.3 Configure email notifications

1. Open Jobs & Pipelines.
2. Select the required job.
3. Open notification settings.
4. Add an email notification.
5. Select the failure event.
6. Enter the authorized training email.
7. Save the configuration.
8. Execute the retry demonstration.

## 7.4 Configure Slack notifications

Databricks supports system notification destinations, including Slack, Microsoft Teams, PagerDuty and webhooks. An administrator must configure the required destination. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/notifications?utm_source=chatgpt.com)

```mermaid
flowchart LR
    A[Job Failure] --> B[Notification Service]
    B --> C[Email]
    B --> D[Slack]
    B --> E[PagerDuty]
```

### Example production incident message

```text
Severity: High
Pipeline: Retail_Daily_Sales
Environment: Production
Failed task: Silver_Transformation
Reason: Required column missing
Business impact: Daily dashboard unavailable
Action: Review source schema and repair run
```

This is an illustrative incident format. Native notification formatting can differ.

### Best practices

- Notify the responsible team.
- Avoid repeatedly alerting on every retry.
- Configure duration warnings.
- Separate development and production channels.
- Avoid exposing credentials or customer records.
- Include actionable run information.

---

# 8. Parameterizing jobs

## 8.1 What is parameterization?

Parameterization allows the same code to execute with different input values.

Consider a company operating across India, the USA and the UK.

Without parameterization, developers might create separate notebooks for each country.

With parameterization, one notebook can process all countries.

```mermaid
flowchart TD
    A[Reusable Sales Notebook] --> B[India Parameters]
    A --> C[USA Parameters]
    A --> D[UK Parameters]

    B --> E[India Sales]
    C --> F[USA Sales]
    D --> G[UK Sales]
```

## 8.2 Databricks widgets

Widgets allow notebook users and jobs to supply values dynamically.

### Practical Lab 5 — Widgets

```python
dbutils.widgets.text(
    "country",
    "India"
)

dbutils.widgets.text(
    "minimum_amount",
    "1000"
)

dbutils.widgets.dropdown(
    "environment",
    "dev",
    ["dev", "test", "prod"]
)
```

### Retrieve widget values

```python
country = dbutils.widgets.get("country")

minimum_amount = int(
    dbutils.widgets.get("minimum_amount")
)

environment = dbutils.widgets.get(
    "environment"
)

print(country)
print(minimum_amount)
print(environment)
```

### Expected output

```text
India
1000
dev
```

Widget values are strings, so numerical parameters require conversion.

### Parameterized transformation

```python
from pyspark.sql import functions as F

data = [
    (1, "India", 5000),
    (2, "USA", 7000),
    (3, "India", 500),
    (4, "India", 8000)
]

df = spark.createDataFrame(
    data,
    ["order_id", "country", "amount"]
)

result = df.filter(
    (F.col("country") == country) &
    (F.col("amount") >= minimum_amount)
)

display(result)
```

### Expected output

| order_id | country | amount |
|---:|---|---:|
| 1 | India | 5000 |
| 4 | India | 8000 |

## 8.3 Job parameters vs task parameters vs task values

| Feature | Job parameter | Task parameter | Task value |
|---|---|---|---|
| Scope | Entire job | Specific task | Current job run |
| Defined by | Job configuration | Task configuration | Executing task |
| Example | Business date | Source table | Invalid record count |
| Purpose | Shared input | Task-specific input | Runtime communication |

Job parameters take precedence over matching task parameters for supported key-value tasks. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/job-parameters?utm_source=chatgpt.com)

### Dynamic value references

```text
{{job.run_id}}

{{job.id}}

{{job.parameters.country}}

{{tasks.validation.values.invalid_count}}
```

### Industrial use case — Backfilling historical data

Suppose a company missed processing data for 10 December 2026.

The same job can be executed with:

```text
business_date = 2026-12-10
```

The pipeline should use the supplied business date instead of automatically assuming today's date.

This makes historical recovery easier and more predictable.

---

# Part 2: Git and CI/CD

# 9. Git integration for notebooks

## 9.1 Why do we need Git?

Imagine five developers modifying the same production notebook.

Potential problems include:

- Overwriting another developer's work.
- Losing previous versions.
- Introducing unreviewed changes.
- Difficulty identifying who changed the code.
- Difficulty restoring working logic.

Git provides distributed version control.

Databricks Repos is now called **Git folders**. [Databricks on AWS](https://docs.databricks.com/aws/en/repos/what-happened-repos?utm_source=chatgpt.com)

## 9.2 Typical Git workflow

```mermaid
flowchart TD
    A[Main Branch] --> B[Feature Branch]
    B --> C[Develop Notebook]
    C --> D[Commit Changes]
    D --> E[Push to GitHub]
    E --> F[Pull Request]
    F --> G[Automated Tests]
    G --> H{Approved?}
    H -->|Yes| I[Merge to Main]
    H -->|No| C
```

## 9.3 Practical Lab 6 — Git integration

1. Create a GitHub repository named `databricks-retail-pipeline`.
2. Configure your Git provider in Databricks user settings.
3. Open Workspace.
4. Create a Git folder.
5. Enter your repository URL.
6. Complete the provider authentication.
7. Create a feature branch.
8. Add your notebook.
9. Commit and push the changes.
10. Create a pull request.

### Equivalent Git commands

Run these from a terminal with Git installed and a configured repository.

```bash
git clone https://github.com/USERNAME/databricks-retail-pipeline.git

cd databricks-retail-pipeline

git switch -c feature/sales-validation

git add .

git commit -m "Add sales validation notebook"

git push -u origin feature/sales-validation
```

### Recommended project structure

| Directory or file | Purpose |
|---|---|
| `src/` | Notebook and Python source code |
| `tests/` | Automated tests |
| `resources/` | Job and pipeline definitions |
| `config/` | Environment configuration |
| `.github/workflows/` | GitHub Actions workflows |
| `databricks.yml` | Bundle configuration |
| `README.md` | Project documentation |

---

# 10. Databricks Asset Bundles — DAB

## 10.1 What is DAB?

Databricks Asset Bundles, now officially called **Declarative Automation Bundles**, allow data engineering teams to define Databricks projects and resources as code. [Databricks on AWS](https://docs.databricks.com/aws/en/dev-tools/bundles/?utm_source=chatgpt.com)

A bundle can contain:

- Notebooks.
- Python files.
- Job definitions.
- Pipeline definitions.
- Task dependencies.
- Schedules.
- Parameters.
- Environment configurations.

## 10.2 Why do we need bundles?

Without bundles, developers may manually create jobs in each workspace.

| Activity | Manual deployment | Bundle deployment |
|---|---|---|
| Create job | UI configuration | YAML |
| Define dependencies | Manual | Code |
| Configure schedules | Manual | Version controlled |
| Promote environments | Repeat UI work | Deploy target |
| Rollback | Reconstruct settings | Redeploy previous revision |
| Review changes | Difficult | Git pull request |

## 10.3 Architecture

```mermaid
flowchart TD
    A[Git Repository] --> B[databricks.yml]
    A --> C[Notebook Source]
    A --> D[Automated Tests]

    B --> E[Databricks CLI]
    C --> E

    E --> F[Development]
    E --> G[Testing]
    E --> H[Production]
```

## 10.4 Example bundle

```yaml
bundle:
  name: retail_pipeline

resources:
  jobs:
    retail_job:
      name: Retail_Sales_Job

      tasks:
        - task_key: bronze
          notebook_task:
            notebook_path: ./src/bronze.py

        - task_key: silver
          depends_on:
            - task_key: bronze
          notebook_task:
            notebook_path: ./src/silver.py

        - task_key: gold
          depends_on:
            - task_key: silver
          notebook_task:
            notebook_path: ./src/gold.py

targets:
  dev:
    default: true
    mode: development

  test: {}

  prod: {}
```

This is an illustrative definition requiring the corresponding notebook files and compatible serverless compute.

The downloadable ZIP contains a complete configured example with its source notebook.

## 10.5 Practical Lab 7 — Deploy a bundle from Windows CMD

Extract Module09_Labs.zip[Module09_Labs.zip](sandbox:/workspace/scratch/5cf273724f42/Module09_Labs.zip).

Open CMD in the extracted directory containing `databricks.yml`.

### Step 1: Verify CLI installation

```cmd
databricks -v
```

Use the modern Databricks CLI.

[Official CLI installation instructions](https://docs.databricks.com/aws/en/dev-tools/cli/install)

### Step 2: Authenticate

```cmd
databricks auth login --host https://YOUR-WORKSPACE-HOST --profile M09
```

Replace the workspace host with your Databricks workspace URL.

### Step 3: Verify authentication

```cmd
databricks current-user me -p M09
```

### Step 4: Validate the bundle

```cmd
databricks bundle validate -t dev -p M09
```

### Step 5: Deploy

```cmd
databricks bundle deploy -t dev -p M09
```

### Step 6: Execute the clean scenario

```cmd
databricks bundle run -t dev -p M09 orders --params scenario=clean
```

Expected notebook output:

```text
rows=3 bad=0 ready=1

RELEASE INR 1000
```

### Step 7: Execute the invalid scenario

```cmd
databricks bundle run -t dev -p M09 orders --params scenario=bad
```

Expected output:

```text
rows=4 bad=1 ready=0

HOLD scenario=bad
```

### Step 8: Simulate a technical failure

```cmd
databricks bundle run -t dev -p M09 orders --params scenario=crash
```

Expected outcome:

```text
RuntimeError: Simulated source outage
```

The last command deliberately produces a failed run.

---

# 11. CI/CD pipeline design — Development to production

## 11.1 What is CI?

CI stands for **Continuous Integration**.

It is the practice of frequently integrating code changes into a shared repository and automatically verifying those changes.

Typical CI activities include:

- Python syntax validation.
- Unit testing.
- Code quality checks.
- Bundle validation.
- Data transformation testing.
- Integration testing.

## 11.2 What is CD?

CD can refer to continuous delivery or continuous deployment.

| Continuous delivery | Continuous deployment |
|---|---|
| Release is prepared automatically | Release is deployed automatically |
| Production approval may be required | Successful checks can trigger deployment |
| Common in controlled environments | Suitable for highly automated release processes |

## 11.3 Industrial CI/CD architecture

```mermaid
flowchart TD
    A[Developer Changes] --> B[Git Feature Branch]
    B --> C[Pull Request]

    C --> D[Unit Tests]
    C --> E[Code Quality]
    C --> F[Bundle Validation]

    D --> G{All Checks Passed?}
    E --> G
    F --> G

    G -->|No| B
    G -->|Yes| H[Merge to Main]

    H --> I[Deploy Test]
    I --> J[Integration Tests]
    J --> K[Production Approval]
    K --> L[Deploy Production]
    L --> M[Smoke Test]
    M --> N[Monitoring]
```

### 11.4 Example release process

| Stage | Activity |
|---|---|
| Development | Developer creates the transformation |
| CI | Automated tests execute |
| Code review | Senior engineer reviews changes |
| Test | Bundle is deployed to testing |
| UAT | Business validates the results |
| Approval | Release owner approves |
| Production | Tested revision is deployed |
| Monitoring | Operations verify delivery |

## 11.5 Example GitHub Actions workflow

```yaml
name: Databricks CI

on:
  pull_request:
  workflow_dispatch:

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4

      - name: Execute unit tests
        run: python3 test_orders.py -v
```

Save as:

```text
.github/workflows/databricks-ci.yml
```

The downloadable ZIP also contains a more complete `ci.yml` example with a manually triggered test deployment using GitHub OIDC.

Workload identity federation allows GitHub Actions to authenticate using short-lived identity credentials after the required federation policy is configured. [Databricks on AWS](https://docs.databricks.com/aws/en/dev-tools/auth/provider-github?utm_source=chatgpt.com)

### Important production principle

Promote the same tested Git commit through the release process. Rebuilding from a changing branch can introduce code that was never tested.

---

# 12. Environment-specific configuration management

## 12.1 Why do we need separate environments?

Production systems contain sensitive and business-critical data.

Developers need environments where they can experiment without affecting live operations.

| Environment | Purpose |
|---|---|
| DEV | Development and debugging |
| TEST | Integration and regression testing |
| UAT | Business acceptance testing |
| PROD | Live processing |

## 12.2 Environment-specific architecture

```mermaid
flowchart TD
    A[Common Source Code] --> B[Development Configuration]
    A --> C[Test Configuration]
    A --> D[Production Configuration]

    B --> E[dev_catalog]
    C --> F[test_catalog]
    D --> G[prod_catalog]
```

### Example configuration

| Setting | DEV | TEST | PROD |
|---|---|---|---|
| Catalog | retail_dev | retail_test | retail_prod |
| S3 bucket | retail-dev | retail-test | retail-prod |
| Secret scope | dev_scope | test_scope | prod_scope |
| Schedule | Paused | On demand | Daily |
| Data volume | Sample | Representative | Full |
| Notifications | Developer | QA | Operations |

## 12.3 Bundle variables

```yaml
variables:
  catalog:
    description: Target catalog
    default: retail_dev

targets:
  dev:
    default: true
    variables:
      catalog: retail_dev

  test:
    variables:
      catalog: retail_test

  prod:
    variables:
      catalog: retail_prod
```

Use the variable inside a job task.

```yaml
notebook_task:
  notebook_path: ./src/bronze.py

  base_parameters:
    catalog: ${var.catalog}
```

Read the value in the notebook.

```python
dbutils.widgets.text("catalog", "retail_dev")

catalog = dbutils.widgets.get("catalog")

print("Target catalog:", catalog)
```

### Important distinction

| Configuration | Resolution time |
|---|---|
| `${var.catalog}` | Bundle deployment |
| `${bundle.target}` | Bundle deployment |
| `{{job.run_id}}` | Job execution |
| `dbutils.widgets.get()` | Notebook execution |

A production target name alone does not create security isolation. Enforce separation through proper workspaces, Unity Catalog permissions and deployment identities.

---

# 13. Secrets management across environments

## 13.1 What are secrets?

Secrets are sensitive values required by applications to access protected resources.

Examples include:

- Database passwords.
- API keys.
- OAuth client secrets.
- Application credentials.
- Webhook credentials.

Hardcoding secrets in notebooks can expose them through source control, notebook history and logs.

## 13.2 Databricks secret scopes

A secret scope is a logical collection of secrets with associated access permissions. [Databricks on AWS](https://docs.databricks.com/aws/en/security/secrets/?utm_source=chatgpt.com)

```mermaid
flowchart TD
    A[Databricks Notebook] --> B[Secret Scope]

    B --> C[Database Password]
    B --> D[API Key]
    B --> E[OAuth Secret]

    C --> F[External Database]
    D --> G[REST API]
```

## Practical Lab 8 — Create and retrieve a secret

Run the following commands in CMD.

### Step 1: Create a scope

```cmd
databricks secrets create-scope m09-demo -p M09
```

### Step 2: Add a secret

```cmd
databricks secrets put-secret m09-demo training-key -p M09
```

Enter a harmless training value when prompted.

### Step 3: List secret metadata

```cmd
databricks secrets list-secrets m09-demo -p M09
```

### Step 4: Retrieve the secret in Databricks

```python
api_key = dbutils.secrets.get(
    scope="m09-demo",
    key="training-key"
)

assert api_key

print("Secret retrieved successfully")

del api_key
```

Expected output:

```text
Secret retrieved successfully
```

Do not print the actual secret.

## 13.3 Industrial best practices

- Maintain separate environment scopes.
- Use service principals for production automation.
- Follow least-privilege access.
- Rotate credentials regularly.
- Keep credentials out of Git repositories.
- Prefer Unity Catalog storage credentials and IAM roles for governed AWS S3 access.
- Use secret redaction as an additional safeguard.

---

# Part 3: Testing, Recovery and Monitoring

# 14. Testing strategies for data pipelines

## 14.1 Why is pipeline testing important?

A successful pipeline can still generate incorrect business results.

For example:

- Revenue is calculated incorrectly.
- Duplicate transactions inflate sales.
- Customer records disappear during joins.
- An incorrect filter removes valid records.
- Historical records are overwritten accidentally.

Therefore, testing must validate both application behaviour and data correctness.

## 14.2 Types of testing

| Testing type | Purpose |
|---|---|
| Unit testing | Validate individual functions |
| Integration testing | Validate communication between components |
| Data quality testing | Validate business and data rules |
| Schema testing | Validate column names and types |
| Regression testing | Prevent previously fixed defects from returning |
| Performance testing | Validate processing time and throughput |
| End-to-end testing | Validate the complete workflow |
| Reconciliation testing | Compare source and target results |
| Idempotency testing | Verify safe replay |
| Smoke testing | Verify essential functionality after deployment |

## Practical Lab 9 — Unit testing

```python
def calculate_discount(amount, percentage):
    if amount < 0:
        raise ValueError("Invalid amount")

    if not 0 <= percentage <= 100:
        raise ValueError("Invalid percentage")

    return amount - (amount * percentage / 100)
```

### Test cases

```python
assert calculate_discount(1000, 10) == 900

assert calculate_discount(500, 20) == 400

assert calculate_discount(100, 0) == 100

assert calculate_discount(100, 100) == 0

print("All unit tests passed")
```

### Expected output

```text
All unit tests passed
```

## Practical Lab 10 — Data quality tests

```python
from pyspark.sql import functions as F

df = spark.table(
    "workspace.default.m09_silver_orders"
)

assert df.count() > 0, "Empty table"

assert df.filter(
    F.col("order_id").isNull()
).count() == 0, "Null order IDs"

assert df.filter(
    (F.col("amount") <= 0) |
    F.col("amount").isNull()
).count() == 0, "Invalid amounts"

assert (
    df.count() ==
    df.select("order_id").distinct().count()
), "Duplicate order IDs"

print("All data quality checks passed")
```

### Expected output

```text
All data quality checks passed
```

## 14.3 Reconciliation testing

Using the original retail dataset:

| Metric | Expected value |
|---|---:|
| Bronze records | 6 |
| Invalid records | 1 |
| Additional duplicate records | 1 |
| Silver records | 4 |
| Gold revenue | ₹83,500 |

For this fixture:

\[
6=4+1+1
\]

Every source record has been accounted for exactly once.

```python
bronze_count = spark.table(
    "workspace.default.m09_bronze_orders"
).count()

silver_count = spark.table(
    "workspace.default.m09_silver_orders"
).count()

assert bronze_count == 6
assert silver_count == 4

print("Reconciliation successful")
```

## 14.4 Industrial reconciliation example

A banking pipeline processes one million transactions.

| Category | Records |
|---|---:|
| Source transactions | 1,000,000 |
| Valid transactions | 998,000 |
| Rejected transactions | 1,500 |
| Additional duplicates | 500 |

Even when record counts match, the team should also verify financial totals, currency conversions and transaction-level balances.

---

# 15. Rollback strategies for failed deployments

## 15.1 What is rollback?

Rollback is the process of returning an application, configuration or dataset to a previously known working state.

Suppose a new sales calculation is deployed on Monday.

The new logic accidentally doubles the revenue.

The team must recover:

1. The correct application code.
2. The correct business data.

These are separate recovery activities.

## 15.2 Types of rollback

| Rollback type | Technology |
|---|---|
| Code rollback | Git |
| Job configuration rollback | Databricks bundles |
| Data rollback | Delta Lake |
| Task recovery | Repair run |
| Infrastructure rollback | Terraform or other IaC tools |

## 15.3 Recovery architecture

```mermaid
flowchart TD
    A[Production Failure] --> B[Pause Scheduled Runs]
    B --> C[Identify Root Cause]

    C --> D[Code Defect]
    C --> E[Data Corruption]
    C --> F[Temporary Failure]

    D --> G[Redeploy Previous Commit]
    E --> H[Correct Delta Data]
    F --> I[Repair Failed Tasks]

    G --> J[Validate Results]
    H --> J
    I --> J

    J --> K[Resume Processing]
```

## 15.4 Git rollback

Inspect previous commits.

```bash
git log --oneline
```

Create a reversing commit for a faulty change.

```bash
git revert COMMIT_ID
```

Review and test the reverted version before deploying it.

## 15.5 Bundle rollback

After checking out the approved working revision, validate and redeploy it to the correct target.

```bash
databricks bundle validate -t test
```

```bash
databricks bundle deploy -t test
```

```bash
databricks bundle run -t test orders
```

Verify the target workspace and deployment identity before executing release commands.

## 15.6 Delta Lake rollback

### Step 1: Check table history

```sql
DESCRIBE HISTORY
workspace.default.m09_gold_sales;
```

### Step 2: Inspect a historical version

```sql
SELECT *
FROM workspace.default.m09_gold_sales
VERSION AS OF 0;
```

### Step 3: Restore a verified training version

```sql
RESTORE TABLE workspace.default.m09_gold_sales
TO VERSION AS OF 0;
```

Only perform the restore in a disposable training environment after confirming that version zero is the desired version.

Delta restoration requires the necessary historical data files to remain available. A full restore can also reverse legitimate later updates. [docs.databricks.com](https://docs.databricks.com/aws/en/tables/history?utm_source=chatgpt.com)

## 15.7 Repair run

Suppose a job contains five tasks.

| Task | Status |
|---|---|
| Ingestion | Success |
| Bronze | Success |
| Silver | Success |
| Gold | Failed |
| Reporting | Upstream failed |

After correcting the issue, use **Repair run** to rerun the affected work.

Databricks supports repairing failed job runs without necessarily repeating all previously successful tasks. [Databricks on AWS](https://docs.databricks.com/aws/en/jobs/repair-job-failures?utm_source=chatgpt.com)

### When should you use each recovery strategy?

| Situation | Recommended action |
|---|---|
| Temporary network failure | Retry |
| Source became available after failure | Repair run |
| Incorrect transformation deployed | Code rollback |
| Incorrect records already written | Data correction or restore |
| Incorrect schedule deployed | Configuration rollback |
| Missing historical date | Parameterized backfill |

---

# 16. Monitoring pipeline SLAs

## 16.1 What is an SLA?

SLA stands for **Service Level Agreement**.

It defines the agreed service expectations between a service provider and a consumer.

For data engineering, an SLA can define:

- Data availability time.
- Processing completion deadline.
- Data freshness.
- Data completeness.
- Permissible failure rate.
- Recovery time.

## 16.2 SLA vs SLO vs SLI

| Term | Meaning | Example |
|---|---|---|
| SLA | Service Level Agreement | Reports must meet the agreed delivery commitment |
| SLO | Service Level Objective | 99% of reports available by 7 AM |
| SLI | Service Level Indicator | Measured on-time delivery percentage |

## 16.3 Industrial example

A sales dashboard must be ready before 7 AM.

| Activity | Start | End |
|---|---|---|
| Ingestion | 5:00 AM | 5:30 AM |
| Bronze processing | 5:30 AM | 5:45 AM |
| Silver processing | 5:45 AM | 6:15 AM |
| Gold processing | 6:15 AM | 6:40 AM |
| Dashboard refresh | 6:40 AM | 6:50 AM |
| SLA deadline | | 7:00 AM |

The pipeline has a ten-minute recovery buffer.

## 16.4 Important monitoring metrics

| Metric | Description |
|---|---|
| Job duration | Total execution time |
| Task duration | Individual task execution time |
| Queue time | Time waiting to start |
| Success rate | Percentage of successful runs |
| Failure rate | Percentage of failed runs |
| Data freshness | Age of delivered data |
| Data completeness | Amount of expected data received |
| Throughput | Records processed per unit of time |
| Retry count | Number of repeated attempts |
| MTTR | Mean time to recovery |
| SLA compliance | Percentage of deliveries meeting the agreement |

## Practical Lab 11 — Monitor Databricks jobs using system tables

Databricks provides Lakeflow system tables for job and task execution analysis, subject to availability and permissions. [Databricks on AWS](https://docs.databricks.com/aws/en/admin/system-tables/jobs?utm_source=chatgpt.com)

### Query 1: Inspect job runs

```sql
SELECT *
FROM system.lakeflow.job_run_timeline
ORDER BY period_start_time DESC
LIMIT 20;
```

### Query 2: Calculate job duration

```sql
SELECT
    workspace_id,
    job_id,
    run_id,
    MIN(period_start_time) AS start_time,
    MAX(period_end_time) AS end_time,

    ROUND(
        (
            unix_timestamp(MAX(period_end_time))
            -
            unix_timestamp(MIN(period_start_time))
        ) / 60.0,
        2
    ) AS duration_minutes

FROM system.lakeflow.job_run_timeline

GROUP BY
    workspace_id,
    job_id,
    run_id

ORDER BY start_time DESC;
```

Aggregating by run ID is important because a long-running job can appear across multiple timeline records.

### Illustrative output

| job_id | run_id | duration_minutes |
|---:|---:|---:|
| 101 | 5001 | 25 |
| 102 | 5002 | 45 |
| 103 | 5003 | 70 |

Your actual values will depend on your workspace history.

## Practical Lab 12 — Calculate SLA compliance

This example uses inline data and requires no system table access.

```sql
WITH pipeline_runs AS (
    SELECT *
    FROM VALUES
        ('2026-12-01', 25),
        ('2026-12-02', 35),
        ('2026-12-03', 45),
        ('2026-12-04', 65),
        ('2026-12-05', 30)
    AS t(run_date, duration_minutes)
)

SELECT
    COUNT(*) AS total_runs,

    SUM(
        CASE
            WHEN duration_minutes <= 60
            THEN 1
            ELSE 0
        END
    ) AS compliant_runs,

    ROUND(
        100.0 * SUM(
            CASE
                WHEN duration_minutes <= 60
                THEN 1
                ELSE 0
            END
        ) / COUNT(*),
        2
    ) AS compliance_percentage

FROM pipeline_runs;
```

### Expected output

| total_runs | compliant_runs | compliance_percentage |
|---:|---:|---:|
| 5 | 4 | 80.00 |

### Calculation

\[
\text{Compliance} =
\frac{\text{Compliant runs}}{\text{Total runs}}\times100
\]

\[
=\frac{4}{5}\times100=80\%
\]

This example measures a duration objective. A delivery SLA additionally needs a calendar of expected reports so that missing executions are included.

The ZIP contains `sla.sql`, which demonstrates missing, late and on-time deliveries.

---

# 17. Complete industrial project — Retail data engineering

The following project combines the concepts from Modules 4, 5, 6, 7, 8 and 9.

## Business requirement

A retail organization receives daily transactions from multiple stores.

The organization requires:

- Raw data stored in Bronze.
- Invalid records identified.
- Duplicate transactions detected.
- Validated data stored in Silver.
- Revenue calculated in Gold.
- Automated scheduling.
- Audit history.
- Environment separation.
- CI/CD deployments.
- Failure notifications.
- SLA monitoring.

## End-to-end architecture

```mermaid
flowchart TD
    A[AWS S3 Landing Zone] --> B[Lakeflow Job]

    B --> C[Bronze Ingestion]
    C --> D[Data Quality Validation]

    D --> E{Quality Passed?}

    E -->|No| F[Quarantine]
    F --> G[Slack and Email]

    E -->|Yes| H[Silver Transformation]
    H --> I[Gold Aggregation]
    I --> J[Business Dashboard]

    H --> K[Audit Table]
    F --> K
    I --> K

    K --> L[SLA Monitoring]

    M[GitHub Repository] --> N[CI/CD Pipeline]
    N --> O[Databricks Bundle]
    O --> B
```

## Additional executable project notebook

[Module09_Retail_Delta.py](sandbox:/workspace/scratch/5cf273724f42/Module09_Retail_Delta.py)

### How to execute

1. Download the Python notebook.
2. Open your Databricks workspace.
3. Select **Workspace → Import**.
4. Upload the `.py` file.
5. Select a disposable writable catalog and schema.
6. Connect compatible compute.
7. Execute the cells sequentially.

The notebook uses generated sample data, so you do not need to configure S3 for this demonstration.

### Tables created

| Table | Responsibility |
|---|---|
| Bronze | Store incoming records |
| Silver | Store validated daily snapshots |
| Gold | Store daily sales revenue |
| Audit | Record processing decisions |

Each execution of the setup creates uniquely named training tables to avoid collisions with existing business tables.

### Test scenarios included

| Scenario | Expected behaviour |
|---|---|
| Valid orders | Publish ₹1,000 |
| Same orders processed again | Revenue remains ₹1,000 |
| Negative amount | Hold the batch |
| Empty dataset | Hold the batch |
| Duplicate order ID | Hold the batch |
| Null amount | Hold the batch |
| Corrected order amount | Update revenue to ₹1,100 |
| Next day's transactions | Publish ₹900 |

### Expected final Gold table

| Business date | Revenue |
|---|---:|
| 2026-12-14 | ₹1,100 |
| 2026-12-15 | ₹900 |
| **Total** | **₹2,000** |

The notebook also checks the expected results using assertions and displays Delta history.

It demonstrates safe business-result replay using a single writer. Production implementation would additionally require concurrency controls, recovery between separate table commits and appropriate source-version tracking.

---

# 18. Important scenario-based interview questions

### Q1. Your Bronze task succeeds but Silver fails. Will you rerun the entire pipeline?

First investigate the Silver failure. If the Bronze data is complete and unchanged, repair the Silver task and affected downstream tasks. This avoids repeating expensive ingestion.

### Q2. Your job runs successfully, but the dashboard displays yesterday's data. What could be wrong?

Possible reasons include:

- Empty source data.
- Incorrect business date.
- A successful quarantine branch.
- An outdated dashboard cache.
- An incorrect target table.
- A missing publication step.

Check freshness, reconciliation and publication audit records.

### Q3. How do you prevent duplicate data after retries?

Use appropriate strategies such as:

- Delta MERGE.
- Business keys.
- Idempotent writes.
- Batch identifiers.
- Checkpointing.
- Bounded partition replacement.
- Source reconciliation.

### Q4. How would you deploy the same notebook across DEV, TEST and PROD?

Maintain one version-controlled source code base and externalize environment-specific configuration through bundle targets, variables, separate identities and access controls.

### Q5. When would you choose Airflow over Lakeflow Jobs?

When orchestration spans many external systems and the organization requires centralized cross-platform scheduling, Airflow may be suitable. Lakeflow Jobs is particularly useful when most processing happens within Databricks.

### Q6. What happens if a job takes longer than its scheduling interval?

Depending on concurrency and queueing settings, a new execution may wait, be skipped or overlap with the existing run. The pipeline should be designed to handle these conditions safely.

### Q7. What is the difference between retry and repair?

A retry automatically attempts the task again according to its configured policy. A repair re-executes selected affected tasks from a previous job run.

### Q8. Can rolling back Git automatically restore Delta tables?

No. Git rollback restores application code. Previously committed data requires separate reconciliation and recovery.

### Q9. Why should secrets be managed separately across environments?

To prevent development workloads from accessing production credentials and to reduce the impact of credential exposure.

### Q10. How do you identify the slowest part of a workflow?

Review task timelines, compute startup, queue time, Spark execution plans, shuffle operations, data skew and the longest dependent execution path.

---

# 19. Recommended classroom delivery plan

Since this module is intended for working professionals, I recommend teaching it over two sessions with practical demonstrations.

| Session | Topic | Duration |
|---|---|---:|
| 1 | Orchestration fundamentals | 30 min |
| 1 | Multi-task workflow creation | 45 min |
| 1 | Dependencies and conditional execution | 30 min |
| 1 | Compute and scheduling | 30 min |
| 1 | Retries, alerts and parameterization | 45 min |
| 2 | Git integration | 30 min |
| 2 | Databricks bundles | 45 min |
| 2 | CI/CD and environment management | 40 min |
| 2 | Secrets and testing | 30 min |
| 2 | Rollback and SLA monitoring | 35 min |
| | **Total** | **6 hours** |

## Presentation

The accompanying 18-slide presentation contains workflow diagrams, key concepts and trainer speaker notes.

::page-preview{page_id="page_ecaf7c218b748191a2b8290b15b3312f"}

**Recommended demonstration order:** Start with the four-notebook workflow, deliberately introduce a failure, demonstrate repair, introduce conditional execution, deploy the bundle and finish with the Delta replay and SLA monitoring exercises. This gives students a practical understanding of how production data engineering teams operate.
