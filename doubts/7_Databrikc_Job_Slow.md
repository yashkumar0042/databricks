# How to troubleshoot a slow-running Databricks job

## 1. Real-world scenario

Suppose you have a daily ETL pipeline that reads data from AWS S3, performs transformations using PySpark and loads the results into Delta tables.

| Parameter | Yesterday | Today |
|---|---:|---:|
| Scheduled time | 6:00 AM | 6:00 AM |
| Completion time | 6:20 AM | 7:00 AM |
| Execution duration | 20 minutes | 60 minutes |
| Job status | Success | Success |
| Additional time | — | 40 minutes |
| Performance degradation | — | 200% increase in duration |

The objective is to identify **where the additional 40 minutes were spent, why the delay occurred and how to prevent it from happening again.**

The first step should be comparing the healthy run with the slow run before making any configuration changes.

---

# 2. Troubleshooting approach

```mermaid
flowchart TD
    A[Job duration increased from 20 to 60 minutes]
    A --> B[Compare previous and current job runs]
    B --> C{Where is the delay?}
    C --> D[Queue and cluster startup]
    C --> E[Task execution]
    C --> F[Retries and external dependencies]
    D --> G[Check compute configuration and event logs]
    E --> H[Spark UI or Query Profile]
    H --> I[Identify slowest operation]
    I --> J[Check skew and shuffle]
    I --> K[Check memory and spill]
    I --> L[Check input data and I/O]
    F --> M[Check logs and dependency response times]
    G --> N[Identify root cause]
    J --> N
    K --> N
    L --> N
    M --> N
    N --> O[Apply fix and validate performance]
```

# 3. Step 1 — Compare job run history

### Navigation in Databricks

1. Open your Databricks workspace.
2. Click **Jobs & Pipelines**.
3. Select your job.
4. Open the **Runs** tab.
5. Open yesterday's successful run.
6. Open today's slow run in another browser tab.
7. Compare their timelines and task durations.

### Example pipeline

```mermaid
flowchart LR
    A[S3 Source] --> B[Bronze Ingestion]
    B --> C[Silver Transformation]
    C --> D[Gold Aggregation]
    D --> E[Dashboard Refresh]
```

### Sample comparison

Assuming these operations execute sequentially.

| Task | Yesterday | Today | Difference |
|---|---:|---:|---:|
| Cluster startup | 3 min | 3 min | 0 |
| Bronze ingestion | 4 min | 5 min | +1 min |
| Silver transformation | 6 min | 44 min | **+38 min** |
| Gold aggregation | 5 min | 6 min | +1 min |
| Dashboard refresh | 2 min | 2 min | 0 |
| **Total** | **20 min** | **60 min** | **+40 min** |

### Observation

The Silver transformation task is responsible for 38 out of 40 additional minutes.

We have identified the bottleneck at the task level. We can now investigate the Silver notebook specifically.

For parallel tasks, examine the dependency timeline and critical path because overlapping task durations cannot simply be added together.

---

# 4. Step 2 — Check cluster startup and queue time

Sometimes the actual PySpark code performs perfectly, but the compute resources take longer to become available.

### Example

| Component | Yesterday | Today |
|---|---:|---:|
| Queue time | 0 min | 10 min |
| Cluster startup | 3 min | 33 min |
| Code execution | 17 min | 17 min |
| Total | 20 min | 60 min |

In this scenario, application-level optimization will provide little benefit.

### Possible causes

- AWS EC2 instance availability issues.
- Spot instance allocation delays.
- Cluster initialization scripts taking longer.
- Library installation delays.
- Workspace concurrency limits.
- Previous job run still executing.
- Insufficient cloud resource quotas.
- Compute autoscaling delays.

### Where to check

For classic compute, navigate to **Compute → Select cluster → Event log**.

Review events such as:

- Cluster creation.
- Node provisioning.
- Executor addition.
- Executor removal.
- Cluster resizing.
- Initialization failures.
- Instance acquisition failures.

### Possible solutions

- Use instance pools for frequently executed classic jobs.
- Review spot instance availability and fallback settings.
- Optimize initialization scripts.
- Remove unnecessary library installations.
- Review job concurrency settings.
- Consider serverless jobs where supported.

---

# 5. Step 3 — Investigate Spark UI

**Spark UI is one of the most important troubleshooting tools for classic Databricks compute.**

It helps you understand what Spark actually executed internally.

### Navigation

**Compute → Select cluster → Spark UI**

Databricks recommends investigating the jobs timeline, longest stage, skew, spill and I/O metrics when diagnosing slow Spark workloads. [Databricks on AWS](https://docs.databricks.com/aws/en/optimizations/spark-ui-guide?utm_source=chatgpt.com)

### Important Spark UI tabs

| Tab | Purpose |
|---|---|
| Jobs | Identify long-running Spark jobs |
| Stages | Identify expensive execution stages |
| SQL / DataFrame | Analyze query execution plans |
| Executors | Check executor performance and failures |
| Storage | Check cached datasets |
| Environment | Check Spark configurations |

### If you are using serverless compute

Use the job run's **Performance insights**, **Query History** and **Query Profile** where available.

These provide information about expensive queries, rows processed, execution operators and performance issues. [Databricks on Google Cloud](https://docs.databricks.com/gcp/en/jobs/diagnose-job-performance?utm_source=chatgpt.com)

---

## 5.1 Understand Spark execution hierarchy

Suppose your Silver notebook contains the following code.

```python
from pyspark.sql import functions as F

orders_df = spark.table("main.bronze.orders")

customers_df = spark.table("main.bronze.customers")

result_df = (
    orders_df
    .join(customers_df, "customer_id", "inner")
    .groupBy("city")
    .agg(F.sum("amount").alias("total_sales"))
)

result_df.write.format("delta").mode("overwrite").saveAsTable(
    "main.silver.city_sales"
)
```

Spark internally divides the workload into jobs, stages and tasks.

```mermaid
flowchart TD
    A[Databricks Job] --> B[Silver Notebook Task]
    B --> C[Spark Job]
    C --> D[Stage 1 - Read Orders]
    C --> E[Stage 2 - Read Customers]
    D --> F[Stage 3 - Join]
    E --> F
    F --> G[Stage 4 - Aggregation]
    G --> H[Stage 5 - Write Delta]
    F --> I[Task 1]
    F --> J[Task 2]
    F --> K[Task 3]
    F --> L[Task N]
```

This is an illustrative execution plan. The actual stages depend on Spark's optimizer and physical execution plan.

### Example Spark stage comparison

| Stage | Operation | Yesterday | Today |
|---|---|---:|---:|
| Stage 1 | Read orders | 1 min | 1 min |
| Stage 2 | Read customers | 1 min | 1 min |
| Stage 3 | Join | 2 min | **40 min** |
| Stage 4 | Aggregation | 1 min | 1 min |
| Stage 5 | Write Delta | 1 min | 1 min |
| **Total** | | **6 min** | **44 min** |

Now we know that the **join operation is the actual bottleneck** in this example.

The next step is to determine why the join became expensive.

---

# 6. Step 4 — Check for data skew

## What is data skew?

Data skew occurs when data is distributed unevenly across Spark partitions, causing some tasks to process significantly more data than others.

### Yesterday — Balanced distribution

| Partition | Records | Execution time |
|---|---:|---:|
| Partition 1 | 1 million | 50 sec |
| Partition 2 | 1 million | 52 sec |
| Partition 3 | 1 million | 48 sec |
| Partition 4 | 1 million | 51 sec |

### Today — Skewed distribution

| Partition | Records | Execution time |
|---|---:|---:|
| Partition 1 | 1 million | 50 sec |
| Partition 2 | 1 million | 52 sec |
| Partition 3 | 1 million | 48 sec |
| Partition 4 | **50 million** | **40 min** |

Although three tasks have completed, Spark must wait for the fourth task to finish.

## How to identify data skew in Spark UI

Navigate to **Spark UI → Stages → Select slow stage → Summary Metrics**.

Check the following metrics.

| Metric | Minimum | Median | Maximum |
|---|---:|---:|---:|
| Task duration | 40 sec | 50 sec | 2,400 sec |
| Shuffle read | 100 MB | 120 MB | 15 GB |
| Records processed | 1M | 1.2M | 50M |

A large difference between median and maximum task duration, accompanied by uneven data sizes, strongly suggests data skew. [Databricks on Google Cloud](https://docs.databricks.com/gcp/en/optimizations/spark-ui-guide/long-spark-stage-page?utm_source=chatgpt.com)

## Practical PySpark code to detect skew

### Cell 1 — Check join-key distribution

```python
from pyspark.sql import functions as F

df = spark.table("main.bronze.orders")

skew_df = (
    df.groupBy("customer_id")
      .count()
      .orderBy(F.desc("count"))
)

display(skew_df.limit(10))
```

### Sample output

| customer_id | count |
|---|---:|
| UNKNOWN | 50,000,000 |
| C101 | 12,500 |
| C102 | 11,200 |
| C103 | 10,800 |

### Root cause

The source system started sending `UNKNOWN` as the customer ID for millions of records.

During a shuffle join, records with this common key can concentrate in a single partition.

### Cell 2 — Calculate skew percentage

```python
total_records = df.count()

skew_percentage = (
    df.groupBy("customer_id")
      .count()
      .withColumn(
          "percentage",
          F.round(
              F.col("count") * 100.0 / total_records,
              2
          )
      )
      .orderBy(F.desc("count"))
)

display(skew_percentage.limit(10))
```

### Possible solutions

- Use Adaptive Query Execution (AQE) skew join optimization.
- Use a broadcast join if the smaller table fits comfortably in memory.
- Apply key salting for severe skew.
- Process heavily skewed keys separately.
- Correct invalid default values in the source system.

### Broadcast join example

```python
from pyspark.sql.functions import broadcast

optimized_df = orders_df.join(
    broadcast(customers_df),
    "customer_id",
    "inner"
)
```

Use this only after checking the actual size of the customer table and available executor memory.

---

# 7. Step 5 — Check whether input data volume increased

One of the most common production issues is an unexpected increase in source data.

| Parameter | Yesterday | Today |
|---|---:|---:|
| Input files | 100 | 1,000 |
| Input size | 10 GB | 100 GB |
| Input records | 10 million | 100 million |
| Workers | 4 | 4 |

The same compute resources are now processing ten times more data.

### Possible reasons

- Historical data was resent.
- Duplicate files were delivered.
- A full load executed instead of an incremental load.
- An incorrect watermark was used.
- A date filter was removed.
- A source system performed a backfill.

## Practical PySpark code

### Cell 3 — Compare daily record counts

Assuming your Bronze table contains an `ingestion_date` column.

```python
from pyspark.sql import functions as F

df = spark.table("main.bronze.orders")

daily_volume = (
    df.groupBy("ingestion_date")
      .agg(
          F.count("*").alias("total_records")
      )
      .orderBy(F.desc("ingestion_date"))
)

display(daily_volume.limit(10))
```

### Sample output

| ingestion_date | total_records |
|---|---:|
| 2026-12-28 | 100,000,000 |
| 2026-12-27 | 10,000,000 |
| 2026-12-26 | 9,800,000 |

### Cell 4 — Check Delta table size

```sql
DESCRIBE DETAIL main.bronze.orders;
```

Check these output columns.

| Column | Meaning |
|---|---|
| numFiles | Number of active data files |
| sizeInBytes | Current table size |
| partitionColumns | Partitioning columns |
| lastModified | Last table modification |

### Cell 5 — Check historical operations

```sql
DESCRIBE HISTORY main.bronze.orders;
```

Review:

- `timestamp`
- `operation`
- `operationParameters`
- `operationMetrics`
- `userName`
- `version`

### Cell 6 — Extract write metrics

```python
history_df = spark.sql("""
    DESCRIBE HISTORY main.bronze.orders
""")

display(
    history_df.select(
        "version",
        "timestamp",
        "operation",
        F.col("operationMetrics")["numOutputRows"]
            .alias("output_rows"),
        F.col("operationMetrics")["numFiles"]
            .alias("files_written"),
        F.col("operationMetrics")["numOutputBytes"]
            .alias("output_bytes")
    ).orderBy(F.desc("version"))
)
```

These metrics depend on the operation type. Some columns may contain null values.

### Solutions

- Restore incremental loading.
- Correct watermark logic.
- Fix duplicate ingestion.
- Apply filters early.
- Review source delivery contracts.
- Increase compute capacity if the volume increase is legitimate.

---

# 8. Step 6 — Check excessive shuffle

## What is shuffle?

Shuffle is the redistribution of data across Spark partitions, often involving network communication, serialization and disk operations.

Common shuffle-producing operations include:

- `groupBy()`
- Large joins
- `distinct()`
- `orderBy()`
- `repartition()`
- Window functions
- `dropDuplicates()`

### Spark UI metrics

Navigate to **Spark UI → Stages**.

| Metric | Yesterday | Today |
|---|---:|---:|
| Shuffle read | 5 GB | 150 GB |
| Shuffle write | 4 GB | 145 GB |
| Stage duration | 3 min | 35 min |

This indicates that significantly more data is moving between Spark partitions.

## Example of inefficient code

```python
orders_df = spark.table("main.bronze.orders")

customers_df = spark.table("main.bronze.customers")

result_df = orders_df.join(
    customers_df,
    "customer_id",
    "inner"
)

result_df = result_df.dropDuplicates()
```

Investigate whether the join generates duplicate combinations or the deduplication is unnecessarily expensive.

## Optimized approach

If the business requirement is to process only today's orders and the customer dimension is small:

```python
from pyspark.sql import functions as F

orders_df = (
    spark.table("main.bronze.orders")
         .filter(F.col("order_date") == F.current_date())
         .select("customer_id", "order_id", "amount")
)

customers_df = (
    spark.table("main.bronze.customers")
         .select("customer_id", "city")
)

result_df = orders_df.join(
    F.broadcast(customers_df),
    "customer_id",
    "inner"
)
```

### Additional check — Duplicate join keys

```python
display(
    customers_df.groupBy("customer_id")
                .count()
                .filter(F.col("count") > 1)
                .orderBy(F.desc("count"))
)
```

Unexpected duplicate keys in a dimension table can multiply join output and cause a major performance regression.

---

# 9. Step 7 — Check memory spill and garbage collection

## What is spill?

When Spark does not have enough execution memory for operations such as joins, aggregations and sorting, it may temporarily write intermediate data to disk.

Disk access can significantly increase execution time. [Databricks on Google Cloud](https://docs.databricks.com/gcp/en/optimizations/spark-ui-guide/long-spark-stage-page?utm_source=chatgpt.com)

### Where to check

**Spark UI → Stages → Select stage**

Also check **Spark UI → Executors**.

| Metric | Yesterday | Today |
|---|---:|---:|
| Memory spill | 0 GB | 40 GB |
| Disk spill | 0 GB | 25 GB |
| Garbage collection time | 30 sec | 12 min |
| Failed executors | 0 | 2 |

### Possible causes

- Insufficient executor memory.
- Large partitions.
- Excessive caching.
- Large joins.
- Data skew.
- Memory-intensive transformations.

### Solutions

- Reduce partition sizes.
- Remove unnecessary caching.
- Select only required columns.
- Optimize joins.
- Resolve data skew.
- Consider memory-optimized workers.

### Example

```python
# Release a previously cached DataFrame
df.unpersist()
```

Increasing memory may temporarily improve performance, but investigate why memory consumption increased between runs.

---

# 10. Step 8 — Check the small files problem

Suppose both days processed 10 GB of data.

| Parameter | Yesterday | Today |
|---|---:|---:|
| Total size | 10 GB | 10 GB |
| Number of files | 100 | 100,000 |
| Average file size | ~100 MB | ~100 KB |
| Read duration | 2 min | 25 min |

Opening, listing and processing thousands of small files introduces significant overhead.

## Practical check

```python
from pyspark.sql import functions as F

details = spark.sql("""
    DESCRIBE DETAIL main.bronze.orders
""")

display(
    details.select(
        "numFiles",
        F.round(
            F.col("sizeInBytes") / (1024 ** 3), 2
        ).alias("size_gb"),
        F.round(
            F.try_divide(
                F.col("sizeInBytes"),
                F.col("numFiles")
            ) / (1024 ** 2), 2
        ).alias("average_file_size_mb")
    )
)
```

## Solution for a Delta table

After confirming file fragmentation, consider compaction.

```sql
OPTIMIZE main.bronze.orders;
```

Other options include optimized writes, automatic compaction and predictive optimization where supported.

`OPTIMIZE` applies to the Delta table. It will not compact the original CSV files in your S3 landing location.

---

# 11. Step 9 — Check whether the execution plan changed

Even if the notebook code remains unchanged, Spark may choose a different execution strategy because of changing data sizes, statistics or runtime configurations.

### Cell — Analyze physical execution plan

```python
result_df.explain(mode="formatted")
```

### Yesterday's possible execution plan

```text
BroadcastHashJoin
```

### Today's possible execution plan

```text
SortMergeJoin
```

### Comparison

| BroadcastHashJoin | SortMergeJoin |
|---|---|
| Broadcasts a smaller dataset | Typically shuffles both datasets |
| Avoids shuffling the larger side | May require sorting and redistribution |
| Suitable for small dimensions | Suitable for large datasets |
| Requires sufficient memory | Can generate significant shuffle |

### Possible root cause

Yesterday, the customer dimension was 5 MB. Today, it increased to 2 GB.

Spark stopped automatically broadcasting the dimension and selected a sort-merge join.

### What to investigate

- Table statistics.
- Dimension table growth.
- Join conditions.
- Partition pruning.
- Predicate pushdown.
- Adaptive Query Execution.
- Broadcast eligibility.

Compare the actual historical execution plans in Spark UI or Query Profile. Running `explain()` today only shows the plan for the current environment and data.

---

# 12. Step 10 — Check cluster resource utilization

Navigate to **Compute → Select cluster → Metrics** for classic compute.

Compare the same execution windows for both days.

| Metric | Possible interpretation |
|---|---|
| CPU consistently near 100% | CPU-intensive processing |
| Low CPU with long execution | I/O wait, skew or insufficient parallelism |
| High memory utilization | Possible memory pressure |
| High disk utilization | Spill or heavy intermediate writes |
| High network traffic | Large shuffle or data transfers |
| Frequent executor removal | Infrastructure instability |
| High driver CPU | Driver-side processing bottleneck |

### Check configuration changes

| Configuration | Yesterday | Today |
|---|---|---|
| Workers | 8 | 2 |
| Worker type | r5.2xlarge | r5.xlarge |
| Photon | Enabled | Disabled |
| Autoscaling | 4–16 | 2–4 |
| Runtime version | Same | Changed |

Also check whether other workloads were running simultaneously on shared compute.

---

# 13. Step 11 — Check task failures and retries

A job can finish successfully even after multiple failed attempts.

### Example

| Attempt | Status | Duration |
|---|---|---:|
| Attempt 1 | Failed | 18 min |
| Attempt 2 | Failed | 22 min |
| Attempt 3 | Success | 20 min |
| Total | Success | 60 min |

In this scenario, the successful execution still takes the usual 20 minutes.

### Where to check

- Job run details.
- Task attempt history.
- Spark UI failed stages.
- Driver logs.
- Executor logs.
- Compute event logs.

Search for errors such as:

```text
ExecutorLostFailure
OutOfMemoryError
FetchFailedException
ConnectionTimeout
SocketTimeoutException
503 Slow Down
```

Also investigate external dependencies such as:

- AWS S3.
- REST APIs.
- JDBC databases.
- Other upstream jobs.
- External services.

Long gaps between Spark jobs can indicate that Python code, API requests or other driver-side operations are consuming time.

---

# 14. Practical lab — Analyze historical job performance using SQL

Databricks provides system tables that can be used to investigate job execution history programmatically.

The following examples require access to the `system.lakeflow` schema.

## Cell 1 — Find your job ID

```sql
SELECT
    workspace_id,
    job_id,
    name,
    change_time
FROM system.lakeflow.jobs
WHERE delete_time IS NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY workspace_id, job_id
    ORDER BY change_time DESC
) = 1
ORDER BY change_time DESC;
```

Note your workspace ID and job ID.

## Cell 2 — Check historical execution duration

Replace the example workspace ID and job ID with your actual values.

```sql
SELECT
    workspace_id,
    job_id,
    run_id,
    MIN(period_start_time) AS start_time,
    MAX(period_end_time) AS end_time,
    ROUND(
        TIMESTAMPDIFF(
            SECOND,
            MIN(period_start_time),
            MAX(period_end_time)
        ) / 60.0,
        2
    ) AS duration_minutes,
    MAX(result_state) AS result_state
FROM system.lakeflow.job_run_timeline
WHERE workspace_id = '123456789'
  AND job_id = '987654321'
GROUP BY workspace_id, job_id, run_id
ORDER BY start_time DESC
LIMIT 10;
```

### Expected sample output

| run_id | Duration in minutes | Result |
|---|---:|---|
| 1005 | 60 | SUCCEEDED |
| 1004 | 20 | SUCCEEDED |
| 1003 | 21 | SUCCEEDED |
| 1002 | 19 | SUCCEEDED |
| 1001 | 20 | SUCCEEDED |

Databricks can divide a single run into multiple hourly timeline records. Grouping by run ID prevents counting these slices as separate job runs. [Databricks on AWS](https://docs.databricks.com/aws/en/admin/system-tables/jobs?utm_source=chatgpt.com)

## Cell 3 — Compare individual task durations

Replace the run IDs with the healthy and slow run IDs.

```sql
WITH task_duration AS (
    SELECT
        job_run_id,
        task_key,
        ROUND(
            TIMESTAMPDIFF(
                SECOND,
                MIN(period_start_time),
                MAX(period_end_time)
            ) / 60.0,
            2
        ) AS duration_minutes
    FROM system.lakeflow.job_task_run_timeline
    WHERE workspace_id = '123456789'
      AND job_id = '987654321'
      AND job_run_id IN ('1004', '1005')
    GROUP BY job_run_id, task_key
),

comparison AS (
    SELECT
        task_key,
        MAX(
            CASE WHEN job_run_id = '1004'
                 THEN duration_minutes END
        ) AS previous_minutes,
        MAX(
            CASE WHEN job_run_id = '1005'
                 THEN duration_minutes END
        ) AS current_minutes
    FROM task_duration
    GROUP BY task_key
)

SELECT
    task_key,
    previous_minutes,
    current_minutes,
    ROUND(
        current_minutes - previous_minutes,
        2
    ) AS additional_minutes
FROM comparison
ORDER BY additional_minutes DESC;
```

### Expected sample output

| task_key | previous_minutes | current_minutes | additional_minutes |
|---|---:|---:|---:|
| silver_transformation | 6 | 44 | **38** |
| bronze_ingestion | 4 | 5 | 1 |
| gold_aggregation | 5 | 6 | 1 |
| dashboard_refresh | 2 | 2 | 0 |

This query measures elapsed time from the first recorded start to the final end for each task key, including intervening retry gaps.

## Cell 4 — Investigate setup time, execution time and retries

```sql
SELECT
    job_run_id,
    task_key,
    run_id AS task_run_id,

    MIN(period_start_time) AS start_time,
    MAX(period_end_time) AS end_time,

    ROUND(
        MAX(queue_duration_seconds) / 60.0,
        2
    ) AS queue_minutes,

    ROUND(
        MAX(setup_duration_seconds) / 60.0,
        2
    ) AS setup_minutes,

    ROUND(
        MAX(execution_duration_seconds) / 60.0,
        2
    ) AS execution_minutes,

    MAX(result_state) AS result_state

FROM system.lakeflow.job_task_run_timeline
WHERE workspace_id = '123456789'
  AND job_id = '987654321'
  AND job_run_id IN ('1004', '1005')

GROUP BY job_run_id, task_key, run_id
ORDER BY start_time;
```

For modern and multi-task jobs, use the task-level timeline for duration breakdowns because job-level phase duration fields can report zero. [Microsoft Learn](https://learn.microsoft.com/en-us/azure/databricks/admin/system-tables/jobs?utm_source=chatgpt.com)

---

# 15. Implement custom performance logging in PySpark

In production, you can also implement application-level logging to identify which operations consume the most time.

The following example can run in a Databricks Python notebook without external source files.

### Cell 1 — Create sample data

```python
from pyspark.sql import functions as F
import time

orders_df = (
    spark.range(1000000)
         .withColumn("customer_id", F.col("id") % 10000)
         .withColumn("amount", F.rand(seed=42) * 1000)
)

customers_df = (
    spark.range(10000)
         .withColumnRenamed("id", "customer_id")
         .withColumn(
             "city",
             F.concat(
                 F.lit("City_"),
                 (F.col("customer_id") % 50).cast("string")
             )
         )
)
```

### Cell 2 — Create a performance monitoring function

```python
performance_logs = []

def monitor_operation(operation_name, operation):

    start_time = time.perf_counter()

    try:
        result = operation()
        status = "SUCCESS"
        return result

    except Exception:
        status = "FAILED"
        raise

    finally:
        duration = round(
            time.perf_counter() - start_time,
            3
        )

        performance_logs.append(
            (operation_name, duration, status)
        )

        print(
            f"{operation_name} completed in "
            f"{duration} seconds — {status}"
        )
```

### Cell 3 — Measure operations

```python
order_count = monitor_operation(
    "Orders Count",
    lambda: orders_df.count()
)

joined_df = orders_df.join(
    customers_df,
    "customer_id",
    "inner"
)

join_count = monitor_operation(
    "Join and Count",
    lambda: joined_df.count()
)

aggregated_df = (
    joined_df.groupBy("city")
             .agg(
                 F.sum("amount").alias("total_sales")
             )
)

final_result = monitor_operation(
    "Join and Aggregation",
    lambda: aggregated_df.collect()
)
```

### Cell 4 — Display performance report

```python
performance_df = spark.createDataFrame(
    performance_logs,
    [
        "operation_name",
        "duration_seconds",
        "status"
    ]
)

display(
    performance_df.orderBy(
        F.desc("duration_seconds")
    )
)
```

### Illustrative output

| operation_name | duration_seconds | status |
|---|---:|---|
| Join and Aggregation | 8.42 | SUCCESS |
| Join and Count | 4.31 | SUCCESS |
| Orders Count | 1.25 | SUCCESS |

### Important concept — Lazy evaluation

Spark transformations are lazily evaluated.

The following code does not accurately measure join execution time.

```python
start = time.perf_counter()

df = orders_df.join(
    customers_df,
    "customer_id"
)

print(time.perf_counter() - start)
```

An action such as `count()`, `collect()` or a write is required to trigger execution.

The lab measures complete action durations, including upstream computations. For production monitoring, instrument existing actions to avoid introducing additional expensive scans. Use Spark UI or Query Profile to isolate individual operators.

---

# 16. How to prevent this issue in production

## Configure SLA and duration-based alerts

If the normal execution time is 20 minutes, configure appropriate thresholds.

| Threshold | Action |
|---|---|
| 20 minutes | Normal |
| 25 minutes | Warning |
| 30 minutes | Email notification |
| 45 minutes | Escalation |
| 90 minutes | Optional timeout after business review |

### Databricks configuration

1. Open **Jobs & Pipelines**.
2. Select your job.
3. Open job settings.
4. Configure a duration threshold under health or duration settings.
5. Configure notifications for duration threshold breaches.
6. Add the appropriate email recipients.
7. Save the configuration.

A duration warning allows the job to continue running. A timeout can terminate it, so configure these separately.

## Maintain a performance audit table

In an enterprise pipeline, capture the following information.

| Column | Purpose |
|---|---|
| job_id | Identify job |
| run_id | Identify individual execution |
| task_name | Identify slow task |
| start_time | Execution start |
| end_time | Execution completion |
| duration_seconds | Performance monitoring |
| input_records | Identify volume increase |
| output_records | Identify unexpected data multiplication |
| input_file_count | Detect small files |
| input_size_gb | Monitor data growth |
| rejected_records | Monitor data quality |
| retry_count | Identify instability |
| status | Success or failure |
| error_message | Troubleshooting |

Build a Databricks SQL dashboard over this information to monitor historical performance trends.

---

# 17. Production troubleshooting cheat sheet

| Observation | Probable root cause | Recommended action |
|---|---|---|
| Long wait before execution | Queue or compute provisioning | Check event logs and concurrency |
| Input size increased | Full load or backfill | Verify incremental logic |
| One task takes significantly longer | Data skew | Check key distribution |
| High shuffle read/write | Expensive join or aggregation | Optimize execution plan |
| High disk spill | Memory pressure | Reduce partition size or increase memory |
| High garbage collection | Memory-intensive workload | Review memory usage |
| Too many small files | File fragmentation | Compact Delta files |
| Low CPU and long duration | I/O or external dependency | Check storage and API latency |
| High CPU across workers | Compute-intensive workload | Optimize code or scale appropriately |
| Frequent executor failures | Memory or infrastructure issue | Review executor logs |
| Successful job with multiple attempts | Retries | Investigate original failure |
| Single task in a large stage | Insufficient parallelism | Check `coalesce(1)` and partitioning |
| Execution plan changed | Statistics or data-size changes | Compare physical plans |
| Unexpected join output growth | Duplicate join keys | Validate join cardinality |

---

# 18. Interview-ready answer

**Question: A Databricks job that usually takes 20 minutes took one hour the next day. How would you troubleshoot it?**

> First, I would compare the previous successful run with the slow run using Databricks Jobs & Pipelines to identify where the additional 40 minutes were spent.
>
> I would separate queue time, cluster startup time, task execution time and retries. Once I identify the slow task, I would use Spark UI or Query Profile to identify the expensive stage or operation.
>
> I would compare input data volume, file count, shuffle read and write, task duration distribution, memory spill, garbage collection and executor failures.
>
> I would also check for data skew, changes in join strategy, cluster configuration changes, duplicate source data and external dependency delays.
>
> After identifying the root cause, I would apply the appropriate optimization, validate the results against a comparable workload and configure duration-based alerts to prevent recurrence.

**The key troubleshooting sequence to remember is Job → Task → Spark Job → Stage → Spark Task → Metrics → Root Cause → Fix → Validation.**
