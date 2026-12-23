# Top 50 Databricks Interview Questions and Answers for Working Professionals

These questions are designed for **Data Engineers, Big Data Engineers and Databricks Developers with 3–15 years of IT experience**.

The emphasis is on practical implementation, architecture, performance optimization, production troubleshooting and scenario-based questions.

The selection reflects recurring interview topics and reported interview experiences, rather than a statistically verified frequency ranking. [LinkedIn](https://www.linkedin.com/posts/bigdatabysumit_interview-questions-asked-in-databricks-for-activity-7447264935753031680-PT3l?utm_source=chatgpt.com)

## Interview preparation priority

| Topic | Priority |
|---|---|
| Spark architecture and internals | ⭐⭐⭐⭐⭐ |
| Performance optimization | ⭐⭐⭐⭐⭐ |
| Delta Lake | ⭐⭐⭐⭐⭐ |
| Scenario-based troubleshooting | ⭐⭐⭐⭐⭐ |
| PySpark and SQL coding | ⭐⭐⭐⭐⭐ |
| Medallion architecture | ⭐⭐⭐⭐⭐ |
| Structured Streaming | ⭐⭐⭐⭐⭐ |
| Auto Loader | ⭐⭐⭐⭐ |
| Unity Catalog | ⭐⭐⭐⭐ |
| Workflows and CI/CD | ⭐⭐⭐⭐ |
| AWS integration | ⭐⭐⭐⭐ |
| DLT and data quality | ⭐⭐⭐⭐ |

---

# Section 1 — Databricks Architecture

## 1. What is Databricks, and why do organizations use it?

Databricks is a cloud-based data and AI platform built around Apache Spark and the Lakehouse architecture.

It provides a unified environment for:

- Data engineering
- Data analytics
- Machine learning
- Batch processing
- Real-time streaming
- Data governance
- Workflow orchestration

**Real-world example**

An e-commerce company processes millions of orders daily. Databricks can ingest orders from S3, clean the data using PySpark, store it in Delta tables and provide business dashboards.

---

## 2. Explain Databricks architecture.

Databricks architecture consists primarily of two planes.

```mermaid
flowchart TD
    A[Users and Applications] --> B[Control Plane]
    B --> C[Workspace and Notebooks]
    B --> D[Job Orchestration]
    B --> E[Compute Management]
    E --> F[Compute Plane]
    F --> G[Driver]
    G --> H[Worker 1]
    G --> I[Worker 2]
    G --> J[Worker 3]
    H --> K[Amazon S3]
    I --> K
    J --> K
```

| Control Plane | Compute Plane |
|---|---|
| Workspace management | Data processing |
| Notebook management | Spark execution |
| Job orchestration | Driver and executors |
| Compute management | Transformations |
| Platform services | Reading and writing data |

In classic compute, processing resources typically run in the customer's cloud account. Serverless compute runs in a Databricks-managed compute plane.

---

## 3. What is Lakehouse architecture?

Lakehouse architecture combines the scalability and flexibility of a data lake with the transaction management and analytical capabilities of a data warehouse.

| Feature | Data Lake | Data Warehouse | Lakehouse |
|---|---|---|---|
| Structured data | Yes | Yes | Yes |
| Unstructured data | Yes | Limited | Yes |
| ACID transactions | Format-dependent | Yes | Yes |
| Machine learning | Strong | Varies | Strong |
| BI reporting | Varies | Strong | Strong |
| Schema enforcement | Optional | Strong | Supported |

Delta Lake provides the transactional storage layer in a typical Databricks Lakehouse.

---

## 4. Explain Medallion architecture.

Medallion architecture organizes data into progressively refined layers.

```mermaid
flowchart TD
    A[S3 / APIs / Kafka / Databases] --> B[Bronze Layer]
    B --> C[Data Quality Checks]
    C --> D[Silver Layer]
    C --> E[Rejected Records]
    D --> F[Gold Layer]
    F --> G[Dashboards and Analytics]
```

| Layer | Purpose | Operations |
|---|---|---|
| Bronze | Raw data | Ingestion, audit columns |
| Silver | Cleaned data | Validation, deduplication, joins |
| Gold | Business-ready data | Aggregations, KPIs |

**Example**

- Bronze contains all customer orders.
- Silver contains valid and deduplicated orders.
- Gold contains daily revenue by city.

**Follow-up question — Why maintain Bronze?**

It supports auditing, historical reprocessing, debugging and recovery when transformation logic changes.

---

## 5. What are the different compute options in Databricks?

| Compute | Purpose |
|---|---|
| All-purpose compute | Interactive development and debugging |
| Jobs compute | Automated production workloads |
| SQL warehouse | SQL queries, BI and dashboards |
| Serverless compute | Managed execution without manual infrastructure configuration |

**Which would you use in production?**

For scheduled ETL workloads, I would generally use jobs compute or serverless jobs, depending on compatibility, performance and cost requirements.

---

# Section 2 — Apache Spark Internals

## 6. Explain Apache Spark architecture.

Spark follows a distributed processing architecture.

```mermaid
flowchart TD
    A[PySpark Application] --> B[Driver]
    B --> C[Cluster Manager]
    C --> D[Worker Node 1]
    C --> E[Worker Node 2]
    D --> F[Executor 1]
    E --> G[Executor 2]
    F --> H[Tasks]
    G --> I[Tasks]
```

| Component | Responsibility |
|---|---|
| Driver | Plans and coordinates execution |
| Cluster Manager | Allocates resources |
| Worker | Hosts execution resources |
| Executor | Executes tasks and stores intermediate data |
| Task | Processes a partition within a stage |

---

## 7. What is the difference between transformations and actions?

Transformations create new DataFrames or execution plans. Actions trigger computation.

| Transformations | Actions |
|---|---|
| `select()` | `show()` |
| `filter()` | `count()` |
| `withColumn()` | `collect()` |
| `groupBy()` | `take()` |
| `join()` | `write.save()` |

```python
df = spark.range(1, 101)

result = df.filter("id > 50")

result.count()
```

**Output**

```text
50
```

The filtering operation is evaluated when the action executes.

---

## 8. What is lazy evaluation in Spark?

Spark delays the execution of transformations until an action requires the result.

```python
df = spark.range(1, 1001)

df1 = df.filter("id > 500")

df2 = df1.select("id")

df2.show(5)
```

**Output**

```text
+---+
| id|
+---+
|501|
|502|
|503|
|504|
|505|
+---+
```

**Advantages**

- Query optimization
- Elimination of unnecessary operations
- Reduced data movement
- Improved execution efficiency

---

## 9. What are jobs, stages and tasks?

```mermaid
flowchart TD
    A[Application] --> B[Job]
    B --> C[Stage 1]
    B --> D[Stage 2]
    C --> E[Task 1]
    C --> F[Task 2]
    D --> G[Task 3]
    D --> H[Task 4]
```

- **Job** — Computation initiated by an action. An action may generate multiple jobs.
- **Stage** — Group of tasks that can execute without crossing a shuffle boundary.
- **Task** — Unit of execution that generally processes one partition in a stage.

**Interview example**

If a stage processes 200 partitions, Spark generally creates 200 tasks for that stage.

---

## 10. What is the difference between narrow and wide transformations?

| Narrow transformation | Wide transformation |
|---|---|
| Usually avoids shuffle | Typically requires shuffle |
| Limited partition dependencies | Multiple partition dependencies |
| Generally faster | Relatively expensive |
| `filter()` | `groupBy()` |
| `select()` | `distinct()` |
| `withColumn()` | `repartition()` |

Joins may avoid a shuffle when Spark uses a broadcast join or compatible existing partitioning.

---

## 11. What is shuffling in Spark?

Shuffling is the redistribution of data across partitions, frequently involving movement between executors.

```python
df.groupBy("department").count()
```

Spark brings records belonging to the same department together for aggregation.

**Why is shuffling expensive?**

- Network transfer
- Disk I/O
- Serialization
- Memory consumption
- Potential data skew

**How do you reduce shuffling?**

- Broadcast small tables.
- Filter early.
- Avoid unnecessary `distinct()`.
- Use appropriate partitioning.
- Pre-aggregate data before joins when possible.

---

## 12. What is the difference between repartition and coalesce?

| Feature | repartition() | coalesce() |
|---|---|---|
| Increase partitions | Yes | No |
| Decrease partitions | Yes | Yes |
| Shuffle | Yes | Generally no |
| Data balancing | Better distribution | May be uneven |
| Typical use | Redistributing data | Reducing partitions |

```python
df = spark.range(100000)

df1 = df.repartition(20)

df2 = df1.coalesce(5)
```

**Production scenario**

After filtering a large dataset down to a small result, `coalesce()` can reduce the number of output files.

Avoid applying `coalesce(1)` to large datasets because it creates a processing bottleneck.

---

## 13. What is the difference between cache and persist?

Both help reuse computed datasets.

| cache() | persist() |
|---|---|
| Uses default storage level | Allows storage-level selection |
| Simple to use | More configurable |
| Suitable for commonly reused data | Suitable for specific memory and disk requirements |

```python
from pyspark import StorageLevel

df = spark.range(100000)

df.persist(StorageLevel.MEMORY_AND_DISK)

df.count()

df.unpersist()
```

**When should you cache?**

When the same expensive DataFrame is reused multiple times and the performance benefit justifies the storage cost.

Check compute compatibility because some serverless environments restrict Spark caching APIs.

---

## 14. What is the Catalyst Optimizer?

Catalyst is Spark SQL's query optimization framework.

```mermaid
flowchart TD
    A[SQL or DataFrame Query] --> B[Unresolved Logical Plan]
    B --> C[Analyzed Logical Plan]
    C --> D[Optimized Logical Plan]
    D --> E[Physical Plan]
    E --> F[Execution]
```

It performs optimizations such as:

- Predicate pushdown
- Column pruning
- Constant folding
- Join optimization
- Expression simplification

```python
df = spark.range(1000)

df.filter("id > 100").explain(True)
```

This displays the query execution plans.

---

## 15. What is Adaptive Query Execution (AQE)?

AQE allows Spark to optimize query execution using runtime statistics.

Major capabilities include:

- Combining small shuffle partitions
- Handling skewed joins
- Changing join strategies dynamically

```python
spark.conf.get("spark.sql.adaptive.enabled")
```

**Example**

Spark initially plans a sort-merge join. During execution, it discovers that one dataset has become sufficiently small and may switch to a broadcast join.

---

# Section 3 — Performance Optimization

## 16. What is data skew, and how do you resolve it?

Data skew occurs when data is unevenly distributed across partitions.

| Partition | Records |
|---|---:|
| P1 | 1 million |
| P2 | 1 million |
| P3 | 1 million |
| P4 | 97 million |

The task processing P4 becomes a bottleneck.

**How to identify it**

- Check Spark UI.
- Compare maximum and median task duration.
- Analyze shuffle read sizes.
- Identify frequently occurring keys.

```python
from pyspark.sql import functions as F

df.groupBy("customer_id") \
  .count() \
  .orderBy(F.desc("count")) \
  .show(10)
```

**Solutions**

- AQE skew join optimization
- Salting
- Broadcast joins
- Pre-aggregation
- Separate processing of heavily skewed keys

---

## 17. What is a broadcast join?

A broadcast join distributes a small dataset to executors so that a large dataset can be joined without shuffling its rows for that join.

```python
from pyspark.sql.functions import broadcast

result = orders.join(
    broadcast(customers),
    "customer_id",
    "inner"
)
```

**Example**

| Table | Size |
|---|---:|
| Orders | 500 GB |
| Customers | 20 MB |

Broadcasting the customer table may significantly improve performance.

**Risk:** Broadcasting a dataset that is too large can cause memory failures.

---

## 18. What is salting in Spark?

Salting distributes frequently occurring keys across multiple partitions by adding an artificial value to the join or aggregation key.

```python
from pyspark.sql import functions as F

salted_df = df.withColumn(
    "salt",
    F.floor(F.rand() * 10)
)

salted_df = salted_df.withColumn(
    "salted_key",
    F.concat_ws(
        "_",
        F.col("customer_id"),
        F.col("salt")
    )
)
```

A heavily repeated key can now be distributed across ten salted keys.

For joins, the corresponding matching records on the other side must also be prepared correctly. For aggregations, a second aggregation removes the salt.

---

## 19. Your Spark job was taking 20 minutes and now takes two hours. How will you troubleshoot?

This is an important scenario-based interview question.

**My troubleshooting approach**

1. Compare current and previous data volumes.
2. Check recent code and configuration changes.
3. Inspect Spark UI or query profiles.
4. Identify the longest-running stage.
5. Check data skew.
6. Analyze shuffle read and write.
7. Check memory spill and garbage collection.
8. Review join strategies.
9. Inspect the number and size of input files.
10. Check compute utilization and resource availability.
11. Apply a targeted fix and compare execution metrics.

```python
df.explain("formatted")
```

**What I would look for**

- `SortMergeJoin`
- `BroadcastHashJoin`
- `Exchange`
- Full table scans
- Missing partition filters

---

## 20. How do you resolve OutOfMemory errors?

First identify whether the failure is on the driver or executor.

| Driver OOM | Executor OOM |
|---|---|
| Large `collect()` | Oversized partitions |
| Large `toPandas()` | Data skew |
| Excessive metadata | Large aggregations |
| Oversized broadcast preparation | Excessive caching |

**Solutions**

- Avoid collecting large datasets.
- Process data using distributed operations.
- Adjust partition sizes.
- Remove unnecessary caching.
- Optimize joins.
- Address data skew.
- Increase memory when justified by metrics.

---

## 21. Why should Python UDFs be avoided when possible?

Traditional Python UDFs can introduce JVM-to-Python serialization overhead and limit Spark's ability to optimize expressions.

**Less efficient approach**

```python
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

@udf(StringType())
def upper_name(name):
    return name.upper() if name else None
```

**Preferred approach**

```python
from pyspark.sql import functions as F

df = df.withColumn(
    "name",
    F.upper("name")
)
```

Built-in Spark functions generally provide better optimization and execution performance.

---

## 22. What is the small files problem?

The small files problem occurs when a table contains excessive numbers of small data files.

For example, a 100 GB table containing one million small files.

**Problems**

- Excessive file metadata processing
- Increased storage requests
- Task scheduling overhead
- Slower queries

**Solutions**

```sql
OPTIMIZE sales;
```

Additional approaches include optimized writes, auto compaction and appropriate streaming batch sizes.

---

## 23. What is Photon in Databricks?

Photon is Databricks' native vectorized execution engine that accelerates supported SQL and DataFrame operations.

It can improve:

- Joins
- Aggregations
- Data scans
- SQL reporting
- Delta Lake operations

Unsupported operations may fall back to Spark execution.

**Interview tip:** Explain how you would benchmark runtime and total workload cost before adopting it.

---

# Section 4 — Delta Lake

## 24. What is Delta Lake, and why is it preferred over plain Parquet?

Delta Lake is a transactional table format that commonly stores data in Parquet files and maintains a transaction log.

| Feature | Plain Parquet files | Delta Lake |
|---|---|---|
| Table-level ACID transactions | No | Yes |
| UPDATE | No native table operation | Yes |
| DELETE | No native table operation | Yes |
| MERGE | No | Yes |
| Time travel | No | Yes |
| Schema enforcement | Application-dependent | Yes |
| Change Data Feed | No | Yes |

---

## 25. What is `_delta_log`?

`_delta_log` is the transaction log directory of a Delta table.

It maintains information about:

- Added files
- Removed files
- Schema changes
- Table properties
- Transaction versions
- Commit information
- Checkpoints

```mermaid
flowchart TD
    A[Delta Table] --> B[Parquet Data Files]
    A --> C[Transaction Log]
    C --> D[JSON Commits]
    C --> E[Checkpoint Files]
    C --> F[Table Metadata]
```

When a reader accesses a Delta table, it reconstructs the required table snapshot using the transaction log.

---

## 26. Explain ACID transactions in Delta Lake.

| Property | Meaning | Example |
|---|---|---|
| Atomicity | All operations succeed or fail together | Failed write does not expose partial results |
| Consistency | Defined rules are maintained | Invalid schema is rejected |
| Isolation | Concurrent transactions follow isolation guarantees | Readers see a consistent snapshot |
| Durability | Committed changes persist | Data survives compute termination |

Delta Lake uses optimistic concurrency control to manage concurrent writes.

---

## 27. What is MERGE INTO?

`MERGE INTO` performs conditional inserts, updates and deletes.

```sql
MERGE INTO target_orders AS t
USING source_orders AS s
ON t.order_id = s.order_id

WHEN MATCHED THEN
  UPDATE SET *

WHEN NOT MATCHED THEN
  INSERT *;
```

**Target**

| ID | Amount |
|---|---:|
| 101 | 500 |
| 102 | 800 |

**Source**

| ID | Amount |
|---|---:|
| 102 | 1000 |
| 103 | 700 |

**Result**

| ID | Amount |
|---|---:|
| 101 | 500 |
| 102 | 1000 |
| 103 | 700 |

Commonly used for incremental ingestion, CDC and upserts.

---

## 28. What happens if multiple source records match the same target record during MERGE?

An ambiguous update can cause a MERGE operation to fail.

The usual solution is to deduplicate the source using a deterministic ordering before merging. [Databricks on AWS](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into?utm_source=chatgpt.com)

```sql
SELECT *
FROM source_orders
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY order_id
    ORDER BY updated_at DESC, event_id DESC
) = 1;
```

This retains the latest record for each order.

---

## 29. What is time travel in Delta Lake?

Time travel allows users to query previous table versions.

```sql
DESCRIBE HISTORY orders;
```

Using a version:

```sql
SELECT *
FROM orders VERSION AS OF 5;
```

Using a timestamp:

```sql
SELECT *
FROM orders
TIMESTAMP AS OF '2026-01-01 10:00:00';
```

**Use cases**

- Accidental deletion recovery
- Historical analysis
- Auditing
- Reproducing reports
- Debugging incorrect transformations

Time travel requires the relevant historical log and data files to remain available.

---

## 30. What is the difference between OPTIMIZE and VACUUM?

| OPTIMIZE | VACUUM |
|---|---|
| Compacts or reorganizes data files | Removes eligible obsolete files |
| Improves query performance | Reclaims storage |
| Creates a new table version | Can limit historical recovery |
| Addresses small files | Addresses old unused files |

```sql
OPTIMIZE orders;
```

```sql
VACUUM orders RETAIN 168 HOURS;
```

The default deleted-file retention period is seven days. Review recovery requirements and long-running readers before changing retention. [Databricks on AWS](https://docs.databricks.com/aws/en/ldp/gdpr?utm_source=chatgpt.com)

---

## 31. What is Z-ORDER?

Z-ORDER colocates related column values in data files to improve data skipping.

```sql
OPTIMIZE orders
ZORDER BY (customer_id);
```

Useful when queries frequently filter on columns such as customer ID.

```sql
SELECT *
FROM orders
WHERE customer_id = 1001;
```

Spark can potentially skip files whose statistics indicate that they cannot contain the requested value.

---

## 32. What is Liquid Clustering?

Liquid clustering organizes table data using clustering keys that can evolve as query patterns change.

```sql
CREATE TABLE orders_clustered (
    order_id BIGINT,
    customer_id BIGINT,
    amount DOUBLE,
    order_date DATE
)
USING DELTA
CLUSTER BY (customer_id, order_date);
```

| Partitioning | Z-ORDER | Liquid Clustering |
|---|---|---|
| Directory-based organization | File-level data organization | Flexible clustering |
| Fixed partition columns | Explicit optimization | Changeable clustering keys |
| High cardinality can be problematic | Supports selective filtering | Suitable for evolving workloads |

Databricks recommends automatic liquid clustering for eligible workloads. Liquid clustering is incompatible with traditional partitioning and Z-ORDER on the same table. [Databricks on AWS](https://docs.databricks.com/aws/en/tables/clustering?utm_source=chatgpt.com)

---

## 33. What is schema enforcement versus schema evolution?

**Schema enforcement** prevents incompatible data from being written into a table.

**Schema evolution** allows supported schema changes.

```python
df.write \
  .format("delta") \
  .mode("append") \
  .option("mergeSchema", "true") \
  .saveAsTable("employees")
```

If a new compatible column such as `department` arrives, it can be added to the target schema.

Existing records generally receive NULL for the new column.

---

## 34. What is Change Data Feed (CDF)?

CDF captures row-level changes made to a Delta table.

```sql
ALTER TABLE orders
SET TBLPROPERTIES (
    delta.enableChangeDataFeed = true
);
```

```sql
SELECT *
FROM table_changes('orders', 2);
```

Change types include:

| Change type | Meaning |
|---|---|
| insert | Newly inserted row |
| delete | Deleted row |
| update_preimage | Record before update |
| update_postimage | Record after update |

CDF enables downstream pipelines to process incremental changes instead of repeatedly scanning the entire table.

---

## 35. What is the difference between shallow clone and deep clone?

| Shallow Clone | Deep Clone |
|---|---|
| References existing data files | Copies data files |
| Faster initial creation | Higher initial creation cost |
| Lower initial storage requirement | Additional storage required |
| Useful for testing | Useful for independent copies |

```sql
CREATE TABLE orders_test
SHALLOW CLONE orders;
```

```sql
CREATE TABLE orders_backup
DEEP CLONE orders;
```

Shallow clone file lifecycle behavior depends on the table type and catalog.

---

# Section 5 — Streaming and Incremental Ingestion

## 36. What is Structured Streaming?

Structured Streaming is Spark's stream processing engine built on DataFrame and SQL APIs.

It processes continuously arriving data, commonly through micro-batches.

```mermaid
flowchart LR
    A[Kafka or S3] --> B[Structured Streaming]
    B --> C[Transformations]
    C --> D[Delta Table]
    B --> E[Checkpoint]
```

**Use cases**

- Fraud detection
- IoT monitoring
- Real-time order processing
- Application log processing

---

## 37. What is Auto Loader?

Auto Loader incrementally discovers and processes new files arriving in cloud storage.

```python
df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .option(
        "cloudFiles.schemaLocation",
        "/Volumes/main/retail/config/orders_schema"
    )
    .load("/Volumes/main/retail/raw/orders")
)

query = (
    df.writeStream
    .format("delta")
    .option(
        "checkpointLocation",
        "/Volumes/main/retail/config/orders_checkpoint"
    )
    .trigger(availableNow=True)
    .toTable("main.retail.bronze_orders")
)

query.awaitTermination()
```

This example assumes the specified Unity Catalog volumes and schema already exist.

`availableNow=True` processes available data and then stops, making it useful for scheduled incremental ingestion.

---

## 38. What is the difference between COPY INTO and Auto Loader?

| COPY INTO | Auto Loader |
|---|---|
| SQL-based incremental loading | Structured Streaming-based ingestion |
| Simple batch ingestion | Large-scale incremental ingestion |
| Tracks loaded files | Maintains ingestion progress through checkpoints |
| Suitable for simpler pipelines | Suitable for continuously arriving files |

```sql
COPY INTO bronze_orders
FROM '/Volumes/main/retail/raw/orders'
FILEFORMAT = CSV
FORMAT_OPTIONS ('header' = 'true');
```

For continuously arriving files and complex schema evolution requirements, I would generally choose Auto Loader.

---

## 39. What is checkpointing?

Checkpointing stores streaming progress so that a failed stream can resume processing.

It can maintain:

- Source offsets
- Processed batch information
- Commit information
- Stateful computation data
- File discovery progress for Auto Loader

```python
.option(
    "checkpointLocation",
    "/Volumes/main/retail/config/orders_checkpoint"
)
```

**Important production rule:** Maintain a separate durable checkpoint location for each independent streaming query.

Deleting a checkpoint can cause reprocessing and duplicates.

---

## 40. What is watermarking?

Watermarking helps Spark manage late-arriving data and limit state growth in stateful streaming operations.

```python
from pyspark.sql import functions as F

result = (
    streaming_df
    .withWatermark("event_time", "10 minutes")
    .groupBy(
        F.window("event_time", "5 minutes")
    )
    .count()
)
```

If the maximum observed event time is 10:30 AM, the watermark may advance toward 10:20 AM.

Older records may be discarded by applicable stateful operations once the corresponding state is removed.

---

## 41. How do you achieve exactly-once processing?

I would design the pipeline using:

- Replayable input sources
- Durable checkpoints
- Transactional Delta sinks
- Deterministic transformations
- Idempotent writes
- Business-key deduplication

**Important follow-up**

`foreachBatch()` provides at-least-once write semantics by default. Custom writes must handle retries through batch IDs, transaction identifiers or idempotent MERGE logic.

Exactly-once file processing also does not eliminate duplicate business records already present in source files.

---

# Section 6 — Data Engineering and Governance

## 42. What is the difference between SCD Type 1 and SCD Type 2?

SCD stands for Slowly Changing Dimension.

### SCD Type 1

Overwrites the existing value.

| Customer ID | City |
|---|---|
| 101 | Bengaluru |

After relocation:

| Customer ID | City |
|---|---|
| 101 | Delhi |

Historical information is lost.

### SCD Type 2

Maintains historical records.

| ID | City | Start date | End date | Current |
|---|---|---|---|---|
| 101 | Bengaluru | 2025-01-01 | 2026-01-01 | False |
| 101 | Delhi | 2026-01-01 | NULL | True |

**Use cases**

- SCD1 — Correcting customer details.
- SCD2 — Historical customer location, salary or department tracking.

---

## 43. What is Unity Catalog?

Unity Catalog is Databricks' centralized data governance solution.

It provides:

- Access control
- Data lineage
- Auditing
- Data discovery
- Row-level security
- Column masking
- Storage governance

### Three-level namespace

```text
catalog.schema.table
```

Example:

```sql
SELECT *
FROM production.sales.orders;
```

```sql
GRANT USE CATALOG
ON CATALOG production
TO `analysts`;

GRANT USE SCHEMA
ON SCHEMA production.sales
TO `analysts`;

GRANT SELECT
ON TABLE production.sales.orders
TO `analysts`;
```

---

## 44. What is the difference between managed and external tables?

| Managed Table | External Table |
|---|---|
| Unity Catalog manages data lifecycle | Storage lifecycle is externally managed |
| Uses managed storage | Uses an explicitly specified location |
| Dropping schedules underlying data deletion after recovery period | Dropping preserves underlying files |
| Suitable for platform-managed datasets | Suitable for independently managed storage | :chatgpt-content-reference{index="4"}


```sql
CREATE TABLE managed_orders (
    id INT,
    amount DOUBLE
)
USING DELTA;
```

```sql
CREATE TABLE external_orders (
    id INT,
    amount DOUBLE
)
USING DELTA
LOCATION 's3://example-bucket/orders/';
```

The external location and necessary permissions must already be configured.

---

## 45. How do you connect Databricks with AWS S3 securely?

Using Unity Catalog storage credentials and external locations.

```mermaid
flowchart TD
    A[Databricks User or Job] --> B[Unity Catalog]
    B --> C[External Location]
    C --> D[Storage Credential]
    D --> E[AWS IAM Role]
    E --> F[Amazon S3]
```

**Implementation steps**

1. Create an S3 bucket or identify an existing prefix.
2. Create a least-privilege IAM policy.
3. Create an IAM role.
4. Configure a Unity Catalog storage credential.
5. Update the IAM trust relationship with the correct external ID and required self-assume permissions.
6. Create an external location.
7. Test the connection.
8. Grant required privileges to users or groups.

**Common production issues**

- Incorrect trust relationship
- External ID mismatch
- Missing S3 permissions
- Missing KMS permissions
- Restrictive bucket policies

Avoid hardcoding AWS access keys in notebooks.

---

## 46. What is Delta Live Tables (DLT)?

Delta Live Tables is now called **Lakeflow Spark Declarative Pipelines**.

It provides a declarative framework for building and managing data pipelines. [Databricks on AWS](https://docs.databricks.com/aws/en/ldp/properties?utm_source=chatgpt.com)

Capabilities include:

- Automatic dependency management
- Data quality expectations
- Streaming tables
- Materialized views
- Pipeline monitoring
- Data lineage

### Data quality expectations

| Expectation | Behavior |
|---|---|
| `expect` | Retains invalid records and records metrics |
| `expect_or_drop` | Drops invalid records |
| `expect_or_fail` | Fails the affected update when validation fails |

```python
from pyspark import pipelines as dp

@dp.table
@dp.expect_or_drop(
    "valid_amount",
    "amount > 0"
)
def silver_orders():
    return spark.readStream.table(
        "main.retail.bronze_orders"
    )
```

This code runs in a compatible declarative pipeline environment.

---

# Section 7 — Production and Scenario-Based Questions

## 47. Your pipeline failed after Bronze succeeded but Silver failed. How would you recover?

**Interview answer**

I would design each pipeline layer as an independent, restartable task.

```mermaid
flowchart TD
    A[Ingestion] --> B[Bronze Successful]
    B --> C[Silver Failed]
    C --> D[Investigate and Fix]
    D --> E[Repair Silver Task]
    E --> F[Gold Processing]
    F --> G[Validation]
```

My recovery approach would be:

1. Identify the failed task and root cause.
2. Verify Bronze data completeness.
3. Fix the transformation or data issue.
4. Repair the failed task and dependent tasks.
5. Use idempotent writes to prevent duplication.
6. Reconcile record counts and business totals.
7. Validate downstream dashboards.

I would reuse the successful Bronze output whenever it is complete and valid.

---

## 48. How do you implement CI/CD in Databricks?

I would use Git, automated tests and Databricks Asset Bundles, now also known as Declarative Automation Bundles.

```mermaid
flowchart TD
    A[Developer] --> B[Git Repository]
    B --> C[Pull Request]
    C --> D[Unit Tests and Validation]
    D --> E[Development Deployment]
    E --> F[Integration Tests]
    F --> G[Production Approval]
    G --> H[Production Deployment]
    H --> I[Monitoring]
```

**Implementation components**

- GitHub or Azure DevOps
- Databricks CLI
- Environment-specific configurations
- Automated unit tests
- Service principals
- Secret management
- Deployment approval
- Rollback strategy

Example commands:

```bash
databricks bundle validate -t dev

databricks bundle deploy -t dev

databricks bundle deploy -t prod
```

For rollback, I would redeploy a previously tested Git revision and separately assess whether affected data requires restoration or reprocessing.

---

## 49. How would you optimize a pipeline processing 1 TB of data every day?

I would approach optimization at multiple levels.

| Area | Optimization |
|---|---|
| Ingestion | Incremental loading |
| Storage | Delta Lake |
| File size | Compaction |
| Data layout | Liquid clustering where appropriate |
| Joins | Broadcast suitable small tables |
| Processing | Built-in Spark functions |
| Shuffle | AQE and partition tuning |
| Skew | Salting or skew optimization |
| Compute | Appropriate sizing and autoscaling |
| Transformation | Early filtering and column selection |
| Monitoring | Spark UI and query profiles |
| Cost | Measure cost per successful run |

**Important interview point**

I would establish baseline runtime, data volume, shuffle size and compute cost before optimization, then validate each change against those measurements.

---

## 50. Explain your end-to-end Databricks project architecture.

This is one of the most important questions for experienced professionals.

### Sample project — Retail Sales Analytics Platform

```mermaid
flowchart TD
    A[Retail Applications] --> B[Amazon S3 Raw Landing]
    B --> C[Auto Loader]
    C --> D[Bronze Delta Tables]
    D --> E[Data Quality Validation]
    E --> F[Silver Clean Tables]
    E --> G[Rejected Records]
    F --> H[Business Transformations]
    H --> I[Gold Aggregations]
    I --> J[Databricks SQL Warehouse]
    J --> K[Business Dashboard]
```

### Sample interview answer

> In my project, we implemented a retail data analytics platform using AWS S3, Databricks, PySpark and Delta Lake.
>
> Source systems delivered customer, product and order files into an S3 landing zone.
>
> We used Auto Loader for incremental ingestion into Bronze Delta tables and captured audit information such as ingestion timestamps and source filenames.
>
> In Silver, we implemented schema validation, duplicate removal, null checks and business rules. Invalid records were stored separately for investigation.
>
> We used Delta MERGE for incremental updates and SCD Type 2 for maintaining customer history.
>
> In Gold, we created business aggregations such as daily revenue, city-wise sales and customer purchasing trends.
>
> We orchestrated the pipeline using Databricks Jobs with task dependencies, retries and failure notifications.
>
> Unity Catalog provided centralized governance, while IAM roles enabled secure S3 access.
>
> We monitored performance using Spark UI and optimized workloads through appropriate join strategies, incremental processing and file compaction.

Adapt this answer to your actual project responsibilities and measured results.

---

# Bonus — 5 Frequently Asked PySpark and SQL Coding Questions

## 51. Find the second-highest distinct salary.

```sql
WITH ranked AS (
    SELECT *,
           DENSE_RANK() OVER (
               ORDER BY salary DESC
           ) AS rnk
    FROM employees
    WHERE salary IS NOT NULL
)
SELECT *
FROM ranked
WHERE rnk = 2;
```

---

## 52. Remove duplicate records and retain the latest record.

```python
from pyspark.sql import functions as F
from pyspark.sql.window import Window

window_spec = Window.partitionBy(
    "employee_id"
).orderBy(
    F.col("updated_at").desc(),
    F.col("event_id").desc()
)

result = (
    df.withColumn(
        "rn",
        F.row_number().over(window_spec)
    )
    .filter("rn = 1")
    .drop("rn")
)

display(result)
```

---

## 53. Find the top three salaries in each department.

```sql
WITH ranked AS (
    SELECT *,
           DENSE_RANK() OVER (
               PARTITION BY department
               ORDER BY salary DESC
           ) AS rnk
    FROM employees
    WHERE salary IS NOT NULL
)
SELECT *
FROM ranked
WHERE rnk <= 3;
```

This returns all employees belonging to the top three distinct salary levels in each department.

---

## 54. Find customers who have never placed an order.

```python
result = customers.join(
    orders,
    "customer_id",
    "left_anti"
)

display(result)
```

Equivalent SQL:

```sql
SELECT c.*
FROM customers c
LEFT ANTI JOIN orders o
ON c.customer_id = o.customer_id;
```

---

## 55. Calculate running total of sales for each customer.

```sql
SELECT
    customer_id,
    order_id,
    order_date,
    amount,
    SUM(amount) OVER (
        PARTITION BY customer_id
        ORDER BY order_date, order_id
        ROWS BETWEEN UNBOUNDED PRECEDING
        AND CURRENT ROW
    ) AS running_total
FROM orders;
```

**Expected example output**

| Customer | Order | Amount | Running total |
|---|---|---:|---:|
| 101 | O1 | 500 | 500 |
| 101 | O2 | 300 | 800 |
| 101 | O3 | 200 | 1000 |
| 102 | O4 | 400 | 400 |
| 102 | O5 | 600 | 1000 |

---

# Final Interview Preparation Checklist

For professionals with **5–15 years of experience**, I recommend prioritizing these 15 questions.

| Rank | Question |
|---:|---|
| 1 | Explain your end-to-end Databricks project. |
| 2 | How do you troubleshoot a slow Spark job? |
| 3 | How do you identify and resolve data skew? |
| 4 | How do you handle driver and executor OOM errors? |
| 5 | How does Delta Lake provide ACID transactions? |
| 6 | How do you implement incremental loading? |
| 7 | How do you implement SCD Type 2? |
| 8 | How do you prevent duplicates during pipeline reruns? |
| 9 | How do checkpointing and watermarking work? |
| 10 | How do you optimize a 1 TB pipeline? |
| 11 | What is the difference between OPTIMIZE and VACUUM? |
| 12 | How do you secure data using Unity Catalog? |
| 13 | How do you recover failed production pipelines? |
| 14 | How do you implement CI/CD in Databricks? |
| 15 | How do you reduce Databricks infrastructure costs? |

