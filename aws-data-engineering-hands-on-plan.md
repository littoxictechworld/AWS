# AWS Data Engineering Mastery — Hands-On Realistic Project

## Project: E-Commerce Analytics Data Platform

Build a complete data lakehouse for a fictional e-commerce company that processes order events, customer activity, product catalog changes, and clickstream data. You'll ingest raw data into S3, transform it with Glue, query it with Athena, load aggregated data into Redshift for BI, orchestrate pipelines with Step Functions, and monitor everything with CloudWatch.

**Why this project:** It mirrors real-world data engineering at companies like Flipkart, Amazon, Swiggy — event-driven ingestion, multi-layer lake architecture, and warehouse analytics. Every service is used the way production systems actually use them.

---

## AWS Services Covered (In Depth)

| Service | Role in Project |
|---------|----------------|
| **S3** | Data lake storage (raw/staging/curated zones) |
| **AWS Glue** | ETL jobs, crawlers, Data Catalog, schema registry |
| **Athena** | Ad-hoc queries, CTAS, views, federated queries |
| **Redshift** | Data warehouse for BI, Spectrum, materialized views |
| **Kinesis Data Streams** | Real-time event ingestion |
| **Kinesis Firehose** | Stream-to-S3 delivery |
| **Lambda** | Lightweight transformations, triggers |
| **Step Functions** | Pipeline orchestration |
| **IAM** | Fine-grained access control |
| **CloudWatch** | Monitoring, alarms, logs |
| **Lake Formation** | Governance, permissions, data sharing |
| **EventBridge** | Scheduling, event routing |
| **SNS** | Alerting on pipeline failures |
| **DynamoDB** | Source system simulation |

---

## Cost Optimization Strategy

**Estimated monthly cost: $5–$15 (with discipline)**

| Strategy | How |
|----------|-----|
| Use Free Tier | Glue (1M objects crawled free), Athena (first 5TB scanned/month), S3 (5GB free) |
| Small datasets | Generate synthetic data in KBs–low MBs, not GBs |
| Pause Redshift | Use Redshift Serverless (per-query billing) or pause cluster when idle |
| Avoid always-on resources | No NAT gateways, no running EC2, no provisioned Kinesis 24/7 |
| Tear down after each phase | Use CloudFormation/Terraform to destroy resources |
| Set billing alerts | $5, $10, $20 thresholds via AWS Budgets |
| Use `us-east-1` | Cheapest region for most services |

### Critical Cost Rules
1. **Never leave Kinesis streams running overnight** — costs ~$0.36/shard/hour
2. **Use Redshift Serverless** — only pay when queries run (vs $0.25/hr for dc2.large)
3. **Delete Glue Dev Endpoints** immediately after use
4. **Partition data in S3** — reduces Athena scan costs dramatically
5. **Set S3 lifecycle rules** — auto-delete test data after 7 days

---

## Data Architecture: Medallion (Bronze → Silver → Gold)

```
┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐
│  Sources     │───▶│  Bronze/Raw  │───▶│  Silver/     │───▶│  Gold/       │
│              │    │  (S3)        │    │  Cleaned     │    │  Aggregated  │
│ • DynamoDB   │    │              │    │  (S3)        │    │  (S3 + Redshift)
│ • Kinesis    │    │ • Raw JSON   │    │              │    │              │
│ • CSV files  │    │ • Raw CSV    │    │ • Parquet    │    │ • Star Schema│
│ • APIs       │    │ • Partitioned│    │ • Deduped    │    │ • Materialized│
└──────────────┘    │   by date    │    │ • Validated  │    │   Views      │
                    └──────────────┘    └──────────────┘    └──────────────┘
```

---

## Synthetic Data You'll Generate

```python
# orders.json (sample)
{"order_id": "ORD-001", "customer_id": "C-100", "product_id": "P-50", 
 "quantity": 2, "amount": 49.99, "status": "completed", 
 "order_date": "2024-03-15T10:30:00Z", "payment_method": "credit_card"}

# clickstream.json (sample)
{"session_id": "S-abc", "customer_id": "C-100", "page": "/product/P-50",
 "event": "add_to_cart", "timestamp": "2024-03-15T10:28:45Z", 
 "device": "mobile", "referrer": "google"}

# products.csv (sample)
product_id,name,category,subcategory,price,seller_id,rating
P-50,Wireless Mouse,Electronics,Accessories,24.99,SLR-10,4.2
```

Generate ~10,000 orders, ~50,000 clickstream events, ~500 products, ~1,000 customers using Python Faker library.

---

## Phase 1 — Foundation: S3 Data Lake + Glue Catalog (Days 1–3)

### Tasks

| # | Task | What You Master |
|---|------|-----------------|
| 1 | Create S3 bucket with Bronze/Silver/Gold prefix structure | S3 bucket design, naming, versioning |
| 2 | Generate synthetic data (orders, customers, products, clickstream) with Python | Data modeling, realistic test data |
| 3 | Upload raw data to Bronze zone with date partitioning (`year=2024/month=03/day=15/`) | S3 partition strategies, aws cli |
| 4 | Create Glue Crawler to auto-discover Bronze data schemas | Crawlers, classifiers, Data Catalog |
| 5 | Explore catalog in Glue Console — verify tables, schemas, partitions | Glue Data Catalog, databases, table properties |
| 6 | Add a custom classifier for semi-structured JSON | Custom classifiers, SerDe configuration |
| 7 | Set up S3 lifecycle policy: delete Bronze data after 30 days | Cost management, lifecycle rules |
| 8 | Create IAM roles for Glue with least-privilege S3 access | IAM for data services, policy construction |

### Key Concepts to Internalize
- Glue Data Catalog is a **Hive-compatible metastore** — Athena, Redshift Spectrum, EMR all use it
- Crawlers infer schema + partitions automatically but can be wrong — always verify
- Partition projection (later) is cheaper than crawlers for known partition patterns

---

## Phase 2 — Glue ETL Deep Dive (Days 4–8)

### Tasks

| # | Task | What You Master |
|---|------|-----------------|
| 9 | Write Glue PySpark job: read Bronze orders JSON → clean → write Parquet to Silver | GlueContext, DynamicFrame, resolveChoice, Spark basics |
| 10 | Add data quality checks: null validation, range checks, deduplication | DynamicFrame transforms, Filter, DropNullFields |
| 11 | Implement SCD Type 2 for customer dimension (track address changes) | Slowly Changing Dimensions, merge logic in Spark |
| 12 | Write job with bookmarks enabled — process only new files on each run | Job bookmarks, incremental processing |
| 13 | Create Glue job that reads from DynamoDB (product catalog) and writes to S3 | DynamoDB connector, ETL from NoSQL sources |
| 14 | Implement Glue workflow: Crawler → ETL Job → Crawler (chain them) | Glue Workflows, triggers, job dependencies |
| 15 | Use Glue DataBrew for visual profiling of raw data quality | DataBrew projects, recipes, profiling jobs |
| 16 | Write Gold layer aggregation: daily revenue by category, top products | Aggregation, groupBy, window functions in PySpark |
| 17 | Implement error handling: dead-letter output for bad records | Error handling patterns, pushDownPredicate |
| 18 | Use Glue Schema Registry to enforce Avro schema on incoming data | Schema evolution, compatibility modes |

### Sample Glue Job (Bronze → Silver)

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import col, to_timestamp, when

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read from catalog (Bronze)
raw_orders = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_bronze",
    table_name="orders",
    transformation_ctx="raw_orders"
)

# Convert to DataFrame for complex transforms
df = raw_orders.toDF()

# Clean & validate
df_clean = df \
    .filter(col("order_id").isNotNull()) \
    .filter(col("amount") > 0) \
    .withColumn("order_date", to_timestamp("order_date")) \
    .dropDuplicates(["order_id"])

# Write to Silver as Parquet, partitioned by date
df_clean.write \
    .mode("overwrite") \
    .partitionBy("year", "month") \
    .parquet("s3://your-bucket/silver/orders/")

job.commit()
```

### Glue Concepts Checklist
- [ ] DynamicFrame vs DataFrame — when to use which
- [ ] resolveChoice for ambiguous types
- [ ] pushDownPredicate for partition pruning at source
- [ ] Job bookmarks — how they track state
- [ ] Worker types: Standard (G.1X) vs G.2X vs G.025X (Flex)
- [ ] Auto-scaling and DPU billing
- [ ] Connection types: JDBC, DynamoDB, Kinesis, Kafka
- [ ] Glue Catalog partitions vs S3 physical partitions

---

## Phase 3 — Athena Mastery (Days 9–12)

### Tasks

| # | Task | What You Master |
|---|------|-----------------|
| 19 | Query Silver orders with Athena — basic SELECT, WHERE, GROUP BY | Athena SQL, query execution, result location |
| 20 | Create partitioned external table manually (not via crawler) | DDL in Athena, PARTITIONED BY, MSCK REPAIR |
| 21 | Implement partition projection for date-based partitions | Partition projection, eliminating MSCK REPAIR |
| 22 | Use CTAS to create optimized Parquet table from CSV source | CREATE TABLE AS SELECT, format conversion |
| 23 | Create Athena Views for business metrics (revenue, active users) | Views, complex queries, CTEs |
| 24 | Write INSERT INTO for incremental loads into existing table | INSERT INTO, query-based ingestion |
| 25 | Use Athena workgroups: separate dev vs prod with query limits | Workgroups, cost controls, query limits |
| 26 | Query JSON nested data: arrays, maps, structs | Complex types, UNNEST, CROSS JOIN |
| 27 | Implement Athena federated query to DynamoDB | Federated queries, connectors, Lambda |
| 28 | Use Athena EXPLAIN to optimize slow queries | Query plans, optimization, scan reduction |
| 29 | Create Athena prepared statements for parameterized queries | Prepared statements, security |
| 30 | Set up Athena query result encryption and bucket | Security, encryption at rest |

### Partition Projection Example

```sql
CREATE EXTERNAL TABLE silver.orders (
  order_id STRING,
  customer_id STRING,
  product_id STRING,
  quantity INT,
  amount DOUBLE,
  status STRING,
  payment_method STRING
)
PARTITIONED BY (year STRING, month STRING, day STRING)
STORED AS PARQUET
LOCATION 's3://your-bucket/silver/orders/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.year.type' = 'integer',
  'projection.year.range' = '2023,2025',
  'projection.month.type' = 'integer',
  'projection.month.range' = '1,12',
  'projection.month.digits' = '2',
  'projection.day.type' = 'integer',
  'projection.day.range' = '1,31',
  'projection.day.digits' = '2',
  'storage.location.template' = 
    's3://your-bucket/silver/orders/year=${year}/month=${month}/day=${day}/'
);
```

### Athena Concepts Checklist
- [ ] Presto/Trino engine underneath — SQL dialect differences
- [ ] Cost model: $5 per TB scanned (partitioning + columnar = savings)
- [ ] Workgroups for access control and cost management
- [ ] CTAS vs INSERT INTO vs views
- [ ] SerDe libraries: OpenCSVSerDe, JsonSerDe, ParquetHiveSerDe
- [ ] Athena engine versions (v2 vs v3) and feature differences
- [ ] Query result reuse and caching
- [ ] Iceberg table support in Athena

---

## Phase 4 — Redshift Deep Dive (Days 13–18)

### Tasks

| # | Task | What You Master |
|---|------|-----------------|
| 31 | Set up Redshift Serverless namespace + workgroup | Serverless setup, networking, security groups |
| 32 | Design star schema: fact_orders + dim_customer + dim_product + dim_date | Dimensional modeling, distribution/sort keys |
| 33 | COPY data from S3 Silver Parquet into Redshift staging tables | COPY command, manifest files, IAM role |
| 34 | Implement MERGE (upsert) from staging to target dimension tables | MERGE statement, SCD handling in warehouse |
| 35 | Create materialized views for daily/weekly aggregations | Materialized views, auto-refresh |
| 36 | Query S3 data directly via Redshift Spectrum (no loading) | External schemas, Spectrum, mixed queries |
| 37 | Implement distribution styles: KEY, ALL, EVEN — compare performance | Distribution keys, query plans, EXPLAIN |
| 38 | Add sort keys (compound vs interleaved) and analyze impact | Sort keys, zone maps, vacuum |
| 39 | Write stored procedures for daily ETL load | Stored procedures, PL/pgSQL, transaction control |
| 40 | Create WLM queues: fast (BI dashboards) vs slow (ETL loads) | Workload management, concurrency, priorities |
| 41 | Implement data sharing between two Redshift namespaces | Data sharing, producer/consumer model |
| 42 | Set up Redshift ML: create model to predict order returns | Redshift ML, CREATE MODEL, SageMaker integration |
| 43 | Monitor with system tables: STL_QUERY, SVV_TABLE_INFO, query performance | System tables, performance tuning |
| 44 | Implement column-level encryption for PII (customer email) | Security, encryption, compliance |

### Star Schema Design

```sql
-- Fact table (distributed on customer_id for join optimization)
CREATE TABLE fact_orders (
  order_id VARCHAR(20) NOT NULL,
  customer_key INT NOT NULL REFERENCES dim_customer(customer_key),
  product_key INT NOT NULL REFERENCES dim_product(product_key),
  date_key INT NOT NULL REFERENCES dim_date(date_key),
  quantity INT,
  amount DECIMAL(10,2),
  discount_amount DECIMAL(10,2),
  status VARCHAR(20),
  payment_method VARCHAR(30)
)
DISTKEY(customer_key)
SORTKEY(date_key, customer_key);

-- Dimension table (ALL distribution for small lookup table)
CREATE TABLE dim_product (
  product_key INT IDENTITY(1,1) PRIMARY KEY,
  product_id VARCHAR(20),
  product_name VARCHAR(200),
  category VARCHAR(50),
  subcategory VARCHAR(50),
  price DECIMAL(10,2),
  seller_id VARCHAR(20),
  effective_date DATE,
  expiry_date DATE,
  is_current BOOLEAN DEFAULT TRUE
)
DISTSTYLE ALL
SORTKEY(product_id);
```

### Redshift Concepts Checklist
- [ ] Columnar storage and block size (1MB blocks)
- [ ] Distribution styles: KEY, ALL, EVEN, AUTO
- [ ] Compound sort key vs Interleaved sort key
- [ ] Zone maps and how they skip blocks
- [ ] VACUUM and ANALYZE — when and why
- [ ] COPY command optimizations (manifest, compression, parallel)
- [ ] Concurrency Scaling for burst workloads
- [ ] Redshift Spectrum: external tables, pushing predicates to S3
- [ ] Short Query Acceleration (SQA)
- [ ] RA3 nodes vs DC2 nodes vs Serverless
- [ ] Result caching (leader node cache)
- [ ] Federated queries to RDS/Aurora

---

## Phase 5 — Real-Time Ingestion with Kinesis (Days 19–22)

### Tasks

| # | Task | What You Master |
|---|------|-----------------|
| 45 | Create Kinesis Data Stream (1 shard) for clickstream events | Stream creation, shard capacity, partition keys |
| 46 | Write Python producer: simulate clickstream events (10 events/sec) | Boto3, PutRecord, partition key strategy |
| 47 | Create Kinesis Firehose delivery stream: buffer to S3 in Parquet | Firehose, buffering, format conversion |
| 48 | Add Firehose transformation Lambda: enrich events with session info | Inline transforms, Lambda blueprints |
| 49 | Configure Firehose error handling: backup bucket for failed records | Error output, S3 backup configuration |
| 50 | Write Glue Streaming ETL job consuming from Kinesis | Glue streaming, micro-batch, windowing |
| 51 | Implement exactly-once semantics with deduplication | Idempotency, checkpointing, DynamoDB state |
| 52 | Monitor stream with CloudWatch: IncomingRecords, IteratorAge | Stream metrics, lag detection, alarms |
| 53 | Scale stream: reshard from 1 to 2 shards, then merge back | Shard splitting, merging, hot shards |
| 54 | Implement enhanced fan-out for multiple consumers | Enhanced fan-out, dedicated throughput |

### Kinesis Producer (Python)

```python
import boto3
import json
import time
import random
from datetime import datetime
from faker import Faker

fake = Faker()
kinesis = boto3.client('kinesis', region_name='us-east-1')
STREAM_NAME = 'ecommerce-clickstream'

pages = ['/home', '/product/P-{}'.format(i) for i in range(1, 50)] + \
        ['/cart', '/checkout', '/search']
events = ['page_view', 'add_to_cart', 'remove_from_cart', 'purchase', 'search']
devices = ['mobile', 'desktop', 'tablet']

def generate_event():
    return {
        'session_id': f'S-{fake.uuid4()[:8]}',
        'customer_id': f'C-{random.randint(1, 1000)}',
        'page': random.choice(pages),
        'event': random.choice(events),
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'device': random.choice(devices),
        'referrer': random.choice(['google', 'direct', 'facebook', 'email'])
    }

# Send events at ~10/sec
while True:
    event = generate_event()
    kinesis.put_record(
        StreamName=STREAM_NAME,
        Data=json.dumps(event),
        PartitionKey=event['customer_id']  # co-locate same customer's events
    )
    time.sleep(0.1)
```

### Cost Warning for Kinesis
- 1 shard = ~$0.015/hour = $10.80/month if left running
- **Run producer for 1–2 hours max per session, then delete stream**
- Use on-demand capacity mode for unpredictable loads
- Firehose: $0.029/GB ingested — keep test data small

---

## Phase 6 — Orchestration & Automation (Days 23–26)

### Tasks

| # | Task | What You Master |
|---|------|-----------------|
| 55 | Create Step Functions state machine: ingest → transform → load | Step Functions, ASL, states, error handling |
| 56 | Add error handling: retry with backoff, catch, fallback states | Retry policies, Catch blocks, ResultPath |
| 57 | Implement parallel branches: process orders + clickstream simultaneously | Parallel state, fan-out/fan-in |
| 58 | Add Choice state: route based on data quality check results | Conditional logic, Choice rules |
| 59 | Schedule pipeline with EventBridge: daily at 2 AM UTC | EventBridge rules, cron expressions, targets |
| 60 | Add SNS notifications: alert on pipeline failure | SNS topics, subscriptions, dead-letter queues |
| 61 | Implement idempotent re-runs: handle duplicate executions | Idempotency tokens, state management |
| 62 | Create CloudWatch dashboard: pipeline success rate, duration, costs | Custom dashboards, metrics, widgets |

### Step Functions Definition (Simplified)

```json
{
  "Comment": "E-Commerce Daily ETL Pipeline",
  "StartAt": "CrawlRawData",
  "States": {
    "CrawlRawData": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {
        "JobName": "ecommerce-bronze-crawler-trigger"
      },
      "Next": "TransformParallel",
      "Retry": [{"ErrorEquals": ["States.ALL"], "MaxAttempts": 2}]
    },
    "TransformParallel": {
      "Type": "Parallel",
      "Next": "LoadToRedshift",
      "Branches": [
        {
          "StartAt": "TransformOrders",
          "States": {
            "TransformOrders": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {"JobName": "orders-bronze-to-silver"},
              "End": true
            }
          }
        },
        {
          "StartAt": "TransformClickstream",
          "States": {
            "TransformClickstream": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {"JobName": "clickstream-bronze-to-silver"},
              "End": true
            }
          }
        }
      ]
    },
    "LoadToRedshift": {
      "Type": "Task",
      "Resource": "arn:aws:states:::redshift-data:executeStatement.sync",
      "Parameters": {
        "ClusterIdentifier": "ecommerce-cluster",
        "Database": "analytics",
        "Sql": "CALL sp_load_daily_orders();"
      },
      "Next": "NotifySuccess"
    },
    "NotifySuccess": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "arn:aws:sns:us-east-1:123456:pipeline-alerts",
        "Message": "Daily ETL pipeline completed successfully"
      },
      "End": true
    }
  }
}
```

---

## Phase 7 — Governance & Security with Lake Formation (Days 27–29)

### Tasks

| # | Task | What You Master |
|---|------|-----------------|
| 63 | Register S3 data lake location with Lake Formation | Lake Formation setup, data locations |
| 64 | Create database-level and table-level permissions | Fine-grained access, grant/revoke |
| 65 | Implement column-level security: hide PII columns from analyst role | Column-level permissions, data masking |
| 66 | Set up row-level security: region-based access (analyst sees only their region) | Row filters, cell filters |
| 67 | Create data lake administrator and analyst personas (IAM + LF) | IAM + Lake Formation integration |
| 68 | Enable cross-account data sharing via Lake Formation | Cross-account access, resource links |
| 69 | Tag-based access control (LF-Tags) for automated governance | LF-Tags, tag-based permissions |
| 70 | Audit data access with CloudTrail + Lake Formation logs | Auditing, compliance, access trails |

---

## Phase 8 — Advanced Patterns & Production Readiness (Days 30–35)

### Tasks

| # | Task | What You Master |
|---|------|-----------------|
| 71 | Implement Apache Iceberg tables in Athena for ACID transactions | Table formats, time travel, schema evolution |
| 72 | Use Iceberg's time-travel: query data as of yesterday | Snapshot queries, audit, rollback |
| 73 | Implement CDC (Change Data Capture) pipeline: DynamoDB → Kinesis → S3 | CDC patterns, DynamoDB Streams |
| 74 | Build data quality framework with Glue Data Quality (DQDL rules) | Data quality rules, automated checks |
| 75 | Implement slowly-changing dimensions Type 2 with Iceberg MERGE | SCD-2, Iceberg merge-on-read |
| 76 | Create CI/CD pipeline for Glue jobs with CodePipeline | Infrastructure automation, testing ETL |
| 77 | Implement blue-green deployment for Redshift schema changes | Zero-downtime migrations, schema versioning |
| 78 | Performance tune: compare Parquet vs ORC, ZSTD vs Snappy compression | File formats, compression codecs, benchmarking |
| 79 | Implement data lineage tracking with custom metadata | Lineage, provenance, impact analysis |
| 80 | Final integration test: end-to-end pipeline with monitoring | System integration, smoke tests |

---

## Tear-Down Checklist (Run After Each Session)

```bash
# Delete Kinesis streams (biggest cost risk)
aws kinesis delete-stream --stream-name ecommerce-clickstream

# Pause/delete Redshift Serverless workgroup
aws redshift-serverless delete-workgroup --workgroup-name ecommerce-wg

# Delete Glue jobs and crawlers
aws glue delete-job --job-name orders-bronze-to-silver
aws glue delete-crawler --crawler-name ecommerce-bronze-crawler

# Empty and delete S3 bucket (careful!)
aws s3 rm s3://your-ecommerce-lake --recursive
aws s3 rb s3://your-ecommerce-lake

# Delete Step Functions state machine
aws stepfunctions delete-state-machine --state-machine-arn <arn>

# Verify no running resources
aws ce get-cost-and-usage --time-period Start=2024-03-01,End=2024-03-15 \
  --granularity DAILY --metrics BlendedCost
```

---

## Interview Questions — Data Engineer Role (AWS Focus)

### AWS Glue (15 Questions)

**Conceptual:**

1. **What is the difference between a Glue DynamicFrame and a Spark DataFrame? When would you choose one over the other?**
   - DynamicFrame handles schema inconsistencies (same column with different types across records) via `resolveChoice`. DataFrame requires a fixed schema. Use DynamicFrame when dealing with semi-structured/messy source data; switch to DataFrame for complex transformations.

2. **Explain how Glue Job Bookmarks work. What happens if a job fails mid-execution — does the bookmark advance?**
   - Bookmarks track the last processed data (by timestamp or S3 path). On failure, the bookmark does NOT advance — the job reprocesses from the last successful checkpoint. This ensures at-least-once processing.

3. **What are the different Glue worker types and when would you use each?**
   - Standard (G.1X): general ETL; G.2X: memory-intensive jobs (large joins/aggregations); G.025X (Flex): non-urgent, cost-sensitive, pre-emptible jobs. Use Flex for overnight batch processing with relaxed SLAs.

4. **How does pushDownPredicate differ from a filter applied after reading?**
   - pushDownPredicate is applied at the catalog level before reading — it prunes partitions at source, reducing data scanned. A post-read filter loads all data first then discards. Always use pushDownPredicate for partition columns.

5. **Your Glue job is running out of memory. What steps do you take to diagnose and fix?**
   - Check CloudWatch metrics for memory usage per executor. Solutions: increase worker type (G.2X), increase number of workers, add coalesce/repartition, avoid collect(), use pushDownPredicate to reduce input data, enable Spark AQE.

**Scenario-Based:**

6. **You have 500 small JSON files (1KB each) landing in S3 every hour. Your Glue job takes 10 minutes just to start. How do you optimize?**
   - Small files problem: use Glue's groupFiles option (`additional_options={"groupFiles": "inPartition", "groupSize": "1048576"}`), or add a Lambda-triggered compaction job that merges small files before ETL runs.

7. **How would you implement exactly-once processing in a Glue job that writes to both S3 and Redshift?**
   - Use job bookmarks for S3 source tracking. For Redshift: wrap writes in a transaction, use staging table + MERGE with idempotent logic (INSERT WHERE NOT EXISTS). Store job state in DynamoDB for cross-target coordination.

8. **Explain schema evolution handling in Glue. A new column appears in source data — what happens?**
   - Crawler can detect new columns and update the catalog (updateBehavior: UPDATE_IN_DATABASE). For ETL: DynamicFrame handles it gracefully (new fields appear as new columns). For Athena: table needs schema update. Best practice: use Iceberg tables for automatic schema evolution.

### Amazon Athena (12 Questions)

9. **How does Athena pricing work? What techniques reduce costs?**
   - $5/TB scanned. Reduce costs with: columnar formats (Parquet/ORC: 30-90% savings), partitioning (avoid full table scans), compression (Snappy/ZSTD), LIMIT doesn't help (full scan still happens), use CTAS to pre-aggregate.

10. **Explain partition projection. When is it better than MSCK REPAIR TABLE?**
    - Partition projection defines partition patterns in table properties — Athena computes partitions mathematically without querying the Glue Catalog. Faster query planning, no need to run crawlers or MSCK REPAIR. Use when partition structure is predictable (date-based).

11. **You have a query scanning 500GB but only needs 1 day of data. The table is partitioned by date but still scans everything. What's wrong?**
    - Likely the WHERE clause uses a function on the partition column (e.g., `WHERE date_parse(dt, '%Y-%m-%d') = ...`) instead of the raw partition value. Athena can't prune if the partition column is wrapped in a function. Fix: `WHERE year='2024' AND month='03' AND day='15'`.

12. **What is CTAS and when would you use it instead of INSERT INTO?**
    - CTAS creates a new table from query results (one-time materialization). INSERT INTO appends to existing table. Use CTAS for: initial table creation, format conversion (CSV→Parquet), one-time snapshots. Use INSERT INTO for incremental daily loads.

13. **How do federated queries work in Athena? What are the limitations?**
    - Athena uses Lambda-based connectors to query external sources (DynamoDB, RDS, Redis, etc.). Limitations: slower than native S3 queries, Lambda concurrency limits, connector-specific row limits, no pushdown for all predicates. Best for small lookups, not full table scans.

14. **Compare Athena engine v2 vs v3. What new capabilities does v3 bring?**
    - V3 (based on Trino): better performance (10-30% faster), MERGE support, improved EXPLAIN plans, new window functions, better Iceberg support, GROUPING SETS. V2 based on Presto 0.217.

15. **How would you implement slowly-changing dimension tracking using only Athena + S3?**
    - Use Iceberg tables in Athena: MERGE statement with WHEN MATCHED (update expiry_date, set is_current=false) and WHEN NOT MATCHED (insert new row). Without Iceberg: use CTAS with full rebuild + UNION approach, or use Glue for the merge logic.

### Amazon Redshift (18 Questions)

16. **Explain Redshift's architecture. What is the leader node vs compute nodes?**
    - Leader node: SQL parsing, query planning, query coordination, result aggregation. Compute nodes: data storage and query execution. Each compute node has slices (parallel processing units). Data is distributed across slices based on DISTKEY.

17. **When would you use DISTKEY vs DISTSTYLE ALL vs EVEN? Give examples.**
    - DISTKEY: large fact tables, put the most common join key (e.g., customer_id on fact_orders). ALL: small dimension tables (<5M rows) replicated to every node — eliminates shuffling on joins. EVEN: tables never joined or joined on unpredictable keys.

18. **A query that was fast yesterday is now slow. It does a large join. What do you check?**
    - Check: data skew (one node has most data — use SVV_DISKUSAGE), stale statistics (run ANALYZE), disk-based query (check SVL_QUERY_REPORT for disk spills), deleted rows needing VACUUM, concurrent query contention (WLM queue waits), distribution key mismatch.

19. **Explain the difference between compound and interleaved sort keys.**
    - Compound: order matters — optimized for queries filtering on leading columns (like a phonebook). Interleaved: gives equal weight to all sort key columns — good when queries filter on any subset. Trade-off: interleaved sort keys make VACUUM much more expensive.

20. **What is Redshift Spectrum and when should you use it vs loading data?**
    - Spectrum queries S3 data using external tables (no loading). Use when: data is queried infrequently, data is too large to load, joining with hot warehouse data. Load into Redshift when: queries are frequent, joins are complex, sub-second latency needed.

21. **How does the COPY command work? What makes it faster than INSERT?**
    - COPY loads data in parallel from S3/DynamoDB/SSH directly into slices. Each slice reads its portion simultaneously. INSERT is single-row, single-node. COPY optimizations: use manifest files, split input into multiple files (one per slice), compress with GZIP/LZO, use COMPUPDATE to auto-detect encoding.

22. **Explain Redshift Materialized Views. How do they auto-refresh?**
    - Materialized views store precomputed results. Auto-refresh triggers after base table changes (INSERT/COPY). Incremental refresh only processes new rows. Use for: dashboards needing sub-second response, repeated expensive aggregations. Limitation: not all SQL supported (no DISTINCT in some cases).

23. **Your COPY command is loading 1 billion rows but takes 3 hours. How do you optimize?**
    - Split file into N files (where N = number of slices). Use columnar format (Parquet). Apply COMPUPDATE OFF if encoding already set. Use MAXERROR to skip bad rows. Load into staging table first (no sort key constraint). Enable Concurrency Scaling for parallel loads.

24. **What is Concurrency Scaling? How does it affect cost?**
    - Automatically adds temporary cluster capacity when queries queue up. Burst queries route to transient clusters. Free for 1 hour/day per cluster. After that: billed per second of usage. Enable per WLM queue. Good for unpredictable BI dashboard traffic spikes.

25. **Explain the VACUUM operation. When is VACUUM FULL vs VACUUM DELETE vs VACUUM SORT used?**
    - VACUUM DELETE: reclaims space from deleted rows. VACUUM SORT: restores sort order (after many INSERT operations). VACUUM FULL: both. VACUUM REINDEX: for interleaved sort keys only. Redshift now has auto-vacuum but manual is needed for large bulk operations.

### Kinesis & Streaming (8 Questions)

26. **Compare Kinesis Data Streams vs Kinesis Firehose. When do you use which?**
    - Data Streams: custom consumers, sub-second latency, exactly-once possible, you manage scaling. Firehose: fully managed delivery to S3/Redshift/Elasticsearch, min 60-second buffer, at-least-once, simpler but higher latency. Use Streams for real-time processing; Firehose for near-real-time loading.

27. **How do you choose a partition key for Kinesis? What happens with hot partitions?**
    - Partition key determines which shard receives the record (MD5 hash). Bad key (e.g., constant value) = one shard gets all traffic = throttling. Good key: high-cardinality, evenly distributed (customer_id, device_id). Monitor with IncomingRecords per shard.

28. **A Kinesis consumer is falling behind (iterator age increasing). Diagnosis steps?**
    - Check: consumer processing speed (is each record slow?), shard count vs throughput, enhanced fan-out needed?, consumer error rate, Lambda concurrency (if Lambda consumer). Fix: add shards, use enhanced fan-out, optimize processing logic, increase batch size.

29. **Explain enhanced fan-out. When is it necessary?**
    - Standard: all consumers share 2MB/s per shard (polling, GetRecords). Enhanced fan-out: each consumer gets dedicated 2MB/s via SubscribeToShard (push, HTTP/2). Necessary when: >2 consumers per stream, latency-sensitive applications, consumer can't keep up with shared throughput.

30. **How would you handle duplicate records in a Kinesis-based pipeline?**
    - At-least-once is default (retries on failure). Dedup approaches: idempotent writes (use natural key), DynamoDB conditional writes for state, Kinesis Client Library with sequence number tracking, downstream MERGE/upsert logic. True exactly-once requires application-level idempotency.

### Data Lake Architecture & General DE (15 Questions)

31. **Explain the Medallion (Bronze/Silver/Gold) architecture. Why not just ETL directly to warehouse?**
    - Bronze: raw, immutable, full fidelity (replay capability). Silver: cleaned, validated, deduplicated (single source of truth). Gold: business-level aggregations (fast queries). Benefits: data reprocessing, debugging, schema evolution, multiple consumers with different needs, separation of concerns.

32. **Compare Parquet vs ORC vs Avro. When do you use each?**
    - Parquet: best for analytics (columnar, great compression, Athena/Spark native). ORC: optimized for Hive (ACID support, better for frequent updates). Avro: row-based, great for streaming/message passing (compact, schema evolution). Data lake standard: Parquet. Streaming: Avro. Hive-heavy: ORC.

33. **What is Apache Iceberg and why is it important for data lakes?**
    - Open table format adding ACID transactions, time travel, schema evolution, partition evolution, hidden partitioning to data lakes. Solves: no ACID on S3, small file problem (compaction), partition evolution without rewriting. Supported by Athena, Spark, Trino, Flink.

34. **How do you handle late-arriving data in a data lake?**
    - Options: 1) Append to correct partition + re-run downstream (Iceberg makes this easy with hidden partitioning), 2) Late-arrival partition with watermark, 3) Reprocessing window (reprocess last N days daily), 4) Lambda architecture (batch corrects streaming). Best: Iceberg time travel + MERGE.

35. **Explain Change Data Capture (CDC). How would you implement it on AWS?**
    - CDC captures incremental changes (INSERT/UPDATE/DELETE) from source. AWS implementations: DynamoDB Streams → Lambda/Kinesis → S3, RDS → DMS → S3/Kinesis, Aurora → DMS with CDC mode. Downstream: apply changes with MERGE (Iceberg) or staging+merge (Redshift).

36. **You're designing a data platform for a company with 50 data sources and 20 consumers. What architecture do you propose?**
    - Central data lake (S3) with Lake Formation governance. Zone architecture: landing/raw/curated/consumption. Ingestion: DMS for databases, Kinesis for streams, S3 transfer for files. Catalog: Glue. Processing: Glue for batch, Kinesis+Lambda for streaming. Serving: Athena for ad-hoc, Redshift for BI, API Gateway for apps. Orchestration: Step Functions. Monitoring: CloudWatch + data quality checks.

37. **What is data skew and how do you handle it in distributed systems like Glue/Redshift?**
    - One partition/node has disproportionately more data. In Glue/Spark: broadcast join for small tables, salting the join key, repartition before join. In Redshift: change distribution key, use EVEN distribution, pre-aggregate skewed dimension. Detection: EXPLAIN plan shows uneven slice activity.

38. **How do you ensure data quality in a production pipeline?**
    - Layers: 1) Schema validation at ingestion (Glue Schema Registry), 2) Null/range checks in ETL (Glue Data Quality DQDL), 3) Row count reconciliation (source vs target), 4) Business rule validation (SQL assertions), 5) Freshness monitoring (data should arrive by X time), 6) Anomaly detection on metrics (great expectations or custom).

39. **Explain the concept of idempotency in data pipelines. Why is it critical?**
    - An idempotent pipeline produces the same result regardless of how many times it's run with the same input. Critical because: jobs fail and retry, schedulers may double-trigger, replay scenarios. Implementation: overwrite partitions (not append), use MERGE with natural keys, DELETE+INSERT pattern, atomic file operations.

40. **What's the difference between schema-on-write vs schema-on-read?**
    - Schema-on-write: enforce schema at write time (Redshift, RDBMS — data must conform). Schema-on-read: store raw data, apply schema at query time (Athena on S3 — flexible but can fail at query time). Modern approach: schema-on-write for Silver/Gold layers, schema-on-read for Bronze.

### System Design & Scenario Questions (10 Questions)

41. **Design a real-time fraud detection system for an e-commerce platform on AWS.**
    - Order events → Kinesis Data Streams → Lambda (rule-based checks: velocity, amount thresholds) + Kinesis Analytics (ML-based anomaly detection) → DynamoDB (fraud state store) → SNS (alerts). Historical analysis: Firehose → S3 → Glue → Redshift. ML training: SageMaker reads from S3, deploys model endpoint called by Lambda.

42. **A daily ETL pipeline that normally takes 30 minutes is now taking 4 hours. Walk through your troubleshooting process.**
    - Check: 1) Input data volume spike (new source?), 2) Glue CloudWatch metrics (memory, CPU, shuffle), 3) S3 small files problem (listing overhead), 4) Join explosion (cartesian product from bad key), 5) Skewed partition, 6) Upstream schema change causing resolveChoice issues, 7) Resource contention (shared DPU pool), 8) Network (S3 throttling: 503 SlowDown errors).

43. **You need to migrate a 10TB on-prem Oracle data warehouse to AWS. Outline your approach.**
    - Assessment: SCT (Schema Conversion Tool) to analyze compatibility. Migration: DMS full load + CDC for minimal downtime. Target options: Redshift (if staying columnar warehouse), S3+Glue+Athena (if modernizing to lake). Steps: convert schema → full load to Redshift → enable CDC → validate data → cutover. Handle stored procedures: rewrite in Redshift PL/pgSQL or move logic to Glue.

44. **How would you handle PII (personally identifiable information) in a shared data platform?**
    - Strategies: Column-level encryption in Redshift, Lake Formation column-level permissions, tokenization service (Lambda), dynamic data masking (Redshift), separate PII zone with strict IAM, hash PII for joins without exposing raw values. Compliance: tag PII columns in Glue Catalog, audit access with CloudTrail.

45. **Design a pipeline that provides both real-time dashboards AND historical batch analytics from the same source.**
    - Kappa architecture: Source → Kinesis → Firehose → S3 (historical). Same Kinesis → Lambda/KDA → DynamoDB/ElastiCache (real-time). OR Lambda architecture: Kinesis → real-time layer (hot), S3 → Glue → Redshift batch layer (corrects). Dashboard: QuickSight reads from both DynamoDB (real-time widgets) and Redshift (trend charts).

### Behavioral & Process Questions (5 Questions)

46. **Tell me about a time a data pipeline failed in production. How did you handle it?**
    - Structure: Situation (what pipeline, what broke), Impact (downstream effects, SLA miss), Action (how you diagnosed — logs, metrics, root cause), Resolution (fix + prevent recurrence). Key themes: incident communication, runbooks, post-mortem culture, monitoring improvements.

47. **How do you decide between building a custom solution vs using a managed AWS service?**
    - Evaluate: operational overhead (managed = less), cost at scale (managed can be expensive), lock-in risk, feature gaps, team expertise, time-to-market. Example: Glue vs self-managed Spark on EMR — Glue for simple ETL (no cluster management), EMR for complex ML pipelines needing custom libraries.

48. **How do you approach data modeling for a new analytics use case?**
    - Process: 1) Understand business questions first (what queries will run?), 2) Identify grain (most granular fact), 3) Identify dimensions (who/what/where/when), 4) Choose schema (star for simplicity, snowflake for normalization), 5) Define distribution/sort keys based on query patterns, 6) Plan for historical tracking (SCD type), 7) Prototype with sample data.

49. **How do you ensure pipeline reliability when AWS services have outages?**
    - Design: idempotent jobs (safe to retry), multi-AZ for critical resources, S3 (11 9s durability), dead-letter queues for failed events, exponential backoff in retries, circuit breakers, multi-region for DR-critical pipelines, monitoring + PagerDuty alerts, runbooks for manual recovery.

50. **Your team is debating between Glue ETL and a Lambda-based pipeline. How do you decide?**
    - Lambda: event-driven, small data (<6GB memory), simple transforms, millisecond startup, pay-per-invocation (cheap for sporadic). Glue: large data (GBs-TBs), complex joins/aggregations, Spark ecosystem, long-running (minutes-hours). Hybrid is common: Lambda for ingestion/lightweight, Glue for heavy transformation.

---

## Recommended Learning Order

```
Week 1: Phase 1 (S3 + Glue Catalog) + Phase 2 (Glue ETL) — build the foundation
Week 2: Phase 3 (Athena) + Phase 4 (Redshift) — query layers
Week 3: Phase 5 (Kinesis) + Phase 6 (Orchestration) — streaming + automation
Week 4: Phase 7 (Governance) + Phase 8 (Advanced) — production patterns
Week 5: Interview prep — practice questions + mock architecture designs
```

---

## Key Resources

- [AWS Glue Developer Guide](https://docs.aws.amazon.com/glue/latest/dg/)
- [Athena User Guide](https://docs.aws.amazon.com/athena/latest/ug/)
- [Redshift Database Developer Guide](https://docs.aws.amazon.com/redshift/latest/dg/)
- [Kinesis Developer Guide](https://docs.aws.amazon.com/streams/latest/dev/)
- [AWS Data Engineering Immersion Day](https://catalog.workshops.aws/data-engineering/)
- [Lake Formation Workshop](https://catalog.workshops.aws/lake-formation/)
- [AWS Well-Architected Data Analytics Lens](https://docs.aws.amazon.com/wellarchitected/latest/analytics-lens/)

---

## Completion Criteria

After finishing all 80 tasks and studying the 50 interview questions, you'll have:
- Built a production-grade data lakehouse end-to-end
- Hands-on mastery of Glue (ETL + Catalog + Crawlers + Streaming)
- Advanced Athena skills (partitioning, projection, federated queries, Iceberg)
- Redshift expertise (modeling, tuning, Spectrum, ML)
- Real-time streaming pipeline with Kinesis
- Pipeline orchestration with Step Functions
- Data governance with Lake Formation
- Interview-ready answers backed by real project experience

This is the skillset that companies hiring Data Engineers at the Senior/Staff level are looking for.
