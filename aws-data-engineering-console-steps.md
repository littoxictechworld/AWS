# AWS Data Engineering — Complete Console Step-by-Step Guide

## Pre-Requisites

1. AWS Account (Free Tier eligible preferred)
2. Set up AWS Budgets alert: $5, $10, $20 thresholds
3. Use region: **us-east-1 (N. Virginia)** — cheapest for most services
4. Python installed locally (for generating synthetic data)
5. AWS CLI installed and configured (`aws configure`)

---

## PHASE 1: Foundation — S3 Data Lake + Glue Catalog

---

### Step 1.1: Create S3 Bucket (Data Lake)

1. Go to **S3 Console** → Click **Create bucket**
2. Bucket name: `ecommerce-datalake-<your-account-id>` (must be globally unique)
3. Region: US East (N. Virginia) us-east-1
4. Block all public access: ✅ Keep enabled
5. Bucket Versioning: Enable
6. Default encryption: SSE-S3
7. Click **Create bucket**

**Now create the folder structure:**

8. Open your bucket → Click **Create folder**
9. Create these folders (one by one):

```
bronze/
bronze/orders/
bronze/customers/
bronze/products/
bronze/clickstream/
silver/
silver/orders/
silver/customers/
silver/products/
silver/clickstream/
gold/
gold/daily_revenue/
gold/top_products/
gold/customer_segments/
scripts/
temp/
```

---

### Step 1.2: Set Up Billing Alert (CRITICAL — Do This First)

1. Go to **AWS Budgets** (search "Budgets" in console)
2. Click **Create budget**
3. Choose **Cost budget**
4. Budget name: `data-engineering-project`
5. Budget amount: $10
6. Configure alerts:
   - Threshold: 50% (alert at $5)
   - Threshold: 80% (alert at $8)
   - Threshold: 100% (alert at $10)
7. Add your email for notifications
8. Click **Create budget**

---

### Step 1.3: Generate Synthetic Data (Run Locally on Your PC)

Install required library:
```bash
pip install faker boto3
```

Create file `generate_data.py` and run it:

```python
import json
import csv
import random
import os
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()
random.seed(42)

# Create output directories
os.makedirs('data/orders', exist_ok=True)
os.makedirs('data/customers', exist_ok=True)
os.makedirs('data/products', exist_ok=True)
os.makedirs('data/clickstream', exist_ok=True)

# ============ PRODUCTS (500 products) ============
categories = {
    'Electronics': ['Smartphones', 'Laptops', 'Accessories', 'Cameras', 'Audio'],
    'Clothing': ['Men', 'Women', 'Kids', 'Sportswear', 'Footwear'],
    'Home': ['Kitchen', 'Furniture', 'Decor', 'Garden', 'Cleaning'],
    'Books': ['Fiction', 'Non-Fiction', 'Technical', 'Children', 'Comics'],
    'Sports': ['Fitness', 'Outdoor', 'Team Sports', 'Water Sports', 'Cycling']
}

products = []
for i in range(1, 501):
    category = random.choice(list(categories.keys()))
    subcategory = random.choice(categories[category])
    products.append({
        'product_id': f'P-{i:04d}',
        'product_name': fake.catch_phrase(),
        'category': category,
        'subcategory': subcategory,
        'price': round(random.uniform(5.99, 999.99), 2),
        'seller_id': f'SLR-{random.randint(1, 50):03d}',
        'rating': round(random.uniform(1.0, 5.0), 1),
        'stock_quantity': random.randint(0, 1000),
        'created_date': fake.date_between(start_date='-2y', end_date='-6m').isoformat()
    })

with open('data/products/products.csv', 'w', newline='', encoding='utf-8') as f:
    writer = csv.DictWriter(f, fieldnames=products[0].keys())
    writer.writeheader()
    writer.writerows(products)

print(f"Generated {len(products)} products")

# ============ CUSTOMERS (1000 customers) ============
customers = []
cities = ['Mumbai', 'Delhi', 'Bangalore', 'Chennai', 'Hyderabad', 
          'Pune', 'Kolkata', 'Ahmedabad', 'Jaipur', 'Lucknow']
          
for i in range(1, 1001):
    customers.append({
        'customer_id': f'C-{i:04d}',
        'first_name': fake.first_name(),
        'last_name': fake.last_name(),
        'email': fake.email(),
        'phone': fake.phone_number(),
        'city': random.choice(cities),
        'state': random.choice(['Maharashtra', 'Karnataka', 'Tamil Nadu', 
                                'Telangana', 'Delhi', 'Gujarat', 'Rajasthan']),
        'registration_date': fake.date_between(start_date='-3y', end_date='-1m').isoformat(),
        'is_premium': random.choice([True, False]),
        'age_group': random.choice(['18-25', '26-35', '36-45', '46-55', '55+'])
    })

with open('data/customers/customers.json', 'w') as f:
    for customer in customers:
        f.write(json.dumps(customer) + '\n')  # JSON Lines format

print(f"Generated {len(customers)} customers")
```

```python
# ============ ORDERS (10,000 orders across 3 months) ============
statuses = ['completed', 'processing', 'shipped', 'cancelled', 'returned']
payment_methods = ['credit_card', 'debit_card', 'upi', 'net_banking', 'cod', 'wallet']

orders_by_date = {}
for i in range(1, 10001):
    order_date = fake.date_time_between(start_date='-90d', end_date='now')
    date_key = order_date.strftime('%Y-%m-%d')
    
    order = {
        'order_id': f'ORD-{i:06d}',
        'customer_id': f'C-{random.randint(1, 1000):04d}',
        'product_id': f'P-{random.randint(1, 500):04d}',
        'quantity': random.randint(1, 5),
        'unit_price': round(random.uniform(10, 500), 2),
        'discount_percent': random.choice([0, 0, 0, 5, 10, 15, 20]),
        'status': random.choices(statuses, weights=[50, 15, 20, 10, 5])[0],
        'payment_method': random.choice(payment_methods),
        'order_date': order_date.isoformat() + 'Z',
        'shipping_city': random.choice(cities)
    }
    order['total_amount'] = round(order['unit_price'] * order['quantity'] * 
                                   (1 - order['discount_percent']/100), 2)
    
    year = order_date.strftime('%Y')
    month = order_date.strftime('%m')
    day = order_date.strftime('%d')
    partition_key = f"{year}/{month}/{day}"
    
    if partition_key not in orders_by_date:
        orders_by_date[partition_key] = []
    orders_by_date[partition_key].append(order)

# Write orders partitioned by date
for partition_key, orders_list in orders_by_date.items():
    dir_path = f'data/orders/year={partition_key.split("/")[0]}/month={partition_key.split("/")[1]}/day={partition_key.split("/")[2]}'
    os.makedirs(dir_path, exist_ok=True)
    with open(f'{dir_path}/orders.json', 'w') as f:
        for order in orders_list:
            f.write(json.dumps(order) + '\n')

print(f"Generated 10,000 orders across {len(orders_by_date)} days")

# ============ CLICKSTREAM (50,000 events) ============
pages = ['/home', '/search', '/cart', '/checkout', '/account', '/deals'] + \
        [f'/product/P-{i:04d}' for i in random.sample(range(1, 501), 100)] + \
        [f'/category/{cat}' for cat in categories.keys()]
        
event_types = ['page_view', 'add_to_cart', 'remove_from_cart', 'wishlist_add',
               'search', 'filter_apply', 'purchase', 'review_submit']
devices = ['mobile', 'desktop', 'tablet']
referrers = ['google', 'direct', 'facebook', 'instagram', 'email', 'affiliate']

clickstream_by_date = {}
for i in range(1, 50001):
    event_time = fake.date_time_between(start_date='-90d', end_date='now')
    
    event = {
        'event_id': f'EVT-{i:07d}',
        'session_id': f'S-{fake.uuid4()[:8]}',
        'customer_id': f'C-{random.randint(1, 1000):04d}',
        'page': random.choice(pages),
        'event_type': random.choices(event_types, 
                      weights=[40, 15, 5, 5, 15, 10, 8, 2])[0],
        'timestamp': event_time.isoformat() + 'Z',
        'device': random.choices(devices, weights=[60, 30, 10])[0],
        'referrer': random.choice(referrers),
        'time_on_page_seconds': random.randint(2, 300),
        'is_bounce': random.choice([True, False, False, False])
    }
    
    year = event_time.strftime('%Y')
    month = event_time.strftime('%m')
    day = event_time.strftime('%d')
    partition_key = f"{year}/{month}/{day}"
    
    if partition_key not in clickstream_by_date:
        clickstream_by_date[partition_key] = []
    clickstream_by_date[partition_key].append(event)

for partition_key, events_list in clickstream_by_date.items():
    parts = partition_key.split("/")
    dir_path = f'data/clickstream/year={parts[0]}/month={parts[1]}/day={parts[2]}'
    os.makedirs(dir_path, exist_ok=True)
    with open(f'{dir_path}/clickstream.json', 'w') as f:
        for event in events_list:
            f.write(json.dumps(event) + '\n')

print(f"Generated 50,000 clickstream events across {len(clickstream_by_date)} days")
print("\n✅ All data generated in ./data/ folder")
print("Next step: Upload to S3")
```

Run this script:
```bash
python generate_data.py
```

---

### Step 1.4: Upload Data to S3

**Option A: Using AWS CLI (Recommended — fastest)**
```bash
# Upload products (single file)
aws s3 cp data/products/products.csv s3://ecommerce-datalake-<your-id>/bronze/products/products.csv

# Upload customers (single file)
aws s3 cp data/customers/customers.json s3://ecommerce-datalake-<your-id>/bronze/customers/customers.json

# Upload orders (partitioned - recursive)
aws s3 cp data/orders/ s3://ecommerce-datalake-<your-id>/bronze/orders/ --recursive

# Upload clickstream (partitioned - recursive)
aws s3 cp data/clickstream/ s3://ecommerce-datalake-<your-id>/bronze/clickstream/ --recursive
```

**Option B: Using S3 Console (if CLI not configured)**

1. Go to S3 Console → Open your bucket
2. Navigate to `bronze/products/` → Click **Upload** → Drag `products.csv`
3. Navigate to `bronze/customers/` → Click **Upload** → Drag `customers.json`
4. For orders and clickstream: Upload the entire folder structure
   - Navigate to `bronze/orders/` → Upload → Select all date-partitioned folders

**Verify Upload:**
- Go to S3 → your bucket → browse `bronze/orders/year=2024/month=06/day=15/` → should see `orders.json`
- Total size should be approximately 5-15 MB

---

### Step 1.5: Create IAM Role for Glue

1. Go to **IAM Console** → **Roles** → **Create role**
2. Trusted entity type: **AWS service**
3. Use case: **Glue**
4. Click **Next**
5. Attach these policies:
   - `AWSGlueServiceRole` (search and check it)
   - `AmazonS3FullAccess` (for learning — in production, use least-privilege)
6. Click **Next**
7. Role name: `AWSGlueServiceRole-ecommerce`
8. Click **Create role**

**Verify:**
- Go to IAM → Roles → Search `AWSGlueServiceRole-ecommerce`
- Should show 2 policies attached

---

### Step 1.6: Create Glue Database

1. Go to **AWS Glue Console** → Left sidebar → **Databases**
2. Click **Add database**
3. Database name: `ecommerce_bronze`
4. Description: `Raw data zone - Bronze layer for e-commerce data lake`
5. Click **Create database**

Repeat to create:
- `ecommerce_silver` — Description: `Cleaned and validated data`
- `ecommerce_gold` — Description: `Business-level aggregations`

**You should now see 3 databases in Glue.**

---

### Step 1.7: Create Glue Crawler for Orders (Bronze)

1. Go to **AWS Glue Console** → Left sidebar → **Crawlers**
2. Click **Create crawler**
3. Crawler name: `bronze-orders-crawler`
4. Click **Next**

**Step: Data Sources**
5. Click **Add a data source**
6. Data source: S3
7. S3 path: Browse → Select `s3://ecommerce-datalake-<your-id>/bronze/orders/`
8. Subsequent crawler runs: Crawl all sub-folders
9. Click **Add an S3 data source**
10. Click **Next**

**Step: IAM Role**
11. Choose: Existing IAM role
12. Select: `AWSGlueServiceRole-ecommerce`
13. Click **Next**

**Step: Output**
14. Target database: `ecommerce_bronze`
15. Table name prefix: (leave empty)
16. Crawler schedule: On demand
17. Click **Next**
18. Review → Click **Create crawler**

**Run the Crawler:**
19. Select `bronze-orders-crawler` → Click **Run**
20. Wait 2-3 minutes (watch Status change to "Ready")
21. Check results: Go to **Databases** → `ecommerce_bronze` → **Tables**
22. You should see a table named `orders` with partitions (year, month, day)

**Click on the `orders` table to verify:**
- Schema tab: should show columns (order_id, customer_id, product_id, etc.)
- Partitions tab: should show partition keys (year, month, day)
- Classification: should say "json"

---

### Step 1.8: Create Crawlers for Other Tables

**Repeat Step 1.7 for each:**

**Customers Crawler:**
- Name: `bronze-customers-crawler`
- S3 path: `s3://ecommerce-datalake-<your-id>/bronze/customers/`
- Database: `ecommerce_bronze`
- Run it → verify table `customers` appears

**Products Crawler:**
- Name: `bronze-products-crawler`
- S3 path: `s3://ecommerce-datalake-<your-id>/bronze/products/`
- Database: `ecommerce_bronze`
- Run it → verify table `products` appears

**Clickstream Crawler:**
- Name: `bronze-clickstream-crawler`
- S3 path: `s3://ecommerce-datalake-<your-id>/bronze/clickstream/`
- Database: `ecommerce_bronze`
- Run it → verify table `clickstream` appears

**Final Check:** Go to Glue → Databases → `ecommerce_bronze` → Tables
You should see **4 tables**: orders, customers, products, clickstream

---

### Step 1.9: Explore the Glue Data Catalog

1. Go to Glue → **Tables** → Click on `orders`
2. **Schema tab**: See all columns with data types
3. **Partitions tab**: Click → See all discovered partitions
4. Click **Edit schema** → Notice you can change column types
5. Click **View properties** → See SerDe info, input format, location

**Try editing:**
6. Go to `orders` table → Click **Edit table**
7. Change description to: "Raw order events from e-commerce platform"
8. Save

**Key Learning:** The Glue Data Catalog is a centralized metadata repository. Athena, Redshift Spectrum, and EMR all query this catalog to find table schemas and data locations.

---

### Step 1.10: Set S3 Lifecycle Policy

1. Go to **S3 Console** → Open your bucket
2. Go to **Management** tab → **Create lifecycle rule**
3. Rule name: `delete-bronze-old-data`
4. Apply to: Limit scope with prefix → `bronze/`
5. Lifecycle rule actions: Check **Expire current versions of objects**
6. Expire after: 30 days
7. Click **Create rule**

**This auto-deletes Bronze data after 30 days — important for cost control.**

---

## PHASE 2: Glue ETL Deep Dive

---

### Step 2.1: Create Glue ETL Job — Orders Bronze to Silver

1. Go to **AWS Glue Console** → Left sidebar → **ETL jobs**
2. Click **Script editor** (we want full control)
3. Engine: **Spark**
4. Choose: **Create a new script with boilerplate code**
5. Click **Create script**

**Replace the entire script with:**

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, to_timestamp, year, month, dayofmonth, when, lit
from pyspark.sql.types import DoubleType, IntegerType

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# ====== READ FROM BRONZE (Glue Catalog) ======
print("Reading from Bronze orders table...")
raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_bronze",
    table_name="orders",
    transformation_ctx="raw_dyf"
)

print(f"Total raw records: {raw_dyf.count()}")

# Convert to DataFrame for complex transformations
df = raw_dyf.toDF()

# ====== DATA QUALITY CHECKS ======
print("Applying data quality checks...")

# Remove nulls in critical fields
df_clean = df.filter(
    col("order_id").isNotNull() & 
    col("customer_id").isNotNull() & 
    col("product_id").isNotNull() &
    col("total_amount").isNotNull()
)

# Remove duplicate orders
df_dedup = df_clean.dropDuplicates(["order_id"])

# Fix data types
df_typed = df_dedup \
    .withColumn("total_amount", col("total_amount").cast(DoubleType())) \
    .withColumn("quantity", col("quantity").cast(IntegerType())) \
    .withColumn("unit_price", col("unit_price").cast(DoubleType())) \
    .withColumn("discount_percent", col("discount_percent").cast(IntegerType()))

# Filter invalid records
df_valid = df_typed.filter(
    (col("total_amount") > 0) & 
    (col("quantity") > 0) &
    (col("quantity") <= 100)  # reasonable max
)

# ====== ENRICH DATA ======
print("Enriching data...")

# Parse order_date and extract partition columns
df_enriched = df_valid \
    .withColumn("order_timestamp", to_timestamp("order_date")) \
    .withColumn("order_year", year("order_timestamp")) \
    .withColumn("order_month", month("order_timestamp")) \
    .withColumn("order_day", dayofmonth("order_timestamp")) \
    .withColumn("is_high_value", when(col("total_amount") > 500, lit(True)).otherwise(lit(False)))

# ====== WRITE TO SILVER (Parquet, Partitioned) ======
print(f"Writing {df_enriched.count()} clean records to Silver...")

# IMPORTANT: Replace with your actual bucket name
output_path = "s3://ecommerce-datalake-<your-id>/silver/orders/"

df_enriched.write \
    .mode("overwrite") \
    .partitionBy("order_year", "order_month") \
    .parquet(output_path)

print("✅ Silver orders written successfully!")

job.commit()
```

**Configure the job:**

6. Click **Job details** tab (top)
7. Name: `orders-bronze-to-silver`
8. IAM Role: `AWSGlueServiceRole-ecommerce`
9. Glue version: Glue 4.0
10. Language: Python 3
11. Worker type: **G 1/4X** (cheapest — $0.0625/DPU-hour)
12. Number of workers: **2** (minimum)
13. Job timeout: 10 minutes
14. Job bookmark: **Enable**
15. Script path: `s3://ecommerce-datalake-<your-id>/scripts/orders-bronze-to-silver.py`
16. Temp directory: `s3://ecommerce-datalake-<your-id>/temp/`
17. Click **Save**

**⚠️ IMPORTANT: Replace `<your-id>` in the script with your actual bucket name before running!**

**Run the Job:**
18. Click **Run** (top right)
19. Go to **Runs** tab → watch status
20. Wait 3-5 minutes → Status should change to **Succeeded**
21. Check CloudWatch logs: Click on the run → **Logs** link

**Verify Output:**
22. Go to S3 → `silver/orders/` → You should see Parquet files partitioned by year/month
23. Files should be `.parquet` format, much smaller than JSON

---

### Step 2.2: Create Glue ETL Job — Customers Bronze to Silver

1. Go to Glue → ETL jobs → Script editor → Spark → Create new script
2. Paste this script:

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, lower, trim, when, lit, current_timestamp

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read from Bronze
raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_bronze",
    table_name="customers",
    transformation_ctx="raw_dyf"
)
df = raw_dyf.toDF()
print(f"Raw customer records: {df.count()}")

# ====== CLEAN ======
df_clean = df \
    .filter(col("customer_id").isNotNull()) \
    .dropDuplicates(["customer_id"]) \
    .withColumn("email", lower(trim(col("email")))) \
    .withColumn("first_name", trim(col("first_name"))) \
    .withColumn("last_name", trim(col("last_name"))) \
    .withColumn("city", trim(col("city")))

# ====== ENRICH ======
df_enriched = df_clean \
    .withColumn("full_name", 
        col("first_name").cast("string").__add__(lit(" ")).__add__(col("last_name").cast("string"))) \
    .withColumn("processed_at", current_timestamp())

# ====== WRITE TO SILVER ======
output_path = "s3://ecommerce-datalake-<your-id>/silver/customers/"

df_enriched.write \
    .mode("overwrite") \
    .parquet(output_path)

print(f"✅ Written {df_enriched.count()} customers to Silver")
job.commit()
```

3. Job details:
   - Name: `customers-bronze-to-silver`
   - IAM Role: `AWSGlueServiceRole-ecommerce`
   - Worker type: G 1/4X, Workers: 2
   - Enable job bookmark
4. Save → Run → Wait for success

---

### Step 2.3: Create Glue ETL Job — Products Bronze to Silver

1. Go to Glue → ETL jobs → Script editor → Spark
2. Paste:

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, when, lit, current_timestamp
from pyspark.sql.types import DoubleType, IntegerType

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read from Bronze
raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_bronze",
    table_name="products",
    transformation_ctx="raw_dyf"
)
df = raw_dyf.toDF()
print(f"Raw product records: {df.count()}")

# ====== CLEAN ======
df_clean = df \
    .filter(col("product_id").isNotNull()) \
    .dropDuplicates(["product_id"]) \
    .withColumn("price", col("price").cast(DoubleType())) \
    .withColumn("rating", col("rating").cast(DoubleType())) \
    .withColumn("stock_quantity", col("stock_quantity").cast(IntegerType()))

# ====== ENRICH ======
df_enriched = df_clean \
    .withColumn("price_tier", 
        when(col("price") < 50, lit("budget"))
        .when(col("price") < 200, lit("mid-range"))
        .when(col("price") < 500, lit("premium"))
        .otherwise(lit("luxury"))) \
    .withColumn("in_stock", col("stock_quantity") > 0) \
    .withColumn("processed_at", current_timestamp())

# Filter out invalid products
df_valid = df_enriched.filter(col("price") > 0)

# ====== WRITE TO SILVER ======
output_path = "s3://ecommerce-datalake-<your-id>/silver/products/"

df_valid.write \
    .mode("overwrite") \
    .parquet(output_path)

print(f"✅ Written {df_valid.count()} products to Silver")
job.commit()
```

3. Name: `products-bronze-to-silver`, Worker type: G 1/4X, Workers: 2
4. Save → Run → Verify

---

### Step 2.4: Create Glue ETL Job — Clickstream Bronze to Silver

1. Script editor → New script:

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, to_timestamp, year, month, dayofmonth, hour, when, lit
from pyspark.sql.types import IntegerType, BooleanType

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read from Bronze
raw_dyf = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_bronze",
    table_name="clickstream",
    transformation_ctx="raw_dyf"
)
df = raw_dyf.toDF()
print(f"Raw clickstream records: {df.count()}")

# ====== CLEAN ======
df_clean = df \
    .filter(col("event_id").isNotNull() & col("session_id").isNotNull()) \
    .dropDuplicates(["event_id"]) \
    .withColumn("time_on_page_seconds", col("time_on_page_seconds").cast(IntegerType()))

# ====== ENRICH ======
df_enriched = df_clean \
    .withColumn("event_timestamp", to_timestamp("timestamp")) \
    .withColumn("event_year", year("event_timestamp")) \
    .withColumn("event_month", month("event_timestamp")) \
    .withColumn("event_day", dayofmonth("event_timestamp")) \
    .withColumn("event_hour", hour("event_timestamp")) \
    .withColumn("is_conversion", 
        when(col("event_type") == "purchase", lit(True)).otherwise(lit(False))) \
    .withColumn("engagement_level",
        when(col("time_on_page_seconds") < 10, lit("low"))
        .when(col("time_on_page_seconds") < 60, lit("medium"))
        .otherwise(lit("high")))

# ====== WRITE TO SILVER (partitioned by year/month for query efficiency) ======
output_path = "s3://ecommerce-datalake-<your-id>/silver/clickstream/"

df_enriched.write \
    .mode("overwrite") \
    .partitionBy("event_year", "event_month") \
    .parquet(output_path)

print(f"✅ Written {df_enriched.count()} clickstream events to Silver")
job.commit()
```

2. Name: `clickstream-bronze-to-silver`, Worker type: G 1/4X, Workers: 2
3. Save → Run → Verify

---

### Step 2.5: Create Silver Layer Crawlers

Now create crawlers for the Silver layer so Athena can query the Parquet data:

**Silver Orders Crawler:**
1. Glue → Crawlers → Create crawler
2. Name: `silver-orders-crawler`
3. Data source: `s3://ecommerce-datalake-<your-id>/silver/orders/`
4. IAM role: `AWSGlueServiceRole-ecommerce`
5. Output database: `ecommerce_silver`
6. Run it

**Silver Customers Crawler:**
- Name: `silver-customers-crawler`
- Path: `s3://ecommerce-datalake-<your-id>/silver/customers/`
- Database: `ecommerce_silver`

**Silver Products Crawler:**
- Name: `silver-products-crawler`
- Path: `s3://ecommerce-datalake-<your-id>/silver/products/`
- Database: `ecommerce_silver`

**Silver Clickstream Crawler:**
- Name: `silver-clickstream-crawler`
- Path: `s3://ecommerce-datalake-<your-id>/silver/clickstream/`
- Database: `ecommerce_silver`

**Run all 4 crawlers → Verify 4 tables appear in `ecommerce_silver` database**

---

### Step 2.6: Create Gold Layer Aggregation Job

1. Glue → ETL jobs → Script editor → New script:

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, sum as _sum, count, avg, max as _max, min as _min
from pyspark.sql.functions import dense_rank, desc
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# ====== READ SILVER TABLES ======
orders_df = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_silver", table_name="orders"
).toDF()

products_df = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_silver", table_name="products"
).toDF()

customers_df = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_silver", table_name="customers"
).toDF()

# ====== GOLD: Daily Revenue by Category ======
# Join orders with products to get category
orders_with_products = orders_df.join(
    products_df.select("product_id", "category", "subcategory"),
    on="product_id",
    how="left"
)

daily_revenue = orders_with_products \
    .filter(col("status") == "completed") \
    .groupBy("order_year", "order_month", "order_day", "category") \
    .agg(
        _sum("total_amount").alias("total_revenue"),
        count("order_id").alias("total_orders"),
        avg("total_amount").alias("avg_order_value"),
        _sum("quantity").alias("total_items_sold")
    )

daily_revenue.write \
    .mode("overwrite") \
    .partitionBy("order_year", "order_month") \
    .parquet("s3://ecommerce-datalake-<your-id>/gold/daily_revenue/")

print(f"✅ Gold daily_revenue: {daily_revenue.count()} rows")

# ====== GOLD: Top Products ======
top_products = orders_with_products \
    .filter(col("status") == "completed") \
    .groupBy("product_id", "category") \
    .agg(
        _sum("total_amount").alias("total_revenue"),
        count("order_id").alias("total_orders"),
        _sum("quantity").alias("total_quantity_sold"),
        avg("total_amount").alias("avg_order_value")
    )

# Rank within each category
window = Window.partitionBy("category").orderBy(desc("total_revenue"))
top_products_ranked = top_products.withColumn("rank_in_category", dense_rank().over(window))

top_products_ranked.write \
    .mode("overwrite") \
    .parquet("s3://ecommerce-datalake-<your-id>/gold/top_products/")

print(f"✅ Gold top_products: {top_products_ranked.count()} rows")

# ====== GOLD: Customer Segments ======
customer_orders = orders_df \
    .filter(col("status") == "completed") \
    .groupBy("customer_id") \
    .agg(
        count("order_id").alias("total_orders"),
        _sum("total_amount").alias("total_spent"),
        avg("total_amount").alias("avg_order_value"),
        _max("order_timestamp").alias("last_order_date"),
        _min("order_timestamp").alias("first_order_date")
    )

# Join with customer info
customer_segments = customer_orders.join(
    customers_df.select("customer_id", "city", "state", "is_premium", "age_group"),
    on="customer_id",
    how="left"
)

customer_segments.write \
    .mode("overwrite") \
    .parquet("s3://ecommerce-datalake-<your-id>/gold/customer_segments/")

print(f"✅ Gold customer_segments: {customer_segments.count()} rows")

job.commit()
```

2. Name: `silver-to-gold-aggregations`
3. Worker type: G 1/4X, Workers: 2
4. Save → Run → Verify parquet files in gold/ folders

**Create Gold Crawlers:**
- `gold-daily-revenue-crawler` → path: `gold/daily_revenue/` → database: `ecommerce_gold`
- `gold-top-products-crawler` → path: `gold/top_products/` → database: `ecommerce_gold`
- `gold-customer-segments-crawler` → path: `gold/customer_segments/` → database: `ecommerce_gold`

Run all crawlers.

---

### Step 2.7: Create Glue Workflow (Chaining Jobs)

1. Go to Glue → Left sidebar → **Workflows**
2. Click **Create workflow**
3. Name: `ecommerce-daily-etl`
4. Description: `Daily ETL: Bronze → Silver → Gold`
5. Click **Create**

**Add Triggers and Jobs:**

6. Click on your workflow → Click **Add trigger**
7. Trigger type: **On-demand** (for testing; later you'll schedule it)
8. Trigger name: `start-trigger`
9. Add jobs to trigger: 
   - `orders-bronze-to-silver`
   - `customers-bronze-to-silver`
   - `products-bronze-to-silver`
   - `clickstream-bronze-to-silver`
   (All 4 run in parallel)

10. Click **Add trigger** again for the next step
11. Trigger type: **Event** → watch for: ALL of the above jobs succeeded
12. Trigger name: `silver-done-trigger`
13. Add job: `silver-to-gold-aggregations`

**Visual should look like:**
```
[Start] → [4 Bronze-to-Silver jobs in parallel] → [Gold Aggregation job]
```

14. Click **Run workflow** → Monitor progress
15. All jobs should complete in sequence

---

### Step 2.8: View Glue Job Metrics & Logs

1. Go to Glue → ETL jobs → Click `orders-bronze-to-silver`
2. Click **Runs** tab → Click on a completed run
3. Explore:
   - **Output logs** → Click CloudWatch link → See print() statements
   - **Error logs** → Check for any warnings
   - **Run details** → See DPU-hours consumed, execution time
4. Go to **Monitoring** tab (left sidebar) → See all job metrics:
   - Memory usage
   - CPU utilization
   - Bytes read/written

**Key Insight:** Each G 1/4X DPU-hour costs $0.0625. A 2-worker job running 3 minutes = 2 × (3/60) × $0.0625 = $0.006 per run. Very cheap!

---

## PHASE 3: Athena Mastery

---

### Step 3.1: Set Up Athena Query Result Location

1. Go to **Amazon Athena Console**
2. If first time: Click **Settings** (top right) → **Manage**
3. Query result location: `s3://ecommerce-datalake-<your-id>/athena-results/`
4. Encryption: None (for learning)
5. Click **Save**

---

### Step 3.2: Basic Queries on Silver Data

Click **Editor** tab. Run these queries one by one:

```sql
-- Query 1: Preview orders
SELECT * FROM ecommerce_silver.orders LIMIT 20;

-- Query 2: Total revenue by month
SELECT 
    order_year,
    order_month,
    COUNT(*) as total_orders,
    ROUND(SUM(total_amount), 2) as total_revenue,
    ROUND(AVG(total_amount), 2) as avg_order_value
FROM ecommerce_silver.orders
WHERE status = 'completed'
GROUP BY order_year, order_month
ORDER BY order_year, order_month;

-- Query 3: Top 10 customers by spending
SELECT 
    customer_id,
    COUNT(*) as order_count,
    ROUND(SUM(total_amount), 2) as total_spent,
    ROUND(AVG(total_amount), 2) as avg_order
FROM ecommerce_silver.orders
WHERE status = 'completed'
GROUP BY customer_id
ORDER BY total_spent DESC
LIMIT 10;

-- Query 4: Orders by payment method
SELECT 
    payment_method,
    COUNT(*) as order_count,
    ROUND(SUM(total_amount), 2) as revenue,
    ROUND(AVG(total_amount), 2) as avg_value
FROM ecommerce_silver.orders
GROUP BY payment_method
ORDER BY revenue DESC;

-- Query 5: Daily order trend
SELECT 
    order_year, order_month, order_day,
    COUNT(*) as orders,
    ROUND(SUM(total_amount), 2) as revenue
FROM ecommerce_silver.orders
WHERE status = 'completed'
GROUP BY order_year, order_month, order_day
ORDER BY order_year, order_month, order_day;
```

**After each query, check:**
- "Data scanned" at the bottom — this determines your cost ($5/TB)
- Runtime — Parquet queries should be much faster than JSON
- Download results as CSV if needed

---

### Step 3.3: Joining Tables in Athena

```sql
-- Query 6: Revenue by product category (join orders + products)
SELECT 
    p.category,
    p.subcategory,
    COUNT(o.order_id) as total_orders,
    ROUND(SUM(o.total_amount), 2) as total_revenue,
    ROUND(AVG(o.total_amount), 2) as avg_order_value
FROM ecommerce_silver.orders o
JOIN ecommerce_silver.products p ON o.product_id = p.product_id
WHERE o.status = 'completed'
GROUP BY p.category, p.subcategory
ORDER BY total_revenue DESC;

-- Query 7: Customer purchase behavior with customer details
SELECT 
    c.city,
    c.age_group,
    c.is_premium,
    COUNT(o.order_id) as orders,
    ROUND(SUM(o.total_amount), 2) as revenue,
    ROUND(AVG(o.total_amount), 2) as avg_order
FROM ecommerce_silver.orders o
JOIN ecommerce_silver.customers c ON o.customer_id = c.customer_id
WHERE o.status = 'completed'
GROUP BY c.city, c.age_group, c.is_premium
ORDER BY revenue DESC;

-- Query 8: Product performance with clickstream correlation
SELECT 
    p.product_id,
    p.product_name,
    p.category,
    COUNT(DISTINCT cs.session_id) as page_views,
    COUNT(DISTINCT o.order_id) as purchases,
    ROUND(COUNT(DISTINCT o.order_id) * 100.0 / 
          NULLIF(COUNT(DISTINCT cs.session_id), 0), 2) as conversion_rate
FROM ecommerce_silver.products p
LEFT JOIN ecommerce_silver.clickstream cs 
    ON cs.page LIKE '%' || p.product_id || '%'
LEFT JOIN ecommerce_silver.orders o 
    ON o.product_id = p.product_id AND o.status = 'completed'
GROUP BY p.product_id, p.product_name, p.category
HAVING COUNT(DISTINCT cs.session_id) > 0
ORDER BY conversion_rate DESC
LIMIT 20;
```

---

### Step 3.4: Create Athena Views

```sql
-- Create a reusable view for revenue metrics
CREATE OR REPLACE VIEW ecommerce_silver.v_revenue_summary AS
SELECT 
    o.order_year,
    o.order_month,
    p.category,
    c.city,
    c.is_premium,
    COUNT(o.order_id) as total_orders,
    SUM(o.total_amount) as total_revenue,
    AVG(o.total_amount) as avg_order_value,
    SUM(o.quantity) as total_items
FROM ecommerce_silver.orders o
LEFT JOIN ecommerce_silver.products p ON o.product_id = p.product_id
LEFT JOIN ecommerce_silver.customers c ON o.customer_id = c.customer_id
WHERE o.status = 'completed'
GROUP BY o.order_year, o.order_month, p.category, c.city, c.is_premium;

-- Now query the view easily
SELECT * FROM ecommerce_silver.v_revenue_summary 
WHERE category = 'Electronics'
ORDER BY total_revenue DESC;

-- Create view for customer lifetime value
CREATE OR REPLACE VIEW ecommerce_silver.v_customer_ltv AS
SELECT 
    c.customer_id,
    c.first_name,
    c.last_name,
    c.city,
    c.is_premium,
    COUNT(o.order_id) as lifetime_orders,
    ROUND(SUM(o.total_amount), 2) as lifetime_value,
    ROUND(AVG(o.total_amount), 2) as avg_order_value,
    MIN(o.order_timestamp) as first_purchase,
    MAX(o.order_timestamp) as last_purchase,
    date_diff('day', MIN(o.order_timestamp), MAX(o.order_timestamp)) as customer_tenure_days
FROM ecommerce_silver.customers c
LEFT JOIN ecommerce_silver.orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.first_name, c.last_name, c.city, c.is_premium;

-- Query the CLV view
SELECT * FROM ecommerce_silver.v_customer_ltv
ORDER BY lifetime_value DESC
LIMIT 20;
```

---

### Step 3.5: CTAS (Create Table As Select) — Optimize Data

```sql
-- Create an optimized table: convert and partition clickstream for faster queries
CREATE TABLE ecommerce_silver.clickstream_optimized
WITH (
    format = 'PARQUET',
    parquet_compression = 'SNAPPY',
    partitioned_by = ARRAY['event_year', 'event_month'],
    external_location = 's3://ecommerce-datalake-<your-id>/silver/clickstream_optimized/'
) AS
SELECT 
    event_id,
    session_id,
    customer_id,
    page,
    event_type,
    event_timestamp,
    device,
    referrer,
    time_on_page_seconds,
    is_bounce,
    is_conversion,
    engagement_level,
    event_day,
    event_hour,
    event_year,
    event_month
FROM ecommerce_silver.clickstream;

-- Verify: this table should scan less data
SELECT event_type, COUNT(*) as cnt
FROM ecommerce_silver.clickstream_optimized
WHERE event_year = 2024 AND event_month = 6
GROUP BY event_type;
```

**Key Learning:** CTAS creates a new table with optimized format/partitioning. Check "Data scanned" — the optimized table should scan significantly less.

---

### Step 3.6: Create Table with Partition Projection

```sql
-- Drop and recreate orders table with partition projection
-- (This avoids needing crawlers or MSCK REPAIR for new partitions)
CREATE EXTERNAL TABLE ecommerce_silver.orders_projected (
    order_id STRING,
    customer_id STRING,
    product_id STRING,
    quantity INT,
    unit_price DOUBLE,
    discount_percent INT,
    total_amount DOUBLE,
    status STRING,
    payment_method STRING,
    order_date STRING,
    shipping_city STRING,
    order_timestamp TIMESTAMP,
    is_high_value BOOLEAN,
    order_day INT
)
PARTITIONED BY (order_year INT, order_month INT)
STORED AS PARQUET
LOCATION 's3://ecommerce-datalake-<your-id>/silver/orders/'
TBLPROPERTIES (
    'projection.enabled' = 'true',
    'projection.order_year.type' = 'integer',
    'projection.order_year.range' = '2024,2026',
    'projection.order_month.type' = 'integer',
    'projection.order_month.range' = '1,12',
    'storage.location.template' = 
        's3://ecommerce-datalake-<your-id>/silver/orders/order_year=${order_year}/order_month=${order_month}/'
);

-- Test it - no crawler needed, partitions auto-resolve!
SELECT order_year, order_month, COUNT(*) as orders
FROM ecommerce_silver.orders_projected
GROUP BY order_year, order_month
ORDER BY order_year, order_month;
```

---

### Step 3.7: Athena Workgroups

1. Go to Athena → **Workgroups** (left sidebar)
2. Click **Create workgroup**
3. Workgroup name: `analytics-team`
4. Query result location: `s3://ecommerce-datalake-<your-id>/athena-results/analytics/`
5. Data usage controls:
   - Per-query data usage control: 100 MB (prevents accidentally scanning huge data)
6. Click **Create workgroup**

7. Create another workgroup:
   - Name: `etl-workgroup`
   - Query result location: `s3://ecommerce-datalake-<your-id>/athena-results/etl/`
   - Per-query limit: 1 GB (ETL needs more)

8. Switch between workgroups using the dropdown at the top of Athena editor

**Key Learning:** Workgroups let you:
- Separate costs by team (each workgroup has its own billing)
- Set scan limits (prevent expensive mistakes)
- Control access to query results
- Track query history per team

---

### Step 3.8: Complex Queries — Window Functions & CTEs

```sql
-- CTE: Running total of revenue per month
WITH monthly_revenue AS (
    SELECT 
        order_year,
        order_month,
        SUM(total_amount) as monthly_total
    FROM ecommerce_silver.orders
    WHERE status = 'completed'
    GROUP BY order_year, order_month
)
SELECT 
    order_year,
    order_month,
    ROUND(monthly_total, 2) as monthly_revenue,
    ROUND(SUM(monthly_total) OVER (
        ORDER BY order_year, order_month
        ROWS UNBOUNDED PRECEDING
    ), 2) as running_total,
    ROUND(monthly_total - LAG(monthly_total) OVER (
        ORDER BY order_year, order_month
    ), 2) as month_over_month_change
FROM monthly_revenue
ORDER BY order_year, order_month;

-- Rank customers within each city by spending
SELECT 
    customer_id,
    city,
    total_spent,
    RANK() OVER (PARTITION BY city ORDER BY total_spent DESC) as rank_in_city,
    ROUND(total_spent * 100.0 / SUM(total_spent) OVER (PARTITION BY city), 2) as pct_of_city_revenue
FROM (
    SELECT 
        o.customer_id,
        c.city,
        SUM(o.total_amount) as total_spent
    FROM ecommerce_silver.orders o
    JOIN ecommerce_silver.customers c ON o.customer_id = c.customer_id
    WHERE o.status = 'completed'
    GROUP BY o.customer_id, c.city
)
ORDER BY city, rank_in_city
LIMIT 50;

-- Sessionization: find sessions with purchases
WITH session_events AS (
    SELECT 
        session_id,
        customer_id,
        MIN(event_timestamp) as session_start,
        MAX(event_timestamp) as session_end,
        COUNT(*) as total_events,
        COUNT(CASE WHEN event_type = 'page_view' THEN 1 END) as page_views,
        COUNT(CASE WHEN event_type = 'add_to_cart' THEN 1 END) as add_to_carts,
        COUNT(CASE WHEN event_type = 'purchase' THEN 1 END) as purchases,
        MAX(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) as converted
    FROM ecommerce_silver.clickstream
    GROUP BY session_id, customer_id
)
SELECT 
    CASE WHEN converted = 1 THEN 'Converted' ELSE 'Did Not Convert' END as segment,
    COUNT(*) as sessions,
    ROUND(AVG(total_events), 1) as avg_events_per_session,
    ROUND(AVG(page_views), 1) as avg_page_views,
    ROUND(AVG(add_to_carts), 1) as avg_add_to_carts
FROM session_events
GROUP BY converted;
```

---

### Step 3.9: INSERT INTO — Incremental Loads

```sql
-- First create a target table for daily summaries
CREATE TABLE ecommerce_gold.daily_summary
WITH (
    format = 'PARQUET',
    external_location = 's3://ecommerce-datalake-<your-id>/gold/daily_summary/'
) AS
SELECT 
    order_year, order_month, order_day,
    COUNT(*) as total_orders,
    SUM(total_amount) as total_revenue,
    COUNT(DISTINCT customer_id) as unique_customers,
    current_timestamp as loaded_at
FROM ecommerce_silver.orders
WHERE status = 'completed' AND order_month = 4
GROUP BY order_year, order_month, order_day;

-- Now INSERT INTO for next month's data (simulating incremental load)
INSERT INTO ecommerce_gold.daily_summary
SELECT 
    order_year, order_month, order_day,
    COUNT(*) as total_orders,
    SUM(total_amount) as total_revenue,
    COUNT(DISTINCT customer_id) as unique_customers,
    current_timestamp as loaded_at
FROM ecommerce_silver.orders
WHERE status = 'completed' AND order_month = 5
GROUP BY order_year, order_month, order_day;

-- Verify both months are there
SELECT order_month, COUNT(*) as days, SUM(total_revenue) as revenue
FROM ecommerce_gold.daily_summary
GROUP BY order_month;
```

---

### Step 3.10: Athena EXPLAIN — Query Optimization

```sql
-- See the query execution plan
EXPLAIN
SELECT p.category, SUM(o.total_amount) as revenue
FROM ecommerce_silver.orders o
JOIN ecommerce_silver.products p ON o.product_id = p.product_id
WHERE o.order_year = 2024 AND o.order_month = 6
GROUP BY p.category;

-- Compare with unpartitioned scan
EXPLAIN
SELECT p.category, SUM(o.total_amount) as revenue
FROM ecommerce_silver.orders o
JOIN ecommerce_silver.products p ON o.product_id = p.product_id
GROUP BY p.category;
```

**What to look for in EXPLAIN output:**
- `ScanFilterProject`: Shows which filters are pushed down
- `Exchange`: Shows data shuffling (expensive)
- `TableScan` rows vs output rows: high ratio = good filtering

---

## PHASE 4: Redshift Deep Dive

---

### Step 4.1: Create Redshift Serverless

1. Go to **Amazon Redshift Console**
2. Click **Create workgroup** (under Serverless)
3. Workgroup name: `ecommerce-wg`
4. Base capacity: **8 RPU** (minimum, cheapest)
5. Click **Next**

**Namespace:**
6. Namespace name: `ecommerce-ns`
7. Database name: `analytics`
8. Admin user: `admin`
9. Admin password: Choose a strong password (save it!)
10. Associate IAM role: Click **Associate IAM roles**
    - Select **Create new role** → Allow S3 access → All S3 buckets
    - Note the role ARN (you'll need it for COPY)
11. Click **Next**

**Network:**
12. VPC: Default VPC
13. Security group: Default (or create one allowing port 5439)
14. Turn ON **Publicly accessible** (for learning; disable in production)
15. Click **Next** → **Create**

**Wait 5-10 minutes for creation.**

16. After ready: Go to workgroup → Click **Query data** → Opens Query Editor v2

---

### Step 4.2: Create Star Schema Tables in Redshift

In Redshift Query Editor v2:

```sql
-- Connect to 'analytics' database

-- ====== DIMENSION: Date ======
CREATE TABLE dim_date (
    date_key INT PRIMARY KEY,
    full_date DATE NOT NULL,
    year INT,
    quarter INT,
    month INT,
    month_name VARCHAR(20),
    week_of_year INT,
    day_of_month INT,
    day_of_week INT,
    day_name VARCHAR(20),
    is_weekend BOOLEAN
)
DISTSTYLE ALL
SORTKEY(full_date);

-- Populate dim_date with 2 years of dates
INSERT INTO dim_date
SELECT 
    TO_CHAR(d, 'YYYYMMDD')::INT as date_key,
    d as full_date,
    EXTRACT(YEAR FROM d) as year,
    EXTRACT(QUARTER FROM d) as quarter,
    EXTRACT(MONTH FROM d) as month,
    TO_CHAR(d, 'Month') as month_name,
    EXTRACT(WEEK FROM d) as week_of_year,
    EXTRACT(DAY FROM d) as day_of_month,
    EXTRACT(DOW FROM d) as day_of_week,
    TO_CHAR(d, 'Day') as day_name,
    CASE WHEN EXTRACT(DOW FROM d) IN (0, 6) THEN TRUE ELSE FALSE END as is_weekend
FROM (
    SELECT '2024-01-01'::DATE + (n * INTERVAL '1 day') as d
    FROM (SELECT ROW_NUMBER() OVER() - 1 as n FROM stl_scan LIMIT 730) nums
);

-- ====== DIMENSION: Customer ======
CREATE TABLE dim_customer (
    customer_key INT IDENTITY(1,1) PRIMARY KEY,
    customer_id VARCHAR(20) NOT NULL,
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(200),
    city VARCHAR(100),
    state VARCHAR(100),
    is_premium BOOLEAN,
    age_group VARCHAR(20),
    effective_date DATE DEFAULT CURRENT_DATE,
    expiry_date DATE DEFAULT '9999-12-31',
    is_current BOOLEAN DEFAULT TRUE
)
DISTSTYLE ALL
SORTKEY(customer_id);

-- ====== DIMENSION: Product ======
CREATE TABLE dim_product (
    product_key INT IDENTITY(1,1) PRIMARY KEY,
    product_id VARCHAR(20) NOT NULL,
    product_name VARCHAR(200),
    category VARCHAR(50),
    subcategory VARCHAR(50),
    price DECIMAL(10,2),
    price_tier VARCHAR(20),
    seller_id VARCHAR(20),
    rating DECIMAL(3,1),
    effective_date DATE DEFAULT CURRENT_DATE,
    expiry_date DATE DEFAULT '9999-12-31',
    is_current BOOLEAN DEFAULT TRUE
)
DISTSTYLE ALL
SORTKEY(product_id);

-- ====== FACT: Orders ======
CREATE TABLE fact_orders (
    order_id VARCHAR(20) NOT NULL,
    customer_key INT REFERENCES dim_customer(customer_key),
    product_key INT REFERENCES dim_product(product_key),
    date_key INT REFERENCES dim_date(date_key),
    quantity INT,
    unit_price DECIMAL(10,2),
    discount_percent INT,
    total_amount DECIMAL(10,2),
    status VARCHAR(20),
    payment_method VARCHAR(30),
    shipping_city VARCHAR(100),
    is_high_value BOOLEAN,
    order_timestamp TIMESTAMP
)
DISTKEY(customer_key)
SORTKEY(date_key, customer_key)
;
```

---

### Step 4.3: Load Data Using COPY Command

```sql
-- First, load customers into staging, then dimension
-- Create staging table (no constraints, no dist/sort keys for fast loading)
CREATE TABLE stg_customers (
    customer_id VARCHAR(20),
    first_name VARCHAR(100),
    last_name VARCHAR(100),
    email VARCHAR(200),
    phone VARCHAR(50),
    city VARCHAR(100),
    state VARCHAR(100),
    registration_date DATE,
    is_premium BOOLEAN,
    age_group VARCHAR(20)
);

-- COPY from S3 (Parquet from Silver layer)
-- Replace <your-role-arn> with the IAM role ARN from Step 4.1
COPY stg_customers
FROM 's3://ecommerce-datalake-<your-id>/silver/customers/'
IAM_ROLE '<your-role-arn>'
FORMAT AS PARQUET;

-- Check the load
SELECT COUNT(*) FROM stg_customers;
-- Should be ~1000

-- Load into dimension table
INSERT INTO dim_customer (customer_id, first_name, last_name, email, city, state, is_premium, age_group)
SELECT customer_id, first_name, last_name, email, city, state, is_premium, age_group
FROM stg_customers;

-- Verify
SELECT COUNT(*) FROM dim_customer;

-- ====== Load Products ======
CREATE TABLE stg_products (
    product_id VARCHAR(20),
    product_name VARCHAR(200),
    category VARCHAR(50),
    subcategory VARCHAR(50),
    price DECIMAL(10,2),
    seller_id VARCHAR(20),
    rating DECIMAL(3,1),
    stock_quantity INT,
    created_date DATE,
    price_tier VARCHAR(20),
    in_stock BOOLEAN,
    processed_at TIMESTAMP
);

COPY stg_products
FROM 's3://ecommerce-datalake-<your-id>/silver/products/'
IAM_ROLE '<your-role-arn>'
FORMAT AS PARQUET;

INSERT INTO dim_product (product_id, product_name, category, subcategory, price, price_tier, seller_id, rating)
SELECT product_id, product_name, category, subcategory, price, price_tier, seller_id, rating
FROM stg_products;

SELECT COUNT(*) FROM dim_product;

-- ====== Load Orders (Fact Table) ======
CREATE TABLE stg_orders (
    order_id VARCHAR(20),
    customer_id VARCHAR(20),
    product_id VARCHAR(20),
    quantity INT,
    unit_price DECIMAL(10,2),
    discount_percent INT,
    total_amount DECIMAL(10,2),
    status VARCHAR(20),
    payment_method VARCHAR(30),
    order_date VARCHAR(50),
    shipping_city VARCHAR(100),
    order_timestamp TIMESTAMP,
    is_high_value BOOLEAN,
    order_year INT,
    order_month INT,
    order_day INT
);

COPY stg_orders
FROM 's3://ecommerce-datalake-<your-id>/silver/orders/'
IAM_ROLE '<your-role-arn>'
FORMAT AS PARQUET;

-- Load fact table with surrogate key lookups
INSERT INTO fact_orders (order_id, customer_key, product_key, date_key, 
                         quantity, unit_price, discount_percent, total_amount,
                         status, payment_method, shipping_city, is_high_value, order_timestamp)
SELECT 
    s.order_id,
    c.customer_key,
    p.product_key,
    TO_CHAR(s.order_timestamp, 'YYYYMMDD')::INT as date_key,
    s.quantity,
    s.unit_price,
    s.discount_percent,
    s.total_amount,
    s.status,
    s.payment_method,
    s.shipping_city,
    s.is_high_value,
    s.order_timestamp
FROM stg_orders s
LEFT JOIN dim_customer c ON s.customer_id = c.customer_id AND c.is_current = TRUE
LEFT JOIN dim_product p ON s.product_id = p.product_id AND p.is_current = TRUE;

-- Verify
SELECT COUNT(*) FROM fact_orders;

-- Clean up staging tables
DROP TABLE stg_customers;
DROP TABLE stg_products;
DROP TABLE stg_orders;
```

---

### Step 4.4: Analytical Queries in Redshift

```sql
-- Revenue by category and month (star schema query)
SELECT 
    d.year,
    d.month_name,
    p.category,
    COUNT(f.order_id) as orders,
    SUM(f.total_amount) as revenue,
    AVG(f.total_amount) as avg_order_value
FROM fact_orders f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_product p ON f.product_key = p.product_key
WHERE f.status = 'completed'
GROUP BY d.year, d.month_name, d.month, p.category
ORDER BY d.year, d.month, revenue DESC;

-- Customer segmentation (RFM Analysis)
WITH rfm AS (
    SELECT 
        c.customer_id,
        c.city,
        c.is_premium,
        DATEDIFF(day, MAX(f.order_timestamp), CURRENT_DATE) as recency_days,
        COUNT(f.order_id) as frequency,
        SUM(f.total_amount) as monetary
    FROM fact_orders f
    JOIN dim_customer c ON f.customer_key = c.customer_key
    WHERE f.status = 'completed'
    GROUP BY c.customer_id, c.city, c.is_premium
)
SELECT 
    CASE 
        WHEN recency_days <= 30 AND frequency >= 5 AND monetary >= 1000 THEN 'Champions'
        WHEN recency_days <= 30 AND frequency >= 3 THEN 'Loyal'
        WHEN recency_days <= 60 THEN 'Potential Loyalist'
        WHEN recency_days <= 90 THEN 'At Risk'
        ELSE 'Lost'
    END as segment,
    COUNT(*) as customers,
    ROUND(AVG(monetary), 2) as avg_ltv,
    ROUND(AVG(frequency), 1) as avg_orders
FROM rfm
GROUP BY 1
ORDER BY avg_ltv DESC;

-- Top selling products with running total
SELECT 
    p.product_name,
    p.category,
    SUM(f.total_amount) as revenue,
    SUM(SUM(f.total_amount)) OVER (ORDER BY SUM(f.total_amount) DESC) as running_revenue,
    ROUND(SUM(f.total_amount) * 100.0 / SUM(SUM(f.total_amount)) OVER (), 2) as pct_of_total
FROM fact_orders f
JOIN dim_product p ON f.product_key = p.product_key
WHERE f.status = 'completed'
GROUP BY p.product_name, p.category
ORDER BY revenue DESC
LIMIT 20;
```

---

### Step 4.5: Create Materialized Views

```sql
-- Materialized view: Daily revenue summary (auto-refreshes)
CREATE MATERIALIZED VIEW mv_daily_revenue AS
SELECT 
    d.full_date,
    d.year,
    d.month,
    d.day_name,
    d.is_weekend,
    p.category,
    COUNT(f.order_id) as total_orders,
    SUM(f.total_amount) as total_revenue,
    AVG(f.total_amount) as avg_order_value,
    COUNT(DISTINCT f.customer_key) as unique_customers
FROM fact_orders f
JOIN dim_date d ON f.date_key = d.date_key
JOIN dim_product p ON f.product_key = p.product_key
WHERE f.status = 'completed'
GROUP BY d.full_date, d.year, d.month, d.day_name, d.is_weekend, p.category;

-- Query the MV (instant results, no computation)
SELECT category, SUM(total_revenue) as revenue
FROM mv_daily_revenue
WHERE year = 2024
GROUP BY category
ORDER BY revenue DESC;

-- Materialized view: Customer summary
CREATE MATERIALIZED VIEW mv_customer_summary AS
SELECT 
    c.customer_key,
    c.customer_id,
    c.city,
    c.is_premium,
    c.age_group,
    COUNT(f.order_id) as total_orders,
    SUM(f.total_amount) as lifetime_value,
    AVG(f.total_amount) as avg_order_value,
    MAX(f.order_timestamp) as last_purchase,
    MIN(f.order_timestamp) as first_purchase
FROM dim_customer c
LEFT JOIN fact_orders f ON c.customer_key = f.customer_key
GROUP BY c.customer_key, c.customer_id, c.city, c.is_premium, c.age_group;

-- Refresh materialized view manually (or set up auto-refresh)
REFRESH MATERIALIZED VIEW mv_daily_revenue;
REFRESH MATERIALIZED VIEW mv_customer_summary;
```

---

### Step 4.6: Redshift Spectrum — Query S3 Directly

```sql
-- Create external schema pointing to Glue Catalog
CREATE EXTERNAL SCHEMA spectrum_silver
FROM DATA CATALOG
DATABASE 'ecommerce_silver'
IAM_ROLE '<your-role-arn>'
CREATE EXTERNAL DATABASE IF NOT EXISTS;

-- Now query S3 data directly without loading!
SELECT event_type, COUNT(*) as events
FROM spectrum_silver.clickstream
GROUP BY event_type
ORDER BY events DESC;

-- Mix warehouse data with S3 data (federated query)
-- Find customers from Redshift that have high clickstream activity in S3
SELECT 
    c.customer_id,
    c.city,
    mv.lifetime_value,
    cs_stats.total_clicks,
    cs_stats.total_sessions
FROM mv_customer_summary mv
JOIN dim_customer c ON mv.customer_key = c.customer_key
JOIN (
    SELECT 
        customer_id,
        COUNT(*) as total_clicks,
        COUNT(DISTINCT session_id) as total_sessions
    FROM spectrum_silver.clickstream
    GROUP BY customer_id
) cs_stats ON c.customer_id = cs_stats.customer_id
WHERE mv.lifetime_value > 500
ORDER BY cs_stats.total_clicks DESC
LIMIT 20;
```

**Key Learning:** Spectrum lets you query S3 data using external tables without loading into Redshift. Combine with local Redshift tables for hybrid queries. Great for querying large historical data that doesn't fit in the warehouse.

---

### Step 4.7: Performance Monitoring with System Tables

```sql
-- See most expensive queries (by execution time)
SELECT 
    query,
    TRIM(querytxt) as query_text,
    starttime,
    endtime,
    DATEDIFF(seconds, starttime, endtime) as duration_seconds,
    aborted
FROM stl_query
WHERE database = 'analytics'
  AND starttime > DATEADD(hour, -24, CURRENT_TIMESTAMP)
ORDER BY duration_seconds DESC
LIMIT 10;

-- Check table sizes and compression
SELECT 
    "table" as table_name,
    size as size_mb,
    tbl_rows as row_count,
    diststyle,
    sortkey1
FROM svv_table_info
WHERE schema = 'public'
ORDER BY size_mb DESC;

-- Check for tables needing VACUUM
SELECT 
    "table" as table_name,
    unsorted as unsorted_pct,
    stats_off as stats_off_pct,
    tbl_rows as rows,
    size as size_mb
FROM svv_table_info
WHERE schema = 'public'
  AND (unsorted > 5 OR stats_off > 5)
ORDER BY unsorted DESC;

-- Check distribution skew (data should be even across slices)
SELECT 
    name as table_name,
    slice,
    num_values as rows_in_slice
FROM svv_diskusage
WHERE name IN ('fact_orders', 'dim_customer', 'dim_product')
GROUP BY name, slice, num_values
ORDER BY name, slice;

-- Run ANALYZE and VACUUM if needed
ANALYZE fact_orders;
VACUUM fact_orders;
```

---

### Step 4.8: Stored Procedure for Daily Load

```sql
-- Create stored procedure for daily ETL
CREATE OR REPLACE PROCEDURE sp_daily_load()
AS $$
BEGIN
    -- Step 1: Create temp staging table
    CREATE TEMP TABLE tmp_daily_orders (
        order_id VARCHAR(20),
        customer_id VARCHAR(20),
        product_id VARCHAR(20),
        quantity INT,
        unit_price DECIMAL(10,2),
        discount_percent INT,
        total_amount DECIMAL(10,2),
        status VARCHAR(20),
        payment_method VARCHAR(30),
        order_date VARCHAR(50),
        shipping_city VARCHAR(100),
        order_timestamp TIMESTAMP,
        is_high_value BOOLEAN,
        order_year INT,
        order_month INT,
        order_day INT
    );
    
    -- Step 2: COPY new data from S3
    COPY tmp_daily_orders
    FROM 's3://ecommerce-datalake-<your-id>/silver/orders/'
    IAM_ROLE '<your-role-arn>'
    FORMAT AS PARQUET;
    
    -- Step 3: Delete existing records that will be updated (upsert pattern)
    DELETE FROM fact_orders
    WHERE order_id IN (SELECT order_id FROM tmp_daily_orders);
    
    -- Step 4: Insert new/updated records
    INSERT INTO fact_orders (order_id, customer_key, product_key, date_key,
                            quantity, unit_price, discount_percent, total_amount,
                            status, payment_method, shipping_city, is_high_value, order_timestamp)
    SELECT 
        t.order_id,
        c.customer_key,
        p.product_key,
        TO_CHAR(t.order_timestamp, 'YYYYMMDD')::INT,
        t.quantity, t.unit_price, t.discount_percent, t.total_amount,
        t.status, t.payment_method, t.shipping_city, t.is_high_value, t.order_timestamp
    FROM tmp_daily_orders t
    LEFT JOIN dim_customer c ON t.customer_id = c.customer_id AND c.is_current = TRUE
    LEFT JOIN dim_product p ON t.product_id = p.product_id AND p.is_current = TRUE;
    
    -- Step 5: Refresh materialized views
    REFRESH MATERIALIZED VIEW mv_daily_revenue;
    REFRESH MATERIALIZED VIEW mv_customer_summary;
    
    -- Step 6: Update stats
    ANALYZE fact_orders;
    
    -- Drop temp table
    DROP TABLE tmp_daily_orders;
    
    RAISE INFO 'Daily load completed successfully';
END;
$$ LANGUAGE plpgsql;

-- Execute the procedure
CALL sp_daily_load();
```

**⚠️ COST ALERT: Remember to pause Redshift Serverless when not using it!**
- Go to Redshift Console → Workgroups → `ecommerce-wg` → Actions → **Delete workgroup** (when done for the day)
- Or set a very low usage limit in workgroup settings

---

## PHASE 5: Real-Time Ingestion with Kinesis

---

### Step 5.1: Create Kinesis Data Stream

1. Go to **Amazon Kinesis Console**
2. Click **Create data stream**
3. Data stream name: `ecommerce-clickstream`
4. Capacity mode: **On-demand** (auto-scales, pay per use — better for learning)
   - OR **Provisioned** with 1 shard (cheaper if you control usage tightly)
5. Click **Create data stream**
6. Wait for status: **Active**

---

### Step 5.2: Create Kinesis Firehose Delivery Stream

1. Go to **Amazon Data Firehose** (separate from Kinesis Streams)
2. Click **Create Firehose stream**
3. Source: **Amazon Kinesis Data Streams**
4. Select stream: `ecommerce-clickstream`
5. Firehose stream name: `clickstream-to-s3`
6. Click **Next**

**Destination:**
7. Destination: **Amazon S3**
8. S3 bucket: `ecommerce-datalake-<your-id>`
9. S3 prefix: `bronze/clickstream-realtime/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/hour=!{timestamp:HH}/`
10. S3 error prefix: `bronze/clickstream-errors/year=!{timestamp:yyyy}/month=!{timestamp:MM}/day=!{timestamp:dd}/`

**Buffer conditions:**
11. Buffer size: 1 MiB (minimum — delivers faster for testing)
12. Buffer interval: 60 seconds (minimum)

**Convert record format (OPTIONAL but recommended):**
13. Record format conversion: Enable
14. Output format: Apache Parquet
15. AWS Glue Data Catalog: Select database `ecommerce_bronze`, table `clickstream`
    (This auto-converts JSON to Parquet!)

**If you skip format conversion:**
13. Leave disabled (data will arrive as raw JSON)

**Compression:**
14. Compression: SNAPPY (if Parquet) or GZIP (if JSON)

**Permissions:**
15. Create or choose IAM role: Let Firehose create a new role
16. Click **Create Firehose stream**

---

### Step 5.3: Send Test Events with Python Producer

Run this on your local machine:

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

pages = ['/home', '/search', '/cart', '/checkout', '/account', '/deals'] + \
        [f'/product/P-{i:04d}' for i in random.sample(range(1, 501), 50)]
event_types = ['page_view', 'add_to_cart', 'remove_from_cart', 'wishlist_add',
               'search', 'filter_apply', 'purchase', 'review_submit']
devices = ['mobile', 'desktop', 'tablet']
referrers = ['google', 'direct', 'facebook', 'instagram', 'email']

def generate_event():
    return {
        'event_id': f'EVT-{fake.uuid4()[:12]}',
        'session_id': f'S-{fake.uuid4()[:8]}',
        'customer_id': f'C-{random.randint(1, 1000):04d}',
        'page': random.choice(pages),
        'event_type': random.choices(event_types, 
                      weights=[40, 15, 5, 5, 15, 10, 8, 2])[0],
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'device': random.choices(devices, weights=[60, 30, 10])[0],
        'referrer': random.choice(referrers),
        'time_on_page_seconds': random.randint(2, 300),
        'is_bounce': random.choice([True, False, False, False])
    }

print("🚀 Starting clickstream producer...")
print("   Sending ~10 events/second")
print("   Press Ctrl+C to stop")
print()

count = 0
try:
    while True:
        event = generate_event()
        response = kinesis.put_record(
            StreamName=STREAM_NAME,
            Data=json.dumps(event).encode('utf-8'),
            PartitionKey=event['customer_id']
        )
        count += 1
        if count % 10 == 0:
            print(f"  Sent {count} events | Shard: {response['ShardId']} | Seq: {response['SequenceNumber'][:20]}...")
        time.sleep(0.1)  # ~10 events per second
except KeyboardInterrupt:
    print(f"\n✅ Stopped. Total events sent: {count}")
```

**Run it for 5 minutes (sends ~3000 events), then Ctrl+C to stop.**

```bash
python kinesis_producer.py
```

---

### Step 5.4: Monitor the Stream

1. Go to **Kinesis Console** → Click `ecommerce-clickstream`
2. Click **Monitoring** tab
3. Observe metrics:
   - **IncomingRecords**: Should show ~10/sec
   - **IncomingBytes**: Data volume
   - **GetRecords.IteratorAgeMilliseconds**: Consumer lag (should be near 0)
4. Click **Data viewer** tab
5. Shard: Select the shard → Starting position: Trim horizon → Get records
6. You should see your JSON events flowing

---

### Step 5.5: Verify Firehose Delivery to S3

1. Wait 1-2 minutes after starting the producer
2. Go to **S3 Console** → Your bucket → `bronze/clickstream-realtime/`
3. Navigate through year/month/day/hour folders
4. You should see Parquet files (or JSON files if you didn't enable format conversion)
5. Each file contains buffered records from the last 60 seconds

**Go to Firehose Console:**
6. Click `clickstream-to-s3` → **Monitoring** tab
7. Check:
   - DeliveryToS3.Records: Total records delivered
   - DeliveryToS3.Success: Should be 1.0 (100%)
   - DeliveryToS3.DataFreshness: How old the newest undelivered record is

---

### Step 5.6: Add Firehose Transformation Lambda

1. Go to **Lambda Console** → **Create function**
2. Function name: `clickstream-enrichment`
3. Runtime: Python 3.12
4. Architecture: x86_64
5. Click **Create function**

**Paste this code:**

```python
import base64
import json
from datetime import datetime

def lambda_handler(event, context):
    output = []
    
    for record in event['records']:
        # Decode the incoming record
        payload = base64.b64decode(record['data']).decode('utf-8')
        data = json.loads(payload)
        
        # ====== ENRICHMENT LOGIC ======
        
        # Add processing timestamp
        data['processed_at'] = datetime.utcnow().isoformat() + 'Z'
        
        # Categorize time of day
        hour = int(data['timestamp'][11:13])
        if hour < 6:
            data['time_of_day'] = 'night'
        elif hour < 12:
            data['time_of_day'] = 'morning'
        elif hour < 18:
            data['time_of_day'] = 'afternoon'
        else:
            data['time_of_day'] = 'evening'
        
        # Flag high-engagement events
        data['is_high_engagement'] = data.get('time_on_page_seconds', 0) > 60
        
        # Extract product_id from page URL if it's a product page
        page = data.get('page', '')
        if '/product/' in page:
            data['viewed_product_id'] = page.split('/product/')[1]
        else:
            data['viewed_product_id'] = None
        
        # Determine if this is a conversion-related event
        data['is_conversion_event'] = data.get('event_type') in ['purchase', 'add_to_cart']
        
        # ====== OUTPUT ======
        output_record = {
            'recordId': record['recordId'],
            'result': 'Ok',
            'data': base64.b64encode(
                (json.dumps(data) + '\n').encode('utf-8')
            ).decode('utf-8')
        }
        output.append(output_record)
    
    print(f"Processed {len(output)} records")
    return {'records': output}
```

6. Click **Deploy**
7. Set timeout: Configuration → General → Edit → Timeout: 1 min → Save

**Attach Lambda to Firehose:**
8. Go to **Data Firehose Console** → Click `clickstream-to-s3`
9. Click **Edit** (or Configuration → Source → Edit)
10. Transform records: **Enable**
11. Lambda function: Select `clickstream-enrichment`
12. Buffer size: 1 MiB
13. Buffer interval: 60 seconds
14. Save

**Test again:** Run the producer for 2 minutes → Check S3 → New records should have extra fields (processed_at, time_of_day, etc.)

---

### Step 5.7: Batch Producer (Send Many Records Efficiently)

For higher throughput, use `put_records` (batch API):

```python
import boto3
import json
import random
from datetime import datetime
from faker import Faker

fake = Faker()
kinesis = boto3.client('kinesis', region_name='us-east-1')
STREAM_NAME = 'ecommerce-clickstream'

pages = ['/home', '/search', '/cart', '/checkout'] + \
        [f'/product/P-{i:04d}' for i in range(1, 100)]
event_types = ['page_view', 'add_to_cart', 'remove_from_cart', 'purchase', 'search']
devices = ['mobile', 'desktop', 'tablet']

def generate_batch(batch_size=500):
    records = []
    for _ in range(batch_size):
        event = {
            'event_id': f'EVT-{fake.uuid4()[:12]}',
            'session_id': f'S-{fake.uuid4()[:8]}',
            'customer_id': f'C-{random.randint(1, 1000):04d}',
            'page': random.choice(pages),
            'event_type': random.choice(event_types),
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'device': random.choice(devices),
            'referrer': random.choice(['google', 'direct', 'facebook']),
            'time_on_page_seconds': random.randint(2, 300),
            'is_bounce': random.choice([True, False, False, False])
        }
        records.append({
            'Data': json.dumps(event).encode('utf-8'),
            'PartitionKey': event['customer_id']
        })
    return records

# Send 5000 records in batches of 500
total_sent = 0
for batch_num in range(10):
    records = generate_batch(500)
    response = kinesis.put_records(StreamName=STREAM_NAME, Records=records)
    failed = response['FailedRecordCount']
    total_sent += (500 - failed)
    print(f"Batch {batch_num+1}: Sent 500, Failed: {failed}")

print(f"\n✅ Total records sent: {total_sent}")
```

---

### Step 5.8: ⚠️ CLEAN UP KINESIS (Cost Control)

**After you finish experimenting with streaming, DELETE the resources:**

1. **Delete Firehose:** Data Firehose Console → Select `clickstream-to-s3` → Delete
2. **Delete Kinesis Stream:** Kinesis Console → Select `ecommerce-clickstream` → Delete
3. **Delete Lambda:** Lambda Console → Select `clickstream-enrichment` → Delete

**If using On-Demand stream:** You're charged per GB processed. For the amount we tested (~5-10MB), cost should be less than $0.01.

**If using Provisioned (1 shard):** $0.015/hour = $0.36/day. Delete ASAP after testing.

---

## PHASE 6: Orchestration with Step Functions

---

### Step 6.1: Create IAM Role for Step Functions

1. Go to **IAM Console** → Roles → Create role
2. Trusted entity: AWS service → **Step Functions**
3. Attach policies:
   - `AWSGlueServiceRole`
   - `AmazonSNSFullAccess`
   - `CloudWatchLogsFullAccess`
   - Create an inline policy:
```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "glue:StartJobRun",
                "glue:GetJobRun",
                "glue:GetJobRuns",
                "glue:BatchStopJobRun",
                "glue:StartCrawler",
                "glue:GetCrawler"
            ],
            "Resource": "*"
        }
    ]
}
```
4. Role name: `StepFunctions-ETL-Role`
5. Create role

---

### Step 6.2: Create SNS Topic for Alerts

1. Go to **SNS Console** → Topics → Create topic
2. Type: **Standard**
3. Name: `etl-pipeline-alerts`
4. Click **Create topic**
5. Click **Create subscription**
6. Protocol: Email
7. Endpoint: your email address
8. Click **Create subscription**
9. **Check your email** → Confirm the subscription

---

### Step 6.3: Create Step Functions State Machine

1. Go to **Step Functions Console**
2. Click **Create state machine**
3. Choose: **Write your workflow in code** (not visual)
4. Type: **Standard**
5. Paste this definition:

```json
{
  "Comment": "E-Commerce Daily ETL Pipeline - Bronze to Gold",
  "StartAt": "BronzeToSilverParallel",
  "States": {
    "BronzeToSilverParallel": {
      "Type": "Parallel",
      "Comment": "Run all Bronze-to-Silver jobs in parallel",
      "Next": "CheckSilverJobsSuccess",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "NotifyFailure"
        }
      ],
      "Branches": [
        {
          "StartAt": "TransformOrders",
          "States": {
            "TransformOrders": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {
                "JobName": "orders-bronze-to-silver"
              },
              "Retry": [
                {
                  "ErrorEquals": ["States.ALL"],
                  "IntervalSeconds": 30,
                  "MaxAttempts": 2,
                  "BackoffRate": 2
                }
              ],
              "End": true
            }
          }
        },
        {
          "StartAt": "TransformCustomers",
          "States": {
            "TransformCustomers": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {
                "JobName": "customers-bronze-to-silver"
              },
              "Retry": [
                {
                  "ErrorEquals": ["States.ALL"],
                  "IntervalSeconds": 30,
                  "MaxAttempts": 2,
                  "BackoffRate": 2
                }
              ],
              "End": true
            }
          }
        },
        {
          "StartAt": "TransformProducts",
          "States": {
            "TransformProducts": {
              "Type": "Task",
              "Resource": "arn:aws:states:::glue:startJobRun.sync",
              "Parameters": {
                "JobName": "products-bronze-to-silver"
              },
              "Retry": [
                {
                  "ErrorEquals": ["States.ALL"],
                  "IntervalSeconds": 30,
                  "MaxAttempts": 2,
                  "BackoffRate": 2
                }
              ],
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
              "Parameters": {
                "JobName": "clickstream-bronze-to-silver"
              },
              "Retry": [
                {
                  "ErrorEquals": ["States.ALL"],
                  "IntervalSeconds": 30,
                  "MaxAttempts": 2,
                  "BackoffRate": 2
                }
              ],
              "End": true
            }
          }
        }
      ]
    },
    "CheckSilverJobsSuccess": {
      "Type": "Pass",
      "Comment": "All Silver jobs succeeded, proceed to Gold",
      "Next": "SilverToGold"
    },
    "SilverToGold": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {
        "JobName": "silver-to-gold-aggregations"
      },
      "Retry": [
        {
          "ErrorEquals": ["States.ALL"],
          "IntervalSeconds": 60,
          "MaxAttempts": 2,
          "BackoffRate": 2
        }
      ],
      "Next": "NotifySuccess",
      "Catch": [
        {
          "ErrorEquals": ["States.ALL"],
          "Next": "NotifyFailure"
        }
      ]
    },
    "NotifySuccess": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "arn:aws:sns:us-east-1:<your-account-id>:etl-pipeline-alerts",
        "Subject": "✅ ETL Pipeline Succeeded",
        "Message": "The daily e-commerce ETL pipeline completed successfully. All Bronze → Silver → Gold transformations ran without errors."
      },
      "End": true
    },
    "NotifyFailure": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {
        "TopicArn": "arn:aws:sns:us-east-1:<your-account-id>:etl-pipeline-alerts",
        "Subject": "❌ ETL Pipeline FAILED",
        "Message.$": "States.Format('Pipeline failed. Error: {}', $.Error)"
      },
      "Next": "FailState"
    },
    "FailState": {
      "Type": "Fail",
      "Error": "PipelineError",
      "Cause": "One or more ETL jobs failed after retries"
    }
  }
}
```

6. Click **Next**
7. State machine name: `ecommerce-daily-etl-pipeline`
8. Permissions: Choose existing role → `StepFunctions-ETL-Role`
9. Logging: ALL events → Create new CloudWatch log group
10. Click **Create state machine**

**⚠️ Replace `<your-account-id>` with your actual AWS account ID in the SNS ARN!**

---

### Step 6.4: Test the State Machine

1. Click **Start execution**
2. Input: `{}` (empty — our jobs don't need input)
3. Click **Start execution**
4. Watch the visual graph:
   - Green = succeeded
   - Blue = in progress
   - Red = failed
5. Click on individual steps to see input/output
6. Wait 10-15 minutes for all Glue jobs to complete
7. Check your email for success notification!

---

### Step 6.5: Schedule with EventBridge

1. Go to **Amazon EventBridge Console** → Rules
2. Click **Create rule**
3. Name: `daily-etl-schedule`
4. Description: `Triggers ETL pipeline daily at 2 AM UTC`
5. Event bus: default
6. Rule type: **Schedule**
7. Click **Next**

**Schedule:**
8. Schedule type: **Recurring schedule**
9. Cron expression: `cron(0 2 * * ? *)` (every day at 2:00 AM UTC)
10. Click **Next**

**Target:**
11. Target type: AWS service
12. Select target: **Step Functions state machine**
13. State machine: `ecommerce-daily-etl-pipeline`
14. Execution role: Create new or use existing
15. Click **Next** → **Create rule**

**For testing:** You can change the cron to run in 5 minutes, verify it triggers, then change back.

**⚠️ DISABLE this rule when not actively testing! Otherwise it runs daily and costs money.**
- Go to EventBridge → Rules → Select the rule → **Disable**

---

### Step 6.6: Create CloudWatch Dashboard

1. Go to **CloudWatch Console** → Dashboards → Create dashboard
2. Name: `ecommerce-etl-monitoring`
3. Click **Create dashboard**

**Add widgets:**

**Widget 1: Glue Job Durations**
4. Add widget → Line → Metrics
5. Search: `Glue` → Select `glue.driver.aggregate.elapsedTime`
6. Add metrics for each job name
7. Period: 1 day

**Widget 2: Step Functions Executions**
8. Add widget → Number
9. Metrics: States → `ExecutionsSucceeded`, `ExecutionsFailed`
10. State Machine: `ecommerce-daily-etl-pipeline`

**Widget 3: S3 Storage**
11. Add widget → Number
12. Metrics: S3 → `BucketSizeBytes`
13. Select your bucket

**Widget 4: Athena Query Performance**
14. Add widget → Line
15. Metrics: Athena → `TotalExecutionTime`, `DataScannedInBytes`
16. Workgroup: primary

4. Save dashboard

---

### Step 6.7: Create CloudWatch Alarms

1. Go to **CloudWatch** → Alarms → Create alarm
2. Select metric: Step Functions → `ExecutionsFailed`
3. Statistic: Sum
4. Period: 5 minutes
5. Threshold: Greater than 0
6. Notification: Select your SNS topic `etl-pipeline-alerts`
7. Alarm name: `etl-pipeline-failure-alarm`
8. Create alarm

**Now you get an email anytime the pipeline fails!**

---

## PHASE 7: Governance with Lake Formation

---

### Step 7.1: Set Up Lake Formation

1. Go to **AWS Lake Formation Console**
2. First time: Click **Add myself as data lake administrator**
   - Select your IAM user/role → **Get started**

---

### Step 7.2: Register S3 Location

1. Lake Formation → **Data lake locations** → **Register location**
2. S3 path: `s3://ecommerce-datalake-<your-id>/`
3. IAM role: Use `AWSGlueServiceRole-ecommerce` or create a new role
4. Click **Register location**

---

### Step 7.3: Create Lake Formation Database Permissions

1. Lake Formation → **Data permissions** → **Grant**
2. Principal: IAM users/roles → Select your Glue role
3. Database: `ecommerce_silver`
4. Database permissions: ALL
5. Grantable permissions: ALL
6. Click **Grant**

**Now create a restricted analyst role:**

7. Go to **IAM Console** → Create role
8. Trusted entity: AWS service → Athena (or the user who will assume this role)
9. No policies needed (Lake Formation handles permissions)
10. Role name: `analyst-readonly-role`

11. Back in **Lake Formation** → Grant permissions:
    - Principal: `analyst-readonly-role`
    - Database: `ecommerce_silver`
    - Tables: `orders`, `products` (NOT customers — restrict PII)
    - Table permissions: SELECT only
    - Column-level: Exclude `email`, `phone` columns

---

### Step 7.4: Column-Level Security

1. Lake Formation → Data permissions → Grant
2. Principal: `analyst-readonly-role`
3. Database: `ecommerce_silver`
4. Table: `customers`
5. Click **Include columns**
6. SELECT ONLY these columns:
   - customer_id
   - city
   - state
   - is_premium
   - age_group
   (Exclude: first_name, last_name, email, phone — PII!)
7. Grant

**Test:** If you assume the analyst role and query Athena:
```sql
-- This will WORK
SELECT customer_id, city, is_premium FROM ecommerce_silver.customers LIMIT 10;

-- This will FAIL (no access to email column)
SELECT email FROM ecommerce_silver.customers LIMIT 10;
```

---

### Step 7.5: Tag-Based Access Control (LF-Tags)

1. Lake Formation → **LF-Tags** → **Add LF-tag**
2. Key: `data_sensitivity`
3. Values: `public`, `internal`, `confidential`, `restricted`
4. Click **Add LF-tag**

5. Add another tag:
   - Key: `domain`
   - Values: `sales`, `marketing`, `customer`, `product`

**Assign tags to tables:**
6. Lake Formation → Tables → Select `orders`
7. Click **Edit LF-tags**
8. Add: `data_sensitivity` = `internal`, `domain` = `sales`

9. Select `customers` → Edit LF-tags:
   - `data_sensitivity` = `confidential`, `domain` = `customer`

10. Select `products` → Edit LF-tags:
    - `data_sensitivity` = `public`, `domain` = `product`

**Grant access based on tags:**
11. Lake Formation → Data permissions → Grant
12. Principal: `analyst-readonly-role`
13. LF-tag policy: Tag key = `data_sensitivity`, Values = `public`, `internal`
14. Grant SELECT

**Result:** The analyst can only access tables tagged as `public` or `internal`. The `confidential` customers table is hidden from them.

---

### Step 7.6: Audit Access with CloudTrail

1. Go to **CloudTrail Console** → Event history
2. Filter: Event source = `lakeformation.amazonaws.com`
3. You'll see all Grant/Revoke operations
4. Filter: Event source = `athena.amazonaws.com`
5. See all queries run, by whom, what tables were accessed

**Create a trail for ongoing logging:**
6. CloudTrail → Trails → Create trail
7. Name: `datalake-audit-trail`
8. Storage: Your S3 bucket `/audit-logs/`
9. Events: Management events + Data events for S3

---

## PHASE 8: Advanced Patterns

---

### Step 8.1: Apache Iceberg Tables in Athena

```sql
-- Create Iceberg table (supports ACID transactions!)
CREATE TABLE ecommerce_silver.orders_iceberg (
    order_id STRING,
    customer_id STRING,
    product_id STRING,
    quantity INT,
    unit_price DOUBLE,
    discount_percent INT,
    total_amount DOUBLE,
    status STRING,
    payment_method STRING,
    shipping_city STRING,
    order_timestamp TIMESTAMP,
    is_high_value BOOLEAN
)
PARTITIONED BY (month(order_timestamp))
LOCATION 's3://ecommerce-datalake-<your-id>/silver/orders_iceberg/'
TBLPROPERTIES (
    'table_type' = 'ICEBERG',
    'format' = 'parquet',
    'write_compression' = 'snappy'
);

-- Insert data from existing silver orders
INSERT INTO ecommerce_silver.orders_iceberg
SELECT 
    order_id, customer_id, product_id, quantity, unit_price,
    discount_percent, total_amount, status, payment_method,
    shipping_city, order_timestamp, is_high_value
FROM ecommerce_silver.orders;

-- Verify
SELECT COUNT(*) FROM ecommerce_silver.orders_iceberg;
```

---

### Step 8.2: Iceberg MERGE (Upsert) and Time Travel

```sql
-- UPDATE existing records (not possible with regular S3 tables!)
UPDATE ecommerce_silver.orders_iceberg
SET status = 'returned'
WHERE order_id = 'ORD-000001';

-- DELETE records
DELETE FROM ecommerce_silver.orders_iceberg
WHERE status = 'cancelled' AND total_amount < 10;

-- MERGE (upsert) — the killer feature for CDC
MERGE INTO ecommerce_silver.orders_iceberg target
USING (
    SELECT 'ORD-NEW-001' as order_id, 'C-0001' as customer_id, 
           'P-0050' as product_id, 2 as quantity, 49.99 as unit_price,
           10 as discount_percent, 89.98 as total_amount,
           'completed' as status, 'upi' as payment_method,
           'Mumbai' as shipping_city,
           TIMESTAMP '2024-06-15 10:30:00' as order_timestamp,
           FALSE as is_high_value
) source
ON target.order_id = source.order_id
WHEN MATCHED THEN UPDATE SET 
    status = source.status,
    total_amount = source.total_amount
WHEN NOT MATCHED THEN INSERT (
    order_id, customer_id, product_id, quantity, unit_price,
    discount_percent, total_amount, status, payment_method,
    shipping_city, order_timestamp, is_high_value
) VALUES (
    source.order_id, source.customer_id, source.product_id, source.quantity,
    source.unit_price, source.discount_percent, source.total_amount,
    source.status, source.payment_method, source.shipping_city,
    source.order_timestamp, source.is_high_value
);

-- ====== TIME TRAVEL ======
-- See all snapshots (versions) of the table
SELECT * FROM "ecommerce_silver"."orders_iceberg$snapshots";

-- Query data as it was at a specific snapshot
SELECT COUNT(*), SUM(total_amount) 
FROM ecommerce_silver.orders_iceberg
FOR TIMESTAMP AS OF TIMESTAMP '2024-06-15 00:00:00';

-- Or by snapshot ID
SELECT COUNT(*) 
FROM ecommerce_silver.orders_iceberg
FOR VERSION AS OF <snapshot-id-from-above-query>;
```

**Key Learning:** Iceberg gives you:
- UPDATE/DELETE on S3 (impossible with regular Hive tables)
- MERGE for CDC workloads
- Time travel for auditing and rollback
- Schema evolution without rewriting data
- Hidden partitioning (partition evolves without DDL changes)

---

### Step 8.3: Glue Data Quality (DQDL Rules)

1. Go to **AWS Glue Console** → **Data Quality** (left sidebar)
2. Click **Create ruleset**
3. Name: `orders-quality-checks`
4. Data source: Glue Catalog → Database: `ecommerce_silver` → Table: `orders`

**Add rules (in DQDL syntax):**

```
Rules = [
    RowCount between 1000 and 100000,
    Completeness "order_id" = 1.0,
    Completeness "customer_id" = 1.0,
    Completeness "total_amount" = 1.0,
    ColumnValues "total_amount" > 0,
    ColumnValues "quantity" between 1 and 100,
    ColumnValues "status" in ["completed", "processing", "shipped", "cancelled", "returned"],
    Uniqueness "order_id" = 1.0,
    ColumnValues "discount_percent" between 0 and 50,
    IsComplete "payment_method"
]
```

5. Click **Create**
6. Click **Run** → Choose IAM role → Run

**Check Results:**
7. After run completes, see which rules passed/failed
8. View detailed results: which records violated which rules

**Integrate into Glue Job:**
Add this to your ETL job to run quality checks automatically:

```python
from awsglue.transforms import *
from awsglueDataQuality import EvaluateDataQuality

# After reading data, evaluate quality
quality_results = EvaluateDataQuality.apply(
    frame=raw_dyf,
    ruleset="""
        Rules = [
            RowCount > 0,
            Completeness "order_id" = 1.0,
            ColumnValues "total_amount" > 0
        ]
    """,
    publishing_options={
        "dataQualityEvaluationContext": "orders_quality",
        "enableDataQualityCloudWatchMetrics": True
    }
)
```

---

### Step 8.4: Glue Data Quality in ETL Job (Complete Example)

Create a new Glue job with integrated data quality:

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, count, sum as _sum, when, lit

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read Silver orders
df = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_silver", table_name="orders"
).toDF()

total_records = df.count()
print(f"Total records: {total_records}")

# ====== CUSTOM DATA QUALITY CHECKS ======
# Check 1: Null percentage
null_checks = df.select(
    (count(when(col("order_id").isNull(), 1)) / count("*") * 100).alias("order_id_null_pct"),
    (count(when(col("customer_id").isNull(), 1)) / count("*") * 100).alias("customer_id_null_pct"),
    (count(when(col("total_amount").isNull(), 1)) / count("*") * 100).alias("amount_null_pct")
).collect()[0]

print(f"Null check - order_id: {null_checks['order_id_null_pct']}%")
print(f"Null check - customer_id: {null_checks['customer_id_null_pct']}%")
print(f"Null check - amount: {null_checks['amount_null_pct']}%")

# Check 2: Range validation
invalid_amounts = df.filter((col("total_amount") <= 0) | (col("total_amount") > 50000)).count()
print(f"Invalid amounts: {invalid_amounts} ({invalid_amounts/total_records*100:.2f}%)")

# Check 3: Referential integrity (do all product_ids exist?)
products_df = glueContext.create_dynamic_frame.from_catalog(
    database="ecommerce_silver", table_name="products"
).toDF()
valid_product_ids = set(products_df.select("product_id").rdd.flatMap(lambda x: x).collect())
orphan_orders = df.filter(~col("product_id").isin(list(valid_product_ids))).count()
print(f"Orders with invalid product_id: {orphan_orders}")

# ====== SEPARATE GOOD AND BAD RECORDS ======
good_records = df.filter(
    col("order_id").isNotNull() &
    col("total_amount").isNotNull() &
    (col("total_amount") > 0) &
    (col("quantity") > 0)
)

bad_records = df.subtract(good_records)

print(f"Good records: {good_records.count()}")
print(f"Bad records (quarantined): {bad_records.count()}")

# Write good records to Silver
good_records.write.mode("overwrite").partitionBy("order_year", "order_month") \
    .parquet("s3://ecommerce-datalake-<your-id>/silver/orders_validated/")

# Write bad records to quarantine
if bad_records.count() > 0:
    bad_records.write.mode("overwrite") \
        .json("s3://ecommerce-datalake-<your-id>/quarantine/orders/")

# ====== FAIL JOB IF QUALITY IS TOO LOW ======
quality_score = good_records.count() / total_records * 100
print(f"\n📊 Data Quality Score: {quality_score:.1f}%")

if quality_score < 95:
    raise Exception(f"Data quality below threshold! Score: {quality_score:.1f}% (minimum: 95%)")

print("✅ Data quality check passed!")
job.commit()
```

Job name: `orders-quality-etl`

---

### Step 8.5: DynamoDB as Source System (Simulating Production)

**Create DynamoDB table to simulate a product catalog:**

1. Go to **DynamoDB Console** → Create table
2. Table name: `ecommerce-product-catalog`
3. Partition key: `product_id` (String)
4. Sort key: `updated_at` (String)
5. Settings: **On-demand** capacity (pay per request)
6. Click **Create table**

**Load sample data:**
7. Click on table → **Explore table items** → **Create item**
8. Or use this script locally:

```python
import boto3
import json
import random
from datetime import datetime

dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
table = dynamodb.Table('ecommerce-product-catalog')

categories = ['Electronics', 'Clothing', 'Home', 'Books', 'Sports']

# Load 100 products
with table.batch_writer() as batch:
    for i in range(1, 101):
        batch.put_item(Item={
            'product_id': f'P-{i:04d}',
            'updated_at': datetime.utcnow().isoformat(),
            'product_name': f'Product {i}',
            'category': random.choice(categories),
            'price': str(round(random.uniform(9.99, 499.99), 2)),
            'stock': random.randint(0, 500),
            'is_active': True
        })

print("✅ Loaded 100 products into DynamoDB")
```

**Create Glue Job to read from DynamoDB:**

```python
import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Read directly from DynamoDB
dyf = glueContext.create_dynamic_frame.from_options(
    connection_type="dynamodb",
    connection_options={
        "dynamodb.input.tableName": "ecommerce-product-catalog",
        "dynamodb.throughput.read.percent": "0.5"  # Use 50% of provisioned capacity
    },
    transformation_ctx="dyf"
)

print(f"Read {dyf.count()} records from DynamoDB")
df = dyf.toDF()
df.show(5)

# Write to S3 as Parquet
df.write.mode("overwrite").parquet("s3://ecommerce-datalake-<your-id>/bronze/dynamodb-products/")

print("✅ DynamoDB products exported to S3")
job.commit()
```

Job name: `dynamodb-to-s3-products`, IAM role needs DynamoDB read access.

**Add DynamoDB access to Glue role:**
- IAM → Roles → `AWSGlueServiceRole-ecommerce` → Attach policy → `AmazonDynamoDBReadOnlyAccess`

---

### Step 8.6: Enable DynamoDB Streams (CDC)

1. Go to DynamoDB → Tables → `ecommerce-product-catalog`
2. Click **Exports and streams** tab
3. Under DynamoDB Streams: Click **Turn on**
4. View type: **New and old images** (captures before and after state)
5. Click **Turn on stream**

**Now when you update a product, the change is captured:**

```python
# Update a product (simulating a price change)
import boto3
dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
table = dynamodb.Table('ecommerce-product-catalog')

table.update_item(
    Key={'product_id': 'P-0001', 'updated_at': '2024-06-15T10:00:00'},
    UpdateExpression='SET price = :p, updated_at = :u',
    ExpressionAttributeValues={
        ':p': '29.99',
        ':u': '2024-06-20T15:30:00'
    }
)
print("Updated P-0001 price to 29.99")
```

**Key Learning:** DynamoDB Streams + Lambda/Kinesis = real-time CDC pipeline. In production, you'd have a Lambda function consuming the stream and writing changes to S3 for Glue to process.

---

## COMPLETE TEAR-DOWN GUIDE (Save Money!)

---

### When to Tear Down

Run this after **each study session** or at least **daily**:

### Step-by-Step Tear Down

**1. Delete Kinesis Resources:**
- Kinesis Console → Streams → Delete `ecommerce-clickstream`
- Data Firehose Console → Delete `clickstream-to-s3`

**2. Delete/Pause Redshift:**
- Redshift Console → Workgroups → Select `ecommerce-wg` → Actions → **Delete**
- This also deletes the namespace and all data in Redshift (not S3)

**3. Disable EventBridge Rule:**
- EventBridge → Rules → `daily-etl-schedule` → **Disable** (or delete)

**4. Delete DynamoDB Table:**
- DynamoDB → Tables → `ecommerce-product-catalog` → Delete

**5. Delete Lambda Functions:**
- Lambda → Functions → Delete `clickstream-enrichment`

**6. Stop Glue Crawlers/Jobs:**
- Glue → Jobs → Verify none are running
- Glue → Crawlers → Verify none are running

**7. Keep These (Free/Cheap):**
- S3 bucket (charged only for storage — a few cents for our data)
- Glue Data Catalog (free for first 1M objects)
- IAM roles (free)
- Step Functions state machine (free until executed)
- SNS topic (free for first 100K emails/month)
- CloudWatch dashboard (free for first 3 dashboards)

**8. Verify No Running Costs:**
- Go to **AWS Cost Explorer** → Filter by Service
- Check there's nothing accumulating

### Quick AWS CLI Tear-Down Script

```bash
# Delete Kinesis stream
aws kinesis delete-stream --stream-name ecommerce-clickstream --region us-east-1

# Delete Firehose
aws firehose delete-delivery-stream --delivery-stream-name clickstream-to-s3 --region us-east-1

# Delete DynamoDB table
aws dynamodb delete-table --table-name ecommerce-product-catalog --region us-east-1

# Delete Lambda
aws lambda delete-function --function-name clickstream-enrichment --region us-east-1

# Disable EventBridge rule
aws events disable-rule --name daily-etl-schedule --region us-east-1

# Delete Redshift Serverless workgroup (this takes a few minutes)
aws redshift-serverless delete-workgroup --workgroup-name ecommerce-wg --region us-east-1

echo "✅ Tear-down complete. Only S3, Glue Catalog, IAM, and Step Functions remain (nearly free)."
```

---

## QUICK REFERENCE: Cost Per Service

| Service | What Costs | Estimated Cost for This Project |
|---------|------------|-------------------------------|
| S3 | $0.023/GB/month storage | < $0.05 (small data) |
| Glue ETL | $0.44/DPU-hour (standard), G.025X = $0.0625/DPU-hr | ~$0.50 per full pipeline run |
| Glue Crawler | Free (first 1M objects) | $0 |
| Athena | $5/TB scanned | < $0.01 (small data, Parquet) |
| Redshift Serverless | $0.375/RPU-hour (min 8 RPU) | $3/hr when active — **delete when done** |
| Kinesis Stream | $0.015/shard/hour (provisioned) | Delete after testing |
| Kinesis Firehose | $0.029/GB | < $0.01 |
| Step Functions | $0.025 per 1000 state transitions | < $0.01 |
| Lambda | Free tier: 1M requests/month | $0 |
| DynamoDB | $1.25 per million write requests (on-demand) | < $0.01 |
| EventBridge | Free for AWS events | $0 |
| SNS | Free first 100K emails | $0 |
| Lake Formation | Free (permissions layer) | $0 |
| CloudWatch | Free tier: 10 dashboards, 10 alarms | $0 |

**Total estimated cost for entire project: $10–$25** (spread across 4-5 weeks)

**Biggest cost risk: Redshift Serverless left running and Kinesis streams left active**

---

## DAILY CHECKLIST

Before closing your laptop each day:

- [ ] Redshift workgroup deleted or paused?
- [ ] Kinesis streams deleted?
- [ ] No Glue jobs stuck in "Running" state?
- [ ] EventBridge rules disabled?
- [ ] Checked AWS Cost Explorer for unexpected charges?

---

## PROJECT COMPLETION CHECKLIST

After finishing all phases:

- [ ] **Phase 1:** S3 bucket with Bronze/Silver/Gold zones ✓
- [ ] **Phase 1:** Glue Data Catalog with 4 Bronze tables ✓
- [ ] **Phase 2:** 4 Glue ETL jobs (Bronze → Silver) ✓
- [ ] **Phase 2:** 1 Gold aggregation job ✓
- [ ] **Phase 2:** Glue Workflow chaining all jobs ✓
- [ ] **Phase 3:** 10+ Athena queries (joins, CTEs, windows) ✓
- [ ] **Phase 3:** Views, CTAS, partition projection ✓
- [ ] **Phase 3:** Workgroups configured ✓
- [ ] **Phase 4:** Redshift star schema (fact + dimensions) ✓
- [ ] **Phase 4:** COPY command loading from S3 ✓
- [ ] **Phase 4:** Materialized views ✓
- [ ] **Phase 4:** Spectrum queries (S3 from Redshift) ✓
- [ ] **Phase 4:** Stored procedure for daily load ✓
- [ ] **Phase 5:** Kinesis stream + Firehose + Lambda enrichment ✓
- [ ] **Phase 5:** Python producer sending events ✓
- [ ] **Phase 6:** Step Functions orchestrating full pipeline ✓
- [ ] **Phase 6:** EventBridge schedule ✓
- [ ] **Phase 6:** SNS notifications on failure ✓
- [ ] **Phase 6:** CloudWatch dashboard ✓
- [ ] **Phase 7:** Lake Formation permissions ✓
- [ ] **Phase 7:** Column-level security ✓
- [ ] **Phase 7:** LF-Tags for governance ✓
- [ ] **Phase 8:** Iceberg tables with MERGE and time travel ✓
- [ ] **Phase 8:** Glue Data Quality rules ✓
- [ ] **Phase 8:** DynamoDB as source with CDC ✓
- [ ] **ALL:** Tear down completed, no residual costs ✓
