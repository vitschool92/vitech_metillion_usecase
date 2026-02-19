# Use Case 1.2 — Simple Data Ingestion (CSV → Snowflake)

**Level:** 🟢 Zero (Foundations)  
**Category:** Data Ingestion  
**Estimated Time:** 1–2 hours

---

## 📋 Overview

Loading flat files (CSV, JSON, Parquet) is one of the most common starting points for any data pipeline. This use case shows how to upload a CSV file through Metillion, map its columns to a Snowflake table, and run a one-time or scheduled load job.

---

## 🎯 Objective

Ingest a CSV file containing sales order data into a Snowflake staging table using Metillion, with proper field mapping and basic transformation.

---

## 🏗️ Architecture

```
[ CSV File ]
    │
    ▼
[ Metillion File Source ]
    │  (parse, validate, type-cast)
    ▼
[ Metillion Mapper ]
    │  (column mapping, renaming)
    ▼
[ Snowflake Staging Table ]
```

---

## 🧩 Prerequisites

- Use Case 1.1 completed (connection established)
- A CSV file with structured data
- `INSERT` privilege on target Snowflake schema

---

## 📁 Sample CSV File

**Filename:** `sales_orders_jan2024.csv`

```csv
order_id,customer_name,email,order_date,product,quantity,unit_price,discount_pct,status,region
1001,Alice Johnson,alice@example.com,2024-01-01,Laptop Pro,2,1200.00,5.0,COMPLETED,North
1002,Bob Smith,bob@example.com,2024-01-02,Wireless Mouse,5,45.50,0.0,PENDING,South
1003,Carol Williams,carol@example.com,2024-01-03,USB-C Hub,3,89.99,10.0,COMPLETED,East
1004,David Brown,david@example.com,2024-01-04,Monitor 27",1,450.00,0.0,CANCELLED,West
1005,Eva Martinez,eva@example.com,2024-01-05,Keyboard Mech,4,129.99,5.0,COMPLETED,North
1006,Frank Lee,frank@example.com,2024-01-06,Webcam HD,2,75.00,0.0,PENDING,South
1007,Grace Kim,grace@example.com,2024-01-07,Laptop Pro,1,1200.00,15.0,COMPLETED,East
1008,Henry Wilson,henry@example.com,2024-01-08,SSD 1TB,6,110.00,0.0,COMPLETED,West
1009,Iris Chen,iris@example.com,2024-01-09,Tablet Stand,3,35.00,0.0,PENDING,North
1010,Jack Taylor,jack@example.com,2024-01-10,Wireless Mouse,10,45.50,20.0,COMPLETED,South
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create the Target Snowflake Table

```sql
-- Create staging schema
CREATE SCHEMA IF NOT EXISTS SALES_DB.STAGING;

-- Create the target table
CREATE OR REPLACE TABLE SALES_DB.STAGING.RAW_ORDERS (
    ORDER_ID        NUMBER,
    CUSTOMER_NAME   VARCHAR(100),
    EMAIL           VARCHAR(150),
    ORDER_DATE      DATE,
    PRODUCT         VARCHAR(200),
    QUANTITY        NUMBER,
    UNIT_PRICE      DECIMAL(10,2),
    DISCOUNT_PCT    DECIMAL(5,2),
    STATUS          VARCHAR(20),
    REGION          VARCHAR(50),
    -- Metadata columns added by Metillion
    _LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _SOURCE_FILE    VARCHAR(500),
    _BATCH_ID       VARCHAR(100)
);
```

---

### Step 2: Configure Metillion File Source

In Metillion, create a **New Pipeline > File Source**:

```yaml
# Metillion Pipeline: CSV to Snowflake
pipeline:
  name: "CSV_Orders_to_Snowflake"
  description: "Load sales orders CSV into Snowflake staging"

source:
  type: file
  format: csv
  path: "/data/input/sales_orders_jan2024.csv"
  options:
    delimiter: ","
    has_header: true
    skip_empty_lines: true
    quote_character: '"'
    encoding: UTF-8
    null_values: ["", "NULL", "N/A"]

# Column schema inference
schema:
  inference: auto
  override:
    order_date: date        # Force date parsing
    unit_price: decimal
    discount_pct: decimal
    quantity: integer
```

---

### Step 3: Configure Column Mapping

```yaml
# Field mapping: CSV column → Snowflake column
mappings:
  - source: order_id        target: ORDER_ID        type: NUMBER
  - source: customer_name   target: CUSTOMER_NAME   type: VARCHAR
  - source: email           target: EMAIL           type: VARCHAR
  - source: order_date      target: ORDER_DATE      type: DATE
                            format: "yyyy-MM-dd"
  - source: product         target: PRODUCT         type: VARCHAR
  - source: quantity        target: QUANTITY        type: NUMBER
  - source: unit_price      target: UNIT_PRICE      type: DECIMAL
  - source: discount_pct    target: DISCOUNT_PCT    type: DECIMAL
  - source: status          target: STATUS          type: VARCHAR
  - source: region          target: REGION          type: VARCHAR

# Derived/metadata columns
derived_columns:
  - name: _LOAD_TIMESTAMP   expression: "CURRENT_TIMESTAMP()"
  - name: _SOURCE_FILE      expression: "${source.file.name}"
  - name: _BATCH_ID         expression: "${pipeline.run.id}"
```

---

### Step 4: Configure Snowflake Destination

```yaml
destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: STAGING
  table: RAW_ORDERS
  write_mode: append        # Options: append | overwrite | upsert
  batch_size: 1000
  on_error: skip_and_log    # Options: fail | skip_and_log | abort
```

---

### Step 5: Run the Pipeline

Execute the pipeline and monitor the logs:

```
[INFO]  Pipeline started: CSV_Orders_to_Snowflake
[INFO]  Source file: sales_orders_jan2024.csv (10 rows detected)
[INFO]  Schema validated: 10 columns
[INFO]  Batch 1/1: Writing 10 rows to SALES_DB.STAGING.RAW_ORDERS
[INFO]  Rows written: 10
[INFO]  Pipeline completed in 2.3 seconds
[INFO]  Status: SUCCESS
```

---

### Step 6: Validate the Load in Snowflake

```sql
-- Verify row count
SELECT COUNT(*) AS total_rows FROM SALES_DB.STAGING.RAW_ORDERS;
-- Expected: 10

-- Preview loaded data
SELECT * FROM SALES_DB.STAGING.RAW_ORDERS ORDER BY ORDER_ID;

-- Check metadata columns
SELECT 
    ORDER_ID,
    CUSTOMER_NAME,
    _LOAD_TIMESTAMP,
    _SOURCE_FILE,
    _BATCH_ID
FROM SALES_DB.STAGING.RAW_ORDERS
LIMIT 5;
```

**Expected Output (Preview):**

| ORDER_ID | CUSTOMER_NAME  | ORDER_DATE | PRODUCT       | QUANTITY | UNIT_PRICE | STATUS    | REGION |
|----------|----------------|------------|---------------|----------|------------|-----------|--------|
| 1001     | Alice Johnson  | 2024-01-01 | Laptop Pro    | 2        | 1200.00    | COMPLETED | North  |
| 1002     | Bob Smith      | 2024-01-02 | Wireless Mouse| 5        | 45.50      | PENDING   | South  |
| 1003     | Carol Williams | 2024-01-03 | USB-C Hub     | 3        | 89.99      | COMPLETED | East   |
| 1004     | David Brown    | 2024-01-04 | Monitor 27"   | 1        | 450.00     | CANCELLED | West   |
| 1005     | Eva Martinez   | 2024-01-05 | Keyboard Mech | 4        | 129.99     | COMPLETED | North  |

---

### Step 7: Schedule the Pipeline (Optional)

To run daily at 6 AM UTC:

```yaml
schedule:
  enabled: true
  cron: "0 6 * * *"       # Every day at 6:00 AM UTC
  timezone: "UTC"
  on_failure:
    retry_count: 3
    retry_interval_minutes: 15
    notify_email: "data-team@company.com"
```

---

## 📊 Data Quality Checks

Run these after every load:

```sql
-- Check for duplicate order IDs
SELECT ORDER_ID, COUNT(*) AS cnt
FROM SALES_DB.STAGING.RAW_ORDERS
GROUP BY ORDER_ID
HAVING COUNT(*) > 1;

-- Check for nulls in critical columns
SELECT 
    COUNT(*) FILTER (WHERE ORDER_ID IS NULL)      AS null_order_ids,
    COUNT(*) FILTER (WHERE CUSTOMER_NAME IS NULL) AS null_customers,
    COUNT(*) FILTER (WHERE ORDER_DATE IS NULL)    AS null_dates,
    COUNT(*) FILTER (WHERE AMOUNT IS NULL)        AS null_amounts
FROM SALES_DB.STAGING.RAW_ORDERS;

-- Check date range
SELECT MIN(ORDER_DATE), MAX(ORDER_DATE) FROM SALES_DB.STAGING.RAW_ORDERS;
```

---

## ✅ Success Criteria

- [ ] All 10 rows loaded without errors
- [ ] Data types match the target table definition
- [ ] Metadata columns (`_LOAD_TIMESTAMP`, `_SOURCE_FILE`) populated
- [ ] No duplicate `ORDER_ID` values
- [ ] Date column correctly parsed as `DATE` type

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| Date parse error | Wrong date format in CSV | Set `format: "MM/dd/yyyy"` or appropriate format |
| Encoding error | Non-UTF-8 characters | Set `encoding: ISO-8859-1` |
| Extra columns | CSV has more columns than table | Set `ignore_extra_columns: true` |
| Missing columns | CSV missing a required column | Add a `default_value` in mapping |
| Truncation error | VARCHAR too small | Increase column size in Snowflake DDL |

---

## 🔗 Next Steps

- **Use Case 1.3** — Basic Table Read & Preview
- **Use Case 1.4** — Simple SQL Query Execution
- **Use Case 1.5** — Automated Data Pipeline (Source → Snowflake)

---

*Part of the Metillion + Snowflake Zero to Hero Series*
