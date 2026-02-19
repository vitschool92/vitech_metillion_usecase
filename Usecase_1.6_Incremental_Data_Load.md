# Use Case 1.6 — Incremental Data Load

**Level:** 🟡 Beginner (Building Pipelines)  
**Category:** Efficient Data Ingestion  
**Estimated Time:** 2–3 hours

---

## 📋 Overview

Full table refreshes are expensive and slow for large datasets. Incremental loading — where only new or changed records are processed — drastically reduces compute cost and load time. This use case shows how to implement watermark-based incremental loading with MERGE/UPSERT logic in Snowflake via Metillion.

---

## 🎯 Objective

Load only new and updated records from a source database into Snowflake by tracking the last successful load timestamp as a watermark, using MERGE logic to upsert changes.

---

## 🏗️ Architecture

```
[ Source DB Table ]
    │  (filter: updated_at > last_watermark)
    ▼
[ Metillion Watermark Tracker ]
    │
    ▼
[ Incremental Extract ]
    │
    ▼
[ Snowflake MERGE (Upsert) ]
    │
    ▼
[ Watermark Table Updated ]
```

---

## 🧩 Prerequisites

- Use Case 1.5 completed
- Source table has an `updated_at` timestamp column
- Snowflake target table exists
- `MERGE` privilege on target table

---

## 📁 Sample Source Data

**Source Table: `orders` (simulated MySQL/PostgreSQL)**

Initial load (Day 1):
```
| order_id | customer_id | product     | amount | status    | updated_at          |
|----------|-------------|-------------|--------|-----------|---------------------|
| 1001     | C001        | Laptop Pro  | 2400.00| PENDING   | 2024-01-01 09:00:00 |
| 1002     | C002        | Mouse       | 227.50 | PENDING   | 2024-01-01 10:00:00 |
| 1003     | C003        | USB Hub     | 269.97 | PENDING   | 2024-01-01 11:00:00 |
| 1004     | C004        | Monitor     | 450.00 | PENDING   | 2024-01-01 12:00:00 |
| 1005     | C005        | Keyboard    | 519.96 | PENDING   | 2024-01-01 13:00:00 |
```

Incremental changes (Day 2):
```
| order_id | customer_id | product     | amount | status    | updated_at          |
|----------|-------------|-------------|--------|-----------|---------------------|
| 1001     | C001        | Laptop Pro  | 2400.00| COMPLETED | 2024-01-02 08:30:00 | ← UPDATED
| 1003     | C003        | USB Hub     | 269.97 | CANCELLED | 2024-01-02 09:15:00 | ← UPDATED
| 1006     | C006        | Webcam HD   | 150.00 | PENDING   | 2024-01-02 10:00:00 | ← NEW
| 1007     | C007        | SSD 1TB     | 660.00 | PENDING   | 2024-01-02 11:00:00 | ← NEW
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Snowflake Tables

```sql
-- Target table for orders
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.ORDERS (
    ORDER_ID        NUMBER PRIMARY KEY,
    CUSTOMER_ID     VARCHAR(20),
    PRODUCT         VARCHAR(200),
    AMOUNT          DECIMAL(10,2),
    STATUS          VARCHAR(30),
    UPDATED_AT      TIMESTAMP_NTZ,
    -- Snowflake tracking columns
    _FIRST_SEEN_AT  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _LAST_UPDATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _LOAD_TYPE      VARCHAR(20)   -- 'FULL_LOAD' or 'INCREMENTAL'
);

-- Watermark tracking table
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.PIPELINE_WATERMARKS (
    PIPELINE_NAME       VARCHAR(200) PRIMARY KEY,
    SOURCE_TABLE        VARCHAR(200),
    WATERMARK_COLUMN    VARCHAR(100),
    LAST_WATERMARK      TIMESTAMP_NTZ,
    RECORDS_PROCESSED   NUMBER,
    LAST_RUN_AT         TIMESTAMP_NTZ,
    LAST_RUN_STATUS     VARCHAR(20)
);

-- Initialize watermark (set to epoch to trigger full load on first run)
INSERT INTO SALES_DB.PUBLIC.PIPELINE_WATERMARKS VALUES
(
    'Orders_Incremental_Load',
    'source_db.orders',
    'updated_at',
    '1970-01-01 00:00:00'::TIMESTAMP_NTZ,  -- Initial watermark (will load all)
    0,
    NULL,
    NULL
);
```

---

### Step 2: Define the Incremental Pipeline in Metillion

```yaml
pipeline:
  name: "Orders_Incremental_Load"
  description: "Incrementally sync orders from source DB to Snowflake"

source:
  type: jdbc
  driver: mysql             # or postgresql, sqlserver, oracle
  connection_url: "${SECRET:SOURCE_DB_URL}"
  username: "${SECRET:SOURCE_DB_USER}"
  password: "${SECRET:SOURCE_DB_PASSWORD}"

# Incremental query using watermark
source_query: |
  SELECT
    order_id,
    customer_id,
    product,
    amount,
    status,
    updated_at
  FROM orders
  WHERE updated_at > '${watermark.last_value}'
  ORDER BY updated_at ASC

watermark:
  enabled: true
  table: "SALES_DB.PUBLIC.PIPELINE_WATERMARKS"
  pipeline_key: "Orders_Incremental_Load"
  column: "LAST_WATERMARK"
  source_column: "updated_at"
  type: timestamp

transformations:
  - type: add_column
    name: _LOAD_TYPE
    value: "INCREMENTAL"

destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: PUBLIC
  table: ORDERS
  write_mode: merge
  merge_keys: [ORDER_ID]
  merge_strategy:
    on_match:    update_all
    on_no_match: insert
  update_columns:        # Only update these columns on match
    - CUSTOMER_ID
    - PRODUCT
    - AMOUNT
    - STATUS
    - UPDATED_AT
    - _LAST_UPDATED_AT
  batch_size: 5000

schedule:
  cron: "0 * * * *"     # Every hour
  timezone: "UTC"
```

---

### Step 3: Full Load (Day 1 — First Run)

**Watermark value:** `1970-01-01 00:00:00` → extracts ALL records

Metillion runs:
```sql
-- Source extraction query (Day 1)
SELECT order_id, customer_id, product, amount, status, updated_at
FROM orders
WHERE updated_at > '1970-01-01 00:00:00'
ORDER BY updated_at ASC;
-- Returns: 5 records
```

**Snowflake MERGE executed:**
```sql
MERGE INTO SALES_DB.PUBLIC.ORDERS AS target
USING (
    SELECT * FROM VALUES
        (1001, 'C001', 'Laptop Pro',  2400.00, 'PENDING', '2024-01-01 09:00:00'::TIMESTAMP_NTZ, 'INCREMENTAL'),
        (1002, 'C002', 'Mouse',        227.50, 'PENDING', '2024-01-01 10:00:00'::TIMESTAMP_NTZ, 'INCREMENTAL'),
        (1003, 'C003', 'USB Hub',      269.97, 'PENDING', '2024-01-01 11:00:00'::TIMESTAMP_NTZ, 'INCREMENTAL'),
        (1004, 'C004', 'Monitor',      450.00, 'PENDING', '2024-01-01 12:00:00'::TIMESTAMP_NTZ, 'INCREMENTAL'),
        (1005, 'C005', 'Keyboard',     519.96, 'PENDING', '2024-01-01 13:00:00'::TIMESTAMP_NTZ, 'INCREMENTAL')
    AS src(ORDER_ID, CUSTOMER_ID, PRODUCT, AMOUNT, STATUS, UPDATED_AT, _LOAD_TYPE)
) AS source ON target.ORDER_ID = source.ORDER_ID
WHEN MATCHED THEN UPDATE SET
    CUSTOMER_ID       = source.CUSTOMER_ID,
    STATUS            = source.STATUS,
    UPDATED_AT        = source.UPDATED_AT,
    _LAST_UPDATED_AT  = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT 
    (ORDER_ID, CUSTOMER_ID, PRODUCT, AMOUNT, STATUS, UPDATED_AT, _LOAD_TYPE, _FIRST_SEEN_AT, _LAST_UPDATED_AT)
VALUES
    (source.ORDER_ID, source.CUSTOMER_ID, source.PRODUCT, source.AMOUNT,
     source.STATUS, source.UPDATED_AT, source._LOAD_TYPE, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP());
```

**Watermark updated:**
```sql
UPDATE SALES_DB.PUBLIC.PIPELINE_WATERMARKS
SET 
    LAST_WATERMARK    = '2024-01-01 13:00:00'::TIMESTAMP_NTZ,  -- max(updated_at) from this batch
    RECORDS_PROCESSED = 5,
    LAST_RUN_AT       = CURRENT_TIMESTAMP(),
    LAST_RUN_STATUS   = 'SUCCESS'
WHERE PIPELINE_NAME = 'Orders_Incremental_Load';
```

---

### Step 4: Incremental Load (Day 2 — Second Run)

**Watermark value:** `2024-01-01 13:00:00` → only fetches changes after this

Metillion runs:
```sql
-- Source extraction query (Day 2)
SELECT order_id, customer_id, product, amount, status, updated_at
FROM orders
WHERE updated_at > '2024-01-01 13:00:00'
ORDER BY updated_at ASC;
-- Returns: 4 records (2 updated + 2 new)
```

MERGE result:
- Order 1001: MATCHED → STATUS updated `PENDING → COMPLETED`
- Order 1003: MATCHED → STATUS updated `PENDING → CANCELLED`
- Order 1006: NOT MATCHED → INSERT new
- Order 1007: NOT MATCHED → INSERT new

**Watermark updated to:** `2024-01-02 11:00:00`

---

### Step 5: Verify the Data in Snowflake

```sql
-- View all orders after Day 2 incremental
SELECT 
    ORDER_ID,
    CUSTOMER_ID,
    PRODUCT,
    AMOUNT,
    STATUS,
    UPDATED_AT,
    _FIRST_SEEN_AT,
    _LAST_UPDATED_AT
FROM SALES_DB.PUBLIC.ORDERS
ORDER BY ORDER_ID;
```

**Expected Output:**

| ORDER_ID | CUSTOMER_ID | PRODUCT    | AMOUNT  | STATUS    | UPDATED_AT          |
|----------|-------------|------------|---------|-----------|---------------------|
| 1001     | C001        | Laptop Pro | 2400.00 | COMPLETED | 2024-01-02 08:30:00 |
| 1002     | C002        | Mouse      | 227.50  | PENDING   | 2024-01-01 10:00:00 |
| 1003     | C003        | USB Hub    | 269.97  | CANCELLED | 2024-01-02 09:15:00 |
| 1004     | C004        | Monitor    | 450.00  | PENDING   | 2024-01-01 12:00:00 |
| 1005     | C005        | Keyboard   | 519.96  | PENDING   | 2024-01-01 13:00:00 |
| 1006     | C006        | Webcam HD  | 150.00  | PENDING   | 2024-01-02 10:00:00 |
| 1007     | C007        | SSD 1TB    | 660.00  | PENDING   | 2024-01-02 11:00:00 |

```sql
-- Check watermark status
SELECT * FROM SALES_DB.PUBLIC.PIPELINE_WATERMARKS;
```

| PIPELINE_NAME              | LAST_WATERMARK      | RECORDS_PROCESSED | LAST_RUN_STATUS |
|----------------------------|---------------------|-------------------|-----------------|
| Orders_Incremental_Load    | 2024-01-02 11:00:00 | 4                 | SUCCESS         |

---

## 📊 Incremental Load Efficiency Comparison

```sql
-- Compare full load vs incremental (hypothetical large table)
-- Full Load: 1,000,000 rows @ 60MB = ~45 seconds, $0.15 in credits
-- Incremental: 500 changed rows @ 0.03MB = <1 second, $0.001 in credits

-- Monitor actual Snowflake credits used
SELECT 
    QUERY_ID,
    LEFT(QUERY_TEXT, 60)            AS query_preview,
    ROWS_PRODUCED,
    BYTES_SCANNED / 1024 / 1024     AS mb_scanned,
    TOTAL_ELAPSED_TIME / 1000       AS duration_secs,
    CREDITS_USED_CLOUD_SERVICES
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE USER_NAME = 'METILLION_USER'
  AND QUERY_TEXT LIKE '%ORDERS%'
ORDER BY START_TIME DESC
LIMIT 10;
```

---

## ✅ Success Criteria

- [ ] Day 1 full load writes 5 records correctly
- [ ] Day 2 incremental load writes only 4 delta records
- [ ] Existing records (1001, 1003) updated with new STATUS
- [ ] New records (1006, 1007) inserted correctly
- [ ] Watermark table updated to `2024-01-02 11:00:00`
- [ ] Unchanged records (1002, 1004, 1005) not re-processed

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| Duplicate inserts | Watermark overlap | Add small buffer: `updated_at > watermark - INTERVAL 5 MINUTE` |
| Missing records | Clock skew between source & target | Use source DB timestamp, not Metillion local time |
| Watermark not advancing | Pipeline error before update | Wrap watermark update in same transaction |
| Records re-processed | Source `updated_at` not indexed | Add index on `updated_at` in source DB |

---

## 🔗 Next Steps

- **Use Case 1.7** — Data Type Transformation & Cleansing
- **Use Case 1.8** — Multi-Source Fan-In to Snowflake
- **Use Case 1.9** — ELT Pipeline with Snowflake as Transformation Engine

---

*Part of the Metillion + Snowflake Zero to Hero Series*
