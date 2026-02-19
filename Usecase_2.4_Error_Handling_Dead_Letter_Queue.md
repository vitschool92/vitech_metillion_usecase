# Use Case 2.4 — Error Handling & Dead Letter Queue

**Level:** 🔵 Intermediate  
**Category:** Pipeline Resilience  
**Estimated Time:** 2–3 hours

---

## 📋 Overview

Production pipelines inevitably encounter bad data, timeouts, and unexpected errors. This use case implements a Dead Letter Queue (DLQ) pattern in Snowflake, routing failed records to an error table rather than stopping the entire pipeline.

---

## 🎯 Objective

Build a resilient Metillion pipeline that routes invalid records to a Snowflake dead letter table, logs detailed error metadata, and triggers alerts when failure thresholds are breached.

---

## 📁 Sample Data with Intentional Errors

```csv
order_id,customer_id,product_id,quantity,amount,order_date,status
ORD001,C001,LP001,2,2400.00,2024-01-15,COMPLETED
ORD002,C002,,5,227.50,2024-01-15,PENDING
ORD003,C003,KY001,-1,129.99,2024-01-15,COMPLETED
ORD004,,MN001,1,450.00,2024-01-15,SHIPPED
ORD005,C005,LP001,1,INVALID,2024-01-15,COMPLETED
ORD006,C006,SS001,2,220.00,not-a-date,PENDING
ORD007,C007,WM001,1000000,45500000.00,2024-01-15,COMPLETED
ORD008,C008,TB001,3,105.00,2024-01-15,COMPLETED
```

**Errors present:**
- ORD002: missing `product_id`
- ORD003: negative `quantity`
- ORD004: missing `customer_id`
- ORD005: non-numeric `amount`
- ORD006: invalid `order_date`
- ORD007: anomaly — suspiciously large quantity (1,000,000 units)

---

## 🔧 Step-by-Step Implementation

### Step 1: Create DLQ and Target Tables

```sql
-- Clean target table
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.ORDERS_CLEAN (
    ORDER_ID        VARCHAR(50) PRIMARY KEY,
    CUSTOMER_ID     VARCHAR(50) NOT NULL,
    PRODUCT_ID      VARCHAR(50) NOT NULL,
    QUANTITY        NUMBER      NOT NULL,
    AMOUNT          DECIMAL(12,2) NOT NULL,
    ORDER_DATE      DATE        NOT NULL,
    STATUS          VARCHAR(30),
    _LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Dead Letter Queue table
CREATE OR REPLACE TABLE SALES_DB.STAGING.DLQ_ORDERS (
    DLQ_ID          NUMBER AUTOINCREMENT PRIMARY KEY,
    PIPELINE_NAME   VARCHAR(200),
    PIPELINE_RUN_ID VARCHAR(100),
    SOURCE_ROW_DATA VARIANT,               -- Original raw record as JSON
    ERROR_CODE      VARCHAR(50),           -- NULL_REQUIRED | NEGATIVE_VALUE | PARSE_ERROR | ANOMALY
    ERROR_FIELD     VARCHAR(100),
    ERROR_MESSAGE   VARCHAR(1000),
    ERROR_SEVERITY  VARCHAR(20),           -- ERROR | WARNING | ANOMALY
    RETRY_COUNT     NUMBER DEFAULT 0,
    IS_RESOLVED     BOOLEAN DEFAULT FALSE,
    RESOLVED_BY     VARCHAR(100),
    RESOLVED_AT     TIMESTAMP_NTZ,
    RECEIVED_AT     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Pipeline alert thresholds
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.PIPELINE_ALERT_CONFIG (
    PIPELINE_NAME       VARCHAR(200) PRIMARY KEY,
    MAX_ERROR_PCT       DECIMAL(5,2),    -- Alert if >X% of records fail
    MAX_ERROR_COUNT     NUMBER,          -- Alert if >X absolute errors
    NOTIFY_EMAIL        VARCHAR(500),
    NOTIFY_SLACK        VARCHAR(200)
);

INSERT INTO SALES_DB.PUBLIC.PIPELINE_ALERT_CONFIG VALUES
('Orders_With_DLQ', 10.0, 50, 'data-team@company.com', '#data-alerts');
```

---

### Step 2: Configure Pipeline with DLQ Routing

```yaml
pipeline:
  name: "Orders_With_DLQ"
  description: "Load orders with full error routing to dead letter queue"

source:
  type: file
  format: csv
  path: "/data/input/orders_with_errors.csv"
  options:
    has_header: true
    null_values: ["", "NULL", "N/A"]

# ─── VALIDATION RULES ───
validations:
  - name: "REQUIRED_CUSTOMER_ID"
    rule: "customer_id IS NOT NULL AND TRIM(customer_id) != ''"
    error_code: "NULL_REQUIRED"
    error_severity: "ERROR"
    action: route_to_dlq

  - name: "REQUIRED_PRODUCT_ID"
    rule: "product_id IS NOT NULL AND TRIM(product_id) != ''"
    error_code: "NULL_REQUIRED"
    error_severity: "ERROR"
    action: route_to_dlq

  - name: "POSITIVE_QUANTITY"
    rule: "quantity > 0"
    error_code: "NEGATIVE_VALUE"
    error_severity: "ERROR"
    action: route_to_dlq

  - name: "VALID_AMOUNT"
    rule: "ISNUMERIC(amount) AND CAST(amount AS FLOAT) > 0"
    error_code: "PARSE_ERROR"
    error_severity: "ERROR"
    action: route_to_dlq

  - name: "VALID_DATE"
    rule: "TRY_TO_DATE(order_date) IS NOT NULL"
    error_code: "PARSE_ERROR"
    error_severity: "ERROR"
    action: route_to_dlq

  - name: "QUANTITY_ANOMALY"
    rule: "CAST(quantity AS NUMBER) < 10000"
    error_code: "ANOMALY"
    error_severity: "WARNING"
    action: route_to_dlq_and_continue    # Log but still process

# ─── DLQ CONFIGURATION ───
dlq:
  enabled: true
  destination:
    type: snowflake
    connection: "Snowflake_SALES_DB"
    database: SALES_DB
    schema: STAGING
    table: DLQ_ORDERS
  include_original_record: true    # Store raw JSON of failed row
  alert_on_threshold: true

# ─── MAIN DESTINATION ───
destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: PUBLIC
  table: ORDERS_CLEAN
  write_mode: upsert
  upsert_key: [ORDER_ID]
```

---

### Step 3: Run the Pipeline and Review Results

**Pipeline Output Log:**
```
[INFO]  Pipeline started: Orders_With_DLQ | Run: run_20240115_001
[INFO]  Reading source: orders_with_errors.csv (8 rows)
[INFO]  Validating records...
[ERROR] ORD002: REQUIRED_PRODUCT_ID — product_id is null → routed to DLQ
[ERROR] ORD003: NEGATIVE_VALUE — quantity=-1 must be >0 → routed to DLQ
[ERROR] ORD004: REQUIRED_CUSTOMER_ID — customer_id is null → routed to DLQ
[ERROR] ORD005: PARSE_ERROR — amount='INVALID' not numeric → routed to DLQ
[ERROR] ORD006: PARSE_ERROR — order_date='not-a-date' invalid → routed to DLQ
[WARN]  ORD007: ANOMALY — quantity=1000000 exceeds threshold → logged to DLQ
[INFO]  Valid records: 2 (ORD001, ORD008)
[INFO]  DLQ records: 6 (5 ERRORS + 1 WARNING)
[INFO]  Error rate: 75% — EXCEEDS threshold of 10%
[ALERT] Sending alert to data-team@company.com and #data-alerts
[INFO]  Writing 2 clean records to ORDERS_CLEAN
[INFO]  Pipeline completed with warnings. Status: PARTIAL_SUCCESS
```

---

### Step 4: Query the DLQ

```sql
-- View all DLQ records from this run
SELECT 
    DLQ_ID,
    SOURCE_ROW_DATA:order_id::VARCHAR   AS ORDER_ID,
    ERROR_CODE,
    ERROR_FIELD,
    ERROR_MESSAGE,
    ERROR_SEVERITY,
    IS_RESOLVED
FROM SALES_DB.STAGING.DLQ_ORDERS
WHERE PIPELINE_NAME = 'Orders_With_DLQ'
ORDER BY RECEIVED_AT DESC;
```

**DLQ Output:**

| DLQ_ID | ORDER_ID | ERROR_CODE    | ERROR_SEVERITY | IS_RESOLVED |
|--------|----------|---------------|----------------|-------------|
| 1      | ORD002   | NULL_REQUIRED | ERROR          | FALSE       |
| 2      | ORD003   | NEGATIVE_VALUE| ERROR          | FALSE       |
| 3      | ORD004   | NULL_REQUIRED | ERROR          | FALSE       |
| 4      | ORD005   | PARSE_ERROR   | ERROR          | FALSE       |
| 5      | ORD006   | PARSE_ERROR   | ERROR          | FALSE       |
| 6      | ORD007   | ANOMALY       | WARNING        | FALSE       |

---

### Step 5: Resolve DLQ Records

```sql
-- Fix ORD002: add missing product_id manually
INSERT INTO SALES_DB.PUBLIC.ORDERS_CLEAN
SELECT
    SOURCE_ROW_DATA:order_id::VARCHAR,
    SOURCE_ROW_DATA:customer_id::VARCHAR,
    'WM001',                           -- Corrected product_id
    SOURCE_ROW_DATA:quantity::NUMBER,
    SOURCE_ROW_DATA:amount::DECIMAL(12,2),
    TRY_TO_DATE(SOURCE_ROW_DATA:order_date::VARCHAR),
    SOURCE_ROW_DATA:status::VARCHAR,
    CURRENT_TIMESTAMP()
FROM SALES_DB.STAGING.DLQ_ORDERS
WHERE DLQ_ID = 1;

-- Mark as resolved
UPDATE SALES_DB.STAGING.DLQ_ORDERS
SET IS_RESOLVED = TRUE,
    RESOLVED_BY = 'MANUAL:data-engineer@company.com',
    RESOLVED_AT = CURRENT_TIMESTAMP()
WHERE DLQ_ID = 1;

-- Error rate summary
SELECT 
    PIPELINE_NAME,
    COUNT(*) AS total_dlq,
    COUNT(*) FILTER (WHERE ERROR_SEVERITY = 'ERROR')   AS errors,
    COUNT(*) FILTER (WHERE ERROR_SEVERITY = 'WARNING') AS warnings,
    COUNT(*) FILTER (WHERE IS_RESOLVED)                AS resolved,
    ROUND(COUNT(*) FILTER (WHERE IS_RESOLVED) * 100.0 / COUNT(*), 1) AS resolution_pct
FROM SALES_DB.STAGING.DLQ_ORDERS
GROUP BY PIPELINE_NAME;
```

---

## ✅ Success Criteria

- [ ] 2 valid records (ORD001, ORD008) written to `ORDERS_CLEAN`
- [ ] 6 invalid records routed to `DLQ_ORDERS` with correct error codes
- [ ] ORD007 marked as ANOMALY/WARNING (not blocked from processing)
- [ ] Alert triggered for 75% error rate exceeding 10% threshold
- [ ] Manual DLQ resolution updates `IS_RESOLVED` and inserts corrected record

---

*Part of the Metillion + Snowflake Zero to Hero Series*
