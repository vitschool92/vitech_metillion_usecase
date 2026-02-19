# Use Case 2.2 — Snowflake Dynamic Tables Integration

**Level:** 🔵 Intermediate (Transformations & Orchestration)  
**Category:** Automated Refresh  
**Estimated Time:** 2–3 hours

---

## 📋 Overview

Snowflake Dynamic Tables automatically refresh their contents when upstream data changes — eliminating the need for manual scheduling of transformation jobs. Metillion can trigger, monitor, and orchestrate Dynamic Tables as part of a larger pipeline.

---

## 🎯 Objective

Create Snowflake Dynamic Tables that automatically maintain aggregated sales summaries, and integrate them into a Metillion-orchestrated pipeline.

---

## 🏗️ Architecture

```
[ RAW Source Data ] → [ Metillion: Load to Staging ]
                              │
                              ▼
                    [ Snowflake Dynamic Table ]
                    (auto-refreshes when staging changes)
                              │
                              ▼
                    [ BI Dashboard / Reports ]
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Base Staging Table

```sql
CREATE OR REPLACE TABLE SALES_DB.STAGING.SALES_EVENTS (
    EVENT_ID        VARCHAR(50),
    CUSTOMER_ID     VARCHAR(50),
    PRODUCT_ID      VARCHAR(50),
    STORE_ID        VARCHAR(20),
    QUANTITY        NUMBER,
    UNIT_PRICE      DECIMAL(10,2),
    DISCOUNT_PCT    DECIMAL(5,2),
    EVENT_TIMESTAMP TIMESTAMP_NTZ,
    REGION          VARCHAR(50)
);

-- Insert sample data
INSERT INTO SALES_DB.STAGING.SALES_EVENTS VALUES
    ('E001', 'C001', 'LP001', 'S01', 2, 1200.00, 5.0, '2024-01-15 09:00:00', 'Northeast'),
    ('E002', 'C002', 'WM001', 'S02', 5, 45.50, 0.0, '2024-01-15 10:00:00', 'West'),
    ('E003', 'C003', 'KY001', 'S01', 1, 129.99, 10.0, '2024-01-15 11:00:00', 'Northeast'),
    ('E004', 'C004', 'MN001', 'S03', 1, 450.00, 0.0, '2024-01-15 12:00:00', 'Midwest'),
    ('E005', 'C005', 'LP001', 'S04', 1, 1200.00, 15.0, '2024-01-15 13:00:00', 'South'),
    ('E006', 'C001', 'SS001', 'S01', 3, 110.00, 0.0, '2024-01-15 14:00:00', 'Northeast'),
    ('E007', 'C002', 'TB001', 'S02', 6, 35.00, 5.0, '2024-01-15 15:00:00', 'West'),
    ('E008', 'C003', 'HD001', 'S03', 2, 89.99, 0.0, '2024-01-15 16:00:00', 'Midwest');
```

---

### Step 2: Create Dynamic Tables

```sql
-- Dynamic Table 1: Product-level daily aggregation
CREATE OR REPLACE DYNAMIC TABLE SALES_DB.ANALYTICS.DT_PRODUCT_DAILY_SALES
    TARGET_LAG = '10 minutes'          -- Refresh at most every 10 minutes
    WAREHOUSE = COMPUTE_WH
AS
SELECT
    DATE(EVENT_TIMESTAMP)                                   AS SALE_DATE,
    PRODUCT_ID,
    COUNT(DISTINCT CUSTOMER_ID)                             AS UNIQUE_CUSTOMERS,
    SUM(QUANTITY)                                           AS UNITS_SOLD,
    SUM(QUANTITY * UNIT_PRICE)                              AS GROSS_REVENUE,
    SUM(QUANTITY * UNIT_PRICE * (1 - DISCOUNT_PCT/100))     AS NET_REVENUE,
    ROUND(AVG(DISCOUNT_PCT), 2)                             AS AVG_DISCOUNT_PCT
FROM SALES_DB.STAGING.SALES_EVENTS
GROUP BY DATE(EVENT_TIMESTAMP), PRODUCT_ID;

-- Dynamic Table 2: Regional hourly aggregation (more frequent refresh)
CREATE OR REPLACE DYNAMIC TABLE SALES_DB.ANALYTICS.DT_REGION_HOURLY_SALES
    TARGET_LAG = '5 minutes'
    WAREHOUSE = COMPUTE_WH
AS
SELECT
    DATE_TRUNC('hour', EVENT_TIMESTAMP)                     AS HOUR_BUCKET,
    REGION,
    STORE_ID,
    COUNT(DISTINCT EVENT_ID)                                AS TRANSACTIONS,
    SUM(QUANTITY * UNIT_PRICE * (1 - DISCOUNT_PCT/100))     AS NET_REVENUE,
    AVG(QUANTITY * UNIT_PRICE * (1 - DISCOUNT_PCT/100))     AS AVG_TRANSACTION_VALUE
FROM SALES_DB.STAGING.SALES_EVENTS
GROUP BY DATE_TRUNC('hour', EVENT_TIMESTAMP), REGION, STORE_ID;

-- Dynamic Table 3: Customer 30-day rolling summary
CREATE OR REPLACE DYNAMIC TABLE SALES_DB.ANALYTICS.DT_CUSTOMER_30DAY_SUMMARY
    TARGET_LAG = '1 hour'
    WAREHOUSE = COMPUTE_WH
AS
SELECT
    CUSTOMER_ID,
    COUNT(DISTINCT EVENT_ID)                                AS ORDERS_LAST_30D,
    SUM(QUANTITY * UNIT_PRICE * (1 - DISCOUNT_PCT/100))     AS SPEND_LAST_30D,
    MAX(EVENT_TIMESTAMP)                                    AS LAST_PURCHASE_TS,
    DATEDIFF('day', MAX(EVENT_TIMESTAMP), CURRENT_TIMESTAMP()) AS DAYS_SINCE_PURCHASE
FROM SALES_DB.STAGING.SALES_EVENTS
WHERE EVENT_TIMESTAMP >= DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY CUSTOMER_ID;
```

---

### Step 3: Monitor Dynamic Table Refresh Status

```sql
-- Check refresh history
SELECT 
    NAME,
    STATE,
    TARGET_LAG,
    LAST_COMPLETED_DEPENDENCY_ANALYSIS,
    LAST_SUCCESSFULLY_REFRESHED_AT,
    DATA_TIMESTAMP
FROM INFORMATION_SCHEMA.DYNAMIC_TABLES
WHERE SCHEMA_NAME = 'ANALYTICS'
ORDER BY LAST_SUCCESSFULLY_REFRESHED_AT DESC;

-- Check if tables are current
SELECT 
    NAME,
    DATEDIFF('minute', LAST_SUCCESSFULLY_REFRESHED_AT, CURRENT_TIMESTAMP()) AS MINUTES_SINCE_REFRESH,
    STATE
FROM INFORMATION_SCHEMA.DYNAMIC_TABLES
WHERE STATE != 'SUSPENDED';
```

---

### Step 4: Metillion Integration — Load + Monitor

```yaml
pipeline:
  name: "Load_and_Monitor_Dynamic_Tables"

source:
  type: rest_api
  base_url: "https://api.sales.example.com"
  endpoint: "/events"

destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: STAGING
  table: SALES_EVENTS
  write_mode: append

# After loading, check Dynamic Tables have refreshed
post_load_actions:
  - type: execute_snowflake_sql
    connection: "Snowflake_SALES_DB"
    sql: |
      -- Force immediate refresh if needed
      ALTER DYNAMIC TABLE SALES_DB.ANALYTICS.DT_PRODUCT_DAILY_SALES REFRESH;
  
  - type: wait_for_condition
    check_interval_seconds: 30
    timeout_seconds: 300
    condition_sql: |
      SELECT COUNT(*) FROM INFORMATION_SCHEMA.DYNAMIC_TABLES
      WHERE SCHEMA_NAME = 'ANALYTICS'
        AND DATEDIFF('minute', LAST_SUCCESSFULLY_REFRESHED_AT, CURRENT_TIMESTAMP()) <= 15
        AND STATE = 'RUNNING'
    expected_result: 3    # All 3 dynamic tables refreshed recently
```

---

### Step 5: Query Dynamic Tables

```sql
-- Product sales summary (auto-refreshed)
SELECT * FROM SALES_DB.ANALYTICS.DT_PRODUCT_DAILY_SALES
WHERE SALE_DATE = CURRENT_DATE()
ORDER BY NET_REVENUE DESC;
```

**Expected Output:**

| SALE_DATE  | PRODUCT_ID | UNIQUE_CUSTOMERS | UNITS_SOLD | GROSS_REVENUE | NET_REVENUE |
|------------|------------|------------------|------------|---------------|-------------|
| 2024-01-15 | LP001      | 2                | 3          | 3600.00       | 3390.00     |
| 2024-01-15 | MN001      | 1                | 1          | 450.00        | 450.00      |
| 2024-01-15 | SS001      | 1                | 3          | 330.00        | 330.00      |

```sql
-- Real-time regional performance
SELECT 
    HOUR_BUCKET,
    REGION,
    TRANSACTIONS,
    NET_REVENUE
FROM SALES_DB.ANALYTICS.DT_REGION_HOURLY_SALES
WHERE HOUR_BUCKET >= DATEADD('hour', -4, CURRENT_TIMESTAMP())
ORDER BY HOUR_BUCKET DESC, NET_REVENUE DESC;
```

---

### Step 6: Suspend/Resume Dynamic Tables (Cost Management)

```sql
-- Suspend during off-hours (Metillion can automate this)
ALTER DYNAMIC TABLE SALES_DB.ANALYTICS.DT_REGION_HOURLY_SALES SUSPEND;

-- Resume during business hours
ALTER DYNAMIC TABLE SALES_DB.ANALYTICS.DT_REGION_HOURLY_SALES RESUME;
```

```yaml
# Metillion scheduled actions for cost control
scheduled_actions:
  - name: "Suspend after-hours dynamic tables"
    cron: "0 22 * * 1-5"    # 10 PM weekdays
    action:
      type: execute_snowflake_sql
      sql: "ALTER DYNAMIC TABLE SALES_DB.ANALYTICS.DT_REGION_HOURLY_SALES SUSPEND;"
  
  - name: "Resume business hours"
    cron: "0 6 * * 1-5"     # 6 AM weekdays
    action:
      type: execute_snowflake_sql
      sql: "ALTER DYNAMIC TABLE SALES_DB.ANALYTICS.DT_REGION_HOURLY_SALES RESUME;"
```

---

## ✅ Success Criteria

- [ ] All 3 Dynamic Tables created successfully
- [ ] Tables refresh automatically when new data lands in staging
- [ ] `TARGET_LAG` respected within acceptable range
- [ ] Metillion post-load action triggers refresh
- [ ] Suspended/resumed correctly by Metillion scheduler

---

*Part of the Metillion + Snowflake Zero to Hero Series*
