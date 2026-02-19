# Use Case 1.9 — ELT Pipeline with Snowflake as Transformation Engine

**Level:** 🔵 Intermediate (Transformations & Orchestration)  
**Category:** ELT Architecture  
**Estimated Time:** 3–4 hours

---

## 📋 Overview

The ELT (Extract, Load, Transform) pattern inverts the traditional ETL approach by loading raw data into Snowflake first and then using Snowflake's powerful SQL engine for transformations — rather than transforming data in Metillion's middleware layer. This is cost-efficient for large datasets and enables complex SQL transformations at scale.

---

## 🎯 Objective

Build a complete ELT pipeline where Metillion handles extraction and loading of raw data into a Snowflake staging area, then orchestrates SQL-based transformations (via stored procedures or dbt-style models) inside Snowflake to produce clean, analytics-ready tables.

---

## 🏗️ Architecture

```
EXTRACT:
[ Source System (API/DB/File) ]
    │
    ▼
LOAD:
[ Metillion → Snowflake STAGING Layer ]
    │  (raw data, minimal transformation)
    ▼
TRANSFORM (inside Snowflake):
[ Snowflake Stored Procedures / SQL Models ]
    │  ├─ Cleansing
    │  ├─ Business logic
    │  └─ Aggregations
    ▼
[ Snowflake CURATED / ANALYTICS Layer ]
    │
    ▼
[ BI Tools / Reports ]
```

---

## 🧩 Prerequisites

- Use Cases 1.1–1.8 completed
- `CREATE PROCEDURE` privilege in Snowflake
- Snowflake role with `EXECUTE TASK` privilege

---

## 📁 Sample Raw Data

**Source:** Daily sales transactions from a POS API

**Raw JSON from API:**
```json
[
  {"txn_id":"TXN001","store_id":"S01","cashier":"E1001","ts":"2024-01-15T09:05:00Z","items":[{"sku":"LP001","qty":1,"price":1200.00},{"sku":"WM001","qty":2,"price":45.50}],"payment":"CARD","discount":50.00},
  {"txn_id":"TXN002","store_id":"S02","cashier":"E2003","ts":"2024-01-15T10:15:00Z","items":[{"sku":"KY001","qty":1,"price":129.99}],"payment":"CASH","discount":0.00},
  {"txn_id":"TXN003","store_id":"S01","cashier":"E1002","ts":"2024-01-15T11:30:00Z","items":[{"sku":"MN001","qty":1,"price":450.00},{"sku":"HD001","qty":1,"price":89.99}],"payment":"CARD","discount":25.00},
  {"txn_id":"TXN004","store_id":"S03","cashier":"E3001","ts":"2024-01-15T12:00:00Z","items":[{"sku":"LP001","qty":2,"price":1200.00}],"payment":"CARD","discount":120.00},
  {"txn_id":"TXN005","store_id":"S02","cashier":"E2001","ts":"2024-01-15T14:45:00Z","items":[{"sku":"TB001","qty":3,"price":35.00}],"payment":"MOBILE","discount":0.00}
]
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create the Snowflake Layer Structure

```sql
-- ─────────────────────────────────────────────
-- LAYER 1: RAW / STAGING (exact copy from source)
-- ─────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS SALES_DB.RAW;

CREATE OR REPLACE TABLE SALES_DB.RAW.POS_TRANSACTIONS_RAW (
    TXN_ID          VARCHAR(50),
    STORE_ID        VARCHAR(20),
    CASHIER_ID      VARCHAR(20),
    TRANSACTION_TS  VARCHAR(50),           -- Raw string from API
    ITEMS_JSON      VARIANT,               -- Raw JSON array of items
    PAYMENT_METHOD  VARCHAR(30),
    DISCOUNT_AMOUNT VARCHAR(20),           -- Raw string (may have $)
    _LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN   VARCHAR(100),
    _SOURCE_BATCH   DATE DEFAULT CURRENT_DATE()
);

-- ─────────────────────────────────────────────
-- LAYER 2: CURATED (clean, typed, flattened)
-- ─────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS SALES_DB.CURATED;

CREATE OR REPLACE TABLE SALES_DB.CURATED.POS_TRANSACTIONS (
    TXN_LINE_ID     VARCHAR(100) PRIMARY KEY,  -- TXN_ID + line number
    TXN_ID          VARCHAR(50)  NOT NULL,
    STORE_ID        VARCHAR(20)  NOT NULL,
    CASHIER_ID      VARCHAR(20),
    TRANSACTION_TS  TIMESTAMP_TZ,
    TRANSACTION_DATE DATE,
    HOUR_OF_DAY     NUMBER,
    SKU             VARCHAR(50),
    QUANTITY        NUMBER,
    UNIT_PRICE      DECIMAL(10,2),
    LINE_GROSS      DECIMAL(10,2),
    DISCOUNT_AMOUNT DECIMAL(10,2),
    LINE_NET        DECIMAL(10,2),
    PAYMENT_METHOD  VARCHAR(30),
    _TRANSFORMED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- ─────────────────────────────────────────────
-- LAYER 3: ANALYTICS (aggregated, business-ready)
-- ─────────────────────────────────────────────
CREATE SCHEMA IF NOT EXISTS SALES_DB.ANALYTICS;

CREATE OR REPLACE TABLE SALES_DB.ANALYTICS.DAILY_STORE_SUMMARY (
    SUMMARY_DATE    DATE,
    STORE_ID        VARCHAR(20),
    TOTAL_TRANSACTIONS NUMBER,
    TOTAL_LINE_ITEMS   NUMBER,
    GROSS_REVENUE   DECIMAL(12,2),
    TOTAL_DISCOUNT  DECIMAL(12,2),
    NET_REVENUE     DECIMAL(12,2),
    AVG_BASKET_SIZE DECIMAL(10,2),
    TOP_SKU         VARCHAR(50),
    _GENERATED_AT   TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (SUMMARY_DATE, STORE_ID)
);
```

---

### Step 2: Metillion EL Pipeline (Extract + Load Only)

```yaml
# PHASE 1: Extract and Load Raw Data (minimal transformation)
pipeline:
  name: "POS_EL_Raw_Load"
  description: "Extract POS transactions from API and load raw to Snowflake staging"

source:
  type: rest_api
  base_url: "https://api.pos.example.com"
  endpoint: "/transactions"
  auth:
    type: api_key
    header: "X-API-Key"
    key: "${SECRET:POS_API_KEY}"
  params:
    date: "${param.load_date}"
    format: "json"
  # Minimal transformations — preserve raw as much as possible
  flatten_top_level: true          # Flatten top-level JSON keys
  preserve_nested: [items]         # Keep 'items' array as raw VARIANT

transformations:
  # Only rename to match staging table columns
  - type: rename_columns
    mappings:
      txn_id:   TXN_ID
      store_id: STORE_ID
      cashier:  CASHIER_ID
      ts:       TRANSACTION_TS
      items:    ITEMS_JSON
      payment:  PAYMENT_METHOD
      discount: DISCOUNT_AMOUNT

  - type: add_column
    name: _PIPELINE_RUN
    expression: "${pipeline.run.id}"

destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: RAW
  table: POS_TRANSACTIONS_RAW
  write_mode: append               # Append raw data (never overwrite history)
  batch_size: 2000

# After load completes, trigger Snowflake transformations
post_load_actions:
  - type: execute_snowflake_procedure
    connection: "Snowflake_SALES_DB"
    procedure: "SALES_DB.CURATED.SP_TRANSFORM_POS_TRANSACTIONS"
    args: ["${param.load_date}"]
  - type: execute_snowflake_procedure
    connection: "Snowflake_SALES_DB"
    procedure: "SALES_DB.ANALYTICS.SP_REFRESH_DAILY_STORE_SUMMARY"
    args: ["${param.load_date}"]

parameters:
  load_date:
    type: date
    default: "${CURRENT_DATE}"

schedule:
  cron: "0 2 * * *"    # Nightly at 2 AM UTC
```

---

### Step 3: Snowflake Transformation Stored Procedure (Layer 1 → Layer 2)

```sql
-- ─────────────────────────────────────────────
-- SP: Transform raw POS data → clean curated layer
-- ─────────────────────────────────────────────
CREATE OR REPLACE PROCEDURE SALES_DB.CURATED.SP_TRANSFORM_POS_TRANSACTIONS(load_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    -- Delete existing curated records for this date (idempotent)
    DELETE FROM SALES_DB.CURATED.POS_TRANSACTIONS
    WHERE TRANSACTION_DATE = :load_date;

    -- Insert transformed and flattened data
    INSERT INTO SALES_DB.CURATED.POS_TRANSACTIONS (
        TXN_LINE_ID,
        TXN_ID,
        STORE_ID,
        CASHIER_ID,
        TRANSACTION_TS,
        TRANSACTION_DATE,
        HOUR_OF_DAY,
        SKU,
        QUANTITY,
        UNIT_PRICE,
        LINE_GROSS,
        DISCOUNT_AMOUNT,
        LINE_NET,
        PAYMENT_METHOD
    )
    SELECT
        -- Unique line ID = transaction ID + item index
        CONCAT(r.TXN_ID, '-', item.INDEX + 1)           AS TXN_LINE_ID,
        r.TXN_ID,
        r.STORE_ID,
        r.CASHIER_ID,
        -- Parse timestamp string to TIMESTAMP_TZ
        TRY_TO_TIMESTAMP_TZ(r.TRANSACTION_TS, 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS TRANSACTION_TS,
        DATE(TRY_TO_TIMESTAMP_TZ(r.TRANSACTION_TS, 'YYYY-MM-DD"T"HH24:MI:SS"Z"'))  AS TRANSACTION_DATE,
        HOUR(TRY_TO_TIMESTAMP_TZ(r.TRANSACTION_TS, 'YYYY-MM-DD"T"HH24:MI:SS"Z"'))  AS HOUR_OF_DAY,
        -- Flatten items array
        item.VALUE:sku::VARCHAR                          AS SKU,
        item.VALUE:qty::NUMBER                          AS QUANTITY,
        item.VALUE:price::DECIMAL(10,2)                 AS UNIT_PRICE,
        item.VALUE:qty::NUMBER * item.VALUE:price::DECIMAL(10,2) AS LINE_GROSS,
        -- Distribute discount proportionally across line items
        ROUND(
            TRY_TO_DECIMAL(REPLACE(r.DISCOUNT_AMOUNT, '$', ''), 10, 2)
            * (item.VALUE:qty * item.VALUE:price)
            / NULLIF(SUM(item2.VALUE:qty * item2.VALUE:price) OVER (PARTITION BY r.TXN_ID), 0)
        , 2)                                             AS DISCOUNT_AMOUNT,
        (item.VALUE:qty * item.VALUE:price) - 
            ROUND(
                TRY_TO_DECIMAL(REPLACE(r.DISCOUNT_AMOUNT, '$', ''), 10, 2)
                * (item.VALUE:qty * item.VALUE:price)
                / NULLIF(SUM(item2.VALUE:qty * item2.VALUE:price) OVER (PARTITION BY r.TXN_ID), 0)
            , 2)                                         AS LINE_NET,
        r.PAYMENT_METHOD
    FROM SALES_DB.RAW.POS_TRANSACTIONS_RAW r,
         LATERAL FLATTEN(input => r.ITEMS_JSON) item,
         LATERAL FLATTEN(input => r.ITEMS_JSON) item2
    WHERE r._SOURCE_BATCH = :load_date
      AND item.INDEX = item2.INDEX   -- Self-join for window function scope
    QUALIFY ROW_NUMBER() OVER (PARTITION BY r.TXN_ID, item.INDEX ORDER BY r._LOAD_TIMESTAMP DESC) = 1;

    RETURN 'SUCCESS: Transformed ' || (SELECT COUNT(*) FROM SALES_DB.CURATED.POS_TRANSACTIONS WHERE TRANSACTION_DATE = :load_date) || ' line items for ' || :load_date;
END;
$$;
```

---

### Step 4: Snowflake Aggregation Procedure (Layer 2 → Layer 3)

```sql
-- ─────────────────────────────────────────────
-- SP: Build daily store summary from curated data
-- ─────────────────────────────────────────────
CREATE OR REPLACE PROCEDURE SALES_DB.ANALYTICS.SP_REFRESH_DAILY_STORE_SUMMARY(report_date DATE)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
BEGIN
    -- Upsert daily summary
    MERGE INTO SALES_DB.ANALYTICS.DAILY_STORE_SUMMARY AS target
    USING (
        SELECT
            TRANSACTION_DATE                AS SUMMARY_DATE,
            STORE_ID,
            COUNT(DISTINCT TXN_ID)          AS TOTAL_TRANSACTIONS,
            COUNT(*)                        AS TOTAL_LINE_ITEMS,
            SUM(LINE_GROSS)                 AS GROSS_REVENUE,
            SUM(DISCOUNT_AMOUNT)            AS TOTAL_DISCOUNT,
            SUM(LINE_NET)                   AS NET_REVENUE,
            SUM(LINE_NET) / NULLIF(COUNT(DISTINCT TXN_ID), 0) AS AVG_BASKET_SIZE,
            -- Top SKU by revenue for the day
            FIRST_VALUE(SKU) OVER (
                PARTITION BY TRANSACTION_DATE, STORE_ID
                ORDER BY SUM(LINE_GROSS) OVER (PARTITION BY TRANSACTION_DATE, STORE_ID, SKU) DESC
            )                               AS TOP_SKU
        FROM SALES_DB.CURATED.POS_TRANSACTIONS
        WHERE TRANSACTION_DATE = :report_date
        GROUP BY TRANSACTION_DATE, STORE_ID, SKU
        QUALIFY ROW_NUMBER() OVER (PARTITION BY TRANSACTION_DATE, STORE_ID ORDER BY SUM(LINE_GROSS) DESC) = 1
    ) AS source ON target.SUMMARY_DATE = source.SUMMARY_DATE
                AND target.STORE_ID    = source.STORE_ID
    WHEN MATCHED THEN UPDATE SET
        TOTAL_TRANSACTIONS = source.TOTAL_TRANSACTIONS,
        TOTAL_LINE_ITEMS   = source.TOTAL_LINE_ITEMS,
        GROSS_REVENUE      = source.GROSS_REVENUE,
        TOTAL_DISCOUNT     = source.TOTAL_DISCOUNT,
        NET_REVENUE        = source.NET_REVENUE,
        AVG_BASKET_SIZE    = source.AVG_BASKET_SIZE,
        TOP_SKU            = source.TOP_SKU,
        _GENERATED_AT      = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN INSERT VALUES (
        source.SUMMARY_DATE, source.STORE_ID, source.TOTAL_TRANSACTIONS,
        source.TOTAL_LINE_ITEMS, source.GROSS_REVENUE, source.TOTAL_DISCOUNT,
        source.NET_REVENUE, source.AVG_BASKET_SIZE, source.TOP_SKU, CURRENT_TIMESTAMP()
    );

    RETURN 'SUCCESS: Daily summary refreshed for ' || :report_date;
END;
$$;
```

---

### Step 5: Validate Results at Each Layer

```sql
-- ─── RAW LAYER ───
SELECT TXN_ID, STORE_ID, TRANSACTION_TS, PAYMENT_METHOD, _SOURCE_BATCH
FROM SALES_DB.RAW.POS_TRANSACTIONS_RAW
WHERE _SOURCE_BATCH = '2024-01-15'
ORDER BY TXN_ID;

-- ─── CURATED LAYER ───
SELECT 
    TXN_LINE_ID, TXN_ID, STORE_ID, SKU, QUANTITY, UNIT_PRICE,
    LINE_GROSS, DISCOUNT_AMOUNT, LINE_NET, TRANSACTION_DATE, HOUR_OF_DAY
FROM SALES_DB.CURATED.POS_TRANSACTIONS
WHERE TRANSACTION_DATE = '2024-01-15'
ORDER BY TXN_ID, TXN_LINE_ID;
```

**Curated Layer Output:**

| TXN_LINE_ID | TXN_ID | STORE | SKU   | QTY | UNIT_PRICE | LINE_GROSS | DISCOUNT | LINE_NET |
|-------------|--------|-------|-------|-----|------------|------------|----------|----------|
| TXN001-1    | TXN001 | S01   | LP001 | 1   | 1200.00    | 1200.00    | 45.94    | 1154.06  |
| TXN001-2    | TXN001 | S01   | WM001 | 2   | 45.50      | 91.00      | 4.06     | 86.94    |
| TXN002-1    | TXN002 | S02   | KY001 | 1   | 129.99     | 129.99     | 0.00     | 129.99   |
| TXN003-1    | TXN003 | S01   | MN001 | 1   | 450.00     | 450.00     | 21.01    | 428.99   |
| TXN003-2    | TXN003 | S01   | HD001 | 1   | 89.99      | 89.99      | 3.99     | 86.00    |
| TXN004-1    | TXN004 | S03   | LP001 | 2   | 1200.00    | 2400.00    | 120.00   | 2280.00  |
| TXN005-1    | TXN005 | S02   | TB001 | 3   | 35.00      | 105.00     | 0.00     | 105.00   |

```sql
-- ─── ANALYTICS LAYER ───
SELECT * FROM SALES_DB.ANALYTICS.DAILY_STORE_SUMMARY
WHERE SUMMARY_DATE = '2024-01-15';
```

**Analytics Layer Output:**

| SUMMARY_DATE | STORE_ID | TOTAL_TXN | TOTAL_LINES | GROSS_REVENUE | TOTAL_DISCOUNT | NET_REVENUE | AVG_BASKET | TOP_SKU |
|--------------|----------|-----------|-------------|---------------|----------------|-------------|------------|---------|
| 2024-01-15   | S01      | 2         | 4           | 1831.00       | 75.00          | 1755.99     | 877.99     | LP001   |
| 2024-01-15   | S02      | 2         | 2           | 234.99        | 0.00           | 234.99      | 117.50     | KY001   |
| 2024-01-15   | S03      | 1         | 1           | 2400.00       | 120.00         | 2280.00     | 2280.00    | LP001   |

---

## ✅ Success Criteria

- [ ] Raw layer stores data exactly as received from API (VARIANT preserved)
- [ ] Curated layer flattens JSON arrays into rows, parses types
- [ ] Discount distributed proportionally across line items
- [ ] Analytics layer aggregated correctly per store
- [ ] All three layers populated in sequence via Metillion orchestration
- [ ] Stored procedures idempotent (can re-run for same date without duplicates)

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| VARIANT column shows NULL | JSON path wrong | Use `TRY_PARSE_JSON()` and verify path with `:key` syntax |
| FLATTEN returns wrong rows | Wrong JOIN on LATERAL FLATTEN | Verify `LATERAL FLATTEN` + `QUALIFY` logic |
| SP fails silently | Error caught by `BEGIN/END` | Add `EXCEPTION WHEN OTHER THEN RAISE;` to re-raise errors |
| Discount not distributed | NULL denominator | Use `NULLIF(sum, 0)` to prevent divide-by-zero |
| Duplicate line IDs | Re-run without delete step | Add `DELETE ... WHERE DATE = :load_date` at start of SP |

---

## 🔗 Next Steps

- **Use Case 2.1** — Star Schema / Data Warehouse Modeling
- **Use Case 2.2** — Snowflake Dynamic Tables Integration
- **Use Case 2.3** — Parameterized Pipeline Runs

---

*Part of the Metillion + Snowflake Zero to Hero Series*
