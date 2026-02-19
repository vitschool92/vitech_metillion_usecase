# Use Case 1.8 — Multi-Source Fan-In to Snowflake

**Level:** 🟡 Beginner (Building Pipelines)  
**Category:** Data Consolidation  
**Estimated Time:** 3–4 hours

---

## 📋 Overview

Real-world organizations have data spread across multiple systems — a CRM, an ERP, an e-commerce platform, and flat files. This use case demonstrates how to consolidate data from multiple heterogeneous sources into a single unified Snowflake table using Metillion's fan-in pipeline pattern.

---

## 🎯 Objective

Aggregate customer order data from three different source systems (MySQL database, REST API, CSV file) into one unified `UNIFIED_ORDERS` table in Snowflake, with a consistent schema and source tracking.

---

## 🏗️ Architecture

```
[ MySQL Orders DB ]──────────────────┐
                                     │
[ REST API (Shopify Orders) ]────────┼──→ [ Metillion Fan-In Orchestrator ]
                                     │         │ (normalize + merge schemas)
[ CSV File (Legacy Export) ]─────────┘         │
                                               ▼
                                   [ Snowflake UNIFIED_ORDERS ]
```

---

## 🧩 Prerequisites

- Use Cases 1.1–1.7 completed
- Three source connections defined in Metillion
- Write access to target Snowflake table

---

## 📁 Sample Source Data

### Source 1 — MySQL Database Table: `mysql_orders`

```sql
-- MySQL table structure and sample data
/*
| order_id | cust_id | product_sku | qty | price  | tax   | status    | created_at          |
|----------|---------|-------------|-----|--------|-------|-----------|---------------------|
| M-1001   | MC001   | SKU-LP-001  | 2   | 1200.00| 96.00 | shipped   | 2024-01-05 10:00:00 |
| M-1002   | MC002   | SKU-WM-001  | 5   | 45.50  | 3.64  | pending   | 2024-01-06 11:30:00 |
| M-1003   | MC003   | SKU-HB-001  | 1   | 89.99  | 7.20  | delivered | 2024-01-07 09:00:00 |
| M-1004   | MC004   | SKU-KY-001  | 3   | 129.99 | 10.40 | cancelled | 2024-01-08 14:00:00 |
*/
```

### Source 2 — Shopify REST API Response

```json
{
  "orders": [
    {
      "shopify_id": "SH-5001",
      "customer": { "id": "SC001", "email": "alice@shop.com" },
      "line_items": [
        { "sku": "SHOP-LP-01", "quantity": 1, "unit_price": 1250.00 }
      ],
      "total_tax": 100.00,
      "financial_status": "paid",
      "fulfillment_status": "fulfilled",
      "created_at": "2024-01-10T08:00:00Z"
    },
    {
      "shopify_id": "SH-5002",
      "customer": { "id": "SC002", "email": "bob@shop.com" },
      "line_items": [
        { "sku": "SHOP-MN-01", "quantity": 1, "unit_price": 450.00 }
      ],
      "total_tax": 36.00,
      "financial_status": "pending",
      "fulfillment_status": null,
      "created_at": "2024-01-11T12:30:00Z"
    }
  ]
}
```

### Source 3 — Legacy CSV Export

```csv
legacy_order_ref,customer_ref,item_code,units,unit_cost,gst,order_status,date
LGC-9001,LC001,ITM-LAPT,1,1100.00,88.00,COMPLETE,05/01/2024
LGC-9002,LC002,ITM-KEYB,2,129.99,10.40,COMPLETE,07/01/2024
LGC-9003,LC003,ITM-MOUS,4,45.50,3.64,PENDING,09/01/2024
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Unified Snowflake Target Table

```sql
-- Unified schema that accommodates all three sources
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.UNIFIED_ORDERS (
    -- Unified key (MD5 of source + source_order_id)
    UNIFIED_ORDER_ID    VARCHAR(50)  PRIMARY KEY,
    -- Source tracking
    SOURCE_SYSTEM       VARCHAR(50)  NOT NULL,    -- MYSQL | SHOPIFY | LEGACY_CSV
    SOURCE_ORDER_ID     VARCHAR(100) NOT NULL,
    -- Normalized order fields
    CUSTOMER_REF        VARCHAR(100),
    PRODUCT_SKU         VARCHAR(100),
    QUANTITY            NUMBER,
    UNIT_PRICE          DECIMAL(12,2),
    TAX_AMOUNT          DECIMAL(10,2),
    GROSS_AMOUNT        DECIMAL(12,2),            -- qty * unit_price
    NET_AMOUNT          DECIMAL(12,2),            -- gross + tax
    ORDER_STATUS        VARCHAR(30),              -- Normalized: PENDING|COMPLETED|CANCELLED|SHIPPED
    ORDER_DATE          DATE,
    ORDER_TIMESTAMP     TIMESTAMP_NTZ,
    -- Metadata
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _PIPELINE_RUN_ID    VARCHAR(100)
);

-- Source system status tracking
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.FAN_IN_RUN_STATUS (
    RUN_ID          VARCHAR(100),
    SOURCE_SYSTEM   VARCHAR(50),
    RECORDS_READ    NUMBER,
    RECORDS_WRITTEN NUMBER,
    RECORDS_FAILED  NUMBER,
    STATUS          VARCHAR(20),
    START_TIME      TIMESTAMP_NTZ,
    END_TIME        TIMESTAMP_NTZ
);
```

---

### Step 2: Define Status Normalization Mapping

Different sources use different status values. Create a universal mapping:

```sql
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.STATUS_MAPPING (
    SOURCE_SYSTEM   VARCHAR(50),
    RAW_STATUS      VARCHAR(50),
    UNIFIED_STATUS  VARCHAR(30)
);

INSERT INTO SALES_DB.PUBLIC.STATUS_MAPPING VALUES
-- MySQL statuses
('MYSQL', 'shipped',   'SHIPPED'),
('MYSQL', 'pending',   'PENDING'),
('MYSQL', 'delivered', 'COMPLETED'),
('MYSQL', 'cancelled', 'CANCELLED'),
-- Shopify statuses
('SHOPIFY', 'paid',      'COMPLETED'),
('SHOPIFY', 'pending',   'PENDING'),
('SHOPIFY', 'refunded',  'CANCELLED'),
('SHOPIFY', 'fulfilled', 'SHIPPED'),
-- Legacy CSV statuses
('LEGACY_CSV', 'COMPLETE', 'COMPLETED'),
('LEGACY_CSV', 'PENDING',  'PENDING'),
('LEGACY_CSV', 'CANCEL',   'CANCELLED');
```

---

### Step 3: Define Metillion Fan-In Pipeline

```yaml
pipeline:
  name: "Multi_Source_Orders_Fan_In"
  description: "Consolidate orders from MySQL, Shopify, and Legacy CSV into Snowflake"
  type: fan_in     # Metillion fan-in pipeline type

run_id: "${pipeline.run.id}"

# ─────────── SOURCE 1: MySQL ───────────
sources:
  - id: mysql_source
    type: jdbc
    driver: mysql
    connection_url: "${SECRET:MYSQL_URL}"
    query: |
      SELECT
        CONCAT('MYSQL-', order_id)   AS source_order_id,
        'MYSQL'                      AS source_system,
        cust_id                      AS customer_ref,
        product_sku,
        qty                          AS quantity,
        price                        AS unit_price,
        tax                          AS tax_amount,
        status                       AS raw_status,
        created_at                   AS order_timestamp
      FROM mysql_orders
      WHERE created_at >= '${param.start_date}'
        AND created_at <  '${param.end_date}'
    schema_mapping:
      source_order_id: SOURCE_ORDER_ID
      source_system:   SOURCE_SYSTEM
      customer_ref:    CUSTOMER_REF
      product_sku:     PRODUCT_SKU
      quantity:        QUANTITY
      unit_price:      UNIT_PRICE
      tax_amount:      TAX_AMOUNT
      raw_status:      RAW_STATUS
      order_timestamp: ORDER_TIMESTAMP

  # ─────────── SOURCE 2: Shopify REST API ───────────
  - id: shopify_source
    type: rest_api
    base_url: "https://mystore.myshopify.com/admin/api/2024-01"
    endpoint: "/orders.json"
    auth:
      type: api_key
      header: "X-Shopify-Access-Token"
      key: "${SECRET:SHOPIFY_TOKEN}"
    pagination:
      type: cursor
      cursor_param: "page_info"
      data_path: "orders"
    params:
      created_at_min: "${param.start_date}"
      created_at_max: "${param.end_date}"
      limit: 250
    # Flatten nested JSON
    flattening:
      - source: "shopify_id"
        target: SOURCE_ORDER_ID
        prefix: "SH-"
      - source: "customer.id"
        target: CUSTOMER_REF
      - source: "line_items[0].sku"
        target: PRODUCT_SKU
      - source: "line_items[0].quantity"
        target: QUANTITY
      - source: "line_items[0].unit_price"
        target: UNIT_PRICE
      - source: "total_tax"
        target: TAX_AMOUNT
      - source: "financial_status"
        target: RAW_STATUS
      - source: "created_at"
        target: ORDER_TIMESTAMP
    derived_columns:
      - name: SOURCE_SYSTEM
        value: "SHOPIFY"

  # ─────────── SOURCE 3: Legacy CSV ───────────
  - id: legacy_csv_source
    type: file
    format: csv
    path: "/data/input/legacy_orders.csv"
    options:
      has_header: true
      date_format: "dd/MM/yyyy"
    schema_mapping:
      legacy_order_ref: SOURCE_ORDER_ID
      customer_ref:     CUSTOMER_REF
      item_code:        PRODUCT_SKU
      units:            QUANTITY
      unit_cost:        UNIT_PRICE
      gst:              TAX_AMOUNT
      order_status:     RAW_STATUS
      date:             ORDER_TIMESTAMP
    derived_columns:
      - name: SOURCE_SYSTEM
        value: "LEGACY_CSV"

# ─────────── SHARED TRANSFORMATIONS ───────────
# Applied to all sources after fan-in merge
shared_transformations:

  # Generate unified order ID
  - type: add_column
    name: UNIFIED_ORDER_ID
    expression: "MD5(CONCAT(SOURCE_SYSTEM, '-', SOURCE_ORDER_ID))"

  # Compute gross and net amounts
  - type: add_column
    name: GROSS_AMOUNT
    expression: "QUANTITY * UNIT_PRICE"

  - type: add_column
    name: NET_AMOUNT
    expression: "GROSS_AMOUNT + TAX_AMOUNT"

  # Extract DATE from TIMESTAMP
  - type: add_column
    name: ORDER_DATE
    expression: "DATE(ORDER_TIMESTAMP)"

  # Normalize status using lookup table
  - type: snowflake_lookup
    source_column: RAW_STATUS
    target_column: ORDER_STATUS
    lookup_query: |
      SELECT UNIFIED_STATUS
      FROM SALES_DB.PUBLIC.STATUS_MAPPING
      WHERE SOURCE_SYSTEM = '${record.SOURCE_SYSTEM}'
        AND UPPER(RAW_STATUS) = UPPER('${record.RAW_STATUS}')
    default: "UNKNOWN"

  # Add metadata
  - type: add_column
    name: _PIPELINE_RUN_ID
    expression: "${pipeline.run.id}"

# ─────────── DESTINATION ───────────
destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: PUBLIC
  table: UNIFIED_ORDERS
  write_mode: upsert
  upsert_key: [UNIFIED_ORDER_ID]
  batch_size: 1000

parameters:
  start_date:
    type: timestamp
    default: "2024-01-01 00:00:00"
  end_date:
    type: timestamp
    default: "2024-01-31 23:59:59"

schedule:
  cron: "30 6 * * *"    # Daily at 6:30 AM UTC
  timezone: UTC
```

---

### Step 4: Run the Fan-In Pipeline and Monitor

```
[INFO] Fan-In Pipeline started: Multi_Source_Orders_Fan_In | Run: run_20240115_fanin_001
[INFO] Launching 3 parallel source extractions...
[INFO]   [MYSQL]      Fetching from MySQL orders table...
[INFO]   [SHOPIFY]    Calling Shopify API...
[INFO]   [LEGACY_CSV] Reading legacy_orders.csv...
[INFO]   [MYSQL]      Extracted 4 records in 1.2s
[INFO]   [SHOPIFY]    Extracted 2 records in 2.1s
[INFO]   [LEGACY_CSV] Extracted 3 records in 0.3s
[INFO] All sources complete. Total records: 9
[INFO] Applying shared transformations...
[INFO]   UNIFIED_ORDER_ID derived for all 9 records
[INFO]   GROSS_AMOUNT and NET_AMOUNT calculated
[INFO]   ORDER_STATUS normalized via Snowflake lookup
[INFO] Writing 9 records to SALES_DB.PUBLIC.UNIFIED_ORDERS
[INFO]   Upsert: 9 inserted, 0 updated
[INFO] Fan-In Pipeline completed in 4.8 seconds
```

---

### Step 5: Validate the Unified Table

```sql
-- Check all records from all sources
SELECT 
    UNIFIED_ORDER_ID,
    SOURCE_SYSTEM,
    SOURCE_ORDER_ID,
    CUSTOMER_REF,
    PRODUCT_SKU,
    QUANTITY,
    UNIT_PRICE,
    GROSS_AMOUNT,
    NET_AMOUNT,
    ORDER_STATUS,
    ORDER_DATE
FROM SALES_DB.PUBLIC.UNIFIED_ORDERS
ORDER BY SOURCE_SYSTEM, ORDER_DATE;
```

**Expected Output:**

| SOURCE_SYSTEM | SOURCE_ORDER_ID | CUSTOMER_REF | PRODUCT_SKU  | QTY | UNIT_PRICE | GROSS_AMOUNT | ORDER_STATUS |
|---------------|-----------------|--------------|--------------|-----|------------|--------------|--------------|
| LEGACY_CSV    | LGC-9001        | LC001        | ITM-LAPT     | 1   | 1100.00    | 1100.00      | COMPLETED    |
| LEGACY_CSV    | LGC-9002        | LC002        | ITM-KEYB     | 2   | 129.99     | 259.98       | COMPLETED    |
| LEGACY_CSV    | LGC-9003        | LC003        | ITM-MOUS     | 4   | 45.50      | 182.00       | PENDING      |
| MYSQL         | MYSQL-M-1001    | MC001        | SKU-LP-001   | 2   | 1200.00    | 2400.00      | SHIPPED      |
| MYSQL         | MYSQL-M-1002    | MC002        | SKU-WM-001   | 5   | 45.50      | 227.50       | PENDING      |
| MYSQL         | MYSQL-M-1003    | MC003        | SKU-HB-001   | 1   | 89.99      | 89.99        | COMPLETED    |
| MYSQL         | MYSQL-M-1004    | MC004        | SKU-KY-001   | 3   | 129.99     | 389.97       | CANCELLED    |
| SHOPIFY       | SH-5001         | SC001        | SHOP-LP-01   | 1   | 1250.00    | 1250.00      | COMPLETED    |
| SHOPIFY       | SH-5002         | SC002        | SHOP-MN-01   | 1   | 450.00     | 450.00       | PENDING      |

```sql
-- Summary by source system
SELECT 
    SOURCE_SYSTEM,
    COUNT(*)                AS total_orders,
    SUM(GROSS_AMOUNT)       AS total_revenue,
    SUM(TAX_AMOUNT)         AS total_tax
FROM SALES_DB.PUBLIC.UNIFIED_ORDERS
GROUP BY SOURCE_SYSTEM;
```

| SOURCE_SYSTEM | TOTAL_ORDERS | TOTAL_REVENUE | TOTAL_TAX |
|---------------|--------------|---------------|-----------|
| MYSQL         | 4            | 3107.46       | 218.44    |
| SHOPIFY       | 2            | 1700.00       | 136.00    |
| LEGACY_CSV    | 3            | 1541.98       | 102.04    |

---

## ✅ Success Criteria

- [ ] All 3 sources extracted in parallel
- [ ] Schema conflicts resolved (different column names mapped to same target)
- [ ] Status values normalized across all sources
- [ ] `UNIFIED_ORDER_ID` unique across all sources (no collisions)
- [ ] `GROSS_AMOUNT` and `NET_AMOUNT` calculated correctly
- [ ] No data from any source is lost

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| Schema mismatch on merge | Source columns don't align | Use explicit `schema_mapping` for each source |
| Duplicate unified IDs | Same record pulled from 2 sources | Verify SOURCE_SYSTEM prefix is unique per source |
| Status lookup returns UNKNOWN | Missing entry in STATUS_MAPPING | Add row for each new raw status value |
| One source fails, others succeed | Source unavailable | Configure `source_failure_mode: continue_others` |

---

## 🔗 Next Steps

- **Use Case 1.9** — ELT Pipeline with Snowflake as Transformation Engine
- **Use Case 2.1** — Star Schema / Data Warehouse Modeling
- **Use Case 2.2** — Snowflake Dynamic Tables Integration

---

*Part of the Metillion + Snowflake Zero to Hero Series*
