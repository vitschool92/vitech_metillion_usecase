# Use Case 2.3 — Parameterized Pipeline Runs

**Level:** 🔵 Intermediate (Transformations & Orchestration)  
**Category:** Pipeline Reusability  
**Estimated Time:** 2–3 hours

---

## 📋 Overview

Hard-coding values like dates, regions, or table names into pipelines creates maintenance nightmares. Parameterized pipelines allow one pipeline template to serve many use cases — run for different date ranges, regions, clients, or environments — by passing runtime values.

---

## 🎯 Objective

Build a single reusable Metillion pipeline template that can be executed for different combinations of date ranges, regions, and target tables, reducing code duplication across dozens of pipeline variants.

---

## 🏗️ Architecture

```
[ Pipeline Template ] ← runtime parameters
        │
        ├─ Date range filter
        ├─ Region filter
        ├─ Target table name
        └─ Environment (dev/staging/prod)
        │
        ▼
[ Snowflake: Dynamic Target ]
```

---

## 📁 Sample Data

```sql
-- Source: multi-region sales events
CREATE OR REPLACE TABLE SALES_DB.STAGING.REGIONAL_SALES (
    SALE_ID         VARCHAR(50),
    REGION          VARCHAR(50),
    COUNTRY         VARCHAR(50),
    STORE_ID        VARCHAR(20),
    PRODUCT_ID      VARCHAR(50),
    QUANTITY        NUMBER,
    AMOUNT          DECIMAL(10,2),
    SALE_DATE       DATE,
    SALE_TIMESTAMP  TIMESTAMP_NTZ
);

INSERT INTO SALES_DB.STAGING.REGIONAL_SALES VALUES
    ('S001', 'Northeast', 'US', 'S01', 'LP001', 2, 2400.00, '2024-01-10', '2024-01-10 09:00:00'),
    ('S002', 'Northeast', 'US', 'S01', 'WM001', 3, 136.50, '2024-01-10', '2024-01-10 10:00:00'),
    ('S003', 'West',      'US', 'S02', 'KY001', 1, 129.99, '2024-01-11', '2024-01-11 11:00:00'),
    ('S004', 'West',      'US', 'S02', 'MN001', 2, 900.00, '2024-01-11', '2024-01-11 12:00:00'),
    ('S005', 'Midwest',   'US', 'S03', 'LP001', 1, 1200.00,'2024-01-12', '2024-01-12 09:30:00'),
    ('S006', 'South',     'US', 'S04', 'SS001', 4, 440.00, '2024-01-13', '2024-01-13 14:00:00'),
    ('S007', 'Northeast', 'US', 'S01', 'LP001', 1, 1200.00,'2024-01-14', '2024-01-14 10:00:00'),
    ('S008', 'West',      'US', 'S02', 'TB001', 5, 175.00, '2024-01-15', '2024-01-15 11:00:00'),
    ('S009', 'Midwest',   'US', 'S03', 'WM001', 8, 364.00, '2024-01-15', '2024-01-15 13:00:00'),
    ('S010', 'South',     'US', 'S04', 'KY001', 2, 259.98, '2024-01-15', '2024-01-15 15:00:00');
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Define Parameter Schema

```yaml
# Parameter definitions for the reusable pipeline
parameter_schema:
  # Date range parameters
  - name: start_date
    type: date
    required: true
    description: "Start date for data extraction (inclusive)"
    validation:
      pattern: "^\\d{4}-\\d{2}-\\d{2}$"
      example: "2024-01-01"

  - name: end_date
    type: date
    required: true
    description: "End date for data extraction (inclusive)"
    validation:
      must_be_after: "start_date"

  # Region filter
  - name: region
    type: string
    required: false
    default: "ALL"
    allowed_values: ["ALL", "Northeast", "West", "Midwest", "South"]
    description: "Filter by region; use ALL for no filter"

  # Target environment
  - name: environment
    type: string
    required: false
    default: "prod"
    allowed_values: ["dev", "staging", "prod"]
    description: "Target environment schema"

  # Target table suffix
  - name: table_suffix
    type: string
    required: false
    default: ""
    description: "Optional suffix appended to target table name (e.g., _BACKFILL)"

  # Aggregation level
  - name: aggregation_level
    type: string
    required: false
    default: "daily"
    allowed_values: ["hourly", "daily", "monthly"]
```

---

### Step 2: Build the Parameterized Pipeline Template

```yaml
pipeline:
  name: "Regional_Sales_Report_Template"
  description: "Parameterized regional sales aggregation — reusable across regions and dates"

# ─────────── DYNAMIC SOURCE QUERY ───────────
source:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  query: |
    SELECT
      ${if param.aggregation_level == 'hourly'}
        DATE_TRUNC('hour', SALE_TIMESTAMP)  AS TIME_BUCKET,
      ${elif param.aggregation_level == 'daily'}
        SALE_DATE                           AS TIME_BUCKET,
      ${elif param.aggregation_level == 'monthly'}
        DATE_TRUNC('month', SALE_DATE)      AS TIME_BUCKET,
      ${end}
      REGION,
      COUNTRY,
      STORE_ID,
      PRODUCT_ID,
      SUM(QUANTITY)                         AS TOTAL_UNITS,
      SUM(AMOUNT)                           AS TOTAL_REVENUE,
      COUNT(DISTINCT SALE_ID)               AS TRANSACTION_COUNT,
      AVG(AMOUNT)                           AS AVG_SALE_VALUE
    FROM SALES_DB.STAGING.REGIONAL_SALES
    WHERE SALE_DATE BETWEEN '${param.start_date}' AND '${param.end_date}'
    ${if param.region != 'ALL'}
      AND REGION = '${param.region}'
    ${end}
    GROUP BY 1, REGION, COUNTRY, STORE_ID, PRODUCT_ID
    ORDER BY TIME_BUCKET, REGION

# ─────────── TRANSFORMATIONS ───────────
transformations:
  # Add execution metadata
  - type: add_column
    name: REPORT_DATE_FROM
    value: "${param.start_date}"

  - type: add_column
    name: REPORT_DATE_TO
    value: "${param.end_date}"

  - type: add_column
    name: REGION_FILTER
    value: "${param.region}"

  - type: add_column
    name: _PIPELINE_RUN_ID
    expression: "${pipeline.run.id}"

  - type: add_column
    name: _GENERATED_AT
    expression: "CURRENT_TIMESTAMP()"

# ─────────── DYNAMIC DESTINATION ───────────
destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  # Schema determined by environment
  schema: |
    ${if param.environment == 'prod'}ANALYTICS
    ${elif param.environment == 'staging'}STAGING_ANALYTICS
    ${elif param.environment == 'dev'}DEV_ANALYTICS
    ${end}
  # Table name includes aggregation level + optional suffix
  table: "REGIONAL_SALES_${param.aggregation_level | upper}${param.table_suffix}"
  write_mode: upsert
  upsert_key: [TIME_BUCKET, REGION, STORE_ID, PRODUCT_ID]
```

---

### Step 3: Create All Possible Target Tables

```sql
-- Daily table
CREATE OR REPLACE TABLE SALES_DB.ANALYTICS.REGIONAL_SALES_DAILY (
    TIME_BUCKET         DATE,
    REGION              VARCHAR(50),
    COUNTRY             VARCHAR(50),
    STORE_ID            VARCHAR(20),
    PRODUCT_ID          VARCHAR(50),
    TOTAL_UNITS         NUMBER,
    TOTAL_REVENUE       DECIMAL(12,2),
    TRANSACTION_COUNT   NUMBER,
    AVG_SALE_VALUE      DECIMAL(10,2),
    REPORT_DATE_FROM    DATE,
    REPORT_DATE_TO      DATE,
    REGION_FILTER       VARCHAR(50),
    _PIPELINE_RUN_ID    VARCHAR(100),
    _GENERATED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (TIME_BUCKET, REGION, STORE_ID, PRODUCT_ID)
);

-- Monthly table (same structure, different granularity)
CREATE OR REPLACE TABLE SALES_DB.ANALYTICS.REGIONAL_SALES_MONTHLY
    LIKE SALES_DB.ANALYTICS.REGIONAL_SALES_DAILY;
```

---

### Step 4: Execute Pipeline with Different Parameter Sets

#### Run 1: Full national daily report

```bash
# Metillion CLI invocation
metillion run "Regional_Sales_Report_Template" \
  --param start_date=2024-01-10 \
  --param end_date=2024-01-15 \
  --param region=ALL \
  --param aggregation_level=daily \
  --param environment=prod
```

**SQL Generated:**
```sql
SELECT
    SALE_DATE AS TIME_BUCKET,
    REGION, COUNTRY, STORE_ID, PRODUCT_ID,
    SUM(QUANTITY) AS TOTAL_UNITS,
    SUM(AMOUNT) AS TOTAL_REVENUE,
    COUNT(DISTINCT SALE_ID) AS TRANSACTION_COUNT,
    AVG(AMOUNT) AS AVG_SALE_VALUE
FROM SALES_DB.STAGING.REGIONAL_SALES
WHERE SALE_DATE BETWEEN '2024-01-10' AND '2024-01-15'
-- No region filter applied
GROUP BY 1, REGION, COUNTRY, STORE_ID, PRODUCT_ID
ORDER BY TIME_BUCKET, REGION;
```

**Output (sample):**

| TIME_BUCKET | REGION    | STORE_ID | PRODUCT_ID | TOTAL_UNITS | TOTAL_REVENUE |
|-------------|-----------|----------|------------|-------------|---------------|
| 2024-01-10  | Northeast | S01      | LP001      | 2           | 2400.00       |
| 2024-01-10  | Northeast | S01      | WM001      | 3           | 136.50        |
| 2024-01-11  | West      | S02      | KY001      | 1           | 129.99        |
| 2024-01-11  | West      | S02      | MN001      | 2           | 900.00        |

---

#### Run 2: Northeast region only, monthly

```bash
metillion run "Regional_Sales_Report_Template" \
  --param start_date=2024-01-01 \
  --param end_date=2024-01-31 \
  --param region=Northeast \
  --param aggregation_level=monthly \
  --param environment=prod
```

**SQL Generated:**
```sql
SELECT
    DATE_TRUNC('month', SALE_DATE) AS TIME_BUCKET,
    REGION, COUNTRY, STORE_ID, PRODUCT_ID, ...
WHERE SALE_DATE BETWEEN '2024-01-01' AND '2024-01-31'
  AND REGION = 'Northeast'
GROUP BY 1, REGION, COUNTRY, STORE_ID, PRODUCT_ID;
```

---

#### Run 3: Backfill with suffix (won't overwrite prod)

```bash
metillion run "Regional_Sales_Report_Template" \
  --param start_date=2023-01-01 \
  --param end_date=2023-12-31 \
  --param region=ALL \
  --param aggregation_level=daily \
  --param environment=prod \
  --param table_suffix=_BACKFILL_2023
```

**Target table:** `SALES_DB.ANALYTICS.REGIONAL_SALES_DAILY_BACKFILL_2023`

---

### Step 5: Schedule Multiple Region Reports

```yaml
# Metillion scheduler: run all 4 regions every morning
schedule_matrix:
  pipeline: "Regional_Sales_Report_Template"
  cron: "0 5 * * *"    # 5 AM UTC daily
  parameter_sets:
    - label: "Northeast Daily"
      params:
        region: "Northeast"
        aggregation_level: "daily"
        start_date: "${YESTERDAY}"
        end_date: "${YESTERDAY}"
        environment: "prod"

    - label: "West Daily"
      params:
        region: "West"
        aggregation_level: "daily"
        start_date: "${YESTERDAY}"
        end_date: "${YESTERDAY}"
        environment: "prod"

    - label: "Midwest Daily"
      params:
        region: "Midwest"
        aggregation_level: "daily"
        start_date: "${YESTERDAY}"
        end_date: "${YESTERDAY}"
        environment: "prod"

    - label: "South Daily"
      params:
        region: "South"
        aggregation_level: "daily"
        start_date: "${YESTERDAY}"
        end_date: "${YESTERDAY}"
        environment: "prod"

    - label: "National Monthly"
      cron: "0 6 1 * *"    # First of each month at 6 AM UTC
      params:
        region: "ALL"
        aggregation_level: "monthly"
        start_date: "${FIRST_DAY_LAST_MONTH}"
        end_date: "${LAST_DAY_LAST_MONTH}"
        environment: "prod"
```

---

### Step 6: Validate Parameterized Outputs

```sql
-- Compare outputs across regions
SELECT 
    TIME_BUCKET,
    REGION,
    SUM(TOTAL_REVENUE)       AS REVENUE,
    SUM(TRANSACTION_COUNT)   AS TRANSACTIONS,
    REGION_FILTER
FROM SALES_DB.ANALYTICS.REGIONAL_SALES_DAILY
WHERE TIME_BUCKET BETWEEN '2024-01-10' AND '2024-01-15'
GROUP BY TIME_BUCKET, REGION, REGION_FILTER
ORDER BY TIME_BUCKET, REVENUE DESC;

-- Audit: check all parameter sets were recorded
SELECT DISTINCT
    REGION_FILTER,
    REPORT_DATE_FROM,
    REPORT_DATE_TO,
    _PIPELINE_RUN_ID,
    MIN(_GENERATED_AT) AS generated_at
FROM SALES_DB.ANALYTICS.REGIONAL_SALES_DAILY
GROUP BY REGION_FILTER, REPORT_DATE_FROM, REPORT_DATE_TO, _PIPELINE_RUN_ID
ORDER BY generated_at DESC;
```

---

## ✅ Success Criteria

- [ ] Single template handles all region + date + aggregation combinations
- [ ] `ALL` region filter correctly removes the WHERE clause
- [ ] Target table name dynamically constructed from parameters
- [ ] Schedule matrix fires 4 parallel regional runs
- [ ] Backfill run writes to a separate table without disturbing prod
- [ ] Parameter values stored in output for auditability

---

*Part of the Metillion + Snowflake Zero to Hero Series*
