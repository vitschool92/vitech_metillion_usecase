# Use Case 1.4 — Simple SQL Query Execution

**Level:** 🟢 Zero (Foundations)  
**Category:** Ad-hoc Querying  
**Estimated Time:** 30–45 minutes

---

## 📋 Overview

Running ad-hoc SQL queries is a fundamental skill for any data professional. This use case demonstrates how to write, execute, and export SQL queries against Snowflake directly through Metillion's query runner, including viewing execution history and query performance.

---

## 🎯 Objective

Enable users to run custom SQL queries against Snowflake tables, view results, understand query execution plans, and export data — all within the Metillion interface.

---

## 🏗️ Architecture

```
[ Metillion Query Runner ]
    │
    ├── SQL Editor ──────────→ [ Snowflake Query Engine ]
    │                                   │
    ├── Query History ◄─────────────────┘
    │
    └── Export Results ──────→ [ CSV / JSON / Excel ]
```

---

## 🧩 Prerequisites

- Use Cases 1.1–1.3 completed
- Tables: `PRODUCTS`, `CUSTOMERS`, `RAW_ORDERS` in `SALES_DB.PUBLIC`
- `SELECT` privilege on target tables

---

## 🔧 Step-by-Step Implementation

### Step 1: Open Metillion Query Runner

Navigate to **Tools > Query Runner** and select connection `Snowflake_SALES_DB`.

The runner provides:
- SQL editor with syntax highlighting
- Auto-complete for table/column names
- Execution plan viewer
- Result grid with sorting/filtering
- Export buttons

---

### Step 2: Basic SELECT Queries

#### Query 1 — Simple SELECT with filter

```sql
-- Get all completed orders above $500
SELECT 
    ORDER_ID,
    CUSTOMER_NAME,
    ORDER_DATE,
    PRODUCT,
    QUANTITY,
    UNIT_PRICE,
    QUANTITY * UNIT_PRICE * (1 - DISCOUNT_PCT / 100) AS TOTAL_AMOUNT
FROM SALES_DB.PUBLIC.RAW_ORDERS
WHERE STATUS = 'COMPLETED'
  AND UNIT_PRICE * QUANTITY > 500
ORDER BY TOTAL_AMOUNT DESC;
```

**Result:**

| ORDER_ID | CUSTOMER_NAME  | ORDER_DATE | PRODUCT    | QTY | UNIT_PRICE | TOTAL_AMOUNT |
|----------|----------------|------------|------------|-----|------------|--------------|
| 1001     | Alice Johnson  | 2024-01-01 | Laptop Pro | 2   | 1200.00    | 2280.00      |
| 1007     | Grace Kim      | 2024-01-07 | Laptop Pro | 1   | 1200.00    | 1020.00      |
| 1008     | Henry Wilson   | 2024-01-08 | SSD 1TB    | 6   | 110.00     | 660.00       |

---

#### Query 2 — Aggregation and Grouping

```sql
-- Sales summary by region and status
SELECT 
    REGION,
    STATUS,
    COUNT(*)                                            AS order_count,
    SUM(QUANTITY * UNIT_PRICE * (1 - DISCOUNT_PCT/100)) AS total_revenue,
    ROUND(AVG(UNIT_PRICE), 2)                           AS avg_unit_price,
    MAX(QUANTITY)                                       AS max_quantity
FROM SALES_DB.PUBLIC.RAW_ORDERS
GROUP BY REGION, STATUS
ORDER BY REGION, total_revenue DESC;
```

**Result:**

| REGION | STATUS    | ORDER_COUNT | TOTAL_REVENUE | AVG_UNIT_PRICE | MAX_QUANTITY |
|--------|-----------|-------------|---------------|----------------|--------------|
| East   | COMPLETED | 2           | 1283.97       | 645.00         | 3            |
| North  | COMPLETED | 2           | 2831.92       | 665.00         | 4            |
| North  | PENDING   | 1           | 105.00        | 35.00          | 3            |
| South  | COMPLETED | 1           | 364.00        | 45.50          | 10           |
| South  | PENDING   | 2           | 294.75        | 60.25          | 6            |
| West   | CANCELLED | 1           | 450.00        | 450.00         | 1            |
| West   | COMPLETED | 1           | 660.00        | 110.00         | 6            |

---

#### Query 3 — JOIN between tables

```sql
-- Join orders with products for enriched view
SELECT 
    o.ORDER_ID,
    o.CUSTOMER_NAME,
    o.ORDER_DATE,
    o.PRODUCT,
    p.CATEGORY,
    p.SUB_CATEGORY,
    p.SUPPLIER,
    o.QUANTITY,
    o.UNIT_PRICE,
    p.COST_PRICE,
    o.UNIT_PRICE - p.COST_PRICE     AS UNIT_MARGIN,
    o.STATUS,
    o.REGION
FROM SALES_DB.PUBLIC.RAW_ORDERS o
LEFT JOIN SALES_DB.PUBLIC.PRODUCTS p
    ON LOWER(TRIM(o.PRODUCT)) = LOWER(TRIM(p.PRODUCT_NAME))
ORDER BY o.ORDER_DATE;
```

**Result (sample):**

| ORDER_ID | CUSTOMER_NAME | PRODUCT    | CATEGORY    | SUPPLIER      | UNIT_MARGIN | STATUS    |
|----------|---------------|------------|-------------|---------------|-------------|-----------|
| 1001     | Alice Johnson | Laptop Pro | Electronics | TechSupply Co | 350.00      | COMPLETED |
| 1002     | Bob Smith     | Wireless Mouse | Electronics | GadgetWorld | 27.50    | PENDING   |
| 1003     | Carol Williams| USB-C Hub  | Electronics | TechSupply Co | 54.99      | COMPLETED |

---

#### Query 4 — Date Functions

```sql
-- Orders by day of week and month
SELECT 
    ORDER_DATE,
    DAYNAME(ORDER_DATE)         AS day_name,
    MONTH(ORDER_DATE)           AS month_num,
    MONTHNAME(ORDER_DATE)       AS month_name,
    COUNT(*)                    AS orders,
    SUM(QUANTITY * UNIT_PRICE)  AS gross_sales
FROM SALES_DB.PUBLIC.RAW_ORDERS
GROUP BY ORDER_DATE, day_name, month_num, month_name
ORDER BY ORDER_DATE;
```

---

#### Query 5 — Window Functions

```sql
-- Running total and rank by customer
SELECT 
    ORDER_DATE,
    CUSTOMER_NAME,
    UNIT_PRICE * QUANTITY * (1 - DISCOUNT_PCT/100) AS order_amount,
    SUM(UNIT_PRICE * QUANTITY * (1 - DISCOUNT_PCT/100))
        OVER (ORDER BY ORDER_DATE 
              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
    RANK() OVER (ORDER BY UNIT_PRICE * QUANTITY DESC)           AS revenue_rank
FROM SALES_DB.PUBLIC.RAW_ORDERS
WHERE STATUS = 'COMPLETED'
ORDER BY ORDER_DATE;
```

**Result:**

| ORDER_DATE | CUSTOMER_NAME  | ORDER_AMOUNT | RUNNING_TOTAL | REVENUE_RANK |
|------------|----------------|--------------|---------------|--------------|
| 2024-01-01 | Alice Johnson  | 2280.00      | 2280.00       | 1            |
| 2024-01-03 | Carol Williams | 242.97       | 2522.97       | 5            |
| 2024-01-05 | Eva Martinez   | 494.96       | 3017.93       | 4            |
| 2024-01-07 | Grace Kim      | 1020.00      | 4037.93       | 2            |
| 2024-01-08 | Henry Wilson   | 660.00       | 4697.93       | 3            |
| 2024-01-10 | Jack Taylor    | 364.00       | 5061.93       | 6            |

---

### Step 3: Use Query Parameters in Metillion

Metillion supports parameterized queries to avoid hardcoding values:

```sql
-- Parameterized query in Metillion
SELECT 
    ORDER_ID,
    CUSTOMER_NAME,
    ORDER_DATE,
    STATUS,
    QUANTITY * UNIT_PRICE AS GROSS_AMOUNT
FROM SALES_DB.PUBLIC.RAW_ORDERS
WHERE ORDER_DATE BETWEEN '${param.start_date}' AND '${param.end_date}'
  AND STATUS = '${param.status}'
ORDER BY ORDER_DATE;
```

```yaml
# Parameter definitions
parameters:
  start_date:
    type: date
    default: "2024-01-01"
    label: "Start Date"
  end_date:
    type: date
    default: "2024-01-31"
    label: "End Date"
  status:
    type: string
    default: "COMPLETED"
    options: ["COMPLETED", "PENDING", "CANCELLED"]
    label: "Order Status"
```

---

### Step 4: View Query Execution Details

After running a query, Metillion shows:

```sql
-- Check query history in Snowflake
SELECT 
    QUERY_ID,
    QUERY_TEXT,
    DATABASE_NAME,
    SCHEMA_NAME,
    QUERY_TYPE,
    SESSION_ID,
    USER_NAME,
    ROLE_NAME,
    WAREHOUSE_NAME,
    EXECUTION_STATUS,
    ERROR_MESSAGE,
    BYTES_SCANNED / 1024 / 1024          AS MB_SCANNED,
    ROWS_PRODUCED,
    TOTAL_ELAPSED_TIME / 1000            AS ELAPSED_SECONDS,
    CREDITS_USED_CLOUD_SERVICES
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE USER_NAME = 'METILLION_USER'
  AND START_TIME >= DATEADD('hour', -1, CURRENT_TIMESTAMP())
ORDER BY START_TIME DESC
LIMIT 20;
```

---

### Step 5: Export Query Results

```yaml
# Export options in Metillion Query Runner
export:
  format: csv          # csv | json | excel | parquet
  max_rows: 50000      # limit for exports
  include_header: true
  delimiter: ","
  quote_strings: true
  null_representation: ""
  filename_template: "query_results_${timestamp}.csv"
```

---

### Step 6: Save Query as Reusable Template

```yaml
# Save query in Metillion library
saved_query:
  name: "Sales Summary by Region"
  description: "Revenue and order count grouped by region and status"
  category: "Sales Analytics"
  tags: ["sales", "region", "aggregation"]
  connection: "Snowflake_SALES_DB"
  query: |
    SELECT 
        REGION,
        STATUS,
        COUNT(*) AS order_count,
        SUM(QUANTITY * UNIT_PRICE) AS gross_revenue
    FROM SALES_DB.PUBLIC.RAW_ORDERS
    GROUP BY REGION, STATUS
    ORDER BY REGION, gross_revenue DESC;
```

---

## 📊 Sample Query Library — Starter Queries

```sql
-- 1. Top 5 products by revenue
SELECT PRODUCT, SUM(QUANTITY * UNIT_PRICE) AS revenue
FROM SALES_DB.PUBLIC.RAW_ORDERS
GROUP BY PRODUCT
ORDER BY revenue DESC
LIMIT 5;

-- 2. Orders in the last 7 days
SELECT * FROM SALES_DB.PUBLIC.RAW_ORDERS
WHERE ORDER_DATE >= CURRENT_DATE() - 7;

-- 3. Customer order frequency
SELECT CUSTOMER_NAME, COUNT(*) AS num_orders, SUM(QUANTITY * UNIT_PRICE) AS lifetime_value
FROM SALES_DB.PUBLIC.RAW_ORDERS
GROUP BY CUSTOMER_NAME
ORDER BY lifetime_value DESC;

-- 4. Products never ordered
SELECT p.PRODUCT_NAME
FROM SALES_DB.PUBLIC.PRODUCTS p
LEFT JOIN SALES_DB.PUBLIC.RAW_ORDERS o ON p.PRODUCT_NAME = o.PRODUCT
WHERE o.ORDER_ID IS NULL;

-- 5. Revenue split: discounted vs full price
SELECT 
    CASE WHEN DISCOUNT_PCT > 0 THEN 'Discounted' ELSE 'Full Price' END AS price_type,
    COUNT(*) AS orders,
    SUM(QUANTITY * UNIT_PRICE) AS gross,
    SUM(QUANTITY * UNIT_PRICE * (1 - DISCOUNT_PCT/100)) AS net
FROM SALES_DB.PUBLIC.RAW_ORDERS
GROUP BY price_type;
```

---

## ✅ Success Criteria

- [ ] Basic SELECT query runs and returns correct rows
- [ ] Aggregation query groups and sums correctly
- [ ] JOIN query returns enriched data from both tables
- [ ] Window function query computes running total correctly
- [ ] Query history visible in Metillion and Snowflake
- [ ] Results exported to CSV successfully

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| Query timeout | Long-running query | Increase `query_timeout` or use larger warehouse |
| No results returned | Wrong filter value | Check case sensitivity — Snowflake is case-insensitive for strings but not always |
| Column not found | Wrong schema/table | Use fully qualified names: `DB.SCHEMA.TABLE.COLUMN` |
| Division by zero | Null denominator | Use `NULLIF(denominator, 0)` to avoid divide-by-zero |
| Out of memory | Result set too large | Add `LIMIT` or export in batches |

---

## 🔗 Next Steps

- **Use Case 1.5** — Automated Data Pipeline (Source → Snowflake)
- **Use Case 1.6** — Incremental Data Load
- **Use Case 2.1** — ELT Pipeline with Snowflake as Transformation Engine

---

*Part of the Metillion + Snowflake Zero to Hero Series*
