# Use Case 1.3 — Basic Table Read & Preview

**Level:** 🟢 Zero (Foundations)  
**Category:** Data Exploration  
**Estimated Time:** 30–45 minutes

---

## 📋 Overview

Before building pipelines, analysts and engineers need to explore what data exists in Snowflake. This use case demonstrates how to use Metillion to browse schemas, preview table data, and understand column metadata — all without writing complex SQL.

---

## 🎯 Objective

Enable users to browse Snowflake databases, schemas, and tables through Metillion's data explorer, preview rows, and inspect data types and column-level statistics.

---

## 🏗️ Architecture

```
[ Metillion Data Explorer ]
    │
    ├─── List Databases/Schemas/Tables ───→ [ Snowflake INFORMATION_SCHEMA ]
    │
    ├─── Preview Table Data ──────────────→ [ Snowflake Table ]
    │
    └─── Column Statistics ───────────────→ [ Snowflake SHOW COLUMNS / DESCRIBE ]
```

---

## 🧩 Prerequisites

- Use Case 1.1 completed (connection established)
- Tables exist in Snowflake (from Use Case 1.2 or existing data)
- `USAGE` and `SELECT` privileges on target objects

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Sample Tables for Exploration

```sql
-- Create a product catalog table
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.PRODUCTS (
    PRODUCT_ID      NUMBER AUTOINCREMENT PRIMARY KEY,
    PRODUCT_NAME    VARCHAR(200) NOT NULL,
    CATEGORY        VARCHAR(100),
    SUB_CATEGORY    VARCHAR(100),
    UNIT_PRICE      DECIMAL(10,2),
    COST_PRICE      DECIMAL(10,2),
    STOCK_QUANTITY  NUMBER,
    SUPPLIER        VARCHAR(100),
    IS_ACTIVE       BOOLEAN DEFAULT TRUE,
    CREATED_DATE    DATE DEFAULT CURRENT_DATE()
);

-- Insert sample product data
INSERT INTO SALES_DB.PUBLIC.PRODUCTS 
    (PRODUCT_NAME, CATEGORY, SUB_CATEGORY, UNIT_PRICE, COST_PRICE, STOCK_QUANTITY, SUPPLIER)
VALUES
    ('Laptop Pro 15"',      'Electronics', 'Computers',   1200.00, 850.00,  50,  'TechSupply Co'),
    ('Wireless Mouse',      'Electronics', 'Peripherals',   45.50,  18.00, 200,  'GadgetWorld'),
    ('USB-C Hub 7-Port',    'Electronics', 'Accessories',   89.99,  35.00, 150,  'TechSupply Co'),
    ('Monitor 27" 4K',      'Electronics', 'Displays',     450.00, 280.00,  30,  'DisplayPro'),
    ('Mechanical Keyboard', 'Electronics', 'Peripherals',  129.99,  55.00,  80,  'GadgetWorld'),
    ('Webcam HD 1080p',     'Electronics', 'Peripherals',   75.00,  30.00, 120,  'TechSupply Co'),
    ('SSD 1TB NVMe',        'Electronics', 'Storage',      110.00,  60.00, 200,  'StoragePlus'),
    ('Tablet Stand',        'Accessories', 'Stands',        35.00,  12.00, 300,  'AccessoryHub'),
    ('HDMI Cable 2m',       'Accessories', 'Cables',        15.00,   4.00, 500,  'AccessoryHub'),
    ('Laptop Bag 15"',      'Accessories', 'Bags',          55.00,  22.00, 180,  'BagBrand'),
    ('Desk Lamp LED',       'Furniture',   'Lighting',      40.00,  16.00,  90,  'FurnitureCo'),
    ('Ergonomic Chair',     'Furniture',   'Seating',      350.00, 180.00,  15,  'FurnitureCo');

-- Create a customers table
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.CUSTOMERS (
    CUSTOMER_ID     NUMBER AUTOINCREMENT PRIMARY KEY,
    FIRST_NAME      VARCHAR(50),
    LAST_NAME       VARCHAR(50),
    EMAIL           VARCHAR(150) UNIQUE,
    PHONE           VARCHAR(20),
    CITY            VARCHAR(100),
    STATE           VARCHAR(50),
    COUNTRY         VARCHAR(50) DEFAULT 'USA',
    SEGMENT         VARCHAR(50),   -- Consumer, Corporate, Home Office
    CREATED_DATE    DATE DEFAULT CURRENT_DATE(),
    IS_ACTIVE       BOOLEAN DEFAULT TRUE
);

INSERT INTO SALES_DB.PUBLIC.CUSTOMERS
    (FIRST_NAME, LAST_NAME, EMAIL, PHONE, CITY, STATE, SEGMENT)
VALUES
    ('Alice',   'Johnson',  'alice@example.com',  '555-0101', 'New York',     'NY', 'Corporate'),
    ('Bob',     'Smith',    'bob@example.com',    '555-0102', 'Los Angeles',  'CA', 'Consumer'),
    ('Carol',   'Williams', 'carol@example.com',  '555-0103', 'Chicago',      'IL', 'Home Office'),
    ('David',   'Brown',    'david@example.com',  '555-0104', 'Houston',      'TX', 'Corporate'),
    ('Eva',     'Martinez', 'eva@example.com',    '555-0105', 'Phoenix',      'AZ', 'Consumer'),
    ('Frank',   'Lee',      'frank@example.com',  '555-0106', 'Philadelphia', 'PA', 'Consumer'),
    ('Grace',   'Kim',      'grace@example.com',  '555-0107', 'San Antonio',  'TX', 'Home Office'),
    ('Henry',   'Wilson',   'henry@example.com',  '555-0108', 'San Diego',    'CA', 'Corporate');
```

---

### Step 2: Browse Schemas via Metillion Data Explorer

In Metillion UI, navigate to **Data Explorer > Snowflake_SALES_DB**:

The underlying metadata queries Metillion runs:

```sql
-- List all databases
SHOW DATABASES;

-- List all schemas in a database
SHOW SCHEMAS IN DATABASE SALES_DB;

-- List all tables in a schema
SHOW TABLES IN SCHEMA SALES_DB.PUBLIC;

-- Get table details
SHOW COLUMNS IN TABLE SALES_DB.PUBLIC.PRODUCTS;
```

**Schema Browser Output (what you see in UI):**

```
SALES_DB
├── PUBLIC
│   ├── CUSTOMERS     (table)   [8 rows]
│   ├── PRODUCTS      (table)   [12 rows]
│   └── SAMPLE_ORDERS (table)   [10 rows]
├── STAGING
│   └── RAW_ORDERS    (table)   [10 rows]
└── INFORMATION_SCHEMA (system views)
```

---

### Step 3: Preview Table Data

Select `PRODUCTS` table and click **Preview (Top 10 rows)**:

Metillion runs:

```sql
SELECT * FROM SALES_DB.PUBLIC.PRODUCTS LIMIT 10;
```

**Preview Output:**

| PRODUCT_ID | PRODUCT_NAME       | CATEGORY    | UNIT_PRICE | STOCK_QUANTITY | SUPPLIER       | IS_ACTIVE |
|------------|--------------------|-------------|------------|----------------|----------------|-----------|
| 1          | Laptop Pro 15"     | Electronics | 1200.00    | 50             | TechSupply Co  | TRUE      |
| 2          | Wireless Mouse     | Electronics | 45.50      | 200            | GadgetWorld    | TRUE      |
| 3          | USB-C Hub 7-Port   | Electronics | 89.99      | 150            | TechSupply Co  | TRUE      |
| 4          | Monitor 27" 4K     | Electronics | 450.00     | 30             | DisplayPro     | TRUE      |
| 5          | Mechanical Keyboard| Electronics | 129.99     | 80             | GadgetWorld    | TRUE      |

---

### Step 4: Inspect Column Metadata

Click **Schema Info** on any table to see column details:

```sql
-- Column metadata query
SELECT 
    COLUMN_NAME,
    DATA_TYPE,
    CHARACTER_MAXIMUM_LENGTH,
    NUMERIC_PRECISION,
    NUMERIC_SCALE,
    IS_NULLABLE,
    COLUMN_DEFAULT
FROM SALES_DB.INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_NAME = 'PRODUCTS'
  AND TABLE_SCHEMA = 'PUBLIC'
ORDER BY ORDINAL_POSITION;
```

**Column Metadata Output:**

| COLUMN_NAME     | DATA_TYPE | MAX_LENGTH | PRECISION | SCALE | NULLABLE | DEFAULT          |
|-----------------|-----------|------------|-----------|-------|----------|------------------|
| PRODUCT_ID      | NUMBER    | -          | 38        | 0     | NO       | AUTOINCREMENT    |
| PRODUCT_NAME    | TEXT      | 200        | -         | -     | NO       | NULL             |
| CATEGORY        | TEXT      | 100        | -         | -     | YES      | NULL             |
| UNIT_PRICE      | FIXED     | -          | 10        | 2     | YES      | NULL             |
| STOCK_QUANTITY  | NUMBER    | -          | 38        | 0     | YES      | NULL             |
| IS_ACTIVE       | BOOLEAN   | -          | -         | -     | YES      | TRUE             |

---

### Step 5: View Column Statistics

Metillion can auto-generate column-level statistics:

```sql
-- Column statistics for PRODUCTS
SELECT
    COUNT(*)                                    AS total_rows,
    COUNT(DISTINCT CATEGORY)                    AS distinct_categories,
    COUNT(DISTINCT SUPPLIER)                    AS distinct_suppliers,
    MIN(UNIT_PRICE)                             AS min_price,
    MAX(UNIT_PRICE)                             AS max_price,
    ROUND(AVG(UNIT_PRICE), 2)                   AS avg_price,
    SUM(STOCK_QUANTITY)                         AS total_stock,
    COUNT(*) FILTER (WHERE IS_ACTIVE = TRUE)    AS active_products,
    COUNT(*) FILTER (WHERE UNIT_PRICE IS NULL)  AS null_prices
FROM SALES_DB.PUBLIC.PRODUCTS;
```

**Statistics Output:**

| total_rows | distinct_categories | distinct_suppliers | min_price | max_price | avg_price | total_stock | active_products | null_prices |
|------------|---------------------|--------------------|-----------|-----------|-----------|-------------|-----------------|-------------|
| 12         | 3                   | 5                  | 15.00     | 1200.00   | 215.37    | 1913        | 12              | 0           |

---

### Step 6: Search & Filter in Data Explorer

In Metillion's explorer, use the filter panel:

```yaml
# Metillion Data Explorer Filter (UI equivalent)
filters:
  table: PRODUCTS
  column_filters:
    - column: CATEGORY
      operator: equals
      value: "Electronics"
    - column: UNIT_PRICE
      operator: greater_than
      value: 100

# Equivalent SQL
# SELECT * FROM PRODUCTS WHERE CATEGORY = 'Electronics' AND UNIT_PRICE > 100;
```

**Filtered Output:**

| PRODUCT_NAME        | CATEGORY    | UNIT_PRICE | STOCK_QUANTITY |
|---------------------|-------------|------------|----------------|
| Laptop Pro 15"      | Electronics | 1200.00    | 50             |
| Monitor 27" 4K      | Electronics | 450.00     | 30             |
| Mechanical Keyboard | Electronics | 129.99     | 80             |
| USB-C Hub 7-Port    | Electronics | 89.99      | 150            |

---

### Step 7: Export Preview Results

```yaml
# Export options available in Metillion
export:
  format: csv         # csv | json | excel | parquet
  max_rows: 1000
  include_header: true
  filename: "products_preview_export.csv"
```

---

## 📊 Metadata Exploration Queries

These are helpful for ongoing data exploration:

```sql
-- Find all tables with more than 1000 rows
SELECT 
    TABLE_SCHEMA,
    TABLE_NAME,
    ROW_COUNT,
    BYTES / 1024 / 1024 AS SIZE_MB
FROM SALES_DB.INFORMATION_SCHEMA.TABLES
WHERE TABLE_TYPE = 'BASE TABLE'
  AND ROW_COUNT > 0
ORDER BY ROW_COUNT DESC;

-- Find tables modified recently
SELECT TABLE_NAME, LAST_ALTERED
FROM SALES_DB.INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA = 'PUBLIC'
ORDER BY LAST_ALTERED DESC;

-- Find columns containing 'email' in any table
SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE
FROM SALES_DB.INFORMATION_SCHEMA.COLUMNS
WHERE LOWER(COLUMN_NAME) LIKE '%email%';
```

---

## ✅ Success Criteria

- [ ] Schema browser shows all databases, schemas, and tables
- [ ] Table preview shows correct data and types
- [ ] Column metadata displays data types, nullability, and defaults
- [ ] Column statistics generated without error
- [ ] Filter/search returns correct subset of data

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| Tables not visible | Missing `USAGE` on schema | `GRANT USAGE ON SCHEMA ... TO ROLE ...` |
| Row count shows 0 | Stale INFORMATION_SCHEMA stats | Run `SELECT COUNT(*) FROM table_name` directly |
| Column types wrong | VARCHAR shown as TEXT | Snowflake uses TEXT internally for VARCHAR — this is normal |
| Preview too slow | Large table without LIMIT | Metillion auto-adds `LIMIT 100` to previews |

---

## 🔗 Next Steps

- **Use Case 1.4** — Simple SQL Query Execution
- **Use Case 1.5** — Automated Data Pipeline
- **Use Case 1.6** — Incremental Data Load

---

*Part of the Metillion + Snowflake Zero to Hero Series*
