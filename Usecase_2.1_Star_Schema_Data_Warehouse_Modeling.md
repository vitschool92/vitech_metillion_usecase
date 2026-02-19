# Use Case 2.1 — Star Schema / Data Warehouse Modeling

**Level:** 🔵 Intermediate (Transformations & Orchestration)  
**Category:** Data Warehouse Design  
**Estimated Time:** 4–5 hours

---

## 📋 Overview

A star schema is the gold standard for analytical data warehousing. It organizes data into a central fact table surrounded by dimension tables, enabling fast query performance in BI tools. This use case builds a complete sales data warehouse in Snowflake with SCD Type 2 for slowly changing dimensions.

---

## 🎯 Objective

Design and populate a star schema in Snowflake with a `FACT_SALES` table and four dimension tables (`DIM_DATE`, `DIM_PRODUCT`, `DIM_CUSTOMER`, `DIM_STORE`), orchestrated via Metillion pipelines with SCD Type 2 support on `DIM_CUSTOMER`.

---

## 🏗️ Architecture

```
                    DIM_DATE
                       │
DIM_STORE ─────── FACT_SALES ───── DIM_PRODUCT
                       │
                  DIM_CUSTOMER
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create the Data Warehouse Schema

```sql
CREATE SCHEMA IF NOT EXISTS SALES_DB.DW;
```

---

### Step 2: Create Dimension Tables

#### DIM_DATE — Date Dimension

```sql
CREATE OR REPLACE TABLE SALES_DB.DW.DIM_DATE (
    DATE_KEY        NUMBER        PRIMARY KEY,     -- YYYYMMDD integer
    FULL_DATE       DATE          NOT NULL UNIQUE,
    DAY_OF_WEEK     NUMBER,                        -- 1=Sun, 7=Sat
    DAY_NAME        VARCHAR(10),                   -- Monday, Tuesday...
    DAY_OF_MONTH    NUMBER,
    DAY_OF_YEAR     NUMBER,
    WEEK_OF_YEAR    NUMBER,
    MONTH_NUM       NUMBER,
    MONTH_NAME      VARCHAR(10),
    QUARTER         NUMBER,
    QUARTER_NAME    VARCHAR(10),                   -- Q1, Q2...
    YEAR            NUMBER,
    IS_WEEKEND      BOOLEAN,
    IS_HOLIDAY      BOOLEAN DEFAULT FALSE,
    FISCAL_YEAR     NUMBER,
    FISCAL_QUARTER  NUMBER
);

-- Populate DIM_DATE for 2020-2030
INSERT INTO SALES_DB.DW.DIM_DATE
SELECT
    TO_NUMBER(TO_CHAR(d.dt, 'YYYYMMDD'))    AS DATE_KEY,
    d.dt                                    AS FULL_DATE,
    DAYOFWEEK(d.dt)                         AS DAY_OF_WEEK,
    DAYNAME(d.dt)                           AS DAY_NAME,
    DAY(d.dt)                               AS DAY_OF_MONTH,
    DAYOFYEAR(d.dt)                         AS DAY_OF_YEAR,
    WEEKOFYEAR(d.dt)                        AS WEEK_OF_YEAR,
    MONTH(d.dt)                             AS MONTH_NUM,
    MONTHNAME(d.dt)                         AS MONTH_NAME,
    QUARTER(d.dt)                           AS QUARTER,
    CONCAT('Q', QUARTER(d.dt))             AS QUARTER_NAME,
    YEAR(d.dt)                              AS YEAR,
    DAYOFWEEK(d.dt) IN (1, 7)              AS IS_WEEKEND,
    FALSE                                   AS IS_HOLIDAY,
    YEAR(d.dt)                              AS FISCAL_YEAR,
    QUARTER(d.dt)                           AS FISCAL_QUARTER
FROM (
    SELECT DATEADD('day', SEQ4(), '2020-01-01'::DATE) AS dt
    FROM TABLE(GENERATOR(ROWCOUNT => 3653))   -- 10 years
) d;

-- Update known holidays
UPDATE SALES_DB.DW.DIM_DATE SET IS_HOLIDAY = TRUE
WHERE FULL_DATE IN ('2024-01-01', '2024-07-04', '2024-12-25', '2024-11-28');
```

---

#### DIM_PRODUCT — Product Dimension

```sql
CREATE OR REPLACE TABLE SALES_DB.DW.DIM_PRODUCT (
    PRODUCT_KEY     NUMBER AUTOINCREMENT PRIMARY KEY,
    PRODUCT_ID      VARCHAR(50)   NOT NULL UNIQUE,
    PRODUCT_NAME    VARCHAR(200),
    CATEGORY        VARCHAR(100),
    SUB_CATEGORY    VARCHAR(100),
    BRAND           VARCHAR(100),
    SUPPLIER        VARCHAR(100),
    UNIT_COST       DECIMAL(10,2),
    LIST_PRICE      DECIMAL(10,2),
    MARGIN_PCT      DECIMAL(5,2),
    IS_ACTIVE       BOOLEAN DEFAULT TRUE,
    -- SCD Type 1 (overwrite on change — no history needed for products)
    _VALID_FROM     DATE DEFAULT CURRENT_DATE(),
    _LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

INSERT INTO SALES_DB.DW.DIM_PRODUCT
    (PRODUCT_ID, PRODUCT_NAME, CATEGORY, SUB_CATEGORY, BRAND, SUPPLIER, UNIT_COST, LIST_PRICE, MARGIN_PCT)
VALUES
    ('LP001', 'Laptop Pro 15"',    'Electronics', 'Computers',    'ProBrand',  'TechSupply Co', 850.00, 1200.00, 29.17),
    ('WM001', 'Wireless Mouse',    'Electronics', 'Peripherals',  'GadgetCo',  'GadgetWorld',    18.00,   45.50, 60.44),
    ('KY001', 'Mechanical Keyboard','Electronics','Peripherals',  'TypeMaster','GadgetWorld',    55.00,  129.99, 57.69),
    ('MN001', 'Monitor 27" 4K',    'Electronics', 'Displays',     'ViewMax',   'DisplayPro',   280.00,  450.00, 37.78),
    ('HD001', 'USB-C Hub 7-Port',  'Electronics', 'Accessories',  'ConnectAll','TechSupply Co',  35.00,   89.99, 61.10),
    ('TB001', 'Tablet Stand',      'Accessories', 'Stands',       'StandPro',  'AccessoryHub',   12.00,   35.00, 65.71),
    ('SS001', 'SSD 1TB NVMe',      'Electronics', 'Storage',      'SpeedDrive','StoragePlus',    60.00,  110.00, 45.45);
```

---

#### DIM_STORE — Store Dimension

```sql
CREATE OR REPLACE TABLE SALES_DB.DW.DIM_STORE (
    STORE_KEY       NUMBER AUTOINCREMENT PRIMARY KEY,
    STORE_ID        VARCHAR(20)   NOT NULL UNIQUE,
    STORE_NAME      VARCHAR(100),
    CITY            VARCHAR(100),
    STATE           VARCHAR(50),
    REGION          VARCHAR(50),
    STORE_TYPE      VARCHAR(50),  -- Flagship | Standard | Express
    MANAGER         VARCHAR(100),
    OPEN_DATE       DATE,
    IS_ACTIVE       BOOLEAN DEFAULT TRUE
);

INSERT INTO SALES_DB.DW.DIM_STORE
    (STORE_ID, STORE_NAME, CITY, STATE, REGION, STORE_TYPE, MANAGER, OPEN_DATE)
VALUES
    ('S01', 'Downtown Flagship', 'New York',     'NY', 'Northeast', 'Flagship',  'Jane Adams',   '2018-03-15'),
    ('S02', 'Westside Mall',     'Los Angeles',  'CA', 'West',      'Standard',  'Mike Chen',    '2019-06-01'),
    ('S03', 'Midtown Express',   'Chicago',      'IL', 'Midwest',   'Express',   'Sara Johnson', '2020-09-10'),
    ('S04', 'Southpark Center',  'Houston',      'TX', 'South',     'Standard',  'Tom Brown',    '2021-01-20');
```

---

#### DIM_CUSTOMER — Customer Dimension (SCD Type 2)

```sql
CREATE OR REPLACE TABLE SALES_DB.DW.DIM_CUSTOMER (
    CUSTOMER_KEY    NUMBER AUTOINCREMENT PRIMARY KEY,  -- Surrogate key
    CUSTOMER_ID     VARCHAR(50)   NOT NULL,            -- Natural key
    FIRST_NAME      VARCHAR(100),
    LAST_NAME       VARCHAR(100),
    EMAIL           VARCHAR(200),
    CITY            VARCHAR(100),
    STATE           VARCHAR(50),
    SEGMENT         VARCHAR(50),   -- Consumer | Corporate | Home Office
    LIFETIME_VALUE  DECIMAL(12,2),
    -- SCD Type 2 columns
    _VALID_FROM     DATE          NOT NULL,
    _VALID_TO       DATE          DEFAULT '9999-12-31',  -- NULL = current record
    _IS_CURRENT     BOOLEAN       DEFAULT TRUE,
    _RECORD_VERSION NUMBER        DEFAULT 1
);

-- Initial customer data
INSERT INTO SALES_DB.DW.DIM_CUSTOMER
    (CUSTOMER_ID, FIRST_NAME, LAST_NAME, EMAIL, CITY, STATE, SEGMENT, LIFETIME_VALUE, _VALID_FROM)
VALUES
    ('C001', 'Alice',  'Johnson',  'alice@example.com', 'New York',    'NY', 'Corporate',  5600.00, '2023-01-01'),
    ('C002', 'Bob',    'Smith',    'bob@example.com',   'Los Angeles', 'CA', 'Consumer',   1200.00, '2023-01-01'),
    ('C003', 'Carol',  'Williams', 'carol@example.com', 'Chicago',     'IL', 'Home Office',3400.00, '2023-03-15'),
    ('C004', 'David',  'Brown',    'david@example.com', 'Houston',     'TX', 'Corporate',   750.00, '2023-06-01'),
    ('C005', 'Eva',    'Martinez', 'eva@example.com',   'Phoenix',     'AZ', 'Consumer',   2100.00, '2023-08-10');
```

---

#### SCD Type 2 Update Procedure

```sql
-- SCD Type 2: When a customer changes segment or city, create new version
CREATE OR REPLACE PROCEDURE SALES_DB.DW.SP_SCD2_UPDATE_CUSTOMER(
    p_customer_id VARCHAR,
    p_new_segment VARCHAR,
    p_new_city    VARCHAR,
    p_new_state   VARCHAR,
    p_effective_date DATE
)
RETURNS VARCHAR
LANGUAGE SQL
AS
$$
DECLARE
    current_segment VARCHAR;
    current_city    VARCHAR;
    current_version NUMBER;
BEGIN
    -- Get current record
    SELECT SEGMENT, CITY, _RECORD_VERSION
    INTO :current_segment, :current_city, :current_version
    FROM SALES_DB.DW.DIM_CUSTOMER
    WHERE CUSTOMER_ID = :p_customer_id AND _IS_CURRENT = TRUE;

    -- Check if anything changed
    IF (:current_segment != :p_new_segment OR :current_city != :p_new_city) THEN
        -- Expire current record
        UPDATE SALES_DB.DW.DIM_CUSTOMER
        SET _VALID_TO    = DATEADD('day', -1, :p_effective_date),
            _IS_CURRENT  = FALSE
        WHERE CUSTOMER_ID = :p_customer_id AND _IS_CURRENT = TRUE;

        -- Insert new version
        INSERT INTO SALES_DB.DW.DIM_CUSTOMER
            (CUSTOMER_ID, FIRST_NAME, LAST_NAME, EMAIL, CITY, STATE,
             SEGMENT, LIFETIME_VALUE, _VALID_FROM, _IS_CURRENT, _RECORD_VERSION)
        SELECT
            CUSTOMER_ID, FIRST_NAME, LAST_NAME, EMAIL,
            :p_new_city, :p_new_state,
            :p_new_segment, LIFETIME_VALUE,
            :p_effective_date, TRUE, :current_version + 1
        FROM SALES_DB.DW.DIM_CUSTOMER
        WHERE CUSTOMER_ID = :p_customer_id
          AND _VALID_TO = DATEADD('day', -1, :p_effective_date);

        RETURN 'UPDATED: New SCD2 version created for ' || :p_customer_id;
    ELSE
        RETURN 'NO CHANGE: Record not updated for ' || :p_customer_id;
    END IF;
END;
$$;

-- Example: Alice moved from Consumer to Corporate on 2024-01-01
CALL SALES_DB.DW.SP_SCD2_UPDATE_CUSTOMER('C001', 'Corporate', 'Boston', 'MA', '2024-01-01');
```

---

### Step 3: Create Fact Table

```sql
CREATE OR REPLACE TABLE SALES_DB.DW.FACT_SALES (
    SALE_KEY        NUMBER AUTOINCREMENT PRIMARY KEY,
    -- Foreign keys to dimensions
    DATE_KEY        NUMBER        REFERENCES SALES_DB.DW.DIM_DATE(DATE_KEY),
    PRODUCT_KEY     NUMBER        REFERENCES SALES_DB.DW.DIM_PRODUCT(PRODUCT_KEY),
    CUSTOMER_KEY    NUMBER        REFERENCES SALES_DB.DW.DIM_CUSTOMER(CUSTOMER_KEY),
    STORE_KEY       NUMBER        REFERENCES SALES_DB.DW.DIM_STORE(STORE_KEY),
    -- Degenerate dimensions
    ORDER_ID        VARCHAR(50),
    ORDER_LINE_NUM  NUMBER,
    -- Measures (additive)
    QUANTITY        NUMBER,
    UNIT_PRICE      DECIMAL(10,2),
    DISCOUNT_AMT    DECIMAL(10,2),
    UNIT_COST       DECIMAL(10,2),
    GROSS_AMOUNT    DECIMAL(12,2),
    NET_AMOUNT      DECIMAL(12,2),
    MARGIN_AMOUNT   DECIMAL(12,2),
    -- Metadata
    _LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

---

### Step 4: Load Fact Table via Metillion

```yaml
pipeline:
  name: "Load_FACT_SALES"
  description: "Load sales facts into DW star schema"

source:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  query: |
    -- Join curated layer with dimension keys
    SELECT
        TO_NUMBER(TO_CHAR(t.TRANSACTION_DATE, 'YYYYMMDD')) AS DATE_KEY,
        p.PRODUCT_KEY,
        c.CUSTOMER_KEY,
        s.STORE_KEY,
        t.TXN_ID            AS ORDER_ID,
        t.TXN_LINE_ID       AS ORDER_LINE_NUM,
        t.QUANTITY,
        t.UNIT_PRICE,
        t.DISCOUNT_AMOUNT   AS DISCOUNT_AMT,
        p.UNIT_COST,
        t.LINE_GROSS        AS GROSS_AMOUNT,
        t.LINE_NET          AS NET_AMOUNT,
        t.LINE_NET - (p.UNIT_COST * t.QUANTITY) AS MARGIN_AMOUNT
    FROM SALES_DB.CURATED.POS_TRANSACTIONS t
    LEFT JOIN SALES_DB.DW.DIM_PRODUCT  p ON t.SKU = p.PRODUCT_ID
    LEFT JOIN SALES_DB.DW.DIM_CUSTOMER c ON t.TXN_ID = c.CUSTOMER_ID  -- simplified join
    LEFT JOIN SALES_DB.DW.DIM_STORE    s ON t.STORE_ID = s.STORE_ID
    WHERE t.TRANSACTION_DATE = '${param.load_date}'

destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: DW
  table: FACT_SALES
  write_mode: append
```

---

### Step 5: Analytical Queries on Star Schema

```sql
-- Monthly revenue by product category
SELECT 
    d.YEAR,
    d.MONTH_NAME,
    p.CATEGORY,
    SUM(f.GROSS_AMOUNT)     AS gross_revenue,
    SUM(f.NET_AMOUNT)       AS net_revenue,
    SUM(f.MARGIN_AMOUNT)    AS margin,
    COUNT(DISTINCT f.ORDER_ID) AS orders
FROM SALES_DB.DW.FACT_SALES f
JOIN SALES_DB.DW.DIM_DATE      d ON f.DATE_KEY    = d.DATE_KEY
JOIN SALES_DB.DW.DIM_PRODUCT   p ON f.PRODUCT_KEY = p.PRODUCT_KEY
WHERE d.YEAR = 2024
GROUP BY d.YEAR, d.MONTH_NUM, d.MONTH_NAME, p.CATEGORY
ORDER BY d.MONTH_NUM, gross_revenue DESC;

-- Customer segment performance
SELECT 
    c.SEGMENT,
    COUNT(DISTINCT f.CUSTOMER_KEY)   AS unique_customers,
    SUM(f.NET_AMOUNT)                AS total_revenue,
    AVG(f.NET_AMOUNT)                AS avg_order_value
FROM SALES_DB.DW.FACT_SALES f
JOIN SALES_DB.DW.DIM_CUSTOMER c ON f.CUSTOMER_KEY = c.CUSTOMER_KEY
WHERE c._IS_CURRENT = TRUE     -- Use current dimension record
GROUP BY c.SEGMENT
ORDER BY total_revenue DESC;

-- Store performance with region rollup
SELECT 
    s.REGION,
    s.STORE_NAME,
    SUM(f.GROSS_AMOUNT)     AS gross_revenue,
    SUM(f.MARGIN_AMOUNT)    AS total_margin,
    ROUND(SUM(f.MARGIN_AMOUNT) / NULLIF(SUM(f.GROSS_AMOUNT), 0) * 100, 2) AS margin_pct
FROM SALES_DB.DW.FACT_SALES f
JOIN SALES_DB.DW.DIM_STORE s ON f.STORE_KEY = s.STORE_KEY
GROUP BY ROLLUP(s.REGION, s.STORE_NAME)
ORDER BY s.REGION, gross_revenue DESC;
```

---

## ✅ Success Criteria

- [ ] All 4 dimension tables created and populated
- [ ] `DIM_DATE` spans 2020–2030 with correct attributes
- [ ] SCD Type 2 creates new version for Alice when segment changes
- [ ] Old Alice record has `_IS_CURRENT = FALSE` and correct `_VALID_TO`
- [ ] `FACT_SALES` correctly joins to all dimension keys
- [ ] Star schema queries return correct grouped results

---

## 🔗 Next Steps

- **Use Case 2.2** — Snowflake Dynamic Tables Integration
- **Use Case 2.3** — Parameterized Pipeline Runs
- **Use Case 2.4** — Error Handling & Dead Letter Queue

---

*Part of the Metillion + Snowflake Zero to Hero Series*
