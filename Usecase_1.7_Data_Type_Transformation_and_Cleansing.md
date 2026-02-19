# Use Case 1.7 — Data Type Transformation & Cleansing

**Level:** 🟡 Beginner (Building Pipelines)  
**Category:** Data Quality  
**Estimated Time:** 2–3 hours

---

## 📋 Overview

Raw source data is almost never perfectly clean. Phone numbers have inconsistent formats, dates come in multiple styles, text has extra whitespace, and numeric fields contain embedded currency symbols. This use case walks through a comprehensive data cleansing and transformation pipeline using Metillion before writing to Snowflake.

---

## 🎯 Objective

Transform messy, inconsistent raw data from a source file into clean, standardized records in Snowflake, using Metillion's transformation layer and Snowflake SQL for data quality enforcement.

---

## 🏗️ Architecture

```
[ Dirty Source Data (CSV/DB) ]
    │
    ▼
[ Metillion Cleansing Layer ]
    │  ├─ Trim whitespace
    │  ├─ Normalize dates
    │  ├─ Parse phone numbers
    │  ├─ Handle nulls & defaults
    │  ├─ Strip currency symbols
    │  └─ Uppercase/lowercase normalization
    ▼
[ Snowflake Clean Table ]
    │
    ▼
[ Data Quality Audit Table ]
```

---

## 📁 Sample Dirty Data

**Filename:** `dirty_customers.csv`

```csv
cust_id,name,email,phone,dob,revenue,country,created
C001,"  Alice Johnson  ",ALICE@EXAMPLE.COM,+1(555)010-1,01/15/1990,"$1,250.50",US,2024-01-05
C002,bob smith,bob@example.com,555.010.2,1985-08-22,"900",USA,05-Jan-2024
C003,"Carol  Williams",carol@EXAMPLE.com,(555) 010-3,22-03-1992,"$3,400.00",United States,2024/01/10
C004,DAVID BROWN,,555-0104,1978/11/30,750.25,us,January 12 2024
C005,Eva Martinez,eva@example.com,+15550105,1995-07-04,"  $2,100  ",US,2024-01-05
C006,Frank Lee,FRANK@example.com,NOT AVAILABLE,1990-03-15,NULL,USA,2024-01-06
C007,,grace@example.com,555 010 7,1988-12-01,500.00,US,2024-01-07
C008,Henry Wilson,henry,5550108,1975-05-20,-150.00,US,01/08/2024
```

**Problems identified:**
1. Leading/trailing spaces in names
2. Mixed case emails (should be lowercase)
3. Phone numbers in 5 different formats
4. Dates in 6 different formats
5. Revenue with `$`, `,`, spaces, and `NULL` string
6. Country names inconsistent (`US`, `USA`, `United States`)
7. Empty name (row 7)
8. Invalid email (row 8 — `henry` is not a valid email)
9. Negative revenue (row 8)

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Snowflake Tables

```sql
-- Raw staging table (store exactly as received)
CREATE OR REPLACE TABLE SALES_DB.STAGING.RAW_CUSTOMERS_DIRTY (
    CUST_ID     VARCHAR(20),
    NAME        VARCHAR(500),
    EMAIL       VARCHAR(500),
    PHONE       VARCHAR(100),
    DOB         VARCHAR(50),
    REVENUE     VARCHAR(50),
    COUNTRY     VARCHAR(100),
    CREATED     VARCHAR(50),
    _LOAD_TIME  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _SOURCE_FILE VARCHAR(300)
);

-- Clean target table (strict types)
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.CLEAN_CUSTOMERS (
    CUSTOMER_ID     VARCHAR(20)     PRIMARY KEY,
    FULL_NAME       VARCHAR(200)    NOT NULL,
    FIRST_NAME      VARCHAR(100),
    LAST_NAME       VARCHAR(100),
    EMAIL           VARCHAR(200),
    EMAIL_VALID     BOOLEAN,
    PHONE_CLEAN     VARCHAR(20),
    DATE_OF_BIRTH   DATE,
    AGE_YEARS       NUMBER,
    REVENUE         DECIMAL(12,2),
    COUNTRY_CODE    CHAR(2),
    COUNTRY_NAME    VARCHAR(100),
    CREATED_DATE    DATE,
    -- Data quality flags
    DQ_HAS_EMAIL    BOOLEAN,
    DQ_HAS_PHONE    BOOLEAN,
    DQ_HAS_DOB      BOOLEAN,
    DQ_REVENUE_VALID BOOLEAN,
    DQ_SCORE        NUMBER,         -- 0-100 quality score
    -- Metadata
    _LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Data quality audit table (tracks rejected / flagged rows)
CREATE OR REPLACE TABLE SALES_DB.STAGING.DQ_AUDIT_LOG (
    AUDIT_ID        NUMBER AUTOINCREMENT,
    PIPELINE_NAME   VARCHAR(200),
    SOURCE_ROW_ID   VARCHAR(50),
    ISSUE_TYPE      VARCHAR(100),
    ISSUE_FIELD     VARCHAR(100),
    ORIGINAL_VALUE  VARCHAR(500),
    CLEANED_VALUE   VARCHAR(500),
    ACTION_TAKEN    VARCHAR(50),   -- FIXED | NULLED | REJECTED | WARNED
    AUDIT_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);
```

---

### Step 2: Configure Metillion Cleansing Pipeline

```yaml
pipeline:
  name: "Customer_Cleansing_Pipeline"
  description: "Cleanse and standardize dirty customer data before loading to Snowflake"

source:
  type: file
  format: csv
  path: "/data/input/dirty_customers.csv"
  options:
    has_header: true
    delimiter: ","
    quote_character: '"'
    null_values: ["", "NULL", "N/A", "NOT AVAILABLE"]

# ─────────── TRANSFORMATION STEPS ───────────
transformations:

  # STEP 1: Trim all string columns
  - type: trim_whitespace
    columns: [name, email, phone, dob, revenue, country]
    trim_type: both

  # STEP 2: Normalize name (Title Case, collapse double spaces)
  - type: string_transform
    column: name
    operations:
      - type: title_case
      - type: regex_replace
        pattern: "\\s{2,}"
        replacement: " "

  # STEP 3: Derive first/last name
  - type: split_column
    source: name
    delimiter: " "
    targets:
      - column: first_name
        index: 0
      - column: last_name
        index: 1
        remainder: true    # everything after first word

  # STEP 4: Lowercase email
  - type: string_transform
    column: email
    operations:
      - type: lowercase

  # STEP 5: Validate email
  - type: add_column
    name: email_valid
    expression: "REGEXP_LIKE(email, '^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$')"

  # STEP 6: Clean phone — strip all non-digits, then format
  - type: string_transform
    column: phone
    operations:
      - type: regex_replace
        pattern: "[^0-9]"
        replacement: ""
  - type: add_column
    name: phone_clean
    expression: |
      CASE
        WHEN LENGTH(phone) = 10 THEN CONCAT('+1', phone)
        WHEN LENGTH(phone) = 11 AND LEFT(phone,1) = '1' THEN CONCAT('+', phone)
        ELSE NULL
      END

  # STEP 7: Parse dates (handle 6 different formats)
  - type: multi_format_date_parse
    column: dob
    target_column: date_of_birth
    target_type: date
    formats:
      - "MM/dd/yyyy"
      - "yyyy-MM-dd"
      - "dd-MM-yyyy"
      - "yyyy/MM/dd"
      - "dd-MMM-yyyy"
      - "MMMM dd yyyy"
    on_error: null

  - type: multi_format_date_parse
    column: created
    target_column: created_date
    target_type: date
    formats:
      - "yyyy-MM-dd"
      - "dd-MMM-yyyy"
      - "yyyy/MM/dd"
      - "MM/dd/yyyy"
      - "MMMM dd yyyy"
    on_error: null

  # STEP 8: Clean revenue — strip $, commas, whitespace → parse decimal
  - type: string_transform
    column: revenue
    operations:
      - type: regex_replace
        pattern: "[$,\\s]"
        replacement: ""
  - type: cast_column
    column: revenue
    type: decimal
    precision: 12
    scale: 2
    on_error: null

  # STEP 9: Validate revenue (must be >= 0)
  - type: conditional_null
    column: revenue
    condition: "revenue < 0"
    log_to_audit: true

  # STEP 10: Normalize country → 2-letter ISO code
  - type: lookup_replace
    column: country
    target_column: country_code
    lookup:
      "US": "US"
      "USA": "US"
      "United States": "US"
      "GB": "GB"
      "UK": "GB"
      "United Kingdom": "GB"
    default: "XX"   # Unknown

  - type: lookup_replace
    column: country_code
    target_column: country_name
    lookup:
      "US": "United States"
      "GB": "United Kingdom"
    default: "Unknown"

  # STEP 11: Derive age from DOB
  - type: add_column
    name: age_years
    expression: "DATEDIFF('year', date_of_birth, CURRENT_DATE())"

  # STEP 12: Compute data quality score (0-100)
  - type: add_column
    name: dq_has_email
    expression: "email IS NOT NULL AND email_valid = true"

  - type: add_column
    name: dq_has_phone
    expression: "phone_clean IS NOT NULL"

  - type: add_column
    name: dq_has_dob
    expression: "date_of_birth IS NOT NULL"

  - type: add_column
    name: dq_revenue_valid
    expression: "revenue IS NOT NULL AND revenue >= 0"

  - type: add_column
    name: dq_score
    expression: |
      (CASE WHEN name IS NOT NULL THEN 25 ELSE 0 END) +
      (CASE WHEN dq_has_email    THEN 25 ELSE 0 END) +
      (CASE WHEN dq_has_phone    THEN 25 ELSE 0 END) +
      (CASE WHEN dq_revenue_valid THEN 25 ELSE 0 END)

  # STEP 13: Reject rows with no name
  - type: filter
    condition: "name IS NOT NULL AND TRIM(name) != ''"
    on_reject: route_to_audit
    reject_reason: "MISSING_NAME"

destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: PUBLIC
  table: CLEAN_CUSTOMERS
  column_mapping:
    cust_id:       CUSTOMER_ID
    name:          FULL_NAME
    first_name:    FIRST_NAME
    last_name:     LAST_NAME
    email:         EMAIL
    email_valid:   EMAIL_VALID
    phone_clean:   PHONE_CLEAN
    date_of_birth: DATE_OF_BIRTH
    age_years:     AGE_YEARS
    revenue:       REVENUE
    country_code:  COUNTRY_CODE
    country_name:  COUNTRY_NAME
    created_date:  CREATED_DATE
    dq_has_email:  DQ_HAS_EMAIL
    dq_has_phone:  DQ_HAS_PHONE
    dq_has_dob:    DQ_HAS_DOB
    dq_revenue_valid: DQ_REVENUE_VALID
    dq_score:      DQ_SCORE
  write_mode: upsert
  upsert_key: [CUSTOMER_ID]
```

---

### Step 3: Review Transformation Results

After pipeline run, validate in Snowflake:

```sql
SELECT 
    CUSTOMER_ID,
    FULL_NAME,
    EMAIL,
    EMAIL_VALID,
    PHONE_CLEAN,
    DATE_OF_BIRTH,
    AGE_YEARS,
    REVENUE,
    COUNTRY_CODE,
    DQ_SCORE
FROM SALES_DB.PUBLIC.CLEAN_CUSTOMERS
ORDER BY CUSTOMER_ID;
```

**Expected Output:**

| CUST_ID | FULL_NAME       | EMAIL               | EMAIL_VALID | PHONE_CLEAN  | DOB        | AGE | REVENUE  | CTRY | DQ_SCORE |
|---------|-----------------|---------------------|-------------|--------------|------------|-----|----------|------|----------|
| C001    | Alice Johnson   | alice@example.com   | TRUE        | +15550101    | 1990-01-15 | 34  | 1250.50  | US   | 100      |
| C002    | Bob Smith       | bob@example.com     | TRUE        | +15550102    | 1985-08-22 | 39  | 900.00   | US   | 100      |
| C003    | Carol Williams  | carol@example.com   | TRUE        | +15550103    | 1992-03-22 | 32  | 3400.00  | US   | 100      |
| C004    | David Brown     | NULL                | NULL        | +15550104    | 1978-11-30 | 46  | 750.25   | US   | 75       |
| C005    | Eva Martinez    | eva@example.com     | TRUE        | +15550105    | 1995-07-04 | 29  | 2100.00  | US   | 100      |
| C006    | Frank Lee       | frank@example.com   | TRUE        | NULL         | 1990-03-15 | 34  | NULL     | US   | 50       |
| C008    | Henry Wilson    | NULL (invalid)      | FALSE       | +15550108    | 1975-05-20 | 49  | NULL     | US   | 50       |

*Row C007 rejected (missing name) and logged to DQ audit.*

---

### Step 4: Check DQ Audit Log

```sql
-- View rejected and flagged records
SELECT 
    SOURCE_ROW_ID,
    ISSUE_TYPE,
    ISSUE_FIELD,
    ORIGINAL_VALUE,
    CLEANED_VALUE,
    ACTION_TAKEN
FROM SALES_DB.STAGING.DQ_AUDIT_LOG
ORDER BY AUDIT_TIMESTAMP DESC;
```

| SOURCE_ROW_ID | ISSUE_TYPE     | ISSUE_FIELD | ORIGINAL_VALUE | CLEANED_VALUE | ACTION_TAKEN |
|---------------|----------------|-------------|----------------|---------------|--------------|
| C007          | MISSING_NAME   | name        | (empty)        | NULL          | REJECTED     |
| C008          | NEGATIVE_VALUE | revenue     | -150.00        | NULL          | NULLED       |
| C006          | NULL_VALUE     | revenue     | NULL           | NULL          | WARNED       |
| C008          | INVALID_EMAIL  | email       | henry          | NULL          | NULLED       |

---

### Step 5: Data Quality Summary Report

```sql
-- DQ summary report
SELECT
    COUNT(*)                                            AS total_records,
    COUNT(*) FILTER (WHERE DQ_SCORE = 100)             AS perfect_records,
    COUNT(*) FILTER (WHERE DQ_SCORE >= 75)             AS high_quality,
    COUNT(*) FILTER (WHERE DQ_SCORE BETWEEN 50 AND 74) AS medium_quality,
    COUNT(*) FILTER (WHERE DQ_SCORE < 50)              AS low_quality,
    COUNT(*) FILTER (WHERE EMAIL_VALID = TRUE)          AS valid_emails,
    COUNT(*) FILTER (WHERE PHONE_CLEAN IS NOT NULL)     AS valid_phones,
    COUNT(*) FILTER (WHERE REVENUE IS NULL)             AS missing_revenue,
    ROUND(AVG(DQ_SCORE), 1)                            AS avg_dq_score
FROM SALES_DB.PUBLIC.CLEAN_CUSTOMERS;
```

---

## ✅ Success Criteria

- [ ] All 6 date format variations parsed correctly
- [ ] Phone numbers normalized to E.164 format (`+1XXXXXXXXXX`)
- [ ] Emails lowercased and validated
- [ ] Country codes standardized to ISO 2-letter codes
- [ ] Revenue `$` signs, commas, and spaces stripped
- [ ] Negative revenue set to NULL and logged
- [ ] Row C007 (no name) rejected and logged to audit table
- [ ] DQ score calculated for every record

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| Date parse fails | Unexpected format | Add format to `formats` list and re-run |
| Revenue still has commas | Regex didn't match locale | Use `[$,\\s]` pattern to cover all cases |
| Phone clean returns NULL | Non-standard characters | Add more character classes to strip regex |
| DQ score is 0 | Boolean expressions evaluating wrong | Debug each `dq_has_*` column individually |

---

## 🔗 Next Steps

- **Use Case 1.8** — Multi-Source Fan-In to Snowflake
- **Use Case 1.9** — ELT Pipeline with Snowflake as Transformation Engine

---

*Part of the Metillion + Snowflake Zero to Hero Series*
