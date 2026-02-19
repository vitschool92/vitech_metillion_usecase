# Use Case 2.5 — Cross-Cloud Data Movement via Snowflake

**Level:** 🔵 Intermediate  
**Category:** Multi-Cloud Architecture  
**Estimated Time:** 3–4 hours

---

## 📋 Overview

Organizations often have data spread across AWS, Azure, and GCP. Snowflake acts as a universal hub, and Metillion orchestrates the movement between clouds using Snowflake External Stages, making cross-cloud data sharing seamless without massive egress costs.

---

## 🎯 Objective

Move sales data from an AWS S3 bucket (source) through Snowflake as the intermediary hub, to a final destination on Azure Blob Storage — using Metillion to orchestrate the pipeline and Snowflake External Stages for zero-copy intermediary processing.

---

## 🏗️ Architecture

```
[ AWS S3 Bucket ]
  s3://sales-data-us/exports/
        │
        ▼ (Snowflake External Stage)
[ Snowflake: Load from S3 Stage ]
        │ (transform and enrich in Snowflake)
        ▼
[ Snowflake Table: SALES_DB.CURATED.ENRICHED_SALES ]
        │ (Snowflake External Stage: Azure)
        ▼
[ Azure Blob: analytics-export-eu/snowflake-exports/ ]
        │
        ▼
[ Azure Synapse / Databricks / Power BI ]
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Snowflake External Stages

```sql
-- ─── AWS S3 Stage (Source) ───
CREATE OR REPLACE STAGE SALES_DB.PUBLIC.S3_SALES_INPUT
    URL = 's3://sales-data-us/exports/'
    CREDENTIALS = (
        AWS_KEY_ID      = '${SECRET:AWS_ACCESS_KEY_ID}'
        AWS_SECRET_KEY  = '${SECRET:AWS_SECRET_ACCESS_KEY}'
    )
    FILE_FORMAT = (
        TYPE = 'CSV'
        FIELD_DELIMITER = ','
        SKIP_HEADER = 1
        NULL_IF = ('NULL', '')
        EMPTY_FIELD_AS_NULL = TRUE
    );

-- ─── Azure Blob Stage (Destination) ───
CREATE OR REPLACE STAGE SALES_DB.PUBLIC.AZURE_ANALYTICS_OUTPUT
    URL = 'azure://analyticsexporteu.blob.core.windows.net/snowflake-exports/'
    CREDENTIALS = (
        AZURE_SAS_TOKEN = '${SECRET:AZURE_BLOB_SAS_TOKEN}'
    )
    FILE_FORMAT = (
        TYPE = 'PARQUET'
        SNAPPY_COMPRESSION = TRUE
    );

-- ─── GCS Stage (optional third cloud) ───
CREATE OR REPLACE STAGE SALES_DB.PUBLIC.GCS_ARCHIVE
    URL = 'gcs://data-archive-gcp/snowflake-backups/'
    CREDENTIALS = (
        GCS_PRIVATE_KEY_ID  = '${SECRET:GCS_KEY_ID}'
        GCS_PRIVATE_KEY     = '${SECRET:GCS_PRIVATE_KEY}'
    )
    FILE_FORMAT = (
        TYPE = 'JSON'
        COMPRESSION = 'GZIP'
    );
```

---

### Step 2: Sample S3 Source Files

**File in S3:** `s3://sales-data-us/exports/sales_2024_01_15.csv`

```csv
txn_id,region,product_code,qty,unit_price,currency,sale_ts,store_id
TXN-AWS-001,Northeast,LP001,2,1200.00,USD,2024-01-15T09:00:00Z,S01
TXN-AWS-002,Northeast,WM001,5,45.50,USD,2024-01-15T10:00:00Z,S01
TXN-AWS-003,West,KY001,1,129.99,USD,2024-01-15T11:00:00Z,S02
TXN-AWS-004,West,MN001,1,450.00,USD,2024-01-15T12:00:00Z,S02
TXN-AWS-005,Midwest,LP001,2,1200.00,USD,2024-01-15T13:00:00Z,S03
TXN-AWS-006,South,SS001,4,110.00,USD,2024-01-15T14:00:00Z,S04
```

---

### Step 3: Load from S3 to Snowflake via COPY INTO

```sql
-- Create staging table for raw S3 data
CREATE OR REPLACE TABLE SALES_DB.STAGING.S3_SALES_RAW (
    TXN_ID          VARCHAR(50),
    REGION          VARCHAR(50),
    PRODUCT_CODE    VARCHAR(50),
    QTY             NUMBER,
    UNIT_PRICE      DECIMAL(10,2),
    CURRENCY        VARCHAR(10),
    SALE_TS         TIMESTAMP_TZ,
    STORE_ID        VARCHAR(20),
    _S3_FILE_NAME   VARCHAR(500),
    _LOAD_TIMESTAMP TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Load from S3 stage
COPY INTO SALES_DB.STAGING.S3_SALES_RAW (
    TXN_ID, REGION, PRODUCT_CODE, QTY, UNIT_PRICE, CURRENCY, SALE_TS, STORE_ID, _S3_FILE_NAME
)
FROM (
    SELECT 
        $1, $2, $3, $4, $5, $6,
        TRY_TO_TIMESTAMP_TZ($7, 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
        $8,
        METADATA$FILENAME
    FROM @SALES_DB.PUBLIC.S3_SALES_INPUT/sales_2024_01_15.csv
)
FILE_FORMAT = (FORMAT_NAME = 'SALES_DB.PUBLIC.S3_SALES_INPUT')
ON_ERROR = CONTINUE
PURGE = FALSE;            -- Don't delete source file after load

-- Check what was loaded
SELECT $1 AS status FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));
```

---

### Step 4: Transform and Enrich in Snowflake

```sql
-- Enrich with product and store details
CREATE OR REPLACE TABLE SALES_DB.CURATED.ENRICHED_SALES AS
SELECT
    s.TXN_ID,
    s.REGION,
    s.STORE_ID,
    st.STORE_NAME,
    st.STATE,
    s.PRODUCT_CODE,
    p.PRODUCT_NAME,
    p.CATEGORY,
    p.SUB_CATEGORY,
    s.QTY                           AS QUANTITY,
    s.UNIT_PRICE,
    p.UNIT_COST,
    s.UNIT_PRICE - p.UNIT_COST      AS UNIT_MARGIN,
    s.QTY * s.UNIT_PRICE            AS GROSS_REVENUE,
    s.QTY * p.UNIT_COST             AS TOTAL_COST,
    s.QTY * (s.UNIT_PRICE - p.UNIT_COST) AS MARGIN_AMOUNT,
    ROUND((s.UNIT_PRICE - p.UNIT_COST) / NULLIF(s.UNIT_PRICE, 0) * 100, 2) AS MARGIN_PCT,
    s.CURRENCY,
    s.SALE_TS,
    DATE(s.SALE_TS)                 AS SALE_DATE,
    HOUR(s.SALE_TS)                 AS SALE_HOUR,
    s._S3_FILE_NAME                 AS SOURCE_FILE,
    CURRENT_TIMESTAMP()             AS _ENRICHED_AT
FROM SALES_DB.STAGING.S3_SALES_RAW s
LEFT JOIN SALES_DB.DW.DIM_PRODUCT p  ON s.PRODUCT_CODE = p.PRODUCT_ID
LEFT JOIN SALES_DB.DW.DIM_STORE   st ON s.STORE_ID     = st.STORE_ID
WHERE s._S3_FILE_NAME LIKE '%2024_01_15%';
```

**Enriched Output (preview):**

| TXN_ID      | REGION    | STORE_NAME      | PRODUCT_NAME   | QTY | GROSS_REVENUE | MARGIN_AMOUNT | MARGIN_PCT |
|-------------|-----------|-----------------|----------------|-----|---------------|---------------|------------|
| TXN-AWS-001 | Northeast | Downtown Flagship | Laptop Pro 15" | 2 | 2400.00       | 700.00        | 29.17      |
| TXN-AWS-002 | Northeast | Downtown Flagship | Wireless Mouse | 5  | 227.50        | 137.50        | 60.44      |
| TXN-AWS-003 | West      | Westside Mall    | Mech Keyboard  | 1  | 129.99        | 74.99         | 57.69      |

---

### Step 5: Export to Azure Blob via Snowflake Stage

```sql
-- Export enriched data to Azure Blob in Parquet format
COPY INTO @SALES_DB.PUBLIC.AZURE_ANALYTICS_OUTPUT/enriched/sales_2024_01_15/
FROM (
    SELECT *
    FROM SALES_DB.CURATED.ENRICHED_SALES
    WHERE SALE_DATE = '2024-01-15'
)
FILE_FORMAT = (TYPE = 'PARQUET' SNAPPY_COMPRESSION = TRUE)
INCLUDE_QUERY_ID = TRUE
SINGLE = FALSE
MAX_FILE_SIZE = 104857600;    -- 100MB per file

-- Check files written to Azure
LIST @SALES_DB.PUBLIC.AZURE_ANALYTICS_OUTPUT/enriched/sales_2024_01_15/;
```

**Files exported to Azure:**
```
azure://analyticsexporteu.blob.core.windows.net/snowflake-exports/enriched/sales_2024_01_15/
  └── data_0_0_0.snappy.parquet  (6 rows, ~2KB)
```

---

### Step 6: Metillion Orchestration Pipeline

```yaml
pipeline:
  name: "CrossCloud_S3_to_Snowflake_to_Azure"
  description: "Move data from AWS S3 → Snowflake → Azure Blob"

steps:
  # Step 1: List new files in S3
  - id: list_s3_files
    type: list_files
    stage: "@SALES_DB.PUBLIC.S3_SALES_INPUT"
    filter: "sales_${param.load_date | replace('-','_')}*.csv"

  # Step 2: Load from S3 to Snowflake
  - id: load_from_s3
    type: execute_snowflake_sql
    depends_on: [list_s3_files]
    sql: |
      COPY INTO SALES_DB.STAGING.S3_SALES_RAW
      FROM @SALES_DB.PUBLIC.S3_SALES_INPUT
      PATTERN = 'sales_${param.load_date | replace("-","_")}.*\\.csv'
      FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=1)
      ON_ERROR = CONTINUE;

  # Step 3: Transform and enrich in Snowflake
  - id: enrich_data
    type: execute_snowflake_procedure
    depends_on: [load_from_s3]
    procedure: "SALES_DB.CURATED.SP_ENRICH_SALES"
    args: ["${param.load_date}"]

  # Step 4: Export to Azure
  - id: export_to_azure
    type: execute_snowflake_sql
    depends_on: [enrich_data]
    sql: |
      COPY INTO @SALES_DB.PUBLIC.AZURE_ANALYTICS_OUTPUT/enriched/sales_${param.load_date | replace("-","_")}/
      FROM (SELECT * FROM SALES_DB.CURATED.ENRICHED_SALES WHERE SALE_DATE = '${param.load_date}')
      FILE_FORMAT = (TYPE='PARQUET' SNAPPY_COMPRESSION=TRUE);

  # Step 5: Archive raw to GCS
  - id: archive_to_gcs
    type: execute_snowflake_sql
    depends_on: [export_to_azure]
    sql: |
      COPY INTO @SALES_DB.PUBLIC.GCS_ARCHIVE/raw/sales_${param.load_date}/
      FROM (SELECT * FROM SALES_DB.STAGING.S3_SALES_RAW WHERE DATE(_LOAD_TIMESTAMP) = '${param.load_date}')
      FILE_FORMAT = (TYPE='JSON' COMPRESSION='GZIP');

parameters:
  load_date:
    type: date
    default: "${YESTERDAY}"

schedule:
  cron: "0 3 * * *"
  timezone: UTC
```

---

### Step 7: Cost Optimization — Smart Partitioning

```sql
-- Partition output files by region to minimize cross-region reads
COPY INTO @SALES_DB.PUBLIC.AZURE_ANALYTICS_OUTPUT/partitioned/
FROM (
    SELECT 
        REGION,
        SALE_DATE,
        *
    FROM SALES_DB.CURATED.ENRICHED_SALES
    WHERE SALE_DATE = '2024-01-15'
)
PARTITION BY (REGION, SALE_DATE)           -- Creates region=X/date=Y/ folder structure
FILE_FORMAT = (TYPE='PARQUET')
MAX_FILE_SIZE = 52428800;                  -- 50MB per partition file

-- Check egress bytes (minimize cross-cloud data transfer)
SELECT 
    QUERY_ID,
    BYTES_WRITTEN,
    ROWS_PRODUCED,
    TOTAL_ELAPSED_TIME / 1000 AS duration_secs
FROM SNOWFLAKE.ACCOUNT_USAGE.COPY_HISTORY
WHERE STAGE_NAME LIKE '%AZURE%'
  AND LAST_LOAD_TIME >= DATEADD('day', -7, CURRENT_TIMESTAMP())
ORDER BY LAST_LOAD_TIME DESC;
```

---

## ✅ Success Criteria

- [ ] S3 stage authenticates and lists files correctly
- [ ] `COPY INTO` loads 6 records from S3 CSV
- [ ] Enrichment join adds `PRODUCT_NAME`, `CATEGORY`, margin metrics
- [ ] Azure Blob export creates Parquet file(s) at correct path
- [ ] GCS archive job stores raw JSON
- [ ] Metillion orchestration runs all 5 steps in order with dependencies
- [ ] Partitioned output creates region-based folder structure

---

*Part of the Metillion + Snowflake Zero to Hero Series*
