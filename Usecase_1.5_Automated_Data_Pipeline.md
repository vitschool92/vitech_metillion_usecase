# Use Case 1.5 — Automated Data Pipeline (Source → Snowflake)

**Level:** 🟡 Beginner (Building Pipelines)  
**Category:** Data Pipeline Automation  
**Estimated Time:** 2–3 hours

---

## 📋 Overview

Moving from manual one-time loads to scheduled, fully automated data pipelines is the hallmark of a functional data platform. This use case demonstrates how to build an end-to-end pipeline in Metillion that connects to a source system (REST API), transforms data on the fly, and loads it into Snowflake on a schedule.

---

## 🎯 Objective

Build a repeatable, scheduled Metillion pipeline that pulls data from a REST API (simulating a CRM), applies basic transformations, and writes clean records to a Snowflake target table — without any manual intervention.

---

## 🏗️ Architecture

```
[ REST API / CRM Source ]
    │
    ▼
[ Metillion Source Connector ]
    │  (HTTP GET, pagination, auth)
    ▼
[ Metillion Transformation Layer ]
    │  (rename, type-cast, derive fields, filter)
    ▼
[ Metillion Snowflake Sink ]
    │  (batch write, error handling)
    ▼
[ Snowflake Target Table ]
    │
    ▼
[ Schedule Trigger / Cron ]
```

---

## 🧩 Prerequisites

- Use Cases 1.1–1.4 completed
- Snowflake connection configured in Metillion
- REST API endpoint available (we simulate one with sample JSON)

---

## 📁 Simulated Source Data (REST API Response)

**Endpoint:** `GET https://api.crm.example.com/v1/contacts?page=1&limit=100`

**Response JSON:**

```json
{
  "status": "success",
  "total": 8,
  "page": 1,
  "data": [
    {
      "id": "C001",
      "firstName": "Alice",
      "lastName": "Johnson",
      "emailAddress": "alice@example.com",
      "phoneNumber": "+1-555-0101",
      "company": "Acme Corp",
      "jobTitle": "VP of Sales",
      "leadScore": 92,
      "lifecycleStage": "customer",
      "createdAt": "2024-01-05T09:00:00Z",
      "updatedAt": "2024-01-15T14:30:00Z",
      "isActive": true,
      "city": "New York",
      "country": "US"
    },
    {
      "id": "C002",
      "firstName": "Bob",
      "lastName": "Smith",
      "emailAddress": "bob@example.com",
      "phoneNumber": "+1-555-0102",
      "company": "TechStart Inc",
      "jobTitle": "CTO",
      "leadScore": 78,
      "lifecycleStage": "lead",
      "createdAt": "2024-01-08T11:00:00Z",
      "updatedAt": "2024-01-20T08:15:00Z",
      "isActive": true,
      "city": "San Francisco",
      "country": "US"
    },
    {
      "id": "C003",
      "firstName": "Carol",
      "lastName": "Williams",
      "emailAddress": "carol@example.com",
      "phoneNumber": "+44-20-7946-0302",
      "company": "London Analytics",
      "jobTitle": "Data Director",
      "leadScore": 85,
      "lifecycleStage": "customer",
      "createdAt": "2024-01-10T13:00:00Z",
      "updatedAt": "2024-01-22T09:45:00Z",
      "isActive": true,
      "city": "London",
      "country": "GB"
    },
    {
      "id": "C004",
      "firstName": "David",
      "lastName": "Brown",
      "emailAddress": null,
      "phoneNumber": "+1-555-0104",
      "company": "RetailMax",
      "jobTitle": "Procurement Manager",
      "leadScore": 45,
      "lifecycleStage": "subscriber",
      "createdAt": "2024-01-12T10:00:00Z",
      "updatedAt": "2024-01-12T10:00:00Z",
      "isActive": false,
      "city": "Dallas",
      "country": "US"
    }
  ]
}
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Target Snowflake Table

```sql
CREATE OR REPLACE TABLE SALES_DB.PUBLIC.CRM_CONTACTS (
    CONTACT_ID          VARCHAR(20)  PRIMARY KEY,
    FIRST_NAME          VARCHAR(100),
    LAST_NAME           VARCHAR(100),
    FULL_NAME           VARCHAR(200),           -- Derived: first + last
    EMAIL_ADDRESS       VARCHAR(200),
    PHONE_NUMBER        VARCHAR(30),
    COMPANY             VARCHAR(200),
    JOB_TITLE           VARCHAR(200),
    LEAD_SCORE          NUMBER,
    LEAD_TIER           VARCHAR(20),            -- Derived: Hot/Warm/Cold
    LIFECYCLE_STAGE     VARCHAR(50),
    IS_ACTIVE           BOOLEAN,
    CITY                VARCHAR(100),
    COUNTRY_CODE        VARCHAR(5),
    CREATED_AT          TIMESTAMP_TZ,
    UPDATED_AT          TIMESTAMP_TZ,
    -- Pipeline metadata
    _PIPELINE_NAME      VARCHAR(200),
    _LOAD_TIMESTAMP     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    _SOURCE_SYSTEM      VARCHAR(100),
    _BATCH_ID           VARCHAR(100)
);
```

---

### Step 2: Define the Metillion Pipeline

```yaml
# Metillion Pipeline Definition
pipeline:
  name: "CRM_Contacts_to_Snowflake"
  description: "Automated sync of CRM contacts into Snowflake daily"
  version: "1.0"
  owner: "data-engineering@company.com"

# ─────────── SOURCE ───────────
source:
  type: rest_api
  base_url: "https://api.crm.example.com/v1"
  endpoint: "/contacts"
  method: GET
  auth:
    type: bearer_token
    token: "${SECRET:CRM_API_TOKEN}"
  pagination:
    type: page_number
    page_param: "page"
    limit_param: "limit"
    limit_value: 100
    data_path: "data"          # JSON path to records array
    total_path: "total"        # JSON path to total count
  headers:
    Accept: "application/json"
    Content-Type: "application/json"
  timeout_seconds: 30
  retry:
    max_attempts: 3
    backoff_seconds: 5

# ─────────── TRANSFORMATIONS ───────────
transformations:
  # Rename camelCase fields to SNAKE_CASE
  - type: rename_columns
    mappings:
      id:             CONTACT_ID
      firstName:      FIRST_NAME
      lastName:       LAST_NAME
      emailAddress:   EMAIL_ADDRESS
      phoneNumber:    PHONE_NUMBER
      company:        COMPANY
      jobTitle:       JOB_TITLE
      leadScore:      LEAD_SCORE
      lifecycleStage: LIFECYCLE_STAGE
      isActive:       IS_ACTIVE
      city:           CITY
      country:        COUNTRY_CODE
      createdAt:      CREATED_AT
      updatedAt:      UPDATED_AT

  # Derive FULL_NAME
  - type: add_column
    name: FULL_NAME
    expression: "CONCAT(FIRST_NAME, ' ', LAST_NAME)"

  # Derive LEAD_TIER based on score
  - type: add_column
    name: LEAD_TIER
    expression: |
      CASE
        WHEN LEAD_SCORE >= 80 THEN 'Hot'
        WHEN LEAD_SCORE >= 50 THEN 'Warm'
        ELSE 'Cold'
      END

  # Add pipeline metadata
  - type: add_column
    name: _PIPELINE_NAME
    expression: "${pipeline.name}"

  - type: add_column
    name: _SOURCE_SYSTEM
    value: "CRM_HUBSPOT"

  - type: add_column
    name: _BATCH_ID
    expression: "${pipeline.run.id}"

  # Type casting
  - type: cast_columns
    columns:
      LEAD_SCORE: integer
      IS_ACTIVE:  boolean
      CREATED_AT: timestamp_tz
      UPDATED_AT: timestamp_tz

  # Filter out invalid records (null email AND inactive)
  - type: filter
    condition: "NOT (EMAIL_ADDRESS IS NULL AND IS_ACTIVE = false)"
    on_filter: log    # log filtered records to audit table

# ─────────── DESTINATION ───────────
destination:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  database: SALES_DB
  schema: PUBLIC
  table: CRM_CONTACTS
  write_mode: upsert
  upsert_key: [CONTACT_ID]
  batch_size: 500
  on_error: skip_and_log

# ─────────── SCHEDULE ───────────
schedule:
  enabled: true
  cron: "0 7 * * *"        # Every day at 7:00 AM UTC
  timezone: "UTC"
  on_failure:
    retry_count: 2
    retry_interval_minutes: 30
    notify_email: ["data-team@company.com"]
    notify_slack: "#data-alerts"
```

---

### Step 3: Run the Pipeline Manually (First Test)

Click **Run Now** in Metillion and observe the logs:

```
[2024-01-15 07:00:00] INFO  Pipeline started: CRM_Contacts_to_Snowflake | Run ID: run_20240115_001
[2024-01-15 07:00:01] INFO  Authenticating with CRM API...
[2024-01-15 07:00:02] INFO  Connection to CRM API established
[2024-01-15 07:00:02] INFO  Fetching page 1 (limit=100)...
[2024-01-15 07:00:03] INFO  Received 4 records from page 1
[2024-01-15 07:00:03] INFO  No more pages. Total records fetched: 4
[2024-01-15 07:00:03] INFO  Applying transformations...
[2024-01-15 07:00:03] INFO  Renaming columns: 14 columns renamed
[2024-01-15 07:00:03] INFO  Derived columns added: FULL_NAME, LEAD_TIER
[2024-01-15 07:00:03] INFO  Type casting completed
[2024-01-15 07:00:03] WARN  Filtering record C004 (null email + inactive): logged to audit
[2024-01-15 07:00:03] INFO  Records after filter: 3
[2024-01-15 07:00:04] INFO  Writing batch 1/1 (3 records) to SALES_DB.PUBLIC.CRM_CONTACTS
[2024-01-15 07:00:05] INFO  UPSERT completed: 3 inserted, 0 updated
[2024-01-15 07:00:05] INFO  Pipeline completed successfully in 5.2 seconds
[2024-01-15 07:00:05] INFO  Total: fetched=4 | transformed=4 | filtered=1 | written=3
```

---

### Step 4: Validate Results in Snowflake

```sql
-- Check loaded records
SELECT 
    CONTACT_ID,
    FULL_NAME,
    EMAIL_ADDRESS,
    COMPANY,
    LEAD_SCORE,
    LEAD_TIER,
    LIFECYCLE_STAGE,
    IS_ACTIVE,
    CITY,
    COUNTRY_CODE,
    _BATCH_ID
FROM SALES_DB.PUBLIC.CRM_CONTACTS
ORDER BY CONTACT_ID;
```

**Expected Output:**

| CONTACT_ID | FULL_NAME       | EMAIL               | COMPANY           | LEAD_SCORE | LEAD_TIER | LIFECYCLE | IS_ACTIVE |
|------------|-----------------|---------------------|-------------------|------------|-----------|-----------|-----------|
| C001       | Alice Johnson   | alice@example.com   | Acme Corp         | 92         | Hot       | customer  | TRUE      |
| C002       | Bob Smith       | bob@example.com     | TechStart Inc     | 78         | Warm      | lead      | TRUE      |
| C003       | Carol Williams  | carol@example.com   | London Analytics  | 85         | Hot       | customer  | TRUE      |

---

### Step 5: Verify Schedule is Active

```yaml
# Check pipeline schedule status in Metillion
pipeline_status:
  name: "CRM_Contacts_to_Snowflake"
  schedule_status: ACTIVE
  last_run: "2024-01-15 07:00:05 UTC"
  last_run_status: SUCCESS
  next_run: "2024-01-16 07:00:00 UTC"
  avg_duration_seconds: 5.2
  success_rate_7d: 100%
```

---

## 📊 Pipeline Run Summary Report Query

```sql
-- Create a pipeline run log table
CREATE TABLE IF NOT EXISTS SALES_DB.PUBLIC.PIPELINE_RUN_LOG (
    RUN_ID          VARCHAR(100),
    PIPELINE_NAME   VARCHAR(200),
    STATUS          VARCHAR(20),
    RECORDS_FETCHED NUMBER,
    RECORDS_WRITTEN NUMBER,
    RECORDS_FAILED  NUMBER,
    START_TIME      TIMESTAMP_NTZ,
    END_TIME        TIMESTAMP_NTZ,
    DURATION_SECS   NUMBER
);

-- Query pipeline performance
SELECT 
    PIPELINE_NAME,
    DATE(START_TIME)            AS run_date,
    COUNT(*)                    AS total_runs,
    COUNT(*) FILTER (WHERE STATUS = 'SUCCESS') AS successful,
    COUNT(*) FILTER (WHERE STATUS = 'FAILED')  AS failed,
    SUM(RECORDS_WRITTEN)        AS total_records_written,
    ROUND(AVG(DURATION_SECS),1) AS avg_duration_secs
FROM SALES_DB.PUBLIC.PIPELINE_RUN_LOG
WHERE PIPELINE_NAME = 'CRM_Contacts_to_Snowflake'
GROUP BY PIPELINE_NAME, DATE(START_TIME)
ORDER BY run_date DESC;
```

---

## ✅ Success Criteria

- [ ] Pipeline runs end-to-end without errors
- [ ] `FULL_NAME` and `LEAD_TIER` columns correctly derived
- [ ] Record C004 (null email + inactive) filtered and logged
- [ ] Schedule shows ACTIVE status and next run time
- [ ] UPSERT correctly identifies new vs existing records
- [ ] Pipeline run log records timing and record counts

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| API 401 Unauthorized | Expired token | Rotate CRM API token and update secret |
| Pagination loop | Wrong `total_path` config | Check API response structure |
| Type cast error | Unexpected date format | Add explicit format string to cast config |
| Upsert conflict | Primary key mismatch | Verify `upsert_key` matches unique ID field |
| Schedule not firing | Metillion scheduler paused | Check scheduler service status in Metillion admin |

---

## 🔗 Next Steps

- **Use Case 1.6** — Incremental Data Load
- **Use Case 1.7** — Data Type Transformation & Cleansing
- **Use Case 1.8** — Multi-Source Fan-In to Snowflake

---

*Part of the Metillion + Snowflake Zero to Hero Series*
