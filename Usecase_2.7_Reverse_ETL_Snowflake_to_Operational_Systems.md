# Use Case 2.7 — Reverse ETL: Snowflake to Operational Systems

**Level:** 🟠 Advanced  
**Category:** Data Activation  
**Estimated Time:** 3–4 hours

---

## 📋 Overview

Reverse ETL pushes Snowflake-derived insights back into operational tools (CRM, marketing platforms, support systems) — enabling business teams to act on data without leaving their day-to-day tools. Metillion reads enriched Snowflake data and syncs it to destinations like Salesforce, HubSpot, and Intercom.

---

## 🎯 Objective

Read customer scoring and segmentation data from Snowflake and push it back to Salesforce CRM — updating lead scores, segments, and last-purchase dates — so sales reps have real-time intelligence in their workflow.

---

## 🏗️ Architecture

```
[ Snowflake: ANALYTICS Layer ]
  CUSTOMER_360 view (scores, segments, LTV)
        │
        ▼
[ Metillion Reverse ETL Connector ]
  (read, diff, sync)
        │
        ├──→ [ Salesforce CRM: Contact fields ]
        ├──→ [ HubSpot: Contact properties ]
        └──→ [ Intercom: User attributes ]
```

---

## 📁 Sample Snowflake Source Data

```sql
-- Create the customer 360 view for reverse ETL
CREATE OR REPLACE VIEW SALES_DB.ANALYTICS.CUSTOMER_360 AS
SELECT
    c.CUSTOMER_ID,
    c.EMAIL,
    c.FIRST_NAME,
    c.LAST_NAME,
    -- Recency, Frequency, Monetary (RFM) scores
    DATEDIFF('day', MAX(o.ORDER_DATE), CURRENT_DATE()) AS DAYS_SINCE_LAST_ORDER,
    COUNT(DISTINCT o.ORDER_ID)                          AS TOTAL_ORDERS,
    SUM(o.AMOUNT)                                       AS LIFETIME_VALUE,
    AVG(o.AMOUNT)                                       AS AVG_ORDER_VALUE,
    -- RFM Scoring (1-5 scale)
    NTILE(5) OVER (ORDER BY DATEDIFF('day', MAX(o.ORDER_DATE), CURRENT_DATE()) ASC)  AS RECENCY_SCORE,
    NTILE(5) OVER (ORDER BY COUNT(DISTINCT o.ORDER_ID) DESC)                          AS FREQUENCY_SCORE,
    NTILE(5) OVER (ORDER BY SUM(o.AMOUNT) DESC)                                       AS MONETARY_SCORE,
    -- Derived segment
    CASE
        WHEN NTILE(5) OVER (ORDER BY SUM(o.AMOUNT) DESC) >= 4
         AND NTILE(5) OVER (ORDER BY COUNT(DISTINCT o.ORDER_ID) DESC) >= 4 THEN 'Champions'
        WHEN NTILE(5) OVER (ORDER BY DATEDIFF('day', MAX(o.ORDER_DATE), CURRENT_DATE()) ASC) >= 4 THEN 'Loyal'
        WHEN NTILE(5) OVER (ORDER BY DATEDIFF('day', MAX(o.ORDER_DATE), CURRENT_DATE()) ASC) <= 2 THEN 'At Risk'
        ELSE 'Potential Loyalist'
    END AS CUSTOMER_SEGMENT,
    MAX(o.ORDER_DATE) AS LAST_ORDER_DATE,
    MIN(o.ORDER_DATE) AS FIRST_ORDER_DATE,
    CURRENT_TIMESTAMP() AS _SCORE_GENERATED_AT
FROM SALES_DB.PUBLIC.CLEAN_CUSTOMERS c
JOIN SALES_DB.PUBLIC.ORDERS_CLEAN o ON c.CUSTOMER_ID = o.CUSTOMER_ID
GROUP BY c.CUSTOMER_ID, c.EMAIL, c.FIRST_NAME, c.LAST_NAME;

-- Sample data result
SELECT * FROM SALES_DB.ANALYTICS.CUSTOMER_360 ORDER BY LIFETIME_VALUE DESC;
```

**Customer 360 Output:**

| CUSTOMER_ID | EMAIL               | LIFETIME_VALUE | TOTAL_ORDERS | RECENCY_SCORE | SEGMENT           |
|-------------|---------------------|----------------|--------------|---------------|-------------------|
| C001        | alice@example.com   | 5600.00        | 4            | 5             | Champions         |
| C003        | carol@example.com   | 3400.00        | 2            | 4             | Loyal             |
| C005        | eva@example.com     | 2100.00        | 1            | 3             | Potential Loyalist|
| C002        | bob@example.com     | 1200.00        | 3            | 2             | At Risk           |

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Reverse ETL Sync Log Table

```sql
CREATE OR REPLACE TABLE SALES_DB.ANALYTICS.REVERSE_ETL_SYNC_LOG (
    SYNC_ID         NUMBER AUTOINCREMENT PRIMARY KEY,
    PIPELINE_NAME   VARCHAR(200),
    DESTINATION     VARCHAR(100),
    CUSTOMER_ID     VARCHAR(50),
    EMAIL           VARCHAR(200),
    ACTION          VARCHAR(20),    -- INSERT | UPDATE | SKIP
    FIELDS_CHANGED  VARIANT,        -- JSON of what changed
    DEST_RECORD_ID  VARCHAR(100),   -- Salesforce/HubSpot record ID
    SUCCESS         BOOLEAN,
    ERROR_MESSAGE   VARCHAR(1000),
    SYNCED_AT       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Track last sync state to only push changes
CREATE OR REPLACE TABLE SALES_DB.ANALYTICS.REVERSE_ETL_STATE (
    CUSTOMER_ID         VARCHAR(50) PRIMARY KEY,
    DESTINATION         VARCHAR(100),
    LAST_SEGMENT        VARCHAR(100),
    LAST_RECENCY_SCORE  NUMBER,
    LAST_FREQUENCY_SCORE NUMBER,
    LAST_MONETARY_SCORE NUMBER,
    LAST_LIFETIME_VALUE DECIMAL(12,2),
    LAST_SYNC_AT        TIMESTAMP_NTZ
);
```

---

### Step 2: Configure Metillion Reverse ETL Pipeline

```yaml
pipeline:
  name: "Customer360_to_Salesforce"
  description: "Sync Snowflake customer scores and segments back to Salesforce CRM"
  type: reverse_etl

source:
  type: snowflake
  connection: "Snowflake_SALES_DB"
  query: |
    -- Only sync customers where data has changed since last sync
    SELECT 
        c360.*,
        state.LAST_SEGMENT           AS prev_segment,
        state.LAST_LIFETIME_VALUE    AS prev_ltv,
        state.LAST_RECENCY_SCORE     AS prev_recency,
        CASE 
            WHEN state.CUSTOMER_ID IS NULL THEN 'NEW'
            WHEN c360.CUSTOMER_SEGMENT != state.LAST_SEGMENT
              OR ABS(c360.LIFETIME_VALUE - state.LAST_LIFETIME_VALUE) > 50
              OR c360.RECENCY_SCORE != state.LAST_RECENCY_SCORE
            THEN 'CHANGED'
            ELSE 'UNCHANGED'
        END AS sync_action
    FROM SALES_DB.ANALYTICS.CUSTOMER_360 c360
    LEFT JOIN SALES_DB.ANALYTICS.REVERSE_ETL_STATE state
        ON c360.CUSTOMER_ID = state.CUSTOMER_ID
        AND state.DESTINATION = 'SALESFORCE'
    WHERE 
        state.CUSTOMER_ID IS NULL         -- New customer
        OR c360.CUSTOMER_SEGMENT != state.LAST_SEGMENT
        OR ABS(c360.LIFETIME_VALUE - COALESCE(state.LAST_LIFETIME_VALUE, 0)) > 50

# ─── DESTINATION: Salesforce ───
destination:
  type: salesforce
  connection: "${SECRET:SALESFORCE_CONN}"
  object: "Contact"
  match_field: "Email"          # Match Snowflake EMAIL to Salesforce Email field
  write_mode: upsert
  field_mapping:
    EMAIL:              Email
    FIRST_NAME:         FirstName
    LAST_NAME:          LastName
    CUSTOMER_SEGMENT:   Customer_Segment__c        # Custom Salesforce field
    RECENCY_SCORE:      Recency_Score__c
    FREQUENCY_SCORE:    Frequency_Score__c
    MONETARY_SCORE:     Monetary_Score__c
    LIFETIME_VALUE:     Lifetime_Value__c
    TOTAL_ORDERS:       Total_Orders__c
    LAST_ORDER_DATE:    Last_Order_Date__c
    DAYS_SINCE_LAST_ORDER: Days_Since_Last_Order__c
  # Log the Salesforce record ID back to Snowflake
  capture_response:
    id_field: DEST_RECORD_ID

# After Salesforce sync, also push to HubSpot
additional_destinations:
  - type: hubspot
    connection: "${SECRET:HUBSPOT_CONN}"
    object: "contacts"
    match_field: "email"
    field_mapping:
      EMAIL:              email
      CUSTOMER_SEGMENT:   customer_segment
      LIFETIME_VALUE:     lifetime_value
      RECENCY_SCORE:      recency_score

# Update state table after successful sync
post_sync_actions:
  - type: execute_snowflake_sql
    sql: |
      MERGE INTO SALES_DB.ANALYTICS.REVERSE_ETL_STATE AS target
      USING (
          SELECT 
              CUSTOMER_ID,
              'SALESFORCE'        AS DESTINATION,
              CUSTOMER_SEGMENT    AS LAST_SEGMENT,
              RECENCY_SCORE       AS LAST_RECENCY_SCORE,
              FREQUENCY_SCORE     AS LAST_FREQUENCY_SCORE,
              MONETARY_SCORE      AS LAST_MONETARY_SCORE,
              LIFETIME_VALUE      AS LAST_LIFETIME_VALUE,
              CURRENT_TIMESTAMP() AS LAST_SYNC_AT
          FROM SALES_DB.ANALYTICS.CUSTOMER_360
          WHERE CUSTOMER_ID IN (${synced_customer_ids})
      ) AS source
      ON target.CUSTOMER_ID = source.CUSTOMER_ID
         AND target.DESTINATION = source.DESTINATION
      WHEN MATCHED THEN UPDATE SET
          LAST_SEGMENT         = source.LAST_SEGMENT,
          LAST_RECENCY_SCORE   = source.LAST_RECENCY_SCORE,
          LAST_LIFETIME_VALUE  = source.LAST_LIFETIME_VALUE,
          LAST_SYNC_AT         = source.LAST_SYNC_AT
      WHEN NOT MATCHED THEN INSERT VALUES (
          source.CUSTOMER_ID, source.DESTINATION, source.LAST_SEGMENT,
          source.LAST_RECENCY_SCORE, source.LAST_FREQUENCY_SCORE,
          source.LAST_MONETARY_SCORE, source.LAST_LIFETIME_VALUE, source.LAST_SYNC_AT
      );

schedule:
  cron: "0 8 * * *"    # Every morning at 8 AM
```

---

### Step 3: Validate the Sync

```sql
-- Check sync log
SELECT 
    DESTINATION,
    ACTION,
    COUNT(*) AS records,
    COUNT(*) FILTER (WHERE SUCCESS) AS successful,
    COUNT(*) FILTER (WHERE NOT SUCCESS) AS failed
FROM SALES_DB.ANALYTICS.REVERSE_ETL_SYNC_LOG
WHERE SYNCED_AT >= CURRENT_DATE()
GROUP BY DESTINATION, ACTION;

-- View specific sync result
SELECT 
    CUSTOMER_ID,
    DEST_RECORD_ID,       -- Salesforce Contact ID
    FIELDS_CHANGED,
    SUCCESS,
    SYNCED_AT
FROM SALES_DB.ANALYTICS.REVERSE_ETL_SYNC_LOG
WHERE PIPELINE_NAME = 'Customer360_to_Salesforce'
  AND SYNCED_AT >= CURRENT_DATE()
ORDER BY SYNCED_AT DESC;
```

**Expected Sync Log Output:**

| DESTINATION | ACTION | RECORDS | SUCCESSFUL | FAILED |
|-------------|--------|---------|------------|--------|
| SALESFORCE  | UPDATE | 3       | 3          | 0      |
| SALESFORCE  | INSERT | 1       | 1          | 0      |
| HUBSPOT     | UPDATE | 4       | 4          | 0      |

---

## ✅ Success Criteria

- [ ] Only changed records are synced (not full refresh)
- [ ] Salesforce Contact fields updated for all 4 customers
- [ ] HubSpot properties also updated in same run
- [ ] Sync log captures action type, Salesforce record ID, and success status
- [ ] State table updated to reflect latest sync values
- [ ] Next run syncs 0 records (no changes) — idempotent

---

*Part of the Metillion + Snowflake Zero to Hero Series*
