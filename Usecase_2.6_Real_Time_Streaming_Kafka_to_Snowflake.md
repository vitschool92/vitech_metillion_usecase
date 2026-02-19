# Use Case 2.6 — Real-Time Streaming to Snowflake (Kafka → Snowflake)

**Level:** 🟠 Advanced (Real-Time & Analytics)  
**Category:** Streaming Data  
**Estimated Time:** 4–5 hours

---

## 📋 Overview

Real-time event streaming from Kafka into Snowflake enables sub-minute data freshness — critical for fraud detection, inventory monitoring, and live dashboards. This use case sets up a Kafka-to-Snowflake streaming pipeline using Metillion as the orchestrator and Snowpipe for micro-batch ingestion.

---

## 🎯 Objective

Stream click-stream and transaction events from a Kafka topic into Snowflake using Metillion's Kafka connector and Snowpipe, achieving sub-minute latency with automatic schema evolution support.

---

## 🏗️ Architecture

```
[ Event Producers ]
  (Web App, Mobile App, POS)
        │
        ▼
[ Apache Kafka ]
  Topic: sales.transactions.v1
        │
        ▼
[ Metillion Kafka Consumer ]
  (deserialize, transform, batch)
        │
        ▼
[ S3/Azure Blob Staging Area ]
  (micro-batch files every 30s)
        │
        ▼
[ Snowpipe (auto-ingest) ]
  (SQS notification trigger)
        │
        ▼
[ Snowflake: STREAMING_EVENTS table ]
        │
        ▼
[ Dynamic Tables → Real-Time Dashboards ]
```

---

## 📁 Sample Kafka Events (JSON messages)

```json
{"event_id":"EVT-001","event_type":"PURCHASE","session_id":"S-A1B2","user_id":"U-001","product_id":"LP001","quantity":1,"unit_price":1200.00,"currency":"USD","store_type":"ONLINE","region":"Northeast","device":"desktop","ts":"2024-01-15T09:00:01.123Z","metadata":{"promo_code":"SAVE10","referral":"google"}}
{"event_id":"EVT-002","event_type":"ADD_TO_CART","session_id":"S-C3D4","user_id":"U-002","product_id":"WM001","quantity":2,"unit_price":45.50,"currency":"USD","store_type":"ONLINE","region":"West","device":"mobile","ts":"2024-01-15T09:00:15.456Z","metadata":{"promo_code":null,"referral":"direct"}}
{"event_id":"EVT-003","event_type":"PURCHASE","session_id":"S-E5F6","user_id":"U-003","product_id":"KY001","quantity":1,"unit_price":129.99,"currency":"USD","store_type":"STORE","region":"Midwest","device":"kiosk","ts":"2024-01-15T09:00:45.789Z","metadata":{"promo_code":null,"referral":null}}
{"event_id":"EVT-004","event_type":"REFUND","session_id":"S-G7H8","user_id":"U-001","product_id":"MN001","quantity":1,"unit_price":450.00,"currency":"USD","store_type":"ONLINE","region":"Northeast","device":"desktop","ts":"2024-01-15T09:01:10.012Z","metadata":{"reason":"DEFECTIVE","original_order":"ORD-9001"}}
{"event_id":"EVT-005","event_type":"PURCHASE","session_id":"S-I9J0","user_id":"U-004","product_id":"SS001","quantity":2,"unit_price":110.00,"currency":"USD","store_type":"ONLINE","region":"South","device":"tablet","ts":"2024-01-15T09:01:30.345Z","metadata":{"promo_code":"FLASH20","referral":"email"}}
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Create Snowflake Streaming Table

```sql
-- Main streaming events table
CREATE OR REPLACE TABLE SALES_DB.STREAMING.SALES_EVENTS_STREAM (
    EVENT_ID        VARCHAR(50)  PRIMARY KEY,
    EVENT_TYPE      VARCHAR(30),    -- PURCHASE | ADD_TO_CART | REFUND | VIEW
    SESSION_ID      VARCHAR(50),
    USER_ID         VARCHAR(50),
    PRODUCT_ID      VARCHAR(50),
    QUANTITY        NUMBER,
    UNIT_PRICE      DECIMAL(10,2),
    CURRENCY        VARCHAR(10),
    STORE_TYPE      VARCHAR(20),    -- ONLINE | STORE | APP
    REGION          VARCHAR(50),
    DEVICE          VARCHAR(30),
    PROMO_CODE      VARCHAR(50),
    REFERRAL        VARCHAR(100),
    EVENT_METADATA  VARIANT,        -- Raw metadata JSON
    EVENT_TS        TIMESTAMP_TZ,
    -- Kafka metadata
    KAFKA_TOPIC     VARCHAR(200),
    KAFKA_PARTITION NUMBER,
    KAFKA_OFFSET    NUMBER,
    KAFKA_TIMESTAMP TIMESTAMP_TZ,
    -- Load metadata
    _SNOWPIPE_LOAD_TIME TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Create Snowpipe for auto-ingestion
CREATE OR REPLACE PIPE SALES_DB.STREAMING.PIPE_SALES_EVENTS
    AUTO_INGEST = TRUE
AS
COPY INTO SALES_DB.STREAMING.SALES_EVENTS_STREAM (
    EVENT_ID, EVENT_TYPE, SESSION_ID, USER_ID, PRODUCT_ID,
    QUANTITY, UNIT_PRICE, CURRENCY, STORE_TYPE, REGION, DEVICE,
    PROMO_CODE, REFERRAL, EVENT_METADATA, EVENT_TS,
    KAFKA_TOPIC, KAFKA_PARTITION, KAFKA_OFFSET, KAFKA_TIMESTAMP
)
FROM (
    SELECT
        $1:event_id::VARCHAR,
        $1:event_type::VARCHAR,
        $1:session_id::VARCHAR,
        $1:user_id::VARCHAR,
        $1:product_id::VARCHAR,
        $1:quantity::NUMBER,
        $1:unit_price::DECIMAL(10,2),
        $1:currency::VARCHAR,
        $1:store_type::VARCHAR,
        $1:region::VARCHAR,
        $1:device::VARCHAR,
        $1:metadata:promo_code::VARCHAR,
        $1:metadata:referral::VARCHAR,
        $1:metadata,
        TRY_TO_TIMESTAMP_TZ($1:ts::VARCHAR),
        METADATA$FILENAME,          -- Using as kafka_topic proxy
        0,                          -- kafka_partition placeholder
        METADATA$ROW_NUMBER,        -- Using as offset proxy
        CURRENT_TIMESTAMP()
    FROM @SALES_DB.STREAMING.STAGE_KAFKA_MICRO_BATCHES
)
FILE_FORMAT = (TYPE='JSON' STRIP_OUTER_ARRAY=TRUE);

-- Get Snowpipe SQS notification ARN (for S3 integration)
SHOW PIPES;
-- Grab the notification_channel value and configure S3 SQS notification
```

---

### Step 2: Configure Metillion Kafka Connector

```yaml
# Metillion Kafka → Snowflake Streaming Pipeline
pipeline:
  name: "Kafka_Sales_Stream_to_Snowflake"
  type: streaming
  description: "Real-time Kafka consumer → micro-batch → Snowflake via Snowpipe"

source:
  type: kafka
  bootstrap_servers: "${SECRET:KAFKA_BROKERS}"    # kafka1:9092,kafka2:9092
  topics:
    - sales.transactions.v1
    - sales.transactions.v2
  consumer_group: "metillion-snowflake-consumer"
  auth:
    type: SASL_SSL
    mechanism: PLAIN
    username: "${SECRET:KAFKA_USERNAME}"
    password: "${SECRET:KAFKA_PASSWORD}"
  deserialization:
    value_format: json
    schema_registry: "${SECRET:SCHEMA_REGISTRY_URL}"
  consumer_config:
    auto.offset.reset: earliest
    max.poll.records: 500
    fetch.min.bytes: 1024
    fetch.max.wait.ms: 500

# Micro-batch configuration (how often to flush to staging)
micro_batch:
  max_records: 5000          # Flush after this many records
  max_wait_seconds: 30       # Or after this many seconds (whichever comes first)
  file_format: json
  compression: gzip

transformations:
  # Flatten metadata fields for Snowflake
  - type: add_column
    name: PROMO_CODE
    expression: "${record.metadata.promo_code}"

  - type: add_column
    name: REFERRAL
    expression: "${record.metadata.referral}"

  # Add Kafka metadata
  - type: add_column
    name: KAFKA_TOPIC
    expression: "${record.kafka.topic}"

  - type: add_column
    name: KAFKA_PARTITION
    expression: "${record.kafka.partition}"

  - type: add_column
    name: KAFKA_OFFSET
    expression: "${record.kafka.offset}"

  - type: add_column
    name: KAFKA_TIMESTAMP
    expression: "${record.kafka.timestamp}"

# Write micro-batches to S3 staging area
staging:
  type: s3
  bucket: "snowflake-streaming-staging"
  prefix: "kafka-micro-batches/"
  connection: "AWS_S3_Connection"

# Snowpipe handles the rest automatically (triggered by S3 SQS notification)
snowpipe:
  pipe_name: "SALES_DB.STREAMING.PIPE_SALES_EVENTS"
  monitor: true
  alert_on_lag_minutes: 5      # Alert if Snowpipe falls behind

# Monitoring
monitoring:
  metrics_interval_seconds: 60
  metrics_destination: "SALES_DB.STREAMING.KAFKA_CONSUMER_METRICS"
  alert_on_consumer_lag_records: 10000
```

---

### Step 3: Monitor the Streaming Pipeline

```sql
-- Check Snowpipe ingestion status
SELECT 
    SYSTEM$PIPE_STATUS('SALES_DB.STREAMING.PIPE_SALES_EVENTS');

-- View recent Snowpipe load history
SELECT 
    PIPE_NAME,
    FILE_NAME,
    ROWS_LOADED,
    ROWS_PARSED,
    ERROR_COUNT,
    FIRST_COMMIT_TIME,
    LAST_LOAD_TIME,
    DATEDIFF('second', FIRST_COMMIT_TIME, LAST_LOAD_TIME) AS LOAD_LATENCY_SECS
FROM INFORMATION_SCHEMA.LOAD_HISTORY
WHERE PIPE_NAME = 'SALES_DB.STREAMING.PIPE_SALES_EVENTS'
  AND LAST_LOAD_TIME >= DATEADD('hour', -1, CURRENT_TIMESTAMP())
ORDER BY LAST_LOAD_TIME DESC;

-- Check consumer lag metrics
SELECT 
    RECORDED_AT,
    TOPIC,
    PARTITION_ID,
    CONSUMER_OFFSET,
    LOG_END_OFFSET,
    LOG_END_OFFSET - CONSUMER_OFFSET AS LAG_RECORDS
FROM SALES_DB.STREAMING.KAFKA_CONSUMER_METRICS
WHERE RECORDED_AT >= DATEADD('minute', -30, CURRENT_TIMESTAMP())
ORDER BY RECORDED_AT DESC, LAG_RECORDS DESC;
```

---

### Step 4: Real-Time Analytics on Streaming Data

```sql
-- Live event counts by type (last 5 minutes)
SELECT 
    EVENT_TYPE,
    COUNT(*) AS event_count,
    SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN QUANTITY * UNIT_PRICE ELSE 0 END) AS revenue,
    COUNT(DISTINCT USER_ID) AS unique_users
FROM SALES_DB.STREAMING.SALES_EVENTS_STREAM
WHERE EVENT_TS >= DATEADD('minute', -5, CURRENT_TIMESTAMP())
GROUP BY EVENT_TYPE
ORDER BY event_count DESC;

-- Rolling 1-hour revenue by region
SELECT 
    REGION,
    DATE_TRUNC('minute', EVENT_TS) AS MINUTE_BUCKET,
    COUNT(*) FILTER (WHERE EVENT_TYPE = 'PURCHASE') AS purchases,
    SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN QUANTITY * UNIT_PRICE ELSE 0 END) AS revenue,
    SUM(CASE WHEN EVENT_TYPE = 'REFUND'   THEN QUANTITY * UNIT_PRICE ELSE 0 END) AS refunds,
    SUM(CASE WHEN EVENT_TYPE = 'PURCHASE' THEN QUANTITY * UNIT_PRICE ELSE 0 END)
    - SUM(CASE WHEN EVENT_TYPE = 'REFUND' THEN QUANTITY * UNIT_PRICE ELSE 0 END) AS net_revenue
FROM SALES_DB.STREAMING.SALES_EVENTS_STREAM
WHERE EVENT_TS >= DATEADD('hour', -1, CURRENT_TIMESTAMP())
GROUP BY REGION, DATE_TRUNC('minute', EVENT_TS)
ORDER BY MINUTE_BUCKET DESC, REGION;
```

**Live Output (sample):**

| EVENT_TYPE  | EVENT_COUNT | REVENUE | UNIQUE_USERS |
|-------------|-------------|---------|--------------|
| PURCHASE    | 3           | 1439.99 | 3            |
| ADD_TO_CART | 1           | 0.00    | 1            |
| REFUND      | 1           | 450.00  | 1            |

---

### Step 5: Schema Evolution Handling

```sql
-- When Kafka schema adds a new field (e.g., loyalty_points)
-- Snowflake VARIANT column (EVENT_METADATA) auto-captures it

-- Access new field from VARIANT
SELECT 
    EVENT_ID,
    EVENT_METADATA:loyalty_points::NUMBER AS LOYALTY_POINTS
FROM SALES_DB.STREAMING.SALES_EVENTS_STREAM
WHERE EVENT_METADATA:loyalty_points IS NOT NULL;

-- Formally add column when schema stabilizes
ALTER TABLE SALES_DB.STREAMING.SALES_EVENTS_STREAM
ADD COLUMN LOYALTY_POINTS NUMBER;

-- Backfill from VARIANT
UPDATE SALES_DB.STREAMING.SALES_EVENTS_STREAM
SET LOYALTY_POINTS = EVENT_METADATA:loyalty_points::NUMBER
WHERE EVENT_METADATA:loyalty_points IS NOT NULL;
```

---

## ✅ Success Criteria

- [ ] Kafka consumer connects and reads 5 test events
- [ ] Micro-batch of 5 events flushed to S3 within 30 seconds
- [ ] Snowpipe ingests S3 file within 60 seconds
- [ ] All 5 events appear in `SALES_EVENTS_STREAM`
- [ ] Promo code and referral correctly extracted from metadata VARIANT
- [ ] Live analytics query returns results within 2 minutes of event production
- [ ] Consumer lag alert fires when lag exceeds 10,000 records

---

*Part of the Metillion + Snowflake Zero to Hero Series*
