# Use Case 1.1 — Basic Snowflake Connection Setup

**Level:** 🟢 Zero (Foundations)  
**Category:** Getting Started  
**Estimated Time:** 30–60 minutes

---

## 📋 Overview

The very first step in any Metillion + Snowflake integration is establishing a secure, validated connection. This use case walks you through configuring Snowflake credentials in Metillion, verifying the connection, and running your first query.

---

## 🎯 Objective

Establish a stable and secure connection between Metillion and a Snowflake account so that all subsequent pipelines can communicate reliably with Snowflake data.

---

## 🧩 Prerequisites

- An active Snowflake account (Trial or paid)
- Metillion installed and running
- Snowflake user with `USAGE` privilege on a warehouse and database
- Snowflake account identifier (e.g., `xy12345.us-east-1`)

---

## 🏗️ Architecture

```
[ Metillion ] ──── JDBC / REST ───→ [ Snowflake Cloud ]
     │                                      │
     │  (credentials: user, pw, role)       │
     └──────── Connection Pool ─────────────┘
```

---

## 🔧 Step-by-Step Implementation

### Step 1: Gather Snowflake Connection Details

You need the following information from your Snowflake account:

| Parameter        | Example Value                        | Where to Find              |
|------------------|--------------------------------------|----------------------------|
| Account          | `xy12345.us-east-1.aws`              | Snowflake URL              |
| Username         | `METILLION_USER`                     | Snowflake Admin            |
| Password         | `StrongP@ssword123`                  | Snowflake Admin            |
| Role             | `SYSADMIN` or custom role            | Snowflake Admin            |
| Warehouse        | `COMPUTE_WH`                         | Snowflake > Warehouses     |
| Database         | `SALES_DB`                           | Snowflake > Databases      |
| Schema           | `PUBLIC`                             | Snowflake > Databases      |

---

### Step 2: Create a Dedicated Snowflake User for Metillion

Run the following SQL in your Snowflake worksheet:

```sql
-- Create a dedicated role for Metillion
CREATE ROLE METILLION_ROLE;

-- Create a dedicated user
CREATE USER METILLION_USER
    PASSWORD = 'StrongP@ssword123'
    DEFAULT_ROLE = METILLION_ROLE
    DEFAULT_WAREHOUSE = COMPUTE_WH
    DEFAULT_NAMESPACE = SALES_DB.PUBLIC
    MUST_CHANGE_PASSWORD = FALSE;

-- Grant role to user
GRANT ROLE METILLION_ROLE TO USER METILLION_USER;

-- Grant warehouse usage
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE METILLION_ROLE;

-- Grant database and schema privileges
GRANT USAGE ON DATABASE SALES_DB TO ROLE METILLION_ROLE;
GRANT USAGE ON SCHEMA SALES_DB.PUBLIC TO ROLE METILLION_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA SALES_DB.PUBLIC TO ROLE METILLION_ROLE;
GRANT SELECT ON FUTURE TABLES IN SCHEMA SALES_DB.PUBLIC TO ROLE METILLION_ROLE;
```

---

### Step 3: Configure Connection in Metillion

In the Metillion UI, navigate to **Connections > New Connection > Snowflake** and fill in:

```yaml
# Metillion Connection Configuration (YAML representation)
connection:
  name: "Snowflake_SALES_DB"
  type: snowflake
  account: "xy12345.us-east-1.aws"
  username: "METILLION_USER"
  password: "${SECRET:SNOWFLAKE_PASSWORD}"   # Use secret manager, not plain text
  role: "METILLION_ROLE"
  warehouse: "COMPUTE_WH"
  database: "SALES_DB"
  schema: "PUBLIC"
  connection_timeout: 30
  query_timeout: 300
```

> 💡 **Best Practice:** Store passwords in Metillion's Secret Store, never in plain text.

---

### Step 4: Test the Connection

Click **Test Connection** in Metillion. Internally this runs:

```sql
SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_DATABASE();
```

**Expected output:**

| CURRENT_USER()  | CURRENT_ROLE()  | CURRENT_WAREHOUSE() | CURRENT_DATABASE() |
|-----------------|-----------------|---------------------|--------------------|
| METILLION_USER  | METILLION_ROLE  | COMPUTE_WH          | SALES_DB           |

---

### Step 5: Run Your First Validation Query

In Metillion's Query Runner or a test pipeline step, run:

```sql
-- Validate connection and basic access
SELECT 
    CURRENT_TIMESTAMP()       AS connection_time,
    CURRENT_USER()            AS connected_user,
    CURRENT_ROLE()            AS active_role,
    CURRENT_WAREHOUSE()       AS active_warehouse,
    CURRENT_DATABASE()        AS active_database,
    CURRENT_SCHEMA()          AS active_schema;
```

**Sample Output:**

| connection_time           | connected_user  | active_role    | active_warehouse | active_database | active_schema |
|---------------------------|-----------------|----------------|------------------|-----------------|---------------|
| 2024-01-15 09:30:00.123   | METILLION_USER  | METILLION_ROLE | COMPUTE_WH       | SALES_DB        | PUBLIC        |

---

### Step 6: Environment Variable Setup (Optional — CI/CD)

For automated deployments, use environment variables:

```bash
# .env file (never commit to version control)
SNOWFLAKE_ACCOUNT=xy12345.us-east-1.aws
SNOWFLAKE_USER=METILLION_USER
SNOWFLAKE_PASSWORD=StrongP@ssword123
SNOWFLAKE_ROLE=METILLION_ROLE
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_DATABASE=SALES_DB
SNOWFLAKE_SCHEMA=PUBLIC
```

Reference in Metillion config:

```yaml
connection:
  account: "${SNOWFLAKE_ACCOUNT}"
  username: "${SNOWFLAKE_USER}"
  password: "${SNOWFLAKE_PASSWORD}"
```

---

## 📊 Sample Data Used in This Use Case

**Table:** `SALES_DB.PUBLIC.SAMPLE_ORDERS` (used for connection validation)

```sql
-- Create a sample table to validate connection
CREATE TABLE IF NOT EXISTS SALES_DB.PUBLIC.SAMPLE_ORDERS (
    ORDER_ID        NUMBER AUTOINCREMENT PRIMARY KEY,
    CUSTOMER_NAME   VARCHAR(100),
    ORDER_DATE      DATE,
    AMOUNT          DECIMAL(10,2),
    STATUS          VARCHAR(20)
);

-- Insert sample records
INSERT INTO SALES_DB.PUBLIC.SAMPLE_ORDERS (CUSTOMER_NAME, ORDER_DATE, AMOUNT, STATUS) VALUES
    ('Alice Johnson',   '2024-01-01', 1500.00, 'COMPLETED'),
    ('Bob Smith',       '2024-01-02',  320.50, 'PENDING'),
    ('Carol Williams',  '2024-01-03', 4750.00, 'COMPLETED'),
    ('David Brown',     '2024-01-04',  890.25, 'CANCELLED'),
    ('Eva Martinez',    '2024-01-05', 2100.00, 'COMPLETED');
```

**Validation Query:**

```sql
SELECT * FROM SALES_DB.PUBLIC.SAMPLE_ORDERS LIMIT 5;
```

**Expected Output:**

| ORDER_ID | CUSTOMER_NAME  | ORDER_DATE | AMOUNT  | STATUS    |
|----------|----------------|------------|---------|-----------|
| 1        | Alice Johnson  | 2024-01-01 | 1500.00 | COMPLETED |
| 2        | Bob Smith      | 2024-01-02 |  320.50 | PENDING   |
| 3        | Carol Williams | 2024-01-03 | 4750.00 | COMPLETED |
| 4        | David Brown    | 2024-01-04 |  890.25 | CANCELLED |
| 5        | Eva Martinez   | 2024-01-05 | 2100.00 | COMPLETED |

---

## ✅ Success Criteria

- [ ] Metillion shows **"Connection Successful"** green status
- [ ] `CURRENT_USER()` returns `METILLION_USER`
- [ ] `SELECT` query on `SAMPLE_ORDERS` returns 5 rows
- [ ] No timeout or authentication errors
- [ ] Password is stored in Secret Store, not plain text

---

## ⚠️ Common Issues & Fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| `IP not whitelisted` | Snowflake network policy blocking Metillion IP | Add Metillion server IP to Snowflake network policy |
| `Incorrect username/password` | Wrong credentials | Verify in Snowflake > Users |
| `Warehouse suspended` | Auto-suspend is on | Run `ALTER WAREHOUSE COMPUTE_WH RESUME;` |
| `Role not found` | Role name typo | Run `SHOW ROLES LIKE 'METILLION%';` |
| Connection timeout | Network firewall | Check ports 443/80 are open |

---

## 🔗 Next Steps

- **Use Case 1.2** — Simple Data Ingestion (CSV → Snowflake)
- **Use Case 1.3** — Basic Table Read & Preview
- **Use Case 1.4** — Simple SQL Query Execution

---

*Part of the Metillion + Snowflake Zero to Hero Series*
