# AWS Lambda → Snowflake Data Ingestion

[![CI](https://github.com/AAliasghar/lambda-snowflake-ingestion/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/AAliasghar/lambda-snowflake-ingestion/actions/workflows/ci.yml)
[![Python 3.10 | 3.11](https://img.shields.io/badge/python-3.10%20%7C%203.11-blue)](#-tech-stack)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

> **Event-driven serverless data ingestion from S3 to Snowflake**

A lightweight, modular Python project for processing CSV files from AWS S3 and loading them into Snowflake. Designed as a prototype for Last-Mile Carrier (LMC) logistics data workflows.

---

## 📋 Table of Contents

- [Overview](#-overview)
- [Architecture](#-architecture)
- [Data Flow](#-data-flow)
- [Tech Stack](#-tech-stack)
- [Project Structure](#-project-structure)
- [Getting Started](#-getting-started)
- [Local Testing](#-local-testing)
- [Configuration](#-configuration)
- [Deployment](#-deployment)
- [Limitations & Roadmap](#-limitations--roadmap)

---

## 🎯 Overview

This repository provides a clean, event-driven ingestion pipeline for moving CSV data from S3 into Snowflake via AWS Lambda. The project is structured as a **working prototype** — it is modular, testable, and ready for local development, but not yet hardened for high-volume production environments.

**Current capabilities:**

- ✅ S3 event-triggered ingestion
- ✅ CSV parsing and validation
- ✅ Column name normalization
- ✅ Snowflake bulk loading
- ✅ Structured logging for CloudWatch
- ✅ Environment-based configuration
- ✅ Unit tests for the handler, event parsing and Snowflake loader (AWS and Snowflake mocked)
- ✅ CI on GitHub Actions: tests run on Python 3.10 and 3.11 for every push and pull request

**Not yet included:**

- ❌ Dead-letter queue for files that keep failing
- ❌ Schema inference or auto-creation
- ❌ Partitioning or staging strategies
- ❌ Comprehensive error recovery
- ❌ Automated deployment (CD) to AWS

---

## 🏗 Architecture

```
┌──────────────────────────────┐
│        S3 Bucket             │
│   (CSV source files)         │
└──────────────┬───────────────┘
               │
               │ S3 event notification
               ▼
┌──────────────────────────────┐
│     AWS Lambda               │
│  (Python 3.10+)              │
│                              │
│  • Event validation          │
│  • CSV parsing               │
│  • Data transformation       │
│  • Error handling            │
└──────────────┬───────────────┘
               │
               │ Snowflake connector
               ▼
┌──────────────────────────────┐
│     Snowflake                │
│   (Cloud Data Warehouse)     │
│                              │
│  • Raw data tables           │
│  • Transform/aggregate       │
│  • Analytics queries         │
└──────────────────────────────┘

    Security: AWS Secrets Manager + IAM roles
    Logging: CloudWatch Logs
```

### Diagram

```mermaid
flowchart TD

subgraph group_ingestion["S3 Ingestion"]
node_lambda["Lambda Handler<br/>[lambda_handler.py]"]
node_csv["CSV Parsing<br/>[lambda_handler.py]"]
node_transform["Normalization<br/>[transformations.py]"]
end

subgraph group_snowflake["Snowflake Loading"]
node_loader["Snowflake Loader"]
node_tableddl["Snowflake Table DDL"]
node_bronzedll["Bronze DDL<br/>[ddl_bronze.sql]"]
end

subgraph group_support["Runtime Support"]
node_logging["Structured Logging<br/>[logging_config.py]"]
end

subgraph group_legacy["Legacy Local ETL"]
node_localfiles["Local File ETL"]
end

node_uploader(("File Uploader"))
node_s3[("S3 Bucket")]
node_secrets[("Secrets Manager")]
node_warehouse[("Snowflake Warehouse")]
node_localuser(("Local Operator"))
node_sqlserver[("SQL Server")]

node_uploader -->|"uploads CSV"| node_s3
node_s3 -->|"triggers invocation"| node_lambda
node_lambda -->|"downloads object"| node_s3
node_lambda -->|"parses CSV"| node_csv
node_lambda -->|"normalizes data"| node_transform
node_lambda -->|"loads dataframe"| node_loader
node_loader -.->|"fetches credentials"| node_secrets
node_loader -->|"bulk loads"| node_warehouse
node_lambda -->|"logs events"| node_logging
node_tableddl -->|"defines tables"| node_warehouse
node_bronzedll -.->|"defines bronze tables"| node_sqlserver
node_localuser -->|"runs ETL"| node_localfiles
node_localfiles -->|"inserts rows"| node_sqlserver

click node_lambda "https://github.com/aaliasghar/lambda-snowflake-ingestion/blob/main/src/lambda_handler.py"
click node_csv "https://github.com/aaliasghar/lambda-snowflake-ingestion/blob/main/src/lambda_handler.py"
click node_transform "https://github.com/aaliasghar/lambda-snowflake-ingestion/blob/main/src/transformations.py"
click node_loader "https://github.com/aaliasghar/lambda-snowflake-ingestion/blob/main/src/snowflake_connector.py"
click node_logging "https://github.com/aaliasghar/lambda-snowflake-ingestion/blob/main/src/logging_config.py"
click node_tableddl "https://github.com/aaliasghar/lambda-snowflake-ingestion/blob/main/sql/setup_snowflake.sql"
click node_bronzedll "https://github.com/aaliasghar/lambda-snowflake-ingestion/blob/main/scripts/bronze/ddl_bronze.sql"
click node_localfiles "https://github.com/aaliasghar/lambda-snowflake-ingestion/blob/main/src/ingest_to_sql_server.py"

classDef toneNeutral fill:#f8fafc,stroke:#334155,stroke-width:1.5px,color:#0f172a
classDef toneBlue fill:#dbeafe,stroke:#2563eb,stroke-width:1.5px,color:#172554
classDef toneAmber fill:#fef3c7,stroke:#d97706,stroke-width:1.5px,color:#78350f
classDef toneMint fill:#dcfce7,stroke:#16a34a,stroke-width:1.5px,color:#14532d
classDef toneRose fill:#ffe4e6,stroke:#e11d48,stroke-width:1.5px,color:#881337
classDef toneIndigo fill:#e0e7ff,stroke:#4f46e5,stroke-width:1.5px,color:#312e81
classDef toneTeal fill:#ccfbf1,stroke:#0f766e,stroke-width:1.5px,color:#134e4a
class node_lambda,node_csv,node_transform toneBlue
class node_loader,node_tableddl,node_bronzedll,node_s3,node_secrets,node_warehouse,node_sqlserver toneAmber
class node_logging toneMint
class node_localfiles toneRose
class node_uploader,node_localuser toneIndigo
```
### Components

| Component                      | Purpose                                            |
| ------------------------------ | -------------------------------------------------- |
| **src/lambda_handler.py**      | Main Lambda entry point; orchestrates the pipeline |
| **src/snowflake_connector.py** | Manages Snowflake credentials and bulk loading     |
| **src/transformations.py**     | Column normalization and data cleaning             |
| **src/validators.py**          | Event payload validation                           |
| **src/logging_config.py**      | Structured logging setup                           |
| **sql/setup_snowflake.sql**    | DDL for target tables and schemas                  |
| **tests/**                     | Unit tests for validation and transformation logic |

---

## 📊 Data Flow

```
1. USER ACTION
   └─ Upload CSV to S3 bucket

2. S3 EVENT TRIGGER
   └─ S3 sends notification to Lambda

3. LAMBDA INVOCATION
   └─ Lambda receives event with bucket/key/table metadata

4. EVENT VALIDATION
   └─ Validate required fields (bucket, key, table_name)
   └─ Raise ValueError if missing

5. S3 DOWNLOAD
   └─ Fetch CSV from S3 using boto3

6. DATA TRANSFORMATION
   └─ Parse CSV into pandas DataFrame
   └─ Normalize column names (uppercase, no special chars)
   └─ Replace nulls/NaN with None

7. SNOWFLAKE LOAD
   └─ Authenticate using env vars or Secrets Manager
   └─ Use write_pandas() to bulk insert
   └─ Return row count

8. RESPONSE
   └─ Success: return JSON with the row count
   └─ Failure: log and raise, so Lambda marks the invocation as failed
   └─ Log metrics to CloudWatch

9. POST-LOAD (Manual)
   └─ Run Snowflake stored procedures (if needed)
   └─ Archive or delete S3 object
```

---

## 🛠 Tech Stack

| Layer         | Technology                 | Version | Purpose                  |
| ------------- | -------------------------- | ------- | ------------------------ |
| **Runtime**   | Python                     | 3.10+   | Lambda function language |
| **Cloud**     | AWS Lambda                 | latest  | Serverless compute       |
| **Cloud**     | AWS S3                     | latest  | Object storage           |
| **Cloud**     | AWS Secrets Manager        | latest  | Credential management    |
| **Data**      | Snowflake                  | any     | Cloud data warehouse     |
| **Libraries** | pandas                     | 2.0+    | Data manipulation        |
| **Libraries** | snowflake-connector-python | 3.10+   | Snowflake connectivity   |
| **Libraries** | boto3                      | 1.34+   | AWS SDK                  |
| **Testing**   | pytest                     | 8.0+    | Unit testing             |

---

## 📂 Project Structure

```
lambda-snowflake-ingestion/
├── README.md                          # This file
├── requirements.txt                   # Runtime dependencies (what the Lambda imports)
├── requirements-dev.txt               # + pytest and the legacy SQL Server helper's deps
├── pyproject.toml                     # pytest configuration
├── LICENSE                            # MIT
├── .env.example                       # Environment variables template
│
├── src/
│   ├── __init__.py                    # Package marker
│   ├── lambda_handler.py              # Lambda entry point
│   ├── snowflake_connector.py         # Snowflake connection & load logic
│   ├── transformations.py             # Data cleaning & normalization
│   ├── validators.py                  # Event payload validation
│   ├── logging_config.py              # Logging setup
│   └── ingest_to_sql_server.py        # (Legacy) Local SQL Server helper
│
├── sql/
│   └── setup_snowflake.sql            # Table creation DDL
│
├── tests/
│   ├── test_lambda_handler.py         # Handler and event-parsing tests
│   ├── test_snowflake_connector.py    # Credential and load tests (Snowflake mocked)
│   └── test_table_schema.py           # Sample file columns match the table
│
└── .github/
    └── workflows/
        └── ci.yml                     # Runs the tests on Python 3.10 and 3.11
```

---

## 🚀 Getting Started

### Prerequisites

- Python 3.10 or later
- AWS account with Lambda, S3, and Secrets Manager access
- Snowflake account with database/schema privileges
- Git

### Installation

1. **Clone the repository**

```bash
git clone https://github.com/AAliasghar/lambda-snowflake-ingestion.git
cd lambda-snowflake-ingestion
```

2. **Create a virtual environment**

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. **Install dependencies**

```bash
pip install -r requirements-dev.txt   # local development and tests
```

`requirements.txt` holds only what the Lambda function imports, so the deployed package stays small. `requirements-dev.txt` adds pytest and `pyodbc` for the legacy SQL Server helper; on Linux, `pyodbc` needs the unixODBC system library (`sudo apt-get install unixodbc-dev`).

4. **Set up environment variables**

```bash
cp .env.example .env
# Edit .env with your Snowflake and AWS settings
```

---

## 🧪 Local Testing

### Running Tests

```bash
pytest -v
```

### Testing the Lambda Handler Locally

```python
from src.lambda_handler import lambda_handler

# Create a test event
test_event = {
    "bucket": "my-test-bucket",
    "key": "sample_data.csv",
    "table_name": "LMC_RAW_DATA"
}

# Invoke the handler
response = lambda_handler(test_event, None)
print(response)
```

### Testing with Sample Data

Create a test CSV file:

```csv
SHIPMENT_DATE,BARCODE,WEIGHT
2025-06-01,BAR12345,12.5
2025-06-02,BAR12346,9.8
```

Upload it to your S3 bucket:

```bash
aws s3 cp sample_data.csv s3://my-test-bucket/
```

Trigger the Lambda manually:

```bash
aws lambda invoke \
  --function-name my-snowflake-ingestion \
  --payload '{"bucket":"my-test-bucket","key":"sample_data.csv","table_name":"LMC_RAW_DATA"}' \
  response.json

cat response.json
```

### Expected Response

**Success:**

```json
{
  "statusCode": 200,
  "body": "{\"message\": \"Data ingested successfully\", \"table_name\": \"LMC_RAW_DATA\", \"rows_loaded\": 2}"
}
```

**Error:** the function raises, so `aws lambda invoke` reports `"FunctionError": "Unhandled"` and `response.json` holds the exception:

```json
{
  "errorMessage": "Missing S3 bucket name in event payload",
  "errorType": "ValueError"
}
```

(shortened: Lambda also adds the stack trace). S3 invokes the function asynchronously and ignores its return value, so an error that was only returned would look like a success.

---

## ⚙️ Configuration

### Environment Variables

Copy `.env.example` to `.env` and configure:

```env
# Snowflake connection
SNOWFLAKE_ACCOUNT=xy12345.us-east-1
SNOWFLAKE_USER=my_user
SNOWFLAKE_PASSWORD=my_password
SNOWFLAKE_DATABASE=ANALYTICS
SNOWFLAKE_SCHEMA=LMC
SNOWFLAKE_WAREHOUSE=COMPUTE_WH

# AWS
AWS_REGION=us-east-1

# Optional: For Secrets Manager
SNOWFLAKE_SECRET_NAME=snowflake/prod

# Logging
LOG_LEVEL=INFO
```

### Using AWS Secrets Manager

If `SNOWFLAKE_SECRET_NAME` is set, the code will fetch credentials from Secrets Manager instead of environment variables:

```bash
aws secretsmanager create-secret \
  --name snowflake/prod \
  --secret-string '{
    "account": "xy12345.us-east-1",
    "user": "my_user",
    "password": "my_password",
    "database": "ANALYTICS",
    "schema": "LMC",
    "warehouse": "COMPUTE_WH"
  }'
```

---

## 📦 Lambda Deployment

### Package the function

The zip must contain the installed libraries, not just `requirements.txt`. Build them for Lambda's Linux runtime (this works from Windows too):

```bash
rm -rf package lambda_package.zip
pip install -r requirements.txt --target package \
  --platform manylinux2014_x86_64 --implementation cp \
  --python-version 3.11 --only-binary=:all:
cp -r src package/
python -c "import shutil; shutil.make_archive('lambda_package', 'zip', 'package')"
```

> **Size limits:** Lambda accepts a zip up to 50 MB by direct upload and 250 MB unzipped. pandas + pyarrow + the Snowflake connector come close to that. If the zip is over 50 MB, upload it to S3 and deploy with `--s3-bucket` / `--s3-key` instead of `--zip-file`. If it is over 250 MB unzipped, deploy as a container image instead.

### Deploy to AWS

The function must already exist with an execution role that can read the S3 bucket and the Secrets Manager secret.

```bash
aws lambda update-function-code \
  --function-name my-snowflake-ingestion \
  --zip-file fileb://lambda_package.zip
```

### Set the handler, runtime and environment variables

```bash
aws lambda update-function-configuration \
  --function-name my-snowflake-ingestion \
  --runtime python3.11 \
  --handler src.lambda_handler.lambda_handler \
  --timeout 120 --memory-size 1024 \
  --environment "Variables={DEFAULT_TABLE_NAME=LMC_RAW_DATA,SNOWFLAKE_SECRET_NAME=snowflake/prod,LOG_LEVEL=INFO}"
```

- `DEFAULT_TABLE_NAME` is required for S3 triggers: S3 events carry no table name.
- Snowflake credentials come from the Secrets Manager secret (JSON with `account`, `user`, `password`, `database`, `schema`, `warehouse`). Don't put the password in plain environment variables.
- Don't set `AWS_REGION`: Lambda sets it itself and rejects it as a reserved key.

### Configure S3 trigger

First allow S3 to invoke the function, then add the bucket notification:

```bash
aws lambda add-permission \
  --function-name my-snowflake-ingestion \
  --statement-id s3-invoke \
  --action lambda:InvokeFunction \
  --principal s3.amazonaws.com \
  --source-arn arn:aws:s3:::my-data-bucket \
  --source-account ACCOUNT_ID

aws s3api put-bucket-notification-configuration \
  --bucket my-data-bucket \
  --notification-configuration '{
    "LambdaFunctionConfigurations": [{
      "LambdaFunctionArn": "arn:aws:lambda:us-east-1:ACCOUNT_ID:function:my-snowflake-ingestion",
      "Events": ["s3:ObjectCreated:*"],
      "Filter": {"Key": {"FilterRules": [{"Name": "suffix", "Value": ".csv"}]}}
    }]
  }'
```

---

## 🔐 Security Considerations

- **Credentials:** Never commit secrets to Git. Use `.env` (local) and Secrets Manager (production).
- **IAM Roles:** Assign the Lambda execution role only the minimum permissions needed (S3 read, Secrets Manager read).
- **Encryption:** Enable S3 encryption at rest and use SSL for Snowflake connections.
- **Logging:** Snowflake credentials should not appear in CloudWatch logs.

---

## 📝 Sample Lambda Event

```json
{
  "bucket": "carrier-data-prod",
  "key": "2025-06-26/dhl_outbound.csv",
  "table_name": "LMC_RAW_DATA"
}
```

`table_name` is the table name only; the database and schema come from the Snowflake credentials.

---

## 🚧 Limitations & Roadmap

### Current Limitations

- **No dead-letter queue:** Lambda retries a failed S3 event twice (its default for asynchronous calls) and then drops it.
- **No duplicate protection:** Loading the same file twice, for example after a retry, adds its rows twice.
- **No staging:** Data is written directly to the target table (no staging area).
- **No schema inference:** Target table must exist; columns are not auto-created.
- **No file archive:** Processed S3 files are not moved or deleted.
- **No partitioning:** Snowflake table partitioning is not enforced.

### Planned Next Steps

- [ ] Add comprehensive validation rules and error categorization
- [ ] Add S3 staging and archive patterns
- [ ] Add dead-letter queue (SQS) for failed files
- [x] Add GitHub Actions CI (tests on every push and pull request)
- [ ] Add automated deployment (CD) to AWS
- [ ] Add AWS CloudFormation templates for infrastructure as code
- [ ] Add Snowflake stored procedures for complex transformations
- [ ] Add performance benchmarking and cost analysis
- [ ] Add support for Parquet and JSON file formats
- [ ] Add automated schema management and versioning

---

## 🤝 Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch: `git checkout -b feature/your-feature`
3. Make your changes and test locally: `pytest -v`
4. Commit with a clear message: `git commit -m "feat: add xyz"`
5. Push and open a pull request

### Code Style

- Follow PEP 8
- Use type hints where possible
- Write docstrings for functions and modules
- Keep functions small and focused

---

## 📄 License

MIT License. See LICENSE file for details.

---

## 📞 Support

- **Issues:** [GitHub Issues](https://github.com/AAliasghar/lambda-snowflake-ingestion/issues)
- **Discussions:** [GitHub Discussions](https://github.com/AAliasghar/lambda-snowflake-ingestion/discussions)
- **Author:** Aliasghar Asgharinia ([@AAliasghar](https://github.com/AAliasghar))

---

**Last Updated:** September 2026  
**Status:** Active Development — Prototype Stage

_Note: This repository is a working prototype. It is suitable for development and testing but should be enhanced before use in high-volume production environments._
