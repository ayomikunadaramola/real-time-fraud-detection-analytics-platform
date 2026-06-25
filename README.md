┌───────────────────────────────────────────────────────────────┐
│                                                               │
│          REAL-TIME FRAUD DETECTION ANALYTICS PLATFORM         │
│                                                               │
│ Kafka • Airflow • PostgreSQL • dbt • Docker • Python          │
│                                                               │
└───────────────────────────────────────────────────────────────┘

![Python](https://img.shields.io/badge/Python-3.12-blue?logo=python)

![Kafka](https://img.shields.io/badge/Kafka-Streaming-black?logo=apachekafka)

![Airflow](https://img.shields.io/badge/Airflow-Orchestration-red?logo=apacheairflow)

![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-blue?logo=postgresql)

![dbt](https://img.shields.io/badge/dbt-Transformation-orange?logo=dbt)

![Docker](https://img.shields.io/badge/Docker-Containerized-blue?logo=docker)

![License](https://img.shields.io/badge/License-MIT-green)

![Maintained](https://img.shields.io/badge/Maintained-Yes-brightgreen)

![Status](https://img.shields.io/badge/Status-Production--Ready-success)

## Table of Contents

- Overview
- Architecture
- Technologies
- Folder Structure
- Pipeline Workflow
- Setup
- Running the Project
- Airflow DAG
- dbt Models
- Data Quality Tests
- Analytics Layer
- Screenshots
- Future Improvements

## 📖 Project Overview

Financial institutions process millions of transactions every day. Detecting fraudulent activity requires reliable ingestion, validation, transformation, and monitoring of streaming data in near real time.

This project demonstrates an end-to-end modern Data Engineering pipeline that simulates financial transactions, streams them through Apache Kafka, stores them in PostgreSQL, orchestrates workflows using Apache Airflow, transforms data using dbt, and generates analytics-ready data marts for fraud monitoring and business reporting.

The project follows industry-standard Data Engineering practices including event streaming, orchestration, ELT modelling, data quality testing, pipeline auditing, and containerized deployment.

---

# Business Problem

Banks and payment processors require continuous monitoring of customer transactions to:

* Detect suspicious activity quickly
* Validate incoming transaction quality
* Maintain trustworthy analytical datasets
* Produce fraud monitoring reports
* Track pipeline health and execution

Traditional batch ETL pipelines introduce delays, making it difficult to respond rapidly to fraudulent activities.

This project solves that problem by implementing a real-time analytics architecture using Kafka, Airflow, PostgreSQL, and dbt.

---

# Solution Architecture

```text
                 ┌──────────────────────────┐
                 │ Transaction Producer     │
                 │ (Python Simulator)       │
                 └─────────────┬────────────┘
                               │
                               ▼
                     Apache Kafka Topic
                               │
                               ▼
                Transaction Consumer (Python)
                               │
                               ▼
                    PostgreSQL Raw Tables
                               │
                  ┌────────────┴────────────┐
                  │                         │
                  ▼                         ▼
             Airflow DAG              Pipeline Audit Logs
                  │
                  ▼
              dbt Transformations
                  │
      ┌───────────┼──────────────┐
      ▼           ▼              ▼
 Staging      Fact Tables     Data Marts
      │           │              │
      └───────────┼──────────────┘
                  ▼
          Fraud Analytics Layer
```

---

# Tech Stack

| Category         | Technology     |
| ---------------- | -------------- |
| Language         | Python         |
| Streaming        | Apache Kafka   |
| Orchestration    | Apache Airflow |
| Database         | PostgreSQL     |
| Transformation   | dbt Core       |
| Containerization | Docker         |
| Administration   | pgAdmin        |
| SQL              | PostgreSQL SQL |
| Version Control  | Git & GitHub   |

---

# Project Structure

```text
real-time-fraud-detection-analytics-platform/
│
├── airflow/
│   ├── dags/
│   ├── Dockerfile
│   └── profiles.yml
│
├── producer/
│   └── transaction_producer.py
│
├── consumer/
│   └── transaction_consumer.py
│
├── fraud_project/
│   ├── models/
│   ├── tests/
│   ├── macros/
│   ├── snapshots/
│   ├── seeds/
│   ├── analyses/
│   ├── dbt_project.yml
│   └── README.md
│
├── dashboard/
│
├── screenshots/
│
├── sql/
│   └── init.sql
│
├── docker-compose.yml
├── requirements.txt
├── README.md
└── .gitignore
```

---

# Data Pipeline Workflow

## Step 1 — Generate Streaming Transactions

A Python producer simulates financial transactions including:

* Transaction ID
* Customer ID
* Amount
* Merchant
* Payment Channel
* Timestamp
* Fraud Flag

The producer continuously publishes transaction events to a Kafka topic.

---

## Step 2 — Kafka Streaming

Kafka serves as the event streaming platform responsible for buffering and distributing transaction events to downstream consumers.

---

## Step 3 — Consumer Ingestion

The Kafka consumer listens for incoming events and inserts them into PostgreSQL.

Two tables are populated:

* raw_transactions
* pipeline_audit_log

---

## Step 4 — Airflow Orchestration

Apache Airflow orchestrates the entire ELT pipeline through the following tasks:

```
start_pipeline

↓

check_raw_transactions

↓

validate_transaction_quality

↓

run_dbt_models

↓

run_dbt_tests

↓

end_pipeline
```

---

## Step 5 — dbt Transformation Layer

The raw transaction data is transformed into analytics-ready models.

### Staging

* stg_transactions

### Fact Table

* fct_transactions

### Data Marts

* mart_transaction_summary
* mart_customer_activity
* mart_channel_performance
* mart_fraud_alerts
* mart_pipeline_audit

---

## Step 6 — Data Quality Testing

dbt validates:

* Null values
* Duplicate transaction IDs
* Accepted payment channels
* Unique primary keys
* Referential integrity

---

## Step 7 — Analytics Layer

The final marts enable reporting on:

* Fraud Trends
* Customer Activity
* Channel Performance
* Pipeline Monitoring
* Transaction Summaries

---

# Airflow DAG

The Airflow workflow contains six sequential tasks:

```text
start_pipeline
      │
      ▼
check_raw_transactions
      │
      ▼
validate_transaction_quality
      │
      ▼
run_dbt_models
      │
      ▼
run_dbt_tests
      │
      ▼
end_pipeline
```

---

# Database Schema

## Raw Layer

```
raw_transactions
```

Stores streaming events directly from Kafka.

---

## Audit Layer

```
pipeline_audit_log
```

Stores pipeline execution metadata.

---

## Analytics Layer

```
stg_transactions

↓

fct_transactions

↓

mart_transaction_summary

mart_customer_activity

mart_channel_performance

mart_fraud_alerts

mart_pipeline_audit
```

---

# Setup Instructions

## Clone Repository

```bash
git clone https://github.com/<your-username>/real-time-fraud-detection-analytics-platform.git

cd real-time-fraud-detection-analytics-platform
```

---

## Create Virtual Environment

```bash
python -m venv venv
```

Windows

```bash
venv\Scripts\activate
```

Mac/Linux

```bash
source venv/bin/activate
```

---

## Install Dependencies

```bash
pip install -r requirements.txt
```

---

## Start Docker Services

```bash
docker compose up --build -d
```

---

## Run Producer

```bash
python transaction_producer.py
```

---

## Run Consumer

```bash
python consumer/transaction_consumer.py
```

---

## Launch Airflow

```
http://localhost:8080
```

Default login

```
Username:
admin

Password:
admin123
```

---

## Execute dbt

```bash
cd fraud_project

dbt debug

dbt run

dbt test
```

---

# Sample Outputs

## Producer

```text
Produced:
Transaction ID: 1cbf0987...
Amount: 471847.43
Fraud: False
```

---

## Consumer

```text
Inserted:
1cbf0987...
```

---

## PostgreSQL

```sql
SELECT COUNT(*)
FROM raw_transactions;
```

Example

```text
count
-----
151
```

---

## Airflow

All DAG tasks completed successfully.

```
✔ start_pipeline

✔ check_raw_transactions

✔ validate_transaction_quality

✔ run_dbt_models

✔ run_dbt_tests

✔ end_pipeline
```

---

## dbt

```text
7 models built successfully

11 tests passed
```

---

# Screenshots

Create a folder named:

```
images/
```

Include screenshots such as:

```
images/

architecture.png

docker-containers.png

airflow-dag-success.png

producer-output.png

consumer-output.png

postgres-table-count.png

dbt-run.png

dbt-test.png

dashboard.png
```

Reference them inside the README:

```markdown
![Architecture](images/architecture.png)

![Airflow DAG](images/airflow-dag-success.png)

![Producer](images/producer-output.png)

![Consumer](images/consumer-output.png)
```

---

# Key Features

* Real-time Kafka event streaming
* Containerized infrastructure
* Airflow orchestration
* PostgreSQL storage
* dbt ELT transformations
* Data quality testing
* Fraud monitoring marts
* Pipeline auditing
* Modular architecture
* Production-inspired workflow

---

# Future Improvements

* Deploy Kafka on Kubernetes
* Replace PostgreSQL with Snowflake
* Integrate Apache Spark Structured Streaming
* Add Great Expectations for advanced data validation
* Implement CI/CD using GitHub Actions
* Deploy Airflow on Astronomer
* Visualize analytics in Power BI or Looker Studio
* Add ML-based fraud prediction
* Integrate Prometheus and Grafana for monitoring
* Deploy the entire pipeline to AWS using MSK, RDS PostgreSQL, MWAA, and S3

---

# Author

**Ayomikun Adaramola**

Senior Data Engineer

* Portfolio: https://ayomikun-adaramola.netlify.app
* LinkedIn: https://linkedin.com/in/ayomikun-adaramola
* GitHub: https://github.com/ayomikunaj

---

# License

This project is released under the MIT License.
