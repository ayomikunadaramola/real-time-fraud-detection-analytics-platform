from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2

def check_raw_transactions():
    conn = psycopg2.connect(
        host="fraud_postgres",
        database="fraud_db",
        user="fraud_user",
        password="fraud_pass",
        port=5432
    )
    cur = conn.cursor()
    cur.execute("SELECT COUNT(*) FROM raw_transactions;")
    count = cur.fetchone()[0]
    cur.close()
    conn.close()

    if count == 0:
        raise ValueError("No raw transactions found. Kafka ingestion may not be running.")

    print(f"Raw transaction count: {count}")

def validate_transaction_quality():
    conn = psycopg2.connect(
        host="fraud_postgres",
        database="fraud_db",
        user="fraud_user",
        password="fraud_pass",
        port=5432
    )
    cur = conn.cursor()

    cur.execute("""
        SELECT COUNT(*)
        FROM raw_transactions
        WHERE amount <= 0
           OR transaction_id IS NULL
           OR customer_id IS NULL
           OR fraud_score < 0
           OR fraud_score > 100;
    """)

    invalid_count = cur.fetchone()[0]

    cur.execute("""
        SELECT COUNT(*)
        FROM raw_transactions;
    """)

    total_count = cur.fetchone()[0]

    cur.close()
    conn.close()

    invalid_rate = invalid_count / total_count if total_count > 0 else 1

    if invalid_rate > 0.05:
        raise ValueError(f"Data quality failed. Invalid rate: {invalid_rate:.2%}")

    print(f"Data quality passed. Invalid records: {invalid_count}/{total_count}")

default_args = {
    "owner": "Ayomikun Adaramola",
    "retries": 1,
    "retry_delay": timedelta(minutes=2)
}

with DAG(
    dag_id="fraud_detection_analytics_pipeline",
    default_args=default_args,
    description="Orchestrates fraud transaction validation, dbt models, and data quality tests",
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["fintech", "fraud-detection", "dbt", "kafka"]
) as dag:

    start = BashOperator(
        task_id="start_pipeline",
        bash_command="echo 'Starting fraud detection analytics pipeline'"
    )

    check_raw_data = PythonOperator(
        task_id="check_raw_transactions",
        python_callable=check_raw_transactions
    )

    validate_quality = PythonOperator(
        task_id="validate_transaction_quality",
        python_callable=validate_transaction_quality
    )

    dbt_run = BashOperator(
        task_id="run_dbt_models",
        bash_command="cd /opt/airflow/fraud_project && dbt run --profiles-dir /opt/airflow/.dbt"
    )

    dbt_test = BashOperator(
        task_id="run_dbt_tests",
        bash_command="cd /opt/airflow/fraud_project && dbt test --profiles-dir /opt/airflow/.dbt"
    )

    end = BashOperator(
        task_id="end_pipeline",
        bash_command="echo 'Fraud detection analytics pipeline completed successfully'"
    )

    start >> check_raw_data >> validate_quality >> dbt_run >> dbt_test >> end