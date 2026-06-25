from kafka import KafkaConsumer
from sqlalchemy import create_engine, text
import json

engine = create_engine(
    "postgresql://fraud_user:fraud_pass@localhost:5436/fraud_db"
)

consumer = KafkaConsumer(
    "financial_transactions",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="fraud_transaction_consumer",
    value_deserializer=lambda value: json.loads(value.decode("utf-8"))
)

insert_transaction_query = text("""
INSERT INTO raw_transactions (
    transaction_id,
    customer_id,
    customer_name,
    city,
    account_type,
    merchant,
    payment_channel,
    transaction_type,
    amount,
    status,
    transaction_time,
    is_high_value,
    is_unusual_city,
    is_night_transaction,
    fraud_score,
    fraud_flag
)
VALUES (
    :transaction_id,
    :customer_id,
    :customer_name,
    :city,
    :account_type,
    :merchant,
    :payment_channel,
    :transaction_type,
    :amount,
    :status,
    :transaction_time,
    :is_high_value,
    :is_unusual_city,
    :is_night_transaction,
    :fraud_score,
    :fraud_flag
)
ON CONFLICT (transaction_id) DO NOTHING
""")

insert_audit_query = text("""
INSERT INTO pipeline_audit_log (
    pipeline_name,
    task_name,
    status,
    record_count,
    message
)
VALUES (
    'real_time_fraud_pipeline',
    'kafka_consumer',
    'success',
    1,
    'Transaction inserted into raw_transactions'
)
""")

print("Kafka consumer started. Listening for transactions...")

for message in consumer:
    transaction = message.value

    with engine.begin() as conn:
        conn.execute(insert_transaction_query, transaction)
        conn.execute(insert_audit_query)

    print(f"Inserted: {transaction['transaction_id']}")