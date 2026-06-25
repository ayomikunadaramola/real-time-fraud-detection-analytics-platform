from kafka import KafkaProducer
from faker import Faker
from datetime import datetime
import json
import random
import time
import uuid

fake = Faker()

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda value: json.dumps(value).encode("utf-8")
)

cities = ["Lagos", "Abuja", "Ibadan", "Port Harcourt", "Benin City"]
account_types = ["Savings", "Current", "Business"]
channels = ["POS", "Transfer", "Card", "USSD", "Mobile App"]
transaction_types = ["Purchase", "Withdrawal", "Transfer", "Bill Payment"]
statuses = ["Success", "Failed", "Pending"]
merchants = ["Shoprite", "Jumia", "Konga", "Uber", "DSTV", "Netflix", "Amazon"]

def generate_transaction():
    amount = round(random.uniform(500, 2_000_000), 2)
    hour = datetime.now().hour
    city = random.choice(cities)

    is_high_value = amount > 500_000
    is_unusual_city = city in ["Port Harcourt", "Benin City"] and amount > 300_000
    is_night_transaction = hour < 5

    fraud_score = 0
    fraud_score += 40 if is_high_value else 0
    fraud_score += 30 if is_unusual_city else 0
    fraud_score += 20 if is_night_transaction else 0
    fraud_score += random.randint(0, 20)

    fraud_flag = fraud_score >= 60

    transaction = {
        "transaction_id": str(uuid.uuid4()),
        "customer_id": str(uuid.uuid4())[:8],
        "customer_name": fake.name(),
        "city": city,
        "account_type": random.choice(account_types),
        "merchant": random.choice(merchants),
        "payment_channel": random.choice(channels),
        "transaction_type": random.choice(transaction_types),
        "amount": amount,
        "status": random.choice(statuses),
        "transaction_time": datetime.now().isoformat(),
        "is_high_value": is_high_value,
        "is_unusual_city": is_unusual_city,
        "is_night_transaction": is_night_transaction,
        "fraud_score": fraud_score,
        "fraud_flag": fraud_flag
    }

    return transaction

print("Kafka producer started. Sending financial transactions...")

while True:
    transaction = generate_transaction()
    producer.send("financial_transactions", transaction)
    print(f"Produced: {transaction['transaction_id']} | Amount: {transaction['amount']} | Fraud: {transaction['fraud_flag']}")
    time.sleep(1)