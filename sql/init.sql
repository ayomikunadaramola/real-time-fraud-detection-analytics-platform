CREATE TABLE IF NOT EXISTS raw_transactions (
    transaction_id VARCHAR(100) PRIMARY KEY,
    customer_id VARCHAR(100),
    customer_name VARCHAR(150),
    city VARCHAR(100),
    account_type VARCHAR(50),
    merchant VARCHAR(150),
    payment_channel VARCHAR(50),
    transaction_type VARCHAR(50),
    amount NUMERIC,
    status VARCHAR(50),
    transaction_time TIMESTAMP,
    is_high_value BOOLEAN,
    is_unusual_city BOOLEAN,
    is_night_transaction BOOLEAN,
    fraud_score INT,
    fraud_flag BOOLEAN,
    ingestion_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS pipeline_audit_log (
    audit_id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR(100),
    task_name VARCHAR(100),
    status VARCHAR(50),
    record_count INT,
    message TEXT,
    logged_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);