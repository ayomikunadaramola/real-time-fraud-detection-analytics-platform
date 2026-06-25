SELECT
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
    fraud_flag,
    ingestion_time,
    CASE
        WHEN fraud_score >= 80 THEN 'Critical'
        WHEN fraud_score >= 60 THEN 'High'
        WHEN fraud_score >= 40 THEN 'Medium'
        ELSE 'Low'
    END AS fraud_risk_level
FROM {{ ref('stg_transactions') }}