SELECT
    city,
    fraud_risk_level,
    COUNT(*) AS total_alerts,
    SUM(amount) AS suspicious_transaction_value,
    AVG(fraud_score) AS avg_fraud_score
FROM {{ ref('fct_transactions') }}
WHERE fraud_flag = true
GROUP BY city, fraud_risk_level