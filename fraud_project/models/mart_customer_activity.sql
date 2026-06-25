SELECT
    customer_id,
    customer_name,
    city,
    account_type,
    COUNT(*) AS total_transactions,
    SUM(amount) AS total_spent,
    AVG(amount) AS avg_transaction_amount,
    SUM(CASE WHEN fraud_flag = true THEN 1 ELSE 0 END) AS fraud_alert_count
FROM {{ ref('fct_transactions') }}
GROUP BY
    customer_id,
    customer_name,
    city,
    account_type