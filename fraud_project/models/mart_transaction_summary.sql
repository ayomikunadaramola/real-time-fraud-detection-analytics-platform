SELECT
    COUNT(*) AS total_transactions,
    SUM(amount) AS total_transaction_value,
    AVG(amount) AS avg_transaction_value,
    SUM(CASE WHEN status = 'Success' THEN 1 ELSE 0 END) AS successful_transactions,
    SUM(CASE WHEN status = 'Failed' THEN 1 ELSE 0 END) AS failed_transactions,
    SUM(CASE WHEN status = 'Pending' THEN 1 ELSE 0 END) AS pending_transactions,
    SUM(CASE WHEN fraud_flag = true THEN 1 ELSE 0 END) AS fraud_alerts
FROM {{ ref('fct_transactions') }}