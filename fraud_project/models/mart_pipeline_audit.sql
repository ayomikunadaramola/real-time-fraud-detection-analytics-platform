SELECT
    pipeline_name,
    task_name,
    status,
    COUNT(*) AS audit_event_count,
    MAX(logged_at) AS latest_event_time
FROM public.pipeline_audit_log
GROUP BY
    pipeline_name,
    task_name,
    status