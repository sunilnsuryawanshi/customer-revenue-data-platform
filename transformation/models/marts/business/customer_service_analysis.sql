SELECT
    d.internet_service,
    d.online_security,
    d.online_backup,
    d.device_protection,
    d.tech_support,
    d.streaming_tv,
    d.streaming_movies,

    COUNT(*) AS total_customers,

    COUNT(*) FILTER (
        WHERE f.customer_status = 'Churned'
    ) AS churned_customers,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE f.customer_status = 'Churned'
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS churn_rate_percentage,

    ROUND(AVG(f.monthly_charges), 2)
        AS average_monthly_charges,

    ROUND(
        SUM(f.monthly_charges) FILTER (
            WHERE f.customer_status = 'Active'
        ),
        2
    ) AS active_monthly_revenue

FROM {{ ref('dim_customers') }} d

INNER JOIN {{ ref('fct_customer_revenue') }} f
    ON d.customer_id = f.customer_id

GROUP BY
    d.internet_service,
    d.online_security,
    d.online_backup,
    d.device_protection,
    d.tech_support,
    d.streaming_tv,
    d.streaming_movies