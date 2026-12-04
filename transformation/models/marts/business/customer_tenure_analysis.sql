WITH tenure_segments AS (

    SELECT
        customer_id,
        tenure,
        customer_status,
        monthly_charges,

        CASE
            WHEN tenure <= 12 THEN '0-12 Months'
            WHEN tenure <= 24 THEN '13-24 Months'
            WHEN tenure <= 48 THEN '25-48 Months'
            ELSE '49+ Months'
        END AS tenure_segment

    FROM {{ ref('fct_customer_revenue') }}

)

SELECT
    tenure_segment,

    COUNT(*) AS total_customers,

    COUNT(*) FILTER (
        WHERE customer_status = 'Active'
    ) AS active_customers,

    COUNT(*) FILTER (
        WHERE customer_status = 'Churned'
    ) AS churned_customers,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE customer_status = 'Churned'
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS churn_rate_percentage,

    ROUND(AVG(monthly_charges), 2)
        AS average_monthly_charges,

    ROUND(
        SUM(monthly_charges) FILTER (
            WHERE customer_status = 'Active'
        ),
        2
    ) AS active_monthly_revenue

FROM tenure_segments

GROUP BY tenure_segment