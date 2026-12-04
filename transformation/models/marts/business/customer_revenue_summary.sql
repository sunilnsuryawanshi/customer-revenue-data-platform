WITH revenue_metrics AS (

    SELECT
        COUNT(*) AS total_customers,

        COUNT(*) FILTER (
            WHERE customer_status = 'Active'
        ) AS active_customers,

        COUNT(*) FILTER (
            WHERE customer_status = 'Churned'
        ) AS churned_customers,

        SUM(monthly_charges) FILTER (
            WHERE customer_status = 'Active'
        ) AS monthly_recurring_revenue,

        SUM(estimated_annual_revenue) FILTER (
            WHERE customer_status = 'Active'
        ) AS estimated_annual_recurring_revenue,

        AVG(monthly_charges) AS average_monthly_charges,

        AVG(tenure) AS average_customer_tenure

    FROM {{ ref('fct_customer_revenue') }}

)

SELECT
    total_customers,
    active_customers,
    churned_customers,

    ROUND(
        100.0 * churned_customers / NULLIF(total_customers, 0),
        2
    ) AS churn_rate_percentage,

    ROUND(monthly_recurring_revenue, 2)
        AS monthly_recurring_revenue,

    ROUND(estimated_annual_recurring_revenue, 2)
        AS estimated_annual_recurring_revenue,

    ROUND(average_monthly_charges, 2)
        AS average_monthly_charges,

    ROUND(average_customer_tenure, 2)
        AS average_customer_tenure

FROM revenue_metrics