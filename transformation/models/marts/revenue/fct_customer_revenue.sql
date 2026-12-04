SELECT
    customer_id,

    -- Customer lifecycle
    tenure,
    churn,

    -- Revenue metrics
    monthly_charges,
    total_charges,

    -- Revenue classification
    CASE
        WHEN churn = 'Yes' THEN 'Churned'
        ELSE 'Active'
    END AS customer_status,

    -- Annualized recurring revenue estimate
    monthly_charges * 12 AS estimated_annual_revenue

FROM {{ ref('stg_telco_customers') }}