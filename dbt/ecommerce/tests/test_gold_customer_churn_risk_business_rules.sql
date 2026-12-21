WITH churn AS (

    SELECT *
    FROM {{ ref('gold_customer_churn_risk') }}

),

expected_scores AS (

    SELECT
        *,

        CASE
            WHEN NOT has_purchase_history THEN NULL
            WHEN days_since_last_order <= 30 THEN 0
            WHEN days_since_last_order <= 60 THEN 20
            WHEN days_since_last_order <= 89 THEN 40
            WHEN days_since_last_order <= 120 THEN 60
            ELSE 70
        END AS expected_recency_score,

        CASE
            WHEN NOT has_purchase_history THEN NULL
            WHEN orders_last_90_days >= 2 THEN 0
            WHEN orders_last_90_days = 1 THEN 10
            ELSE 20
        END AS expected_frequency_score,

        CASE
            WHEN NOT has_purchase_history THEN NULL
            WHEN sessions_last_30_days > 0 THEN 0
            ELSE 10
        END AS expected_engagement_score

    FROM churn

)

SELECT *

FROM expected_scores

WHERE customer_tenure_days < 0

    OR customer_tenure_days IS DISTINCT FROM DATEDIFF(
        'day', registration_date, kpi_date
    )

    OR orders_last_90_days < 0

    OR sessions_last_30_days < 0

    OR days_since_last_order < 0

    OR days_since_last_session < 0

    OR days_since_last_order IS DISTINCT FROM DATEDIFF(
        'day', last_order_date, kpi_date
    )

    OR days_since_last_session IS DISTINCT FROM DATEDIFF(
        'day', last_session_date, kpi_date
    )

    OR (
        has_purchase_history = FALSE
        AND (
            last_order_date IS NOT NULL
            OR days_since_last_order IS NOT NULL
            OR orders_last_90_days <> 0
            OR recency_score IS NOT NULL
            OR frequency_score IS NOT NULL
            OR engagement_score IS NOT NULL
            OR churn_risk_score IS NOT NULL
            OR churn_risk_band <> 'NOT_APPLICABLE'
        )
    )

    OR (
        has_purchase_history = TRUE
        AND (
            last_order_date IS NULL
            OR days_since_last_order IS NULL
            OR recency_score IS NULL
            OR frequency_score IS NULL
            OR engagement_score IS NULL
            OR churn_risk_score IS NULL
            OR churn_risk_score < 0
            OR churn_risk_score > 100
            OR churn_risk_band = 'NOT_APPLICABLE'
        )
    )

    OR (
        has_purchase_history = TRUE
        AND days_since_last_order >= 90
        AND orders_last_90_days <> 0
    )

    OR (
        has_purchase_history = TRUE
        AND days_since_last_order BETWEEN 0 AND 89
        AND orders_last_90_days = 0
    )

    OR (
        sessions_last_30_days > 0
        AND (
            last_session_date IS NULL
            OR days_since_last_session IS NULL
            OR days_since_last_session > 29
        )
    )

    OR (
        days_since_last_session BETWEEN 0 AND 29
        AND sessions_last_30_days = 0
    )

    OR recency_score IS DISTINCT FROM expected_recency_score

    OR frequency_score IS DISTINCT FROM expected_frequency_score

    OR engagement_score IS DISTINCT FROM expected_engagement_score

    OR churn_risk_score IS DISTINCT FROM (
        expected_recency_score
        + expected_frequency_score
        + expected_engagement_score
    )

    OR churn_risk_band IS DISTINCT FROM (
        CASE
            WHEN NOT has_purchase_history
                THEN 'NOT_APPLICABLE'
            WHEN churn_risk_score < 30
                THEN 'LOW'
            WHEN churn_risk_score < 70
                THEN 'MEDIUM'
            ELSE 'HIGH'
        END
    )
