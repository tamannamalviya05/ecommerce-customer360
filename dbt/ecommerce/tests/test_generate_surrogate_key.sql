WITH test_cases AS (

    SELECT
        column1::VARCHAR AS test_case,
        column2::VARCHAR AS key_namespace,
        column3::NUMBER(38,0) AS business_id,
        column4::VARCHAR AS version_identity

    FROM VALUES
        ('identical_1', 'DIM_CUSTOMER', 1001, '2026-01-01'),
        ('identical_2', 'DIM_CUSTOMER', 1001, '2026-01-01'),
        ('different_id', 'DIM_CUSTOMER', 1002, '2026-01-01'),
        ('different_version', 'DIM_CUSTOMER', 1001, '2026-02-01'),
        ('different_namespace', 'DIM_PRODUCT', 1001, '2026-01-01'),
        ('composite_1', 'FACT_ORDER', 12, '345'),
        ('composite_2', 'FACT_ORDER', 123, '45'),
        ('null_value', 'TEST', 1001, NULL),
        ('empty_string', 'TEST', 1001, ''),
        ('literal_null', 'TEST', 1001, 'NULL')

),

generated AS (

    SELECT
        test_case,

        {{ generate_surrogate_key(
            'SURROGATE_KEY_TEST',
            [
                'key_namespace',
                'business_id',
                'version_identity'
            ]
        ) }} AS surrogate_key

    FROM test_cases

),

validation AS (

    SELECT
        COUNT(*) AS total_cases,

        COUNT(DISTINCT surrogate_key) AS distinct_keys,

        COALESCE(
            COUNT_IF(surrogate_key > 0),
            0
        ) AS positive_keys,

        COALESCE(
            COUNT_IF(
                surrogate_key IS NULL
                OR surrogate_key IN (-1, 0)
            ),
            0
        ) AS invalid_keys,

        MAX(
            IFF(
                test_case = 'identical_1',
                surrogate_key,
                NULL
            )
        ) AS identical_key_1,

        MAX(
            IFF(
                test_case = 'identical_2',
                surrogate_key,
                NULL
            )
        ) AS identical_key_2

    FROM generated

)

SELECT *
FROM validation

WHERE total_cases <> 10
    OR distinct_keys <> 9
    OR positive_keys <> 10
    OR invalid_keys <> 0
    OR identical_key_1 IS NULL
    OR identical_key_2 IS NULL
    OR identical_key_1 <> identical_key_2