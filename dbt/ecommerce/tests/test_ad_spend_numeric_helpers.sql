WITH test_cases AS (

    SELECT
        column1::VARCHAR AS raw_value,
        column2::BOOLEAN AS expected_numeric,
        column3::BOOLEAN AS expected_negative,
        column4::BOOLEAN AS expected_integer

    FROM VALUES

        ('50', TRUE, FALSE, TRUE),
        ('50.000', TRUE, FALSE, TRUE),
        ('50.0000000000001', TRUE, FALSE, FALSE),
        ('500.755', TRUE, FALSE, FALSE),
        ('-0.0000000000001', TRUE, TRUE, FALSE),
        ('-1e-40', TRUE, TRUE, FALSE),
        ('-50', TRUE, TRUE, TRUE),
        ('-0.000', TRUE, FALSE, TRUE),
        ('0', TRUE, FALSE, TRUE),
        ('0e-40', TRUE, FALSE, TRUE),
        ('5e1', TRUE, FALSE, TRUE),
        ('5.00000000000001e1', TRUE, FALSE, FALSE),
        ('1.25e2', TRUE, FALSE, TRUE),
        ('1.25e1', TRUE, FALSE, FALSE),
        ('100e-2', TRUE, FALSE, TRUE),
        ('100e-3', TRUE, FALSE, FALSE),
        ('.5', TRUE, FALSE, FALSE),
        ('+.5', TRUE, FALSE, FALSE),
        ('50.', TRUE, FALSE, TRUE),
        (' 50 ', TRUE, FALSE, TRUE),
        ('abc', FALSE, FALSE, FALSE),
        ('true', FALSE, FALSE, FALSE),
        ('NaN', FALSE, FALSE, FALSE),
        ('Infinity', FALSE, FALSE, FALSE),
        ('', FALSE, FALSE, FALSE),
        (NULL, FALSE, FALSE, FALSE),
        ('1e', FALSE, FALSE, FALSE),
        ('1.2.3', FALSE, FALSE, FALSE),
        ('99999999999999999999999999', TRUE, FALSE, TRUE),
        ('9999999999999999.9949999999999', TRUE, FALSE, FALSE)

),

evaluated AS (

    SELECT
        *,

        {{ ad_spend_is_numeric('raw_value') }}
            AS actual_numeric,

        {{ ad_spend_is_negative('raw_value') }}
            AS actual_negative,

        {{ ad_spend_is_integer('raw_value') }}
            AS actual_integer

    FROM test_cases

)

SELECT *
FROM evaluated

WHERE actual_numeric IS DISTINCT FROM expected_numeric

   OR actual_negative IS DISTINCT FROM expected_negative

   OR actual_integer IS DISTINCT FROM expected_integer
