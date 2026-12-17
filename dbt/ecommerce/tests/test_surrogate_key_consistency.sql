WITH reference_keys AS (

    SELECT
        'DIM_CHANNEL_DIRECT' AS test_case,

        14436368947260632203326438015209145272
            ::NUMBER(38,0) AS expected_key,

        {{ generate_surrogate_key(
            'DIM_CHANNEL',
            ["'direct'"]
        ) }} AS actual_key

    UNION ALL

    SELECT
        'DIM_CHANNEL_GOOGLE_ADS',

        12794127914858968699433700150139524659
            ::NUMBER(38,0),

        {{ generate_surrogate_key(
            'DIM_CHANNEL',
            ["'google_ads'"]
        ) }}

    UNION ALL

    SELECT
        'DIM_CUSTOMER',

        8186431916710534502185523160550944817
            ::NUMBER(38,0),

        {{ generate_surrogate_key(
            'DIM_CUSTOMER',
            [
                '1001',
                "'2026-01-01T00:00:00.000000000Z'"
            ]
        ) }}

    UNION ALL

    SELECT
        'DIM_PRODUCT',

        464595379593446845241163674603558001
            ::NUMBER(38,0),

        {{ generate_surrogate_key(
            'DIM_PRODUCT',
            [
                '1001',
                "'2026-01-01T00:00:00.000000000Z'"
            ]
        ) }}

    UNION ALL

    SELECT
        'FACT_ORDER',

        7692597065892685754012501689878638018
            ::NUMBER(38,0),

        {{ generate_surrogate_key(
            'FACT_ORDER',
            ['12', '345']
        ) }}

    UNION ALL

    SELECT
        'FACT_PAYMENT',

        6856992933308450297875727844658885149
            ::NUMBER(38,0),

        {{ generate_surrogate_key(
            'FACT_PAYMENT',
            ["'PAY000001'"]
        ) }}

    UNION ALL

    SELECT
        'FACT_CLICKSTREAM',

        178981294730410571548401557634952383
            ::NUMBER(38,0),

        {{ generate_surrogate_key(
            'FACT_CLICKSTREAM',
            ["'EVT000001'"]
        ) }}

)

SELECT
    test_case,
    expected_key,
    actual_key

FROM reference_keys

WHERE actual_key IS NULL
    OR actual_key <> expected_key
    OR actual_key <= 0