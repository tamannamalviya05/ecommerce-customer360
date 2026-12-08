{% macro ad_spend_is_numeric(expression) %}

    COALESCE(
        REGEXP_LIKE(
            TRIM({{ expression }}),
            '^[+-]?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$'
        ),
        FALSE
    )

{% endmacro %}


{% macro ad_spend_mantissa(expression) %}

    SPLIT_PART(
        LOWER(TRIM({{ expression }})),
        'e',
        1
    )

{% endmacro %}


{% macro ad_spend_exponent(expression) %}

    CASE
        WHEN POSITION(
            'e' IN LOWER(TRIM({{ expression }}))
        ) = 0
            THEN 0

        ELSE TRY_TO_NUMBER(
            SPLIT_PART(
                LOWER(TRIM({{ expression }})),
                'e',
                2
            ),
            38,
            0
        )
    END

{% endmacro %}


{% macro ad_spend_is_zero(expression) %}

    COALESCE(
        {{ ad_spend_is_numeric(expression) }}
        AND NOT REGEXP_LIKE(
            {{ ad_spend_mantissa(expression) }},
            '.*[1-9].*'
        ),
        FALSE
    )

{% endmacro %}


{% macro ad_spend_is_negative(expression) %}

    COALESCE(
        {{ ad_spend_is_numeric(expression) }}
        AND LEFT(TRIM({{ expression }}), 1) = '-'
        AND NOT {{ ad_spend_is_zero(expression) }},
        FALSE
    )

{% endmacro %}


{% macro ad_spend_fractional_digit_count(expression) %}

    LENGTH(
        SPLIT_PART(
            {{ ad_spend_mantissa(expression) }},
            '.',
            2
        )
    )

{% endmacro %}


{% macro ad_spend_significant_digits(expression) %}

    REGEXP_REPLACE(
        {{ ad_spend_mantissa(expression) }},
        '[^0-9]',
        ''
    )

{% endmacro %}


{% macro ad_spend_trailing_zero_count(expression) %}

    (
        LENGTH(
            {{ ad_spend_significant_digits(expression) }}
        )
        -
        LENGTH(
            RTRIM(
                {{ ad_spend_significant_digits(expression) }},
                '0'
            )
        )
    )

{% endmacro %}


{% macro ad_spend_is_integer(expression) %}

    CASE

        WHEN NOT {{ ad_spend_is_numeric(expression) }}
            THEN FALSE

        WHEN {{ ad_spend_is_zero(expression) }}
            THEN TRUE

        WHEN {{ ad_spend_exponent(expression) }} IS NULL
            THEN FALSE

        WHEN {{ ad_spend_exponent(expression) }} >=
            (
                {{ ad_spend_fractional_digit_count(expression) }}
                -
                {{ ad_spend_trailing_zero_count(expression) }}
            )
            THEN TRUE

        ELSE FALSE

    END

{% endmacro %}
