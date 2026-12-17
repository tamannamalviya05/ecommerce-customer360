SELECT
    channel_key,
    channel_code,
    channel_type,
    is_paid

FROM {{ ref('dim_channel') }}

WHERE
    (
        channel_code IN (
            'google_ads',
            'facebook_ads',
            'instagram_ads',
            'youtube_ads'
        )
        AND is_paid IS DISTINCT FROM TRUE
    )

    OR

    (
        channel_code = 'direct'
        AND is_paid IS DISTINCT FROM FALSE
    )

    OR

    (
        channel_code IN (
            'email',
            'google',
            'facebook',
            'instagram',
            'unknown'
        )
        AND is_paid IS NOT NULL
    )
