
{{
    config(
        severity='warn'
    )
}}

SELECT
    order_id,
    order_approved_at,
    order_delivered_carrier_date

FROM {{ ref('stg_orders') }}

WHERE approval_after_shipping_flag = 1
