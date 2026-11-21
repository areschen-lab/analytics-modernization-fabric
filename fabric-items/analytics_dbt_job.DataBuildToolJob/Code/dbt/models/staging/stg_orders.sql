
SELECT
    o.*,

    CASE
        WHEN o.order_approved_at > o.order_delivered_carrier_date
        THEN 1
        ELSE 0
    END AS approval_after_shipping_flag

FROM {{ source('dbo', 'silver_orders') }} o
