select
    d.sales_order_id,
    d.sales_order_detail_id,
    h.order_date,
    h.customer_id,
    d.product_id,
    cast(d.order_qty as int)                         as order_qty,
    d.unit_price,
    d.unit_price_discount,
    d.line_total,
    greatest(h.modified_date, d.modified_date)       as source_modified_date
from {{ source('silver', 'sales_order_detail') }} d
join {{ source('silver', 'sales_order_header') }} h on h.sales_order_id = d.sales_order_id
