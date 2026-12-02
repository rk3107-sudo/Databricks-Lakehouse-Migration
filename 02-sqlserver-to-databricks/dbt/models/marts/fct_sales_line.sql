{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key=['sales_order_id', 'sales_order_detail_id']
    )
}}
-- Rules F1–F4 of dw.usp_Load_FactSalesLine.
-- Difference to legacy F5: the watermark is max(source_modified_date) of the *loaded* rows,
-- so rejected rows are retried on the next run instead of being silently skipped.

with lines as (
    select * from {{ ref('stg_sales_order_line') }}
    {% if is_incremental() %}
    where source_modified_date > (
        select coalesce(max(source_modified_date), timestamp'1900-01-01') from {{ this }}
    )                                                                            -- F1
    {% endif %}
)

select
    l.sales_order_id,
    l.sales_order_detail_id,
    cast(date_format(l.order_date, 'yyyyMMdd') as int) as order_date_key,
    c.customer_key,
    p.product_key,
    l.order_qty,
    l.unit_price,
    l.unit_price_discount,
    l.line_total,
    l.source_modified_date,
    current_timestamp() as loaded_at
from lines l
join {{ ref('dim_customer') }} c                                                 -- F2 point-in-time
  on  c.customer_id = l.customer_id
  and l.order_date >= c.effective_from
  and l.order_date <  c.effective_to
join {{ ref('dim_product') }} p
  on  p.product_id = l.product_id
where l.order_qty > 0 and l.unit_price >= 0                                      -- F3
