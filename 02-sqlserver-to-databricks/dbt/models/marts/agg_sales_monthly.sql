-- Rules A1–A3 of dw.usp_Build_AggSalesMonthly
select
    cast(f.order_date_key / 100 as int)               as year_month,
    coalesce(p.parent_category_name, 'Unknown')       as parent_category_name,
    coalesce(c.country_region, 'Unknown')             as country_region,
    count(distinct f.sales_order_id)                  as order_count,
    sum(f.order_qty)                                  as quantity,
    cast(sum(f.line_total) as decimal(38,6))          as revenue
from {{ ref('fct_sales_line') }} f
join {{ ref('dim_product') }}  p on p.product_key  = f.product_key
join {{ ref('dim_customer') }} c on c.customer_key = f.customer_key
group by all
