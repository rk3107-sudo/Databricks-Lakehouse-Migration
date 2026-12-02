-- Rules P1–P3 of dw.usp_Load_DimProduct
select
    p.product_id,
    p.name                                                  as product_name,
    p.product_number,
    p.color,
    c.name                                                  as category_name,          -- P1
    coalesce(pc.name, c.name)                               as parent_category_name,   -- P2
    cast(p.standard_cost as decimal(19,4))                  as standard_cost,
    cast(p.list_price    as decimal(19,4))                  as list_price,
    (p.sell_end_date is null and p.discontinued_date is null) as is_active             -- P3
from {{ source('silver', 'product') }} p
left join {{ source('silver', 'product_category') }} c  on c.product_category_id  = p.product_category_id
left join {{ source('silver', 'product_category') }} pc on pc.product_category_id = c.parent_product_category_id
