-- Revenue of the whole fact must match the legacy fact to the cent
select l.total as legacy_total, m.total as dbt_total
from (select sum(line_total) as total from {{ source('legacy', 'fact_sales_line') }}) l
cross join (select sum(line_total) as total from {{ ref('fct_sales_line') }}) m
where abs(l.total - m.total) > 0.01
