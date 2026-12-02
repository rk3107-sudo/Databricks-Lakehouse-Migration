-- Cross-system reconciliation inside dbt: the dbt aggregate must equal the legacy
-- SQL Server aggregate row for row. Any returned row = a difference = test failure.
with legacy as (
    select cast(year_month as int) as year_month, parent_category_name, country_region,
           cast(order_count as bigint) as order_count, cast(quantity as bigint) as quantity,
           cast(revenue as decimal(38,6)) as revenue
    from {{ source('legacy', 'agg_sales_monthly') }}
),
migrated as (
    select cast(year_month as int) as year_month, parent_category_name, country_region,
           cast(order_count as bigint) as order_count, cast(quantity as bigint) as quantity,
           cast(revenue as decimal(38,6)) as revenue
    from {{ ref('agg_sales_monthly') }}
)
(select 'missing_in_dbt' as issue, * from (select * from legacy except select * from migrated))
union all
(select 'extra_in_dbt' as issue, * from (select * from migrated except select * from legacy))
