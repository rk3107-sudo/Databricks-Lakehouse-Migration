-- Rules R1–R4 of dw.usp_Load_DimCustomer
with main_address as (
    select
        ca.customer_id,
        a.city,
        a.country_region,
        row_number() over (
            partition by ca.customer_id
            order by case when ca.address_type = 'Main Office' then 0 else 1 end, ca.address_id
        ) as rn                                                                  -- R4
    from {{ source('silver', 'customer_address') }} ca
    join {{ source('silver', 'address') }} a on a.address_id = ca.address_id
)

select
    c.customer_id,
    trim(concat_ws(' ', c.first_name, c.middle_name, c.last_name))      as full_name,      -- R1
    c.company_name,
    lower(trim(c.email_address))                                        as email_address,  -- R2
    regexp_replace(c.sales_person, r'(?i)adventure-works\\', '')        as sales_person,   -- R3
    a.city,
    a.country_region
from {{ source('silver', 'customer') }} c
left join main_address a
       on a.customer_id = c.customer_id
      and a.rn = 1
