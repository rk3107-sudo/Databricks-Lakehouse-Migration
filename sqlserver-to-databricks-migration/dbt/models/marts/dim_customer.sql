-- SCD2 dimension on top of the dbt snapshot. Rule R6: first version valid from 1900-01-01.
with versions as (
    select
        *,
        row_number() over (partition by customer_id order by dbt_valid_from) as version_no
    from {{ ref('snap_customer') }}
)

select
    md5(concat_ws('|', cast(customer_id as string), cast(dbt_valid_from as string))) as customer_key,
    customer_id,
    full_name,
    company_name,
    email_address,
    sales_person,
    city,
    country_region,
    case when version_no = 1 then timestamp'1900-01-01' else dbt_valid_from end      as effective_from,
    coalesce(dbt_valid_to, timestamp'9999-12-31')                                    as effective_to,
    dbt_valid_to is null                                                             as is_current,
    version_no
from versions
