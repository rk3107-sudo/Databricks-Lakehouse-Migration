-- SCD1: a full rebuild is the simplest correct implementation for a small dimension
select
    md5(cast(product_id as string)) as product_key,
    *
from {{ ref('stg_product') }}
