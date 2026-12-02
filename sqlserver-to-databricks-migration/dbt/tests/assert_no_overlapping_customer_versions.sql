-- SCD2 validity intervals of a customer must not overlap
select a.customer_id, a.customer_key, b.customer_key as overlapping_key
from {{ ref('dim_customer') }} a
join {{ ref('dim_customer') }} b
  on  a.customer_id = b.customer_id
  and a.customer_key <> b.customer_key
  and a.effective_from < b.effective_to
  and b.effective_from < a.effective_to
