select *
from {{ ref('fct_sales_daily') }}
where sum_sales <= 0
