{{ config(materialized='table', schema='marts') }}
with receipt_totals as (
  select transaction_id, min(sale_datetime)::date as date_key,
         max(store_id) as store_key, sum(amount) as receipt_amount
  from staging.sales_raw
  group by transaction_id
)
select s.sale_datetime::date as date_key,
       s.store_id as store_key,
       s.product_id as product_key,
       sum(s.amount)::numeric(14,2) as sum_sales,
       count(distinct s.transaction_id)::integer as num_transactions,
       avg(r.receipt_amount)::numeric(14,2) as avg_transaction_amount
from staging.sales_raw s
join receipt_totals r using(transaction_id)
group by s.sale_datetime::date, s.store_id, s.product_id
