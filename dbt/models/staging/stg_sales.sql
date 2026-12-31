{{ config(materialized='view') }}
select transaction_id, product_id, amount, quantity, store_id,
       sale_datetime::date as date_key, sale_datetime
from staging.sales_raw
