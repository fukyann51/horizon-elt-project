{{ config(materialized='table', schema='dbt_core') }}
select md5(s.transaction_id) as hk_transaction,
       md5(s.transaction_id || '|' || s.product_id) as hk_link_transaction_product,
       s.transaction_id, s.product_id, now() as load_dts, 'sales_csv' as record_source
from staging.sales_raw s
