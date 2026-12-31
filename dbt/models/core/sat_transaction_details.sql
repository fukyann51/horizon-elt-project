{{ config(materialized='table', schema='dbt_core') }}
select md5(transaction_id) as hk_transaction,
       min(sale_datetime) as transaction_datetime,
       sum(amount)::numeric(14,2) as total_amount,
       md5(min(sale_datetime)::text || '|' || sum(amount)::text) as hashdiff,
       now() as load_dts, 'sales_csv' as record_source
from staging.sales_raw
group by transaction_id
