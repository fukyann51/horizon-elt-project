{{ config(materialized='table', schema='dbt_core') }}
select md5(client_id) as hk_customer, client_id, now() as load_dts,
       'loyalty_postgres' as record_source
from staging.clients_raw
