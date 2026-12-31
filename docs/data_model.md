# Модель данных

## Staging
- `staging.sales_raw` — строки чеков из CSV; `oquantity` при наличии нормализуется в `quantity`.
- `staging.clients_raw`, `staging.cards_raw`, `staging.loyalty_transactions_raw` — выгрузки программы лояльности.
- `staging.employees_raw` — кадровые записи из JSON; `ohire_date` нормализуется в `hire_date`.

## Core / Data Vault
- Hubs: `hub_product`, `hub_store`, `hub_transaction`, `hub_customer`, `hub_card`, `hub_employee`.
- Links: `link_sale` (чек–товар), `link_transaction_store` (чек–магазин).
- Satellites: `sat_sale` (сумма и количество позиции), `sat_transaction_details` (дата и сумма чека), `sat_customer` (атрибуты клиента).
- Hub содержит hash key, бизнес-ключ, `load_dts`, `record_source`. Satellite содержит родительский hash key, атрибуты, `load_dts`, `hashdiff`, `record_source`.

## Marts
`marts.fct_sales_daily`: дата, магазин, товар, сумма продаж, число чеков и средняя сумма чека среди чеков, содержащих товар в данной группе дата/магазин/товар.

## Ограничения источников
В исходных продажах нет названий/категорий товаров, закупочной цены, статуса товара, адресов и регионов магазинов или способа оплаты. Эти поля не заполняются искусственно. Для полного наполнения нужны мастер-данные.
