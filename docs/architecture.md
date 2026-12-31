# Архитектура решения

```mermaid
flowchart LR
  A[Sales CSV] --> B[Airflow]
  C[PostgreSQL loyalty dump] --> B
  D[HR JSON] --> B
  B --> E[Staging: PostgreSQL]
  E --> F[Core: Data Vault Hubs / Links / Satellites]
  F --> G[dbt transformations]
  G --> H[Marts: fct_sales_daily]
  H --> I[CSV export]
  I --> J[Yandex DataLens]
```

Airflow запускает загрузку источников, затем dbt-модели и тесты. Staging хранит приведённые к единому виду исходные данные. Core содержит ключевые сущности и связи Data Vault. Витрина используется для BI.
