# ELT-пайплайн для аналитики розничной сети «Горизонт»

Учебный демонстрационный проект: PostgreSQL + Apache Airflow + dbt + DataLens.

## Что реализовано

- загрузка ежедневных продаж из CSV;
- загрузка данных программы лояльности из CSV-выгрузок PostgreSQL;
- загрузка кадровых данных из JSON;
- слои `staging`, `core` (Data Vault-подобные Hub/Link/Satellite) и `marts`;
- инкрементальная загрузка за дату `execution_date - 1 день` (в DAG используется логическая дата запуска);
- повторный запуск не создаёт дубликаты: загрузка выполняется через `ON CONFLICT`;
- dbt-модели и проверки качества;
- сверка суммы продаж между staging и витриной;
- экспорт `fct_sales_daily.csv` для загрузки в Yandex DataLens.

> В репозитории лежат небольшие демонстрационные данные, а не реальные данные сети. Атрибуты, которых нет в исходных системах (например, название товара, регион/адрес магазина и способ оплаты), не выдумываются.

## Запуск в GitHub Codespaces

Требуется Codespaces с Docker Compose.

1. В терминале Codespaces выполни:
   ```bash
   docker compose up -d --build
   ```
2. Дождись запуска контейнеров:
   ```bash
   docker compose ps
   ```
3. Открой вкладку **Ports** внизу VS Code. Для порта `8080` нажми **Open in Browser**.
4. В Airflow используй логин `admin`. Пароль можно посмотреть командой:
   ```bash
   docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt
   ```
5. В Airflow открой DAG `horizon_elt_pipeline` и нажми **Trigger DAG**. DAG загрузит исходные данные, выполнит dbt и проверки.
6. Результат можно посмотреть в PostgreSQL:
   ```bash
   docker compose exec postgres psql -U horizon -d horizon -c "select * from marts.fct_sales_daily order by date_key, store_key, product_key;"
   ```
7. Экспортируй витрину:
   ```bash
   docker compose exec postgres psql -U horizon -d horizon -c "\copy (select * from marts.fct_sales_daily order by date_key, store_key, product_key) to '/tmp/fct_sales_daily.csv' with csv header"
   docker compose cp postgres:/tmp/fct_sales_daily.csv ./fct_sales_daily.csv
   ```

## Проверки

```bash
docker compose exec airflow bash -lc "cd /opt/airflow/dbt && dbt test"
docker compose exec postgres psql -U horizon -d horizon -c "select * from marts.reconciliation;"
```

Ожидаемое значение `difference` в `marts.reconciliation` — `0`.

## DataLens

Создай подключение **Файлы**, загрузи `fct_sales_daily.csv`, создай датасет и графики:
- динамика продаж по `date_key` (сумма `sum_sales`);
- топ-10 товаров по `sum_sales` (измерение `product_key`).

В этом учебном варианте DataLens получает CSV-снимок витрины, а не подключается напрямую к PostgreSQL в Codespaces.

## Структура

- `data/` — демонстрационные входные данные;
- `src/` — загрузка и создание слоёв;
- `dags/` — оркестрация Airflow;
- `dbt/` — трансформации и тесты;
- `docs/` — архитектура, модели и глоссарий.
