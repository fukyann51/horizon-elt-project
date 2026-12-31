import csv
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"

def conn():
    return psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=os.getenv("PGPORT", "5432"),
        dbname=os.getenv("PGDATABASE", "horizon"),
        user=os.getenv("PGUSER", "horizon"),
        password=os.getenv("PGPASSWORD", "horizon"),
    )

def ensure_schema(c):
    ddl = """
    CREATE SCHEMA IF NOT EXISTS staging;
    CREATE SCHEMA IF NOT EXISTS core;
    CREATE SCHEMA IF NOT EXISTS marts;

    CREATE TABLE IF NOT EXISTS staging.sales_raw (
      transaction_id text NOT NULL, product_id text NOT NULL,
      amount numeric(12,2) NOT NULL, quantity numeric(12,3) NOT NULL,
      store_id text NOT NULL, sale_datetime timestamp NOT NULL,
      source_file text NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (transaction_id, product_id, sale_datetime)
    );
    CREATE TABLE IF NOT EXISTS staging.clients_raw (
      client_id text PRIMARY KEY, full_name text, birth_date date,
      phone text, email text, registration_date date
    );
    CREATE TABLE IF NOT EXISTS staging.cards_raw (
      card_id text PRIMARY KEY, client_id text, card_number text,
      issue_date date, status text
    );
    CREATE TABLE IF NOT EXISTS staging.loyalty_transactions_raw (
      loyalty_transaction_id text PRIMARY KEY, card_id text, points numeric(12,2),
      transaction_date timestamp, store_id text, source_transaction_id text
    );
    CREATE TABLE IF NOT EXISTS staging.employees_raw (
      employee_id text PRIMARY KEY, full_name text, position text,
      store_id text, hire_date date, termination_date date
    );

    CREATE TABLE IF NOT EXISTS core.hub_product (
      hk_product text PRIMARY KEY, product_id text UNIQUE NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL
    );
    CREATE TABLE IF NOT EXISTS core.hub_store (
      hk_store text PRIMARY KEY, store_id text UNIQUE NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL
    );
    CREATE TABLE IF NOT EXISTS core.hub_transaction (
      hk_transaction text PRIMARY KEY, transaction_id text UNIQUE NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL
    );
    CREATE TABLE IF NOT EXISTS core.hub_customer (
      hk_customer text PRIMARY KEY, client_id text UNIQUE NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL
    );
    CREATE TABLE IF NOT EXISTS core.hub_card (
      hk_card text PRIMARY KEY, card_id text UNIQUE NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL
    );
    CREATE TABLE IF NOT EXISTS core.hub_employee (
      hk_employee text PRIMARY KEY, employee_id text UNIQUE NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL
    );
    CREATE TABLE IF NOT EXISTS core.hub_loyalty_transaction (
      hk_loyalty_transaction text PRIMARY KEY,
      loyalty_transaction_id text UNIQUE NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL
    );
    CREATE TABLE IF NOT EXISTS core.link_card_client (
      hk_link_card_client text PRIMARY KEY,
      hk_card text NOT NULL, hk_customer text NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL,
      UNIQUE(hk_card, hk_customer)
    );
    CREATE TABLE IF NOT EXISTS core.link_loyalty_txn_store (
      hk_link_loyalty_store text PRIMARY KEY,
      hk_loyalty_transaction text NOT NULL, hk_store text NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL,
      UNIQUE(hk_loyalty_transaction, hk_store)
    );
    CREATE TABLE IF NOT EXISTS core.link_loyalty_txn_source (
      hk_link_loyalty_source text PRIMARY KEY,
      hk_loyalty_transaction text NOT NULL, hk_transaction text NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL,
      UNIQUE(hk_loyalty_transaction, hk_transaction)
    );
    CREATE TABLE IF NOT EXISTS core.link_employee_store (
      hk_link_employee_store text PRIMARY KEY,
      hk_employee text NOT NULL, hk_store text NOT NULL,
      load_dts timestamptz NOT NULL, record_source text NOT NULL,
      UNIQUE(hk_employee, hk_store)
    );
    CREATE TABLE IF NOT EXISTS core.sat_card (
      hk_card text NOT NULL, card_number text, issue_date date, status text,
      load_dts timestamptz NOT NULL, hashdiff text NOT NULL,
      record_source text NOT NULL, PRIMARY KEY(hk_card, hashdiff)
    );
    CREATE TABLE IF NOT EXISTS core.sat_loyalty_txn (
      hk_loyalty_transaction text NOT NULL, card_id text,
      points numeric(12,2), transaction_date timestamp,
      load_dts timestamptz NOT NULL, hashdiff text NOT NULL,
      record_source text NOT NULL,
      PRIMARY KEY(hk_loyalty_transaction, hashdiff)
    );
    CREATE TABLE IF NOT EXISTS core.sat_employee (
      hk_employee text NOT NULL, full_name text, position text,
      hire_date date, termination_date date,
      load_dts timestamptz NOT NULL, hashdiff text NOT NULL,
      record_source text NOT NULL, PRIMARY KEY(hk_employee, hashdiff)
    );
    CREATE TABLE IF NOT EXISTS core.link_sale (
      hk_sale text PRIMARY KEY, hk_transaction text NOT NULL,
      hk_product text NOT NULL, load_dts timestamptz NOT NULL,
      record_source text NOT NULL, UNIQUE(hk_transaction, hk_product)
    );
    CREATE TABLE IF NOT EXISTS core.link_transaction_store (
      hk_link text PRIMARY KEY, hk_transaction text NOT NULL,
      hk_store text NOT NULL, load_dts timestamptz NOT NULL,
      record_source text NOT NULL, UNIQUE(hk_transaction, hk_store)
    );
    CREATE TABLE IF NOT EXISTS core.sat_sale (
      hk_sale text NOT NULL, amount numeric(12,2), quantity numeric(12,3),
      load_dts timestamptz NOT NULL, hashdiff text NOT NULL,
      record_source text NOT NULL, PRIMARY KEY(hk_sale, hashdiff)
    );
    CREATE TABLE IF NOT EXISTS core.sat_transaction_details (
      hk_transaction text NOT NULL, transaction_datetime timestamp,
      total_amount numeric(12,2), load_dts timestamptz NOT NULL,
      hashdiff text NOT NULL, record_source text NOT NULL,
      PRIMARY KEY(hk_transaction, hashdiff)
    );
    CREATE TABLE IF NOT EXISTS core.sat_customer (
      hk_customer text NOT NULL, full_name text, birth_date date, phone text,
      email text, registration_date date, load_dts timestamptz NOT NULL,
      hashdiff text NOT NULL, record_source text NOT NULL,
      PRIMARY KEY(hk_customer, hashdiff)
    );
    CREATE TABLE IF NOT EXISTS marts.fct_sales_daily (
      date_key date NOT NULL, store_key text NOT NULL, product_key text NOT NULL,
      sum_sales numeric(14,2) NOT NULL, num_transactions integer NOT NULL,
      avg_transaction_amount numeric(14,2), PRIMARY KEY(date_key, store_key, product_key)
    );
    CREATE TABLE IF NOT EXISTS marts.reconciliation (
      checked_at timestamptz NOT NULL DEFAULT now(),
      staging_sales numeric(14,2), mart_sales numeric(14,2),
      difference numeric(14,2)
    );
    """
    with c.cursor() as cur:
        cur.execute(ddl)
    c.commit()

def read_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))

def load_sales(c, run_date):
    path = DATA / f"sales_{run_date:%Y%m%d}.csv"
    if not path.exists():
        print(f"No sales file for {run_date}: {path}")
        return
    rows = []
    for r in read_csv(path):
        rows.append((r["transaction_id"], r["product_id"], r["amount"],
                     r.get("quantity", r.get("oquantity")), r["store_id"],
                     r["datetime"], path.name))
    with c.cursor() as cur:
        execute_values(cur, """
          INSERT INTO staging.sales_raw
          (transaction_id, product_id, amount, quantity, store_id, sale_datetime, source_file)
          VALUES %s ON CONFLICT (transaction_id, product_id, sale_datetime) DO NOTHING
        """, rows)
    c.commit()

def load_loyalty(c):
    for table, filename, columns in [
        ("clients_raw", "clients.csv", ["client_id","full_name","birth_date","phone","email","registration_date"]),
        ("cards_raw", "cards.csv", ["card_id","client_id","card_number","issue_date","status"]),
        ("loyalty_transactions_raw", "loyalty_transactions.csv", ["loyalty_transaction_id","card_id","points","transaction_date","store_id","source_transaction_id"]),
    ]:
        path = DATA / filename
        if not path.exists(): continue
        rows = [tuple(r.get(k) or None for k in columns) for r in read_csv(path)]
        with c.cursor() as cur:
            placeholders = ",".join(["%s"] * len(columns))
            updates = ",".join(f"{k}=EXCLUDED.{k}" for k in columns[1:])
            cur.executemany(
                f"INSERT INTO staging.{table} ({','.join(columns)}) VALUES ({placeholders}) "
                f"ON CONFLICT ({columns[0]}) DO UPDATE SET {updates}", rows)
        c.commit()

def load_hr(c):
    path = DATA / "hr.json"
    if not path.exists(): return
    data = json.loads(path.read_text(encoding="utf-8"))
    with c.cursor() as cur:
        for r in data:
            cur.execute("""
              INSERT INTO staging.employees_raw
              (employee_id, full_name, position, store_id, hire_date, termination_date)
              VALUES (%s,%s,%s,%s,%s,%s)
              ON CONFLICT(employee_id) DO UPDATE SET
                full_name=EXCLUDED.full_name, position=EXCLUDED.position,
                store_id=EXCLUDED.store_id, hire_date=EXCLUDED.hire_date,
                termination_date=EXCLUDED.termination_date
            """, (r["employee_id"],r["full_name"],r["position"],r["store_id"],
                  r.get("hire_date", r.get("ohire_date")), r.get("termination_date")))
    c.commit()

def build_core(c):
    with c.cursor() as cur:
        cur.execute("""
          INSERT INTO core.hub_product
          SELECT md5(product_id), product_id, now(), 'sales_csv'
          FROM (SELECT DISTINCT product_id FROM staging.sales_raw) s
          ON CONFLICT(product_id) DO NOTHING;
          INSERT INTO core.hub_store
          SELECT md5(store_id), store_id, now(), 'sales_csv'
          FROM (SELECT DISTINCT store_id FROM staging.sales_raw) s
          ON CONFLICT(store_id) DO NOTHING;
          INSERT INTO core.hub_transaction
          SELECT md5(transaction_id), transaction_id, now(), 'sales_csv'
          FROM (SELECT DISTINCT transaction_id FROM staging.sales_raw) s
          ON CONFLICT(transaction_id) DO NOTHING;
          INSERT INTO core.hub_customer
          SELECT md5(client_id), client_id, now(), 'loyalty_postgres'
          FROM staging.clients_raw ON CONFLICT(client_id) DO NOTHING;
          INSERT INTO core.hub_card
          SELECT md5(card_id), card_id, now(), 'loyalty_postgres'
          FROM staging.cards_raw ON CONFLICT(card_id) DO NOTHING;
          INSERT INTO core.hub_employee
          SELECT md5(employee_id), employee_id, now(), 'hr_json'
          FROM staging.employees_raw ON CONFLICT(employee_id) DO NOTHING;

          INSERT INTO core.link_sale
          SELECT md5(s.transaction_id || '|' || s.product_id),
                 ht.hk_transaction, hp.hk_product, now(), 'sales_csv'
          FROM staging.sales_raw s
          JOIN core.hub_transaction ht USING(transaction_id)
          JOIN core.hub_product hp USING(product_id)
          ON CONFLICT(hk_transaction, hk_product) DO NOTHING;

          INSERT INTO core.link_transaction_store
          SELECT md5(s.transaction_id || '|' || s.store_id),
                 ht.hk_transaction, hs.hk_store, now(), 'sales_csv'
          FROM (SELECT DISTINCT transaction_id, store_id FROM staging.sales_raw) s
          JOIN core.hub_transaction ht USING(transaction_id)
          JOIN core.hub_store hs USING(store_id)
          ON CONFLICT(hk_transaction, hk_store) DO NOTHING;

          INSERT INTO core.sat_sale
          SELECT ls.hk_sale, s.amount, s.quantity, now(),
                 md5(s.amount::text || '|' || s.quantity::text), 'sales_csv'
          FROM staging.sales_raw s
          JOIN core.link_sale ls ON ls.hk_sale=md5(s.transaction_id || '|' || s.product_id)
          ON CONFLICT(hk_sale, hashdiff) DO NOTHING;

          INSERT INTO core.sat_transaction_details
          SELECT ht.hk_transaction, s.sale_datetime, s.total_amount, now(),
                 md5(s.sale_datetime::text || '|' || s.total_amount::text), 'sales_csv'
          FROM (
            SELECT transaction_id, min(sale_datetime) sale_datetime, sum(amount) total_amount
            FROM staging.sales_raw GROUP BY transaction_id
          ) s JOIN core.hub_transaction ht USING(transaction_id)
          ON CONFLICT(hk_transaction, hashdiff) DO NOTHING;

          INSERT INTO core.sat_customer
          SELECT hc.hk_customer, c.full_name, c.birth_date, c.phone, c.email,
                 c.registration_date, now(),
                 md5(coalesce(c.full_name,'') || '|' || coalesce(c.email,'')), 'loyalty_postgres'
          FROM staging.clients_raw c JOIN core.hub_customer hc USING(client_id)
          ON CONFLICT(hk_customer, hashdiff) DO NOTHING;
        """)
    c.commit()

def build_mart(c):
    with c.cursor() as cur:
        cur.execute("TRUNCATE marts.fct_sales_daily;")
        cur.execute("""
          INSERT INTO marts.fct_sales_daily
          SELECT sale_datetime::date, store_id, product_id,
                 sum(amount)::numeric(14,2),
                 count(DISTINCT transaction_id)::integer,
                 (sum(receipt_total) / count(DISTINCT transaction_id))::numeric(14,2)
          FROM (
            SELECT s.*, sum(amount) OVER(PARTITION BY transaction_id) receipt_total
            FROM staging.sales_raw s
          ) x
          GROUP BY sale_datetime::date, store_id, product_id
          ON CONFLICT(date_key, store_key, product_key) DO UPDATE SET
            sum_sales=EXCLUDED.sum_sales, num_transactions=EXCLUDED.num_transactions,
            avg_transaction_amount=EXCLUDED.avg_transaction_amount;
        """)
        cur.execute("""
          INSERT INTO marts.reconciliation(staging_sales, mart_sales, difference)
          SELECT (SELECT coalesce(sum(amount),0) FROM staging.sales_raw),
                 (SELECT coalesce(sum(sum_sales),0) FROM marts.fct_sales_daily),
                 (SELECT coalesce(sum(amount),0) FROM staging.sales_raw)
                 - (SELECT coalesce(sum(sum_sales),0) FROM marts.fct_sales_daily);
        """)
    c.commit()

def run(run_date=None):
    run_date = run_date or (date.today() - timedelta(days=1))
    with conn() as c:
        ensure_schema(c)
        load_sales(c, run_date)
        load_loyalty(c)
        load_hr(c)
        build_core(c)
        build_mart(c)
    print(f"Pipeline finished for {run_date}")

if __name__ == "__main__":
    import sys
    d = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else None
    run(d)
