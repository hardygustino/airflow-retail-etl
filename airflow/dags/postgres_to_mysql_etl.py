from __future__ import annotations

from datetime import timedelta
import math
import re
from typing import List, Dict, Any

from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.python import PythonOperator

# Provider-style imports (Airflow 2.x)
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.mysql.hooks.mysql import MySqlHook

# =========================
# DAG CONFIG
# =========================
DEFAULT_ARGS = {
    "owner": "data-engineering-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    dag_id="postgres_to_mysql_etl",
    default_args=DEFAULT_ARGS,
    schedule_interval=timedelta(hours=6),  # jalan tiap 6 jam
    start_date=days_ago(1),
    catchup=False,
    tags=["etl", "postgresql", "mysql", "data-pipeline"],
)

# =========================
# HELPERS
# =========================
def _rows_to_dicts(cursor, rows) -> List[Dict[str, Any]]:
    """Convert list of tuples to list of dicts using cursor.description."""
    cols = [desc[0] for desc in cursor.description]
    return [dict(zip(cols, r)) for r in rows]

def _format_us_phone(raw: str) -> str:
    """Bersihkan non-digit dan format jadi (XXX) XXX-XXXX.
    Kalau digit < 10, kembalikan string digit apa adanya."""
    if raw is None:
        return None
    digits = re.sub(r"\D+", "", str(raw))
    if len(digits) < 10:
        return digits
    # Ambil 10 digit terakhir (kalau mengandung kode negara)
    d = digits[-10:]
    return f"({d[0:3]}) {d[3:6]}-{d[6:10]}"

def _title_case(s: str) -> str:
    return s.title() if s is not None else None

def _safe_positive(n):
    try:
        x = float(n)
        return x if x >= 0 else 0.0
    except Exception:
        return 0.0

# =========================
# EXTRACT TASKS (Postgres)
# =========================
def extract_customers_from_postgres(**context):
    """
    Ekstrak data customers 1 hari terakhir dari Postgres.
    Query contoh: SELECT * FROM raw_data.customers
                  WHERE updated_at >= CURRENT_DATE - INTERVAL '1 day'
    """
    hook = PostgresHook(postgres_conn_id="pg_retail")
    sql = """
        SELECT *
        FROM raw_data.customers
        WHERE updated_at >= CURRENT_DATE - INTERVAL '1 day'
    """
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
            data = _rows_to_dicts(cur, rows)
            context["ti"].xcom_push(key="customers_data", value=data)
    finally:
        conn.close()

def extract_products_from_postgres(**context):
    """
    Ekstrak data products + supplier_name 1 hari terakhir.
    """
    hook = PostgresHook(postgres_conn_id="pg_retail")
    sql = """
        SELECT
            p.*,
            s.supplier_name
        FROM raw_data.products p
        JOIN raw_data.suppliers s ON p.supplier_id = s.supplier_id
        WHERE p.updated_at >= CURRENT_DATE - INTERVAL '1 day'
    """
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
            data = _rows_to_dicts(cur, rows)
            context["ti"].xcom_push(key="products_data", value=data)
    finally:
        conn.close()

def extract_orders_from_postgres(**context):
    """
    Ekstrak data orders 1 hari terakhir.
    """
    hook = PostgresHook(postgres_conn_id="pg_retail")
    sql = """
        SELECT *
        FROM raw_data.orders
        WHERE updated_at >= CURRENT_DATE - INTERVAL '1 day'
    """
    conn = hook.get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            rows = cur.fetchall()
            data = _rows_to_dicts(cur, rows)
            context["ti"].xcom_push(key="orders_data", value=data)
    finally:
        conn.close()

# =========================
# TRANSFORM + LOAD (MySQL)
# =========================
def transform_and_load_customers(**context):
    """
    Transform:
      - Phone -> (XXX) XXX-XXXX
      - State -> UPPER
    Load:
      - UPSERT ke dim_customers
      - Pastikan primary key/unique key di dim_customers mendukung ON DUPLICATE KEY
    """
    ti = context["ti"]
    customers = ti.xcom_pull(task_ids="extract_customers", key="customers_data") or []

    # Transform
    for c in customers:
        if "phone" in c:
            c["phone"] = _format_us_phone(c["phone"])
        if "state" in c and c["state"] is not None:
            c["state"] = str(c["state"]).upper()

    # Load (UPSERT)
    mysql = MySqlHook(mysql_conn_id="mysql_dw")
    conn = mysql.get_conn()
    try:
        with conn.cursor() as cur:
            # Contoh kolom: customer_id (PK/UK), first_name, last_name, email, phone, state, updated_at
            insert_sql = """
                INSERT INTO dim_customers (
                    customer_id, first_name, last_name, email, phone, state, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    first_name=VALUES(first_name),
                    last_name=VALUES(last_name),
                    email=VALUES(email),
                    phone=VALUES(phone),
                    state=VALUES(state),
                    updated_at=VALUES(updated_at)
            """
            payload = []
            for c in customers:
                payload.append((
                    c.get("customer_id"),
                    c.get("first_name"),
                    c.get("last_name"),
                    c.get("email"),
                    c.get("phone"),
                    c.get("state"),
                    c.get("updated_at"),
                ))
            if payload:
                cur.executemany(insert_sql, payload)
        conn.commit()
    finally:
        conn.close()

def transform_and_load_products(**context):
    """
    Transform:
      - margin = ((price - cost) / price) * 100
      - category -> Title Case
    Load:
      - UPSERT ke dim_products
    """
    ti = context["ti"]
    products = ti.xcom_pull(task_ids="extract_products", key="products_data") or []

    for p in products:
        price = p.get("price")
        cost = p.get("cost")
        try:
            price_f = float(price) if price is not None else None
            cost_f = float(cost) if cost is not None else None
            if price_f and price_f != 0 and cost_f is not None:
                p["margin_pct"] = (price_f - cost_f) / price_f * 100.0
            else:
                p["margin_pct"] = None
        except Exception:
            p["margin_pct"] = None

        if "category" in p:
            p["category"] = _title_case(p["category"])

    mysql = MySqlHook(mysql_conn_id="mysql_dw")
    conn = mysql.get_conn()
    try:
        with conn.cursor() as cur:
            # Contoh kolom: product_id (PK/UK), product_name, category, supplier_name, price, cost, margin_pct, updated_at
            insert_sql = """
                INSERT INTO dim_products (
                    product_id, product_name, category, supplier_name, price, cost, margin_pct, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    product_name=VALUES(product_name),
                    category=VALUES(category),
                    supplier_name=VALUES(supplier_name),
                    price=VALUES(price),
                    cost=VALUES(cost),
                    margin_pct=VALUES(margin_pct),
                    updated_at=VALUES(updated_at)
            """
            payload = []
            for p in products:
                payload.append((
                    p.get("product_id"),
                    p.get("product_name"),
                    p.get("category"),
                    p.get("supplier_name"),
                    p.get("price"),
                    p.get("cost"),
                    p.get("margin_pct"),
                    p.get("updated_at"),
                ))
            if payload:
                cur.executemany(insert_sql, payload)
        conn.commit()
    finally:
        conn.close()

def transform_and_load_orders(**context):
    """
    Transform:
      - status -> lower
      - total_amount -> pastikan positif (negatif jadi 0 + bisa dilog)
    Load:
      - UPSERT ke fact_orders
    """
    ti = context["ti"]
    orders = ti.xcom_pull(task_ids="extract_orders", key="orders_data") or []

    for o in orders:
        if "status" in o and o["status"] is not None:
            o["status"] = str(o["status"]).lower()
        if "total_amount" in o:
            raw = o["total_amount"]
            fixed = _safe_positive(raw)
            if raw is not None and float(raw) != fixed:
                # Kamu bisa ganti jadi logging.warning
                print(f"[WARN] total_amount negatif untuk order_id={o.get('order_id')}, set 0")
            o["total_amount"] = fixed

    mysql = MySqlHook(mysql_conn_id="mysql_dw")
    conn = mysql.get_conn()
    try:
        with conn.cursor() as cur:
            # Contoh kolom: order_id (PK/UK), customer_id, order_date, status, total_amount, updated_at
            insert_sql = """
                INSERT INTO fact_orders (
                    order_id, customer_id, order_date, status, total_amount, updated_at
                ) VALUES (%s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE
                    customer_id=VALUES(customer_id),
                    order_date=VALUES(order_date),
                    status=VALUES(status),
                    total_amount=VALUES(total_amount),
                    updated_at=VALUES(updated_at)
            """
            payload = []
            for o in orders:
                payload.append((
                    o.get("order_id"),
                    o.get("customer_id"),
                    o.get("order_date"),
                    o.get("status"),
                    o.get("total_amount"),
                    o.get("updated_at"),
                ))
            if payload:
                cur.executemany(insert_sql, payload)
        conn.commit()
    finally:
        conn.close()

# =========================
# TASK DEFINITIONS
# =========================
extract_customers = PythonOperator(
    task_id="extract_customers",
    python_callable=extract_customers_from_postgres,
    dag=dag,
)

extract_products = PythonOperator(
    task_id="extract_products",
    python_callable=extract_products_from_postgres,
    dag=dag,
)

extract_orders = PythonOperator(
    task_id="extract_orders",
    python_callable=extract_orders_from_postgres,
    dag=dag,
)

load_customers = PythonOperator(
    task_id="transform_and_load_customers",
    python_callable=transform_and_load_customers,
    dag=dag,
)

load_products = PythonOperator(
    task_id="transform_and_load_products",
    python_callable=transform_and_load_products,
    dag=dag,
)

load_orders = PythonOperator(
    task_id="transform_and_load_orders",
    python_callable=transform_and_load_orders,
    dag=dag,
)

# =========================
# DEPENDENCIES
# =========================
extract_customers >> load_customers
extract_products  >> load_products
extract_orders    >> load_orders
