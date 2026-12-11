"""
QA end-to-end CDC test, run by GitHub Actions after deploying to QA.

Before this script runs, the workflow has started a throw-away source Postgres
+ Debezium on the CI runner (docker-compose.cdc.yaml) and loaded the CSVs.
Debezium stamps every event with DEBEZIUM_TOPIC_PREFIX, unique per CI run, and
the QA job only keeps events with that name, so runs never mix.

Steps:
  1. reset the QA catalog (drop bronze/silver/gold schemas)
  2. run the QA CDC job, check bronze holds every source row
  3. dbt build inside the Airflow image under test
  4. apply known changes in Postgres: UPDATE one customer, INSERT one order,
     DELETE another customer
  5. run the CDC job + dbt build again
  6. assert the expected results in silver and gold; exit 1 on any failure

Environment variables:
  DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_HTTP_PATH   (secrets)
  DATABRICKS_CATALOG       e.g. walmart_cdc_qa
  QA_JOB_NAME              e.g. walmart_cdc_bronze_qa (created by the bundle)
  DEBEZIUM_TOPIC_PREFIX    e.g. qa_123456789
  SOURCE_DATABASE_URL      postgresql://postgres:...@localhost:5433/walmart
  AIRFLOW_IMAGE            image to run dbt in (optional; local dbt if unset)
"""

import os
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

import psycopg2
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = ROOT / "airflow" / "walmart_project"

HOST = os.environ["DATABRICKS_HOST"].strip().replace("https://", "").strip("/")
TOKEN = os.environ["DATABRICKS_TOKEN"].strip()
HTTP_PATH = os.environ["DATABRICKS_HTTP_PATH"].strip()
WAREHOUSE_ID = HTTP_PATH.rstrip("/").split("/")[-1]
CATALOG = os.environ["DATABRICKS_CATALOG"].strip()
JOB_NAME = os.environ["QA_JOB_NAME"].strip()
PREFIX = os.environ["DEBEZIUM_TOPIC_PREFIX"].strip()
SOURCE_URL = os.environ["SOURCE_DATABASE_URL"].strip()
IMAGE = os.environ.get("AIRFLOW_IMAGE", "").strip()

TABLES = ["customers", "stores", "products", "employees", "orders", "order_items"]

w = WorkspaceClient(host=f"https://{HOST}", token=TOKEN)


# --------------------------------------------------------------------------- helpers
def step(msg: str) -> None:
    print(f"\n=== {msg}", flush=True)


def sql(statement: str) -> list[list]:
    """Run SQL on the Databricks SQL warehouse and return the rows."""
    r = w.statement_execution.execute_statement(
        statement=statement, warehouse_id=WAREHOUSE_ID, wait_timeout="50s"
    )
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(3)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state != StatementState.SUCCEEDED:
        err = r.status.error.message if r.status.error else r.status.state
        raise RuntimeError(f"SQL failed: {err}\n{statement}")
    return (r.result.data_array or []) if r.result else []


def pg(query: str, fetch: bool = True):
    with psycopg2.connect(SOURCE_URL) as conn, conn.cursor() as cur:
        cur.execute(query)
        return cur.fetchall() if fetch else None


def run_cdc_job() -> None:
    jobs = list(w.jobs.list(name=JOB_NAME))
    if not jobs:
        raise RuntimeError(f"Job {JOB_NAME!r} not found. Did 'databricks bundle deploy -t qa' run?")
    job_id = jobs[0].job_id
    print(f"running job {JOB_NAME} ({job_id}) with source_name={PREFIX}", flush=True)
    run = w.jobs.run_now_and_wait(
        job_id, notebook_params={"source_name": PREFIX}, timeout=timedelta(minutes=45)
    )
    print(f"job finished: {run.state.result_state} {run.run_page_url}", flush=True)


def dbt(*args: str) -> None:
    env_vars = {
        "DATABRICKS_HOST": HOST,
        "DATABRICKS_TOKEN": TOKEN,
        "DATABRICKS_HTTP_PATH": HTTP_PATH,
        "DATABRICKS_CATALOG": CATALOG,
    }
    if IMAGE:  # test the real artifact: run dbt inside the Airflow image
        cmd = ["docker", "run", "--rm"]
        for k, v in env_vars.items():
            cmd += ["-e", f"{k}={v}"]
        cmd += [IMAGE, "bash", "-c", "cd /opt/airflow/walmart_project && dbt " + " ".join(args)]
        subprocess.run(cmd, check=True)
    else:
        subprocess.run(["dbt", *args], cwd=DBT_DIR, env={**os.environ, **env_vars}, check=True)


def bronze_counts() -> dict[str, int]:
    """Distinct source rows per table that arrived in bronze for this run (insert/snapshot)."""
    rows = sql(f"""
        SELECT table_name, count(DISTINCT after_json)
        FROM {CATALOG}.bronze.cdc_events
        WHERE op IN ('c', 'r')
        GROUP BY table_name
    """)
    return {t: int(n) for t, n in rows}


results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"{'✓' if ok else '✗'} {name} {detail}", flush=True)


# --------------------------------------------------------------------------- 1. reset
step(f"1. Reset QA catalog {CATALOG}")
if not sql(f"SHOW CATALOGS LIKE '{CATALOG}'"):
    sys.exit(f"Catalog {CATALOG} does not exist. Create it once in Catalog Explorer.")
for schema in ["gold", "silver_b", "silver_t", "dbt_schema", "bronze"]:
    sql(f"DROP SCHEMA IF EXISTS {CATALOG}.{schema} CASCADE")
print("dropped bronze/silver/gold schemas (including the stream checkpoint)")

# --------------------------------------------------------------------------- 2. initial load
step("2. Initial load: source rows → bronze")
source_counts = {t: pg(f"SELECT count(*) FROM raw.{t}")[0][0] for t in TABLES}
print("source:", source_counts)

time.sleep(60)  # give Debezium time to push the initial load to Event Hubs
for attempt in range(1, 4):
    run_cdc_job()
    got = bronze_counts()
    missing = {t: (got.get(t, 0), n) for t, n in source_counts.items() if got.get(t, 0) < n}
    if not missing:
        break
    print(f"bronze still behind (bronze, source): {missing}; retrying in 60s", flush=True)
    time.sleep(60)
check("bronze has every source row", not missing, str(got))
if missing:
    sys.exit(1)

# --------------------------------------------------------------------------- 3. first dbt build
step("3. dbt build (initial)")
dbt("build")

# --------------------------------------------------------------------------- 4. scenario changes
step("4. Apply changes in the source database")
cust_upd = pg("SELECT min(customer_id) FROM raw.orders")[0][0]
cust_del = pg("SELECT max(customer_id) FROM raw.orders")[0][0]
assert cust_upd != cust_del, "need two different customers with orders"
new_order_id = pg("SELECT max(order_id) + 1 FROM raw.orders")[0][0]
store_id = pg("SELECT min(store_id) FROM raw.stores")[0][0]
new_city = f"QA_City_{PREFIX}"

pg(f"""UPDATE raw.customers SET city = '{new_city}', updated_timestamp = now()
       WHERE customer_id = {cust_upd}""", fetch=False)
pg(f"""INSERT INTO raw.orders VALUES
       ({new_order_id}, {cust_upd}, {store_id}, now(), 'Credit Card', 'Completed',
        42.00, now(), now(), 'Y')""", fetch=False)
pg(f"DELETE FROM raw.customers WHERE customer_id = {cust_del}", fetch=False)
print(f"updated customer {cust_upd} → {new_city}; inserted order {new_order_id}; deleted customer {cust_del}")

# --------------------------------------------------------------------------- 5. second run
step("5. CDC job + dbt build again")
time.sleep(45)
for attempt in range(1, 4):
    run_cdc_job()
    ops = dict(sql(f"""
        SELECT op, count(*) FROM {CATALOG}.bronze.cdc_events
        WHERE op IN ('u', 'd') GROUP BY op
    """))
    if int(ops.get("u", 0)) >= 1 and int(ops.get("d", 0)) >= 1:
        break
    print(f"update/delete events not in bronze yet ({ops}); retrying in 60s", flush=True)
    time.sleep(60)
dbt("build")

# --------------------------------------------------------------------------- 6. assertions
step("6. Assertions")
rows = sql(f"SELECT city FROM {CATALOG}.silver_t.customers_t WHERE customer_id = {cust_upd}")
check("silver: update applied", rows == [[new_city]], str(rows))

rows = sql(f"""SELECT CAST(_is_deleted AS STRING), is_active
               FROM {CATALOG}.silver_t.customers_t WHERE customer_id = {cust_del}""")
check("silver: delete kept as soft delete", rows == [["true", "N"]], str(rows))

rows = sql(f"SELECT count(*) FROM {CATALOG}.silver_t.orders_t WHERE order_id = {new_order_id}")
check("silver: insert applied", rows == [["1"]], str(rows))

src_live = pg("SELECT count(*) FROM raw.customers")[0][0]
rows = sql(f"SELECT count(*) FROM {CATALOG}.silver_t.customers_t WHERE NOT _is_deleted")
check("reconciliation: live customers match source", rows == [[str(src_live)]],
      f"silver={rows} source={src_live}")

src_orders = pg("SELECT count(*) FROM raw.orders")[0][0]
rows = sql(f"SELECT count(*) FROM {CATALOG}.silver_t.orders_t WHERE NOT _is_deleted")
check("reconciliation: orders match source", rows == [[str(src_orders)]],
      f"silver={rows} source={src_orders}")

rows = sql(f"""SELECT count(*), max(CASE WHEN dbt_valid_to = to_date('9999-12-31') THEN customer_city END)
               FROM {CATALOG}.gold.dim_customers WHERE customer_id = {cust_upd}""")
check("gold: SCD2 history for updated customer", bool(rows) and int(rows[0][0]) >= 2 and rows[0][1] == new_city,
      str(rows))

rows = sql(f"""SELECT customer_is_active FROM {CATALOG}.gold.dim_customers
               WHERE customer_id = {cust_del} AND dbt_valid_to = to_date('9999-12-31')""")
check("gold: deleted customer's current version is inactive", rows == [["N"]], str(rows))

# --------------------------------------------------------------------------- summary
failed = [r for r in results if not r[1]]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
sys.exit(1 if failed else 0)
