"""
Load the Walmart CSVs into the source Postgres (the Docker container).

Reads SOURCE_DATABASE_URL from walmart_dataset/.env, for example:
    SOURCE_DATABASE_URL=postgresql://postgres:<password>@localhost:5433/walmart

Safe to run more than once: a table that already has rows is skipped, so it
never stops halfway with "duplicate key" errors. Every row it does load is an
INSERT that Debezium sends to Event Hubs.
"""

import os
from pathlib import Path
from urllib.parse import urlparse

import psycopg2
from dotenv import load_dotenv

HERE = Path(__file__).resolve().parent
load_dotenv(HERE / ".env")

conn_string = os.getenv("SOURCE_DATABASE_URL")
if not conn_string:
    raise SystemExit("SOURCE_DATABASE_URL is not set in walmart_dataset/.env")

# Show where we're connecting (without the password), so it's obvious
# whether this is the Docker database or something else.
url = urlparse(conn_string)
print(f"Target database: {url.hostname}:{url.port}/{url.path.lstrip('/')}\n")

# Order matters only for readability; the tables have no foreign keys.
csv_files = {
    "customers.csv": "raw.customers",
    "stores.csv": "raw.stores",
    "products.csv": "raw.products",
    "employees.csv": "raw.employees",
    "orders.csv": "raw.orders",
    "order_items.csv": "raw.order_items",
}

data_dir = HERE / "data"   # works no matter which folder you run the script from

conn = None
try:
    conn = psycopg2.connect(conn_string)
    cursor = conn.cursor()

    for csv_file, table_name in csv_files.items():
        csv_path = data_dir / csv_file
        if not csv_path.exists():
            print(f"✗ File not found: {csv_path}")
            continue

        cursor.execute(f"SELECT count(*) FROM {table_name}")
        existing = cursor.fetchone()[0]
        if existing > 0:
            print(f"• {table_name} already has {existing} rows, skipping")
            continue

        print(f"Loading {csv_file} into {table_name}...")
        with open(csv_path, "r") as f:
            cursor.copy_expert(
                f"COPY {table_name} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)", f
            )
        conn.commit()

        cursor.execute(f"SELECT count(*) FROM {table_name}")
        print(f"✓ Loaded {cursor.fetchone()[0]} rows into {table_name}")

    cursor.close()
    print("\n✓ Done")

except Exception as e:
    print(f"Error: {e}")
    if conn:
        conn.rollback()
finally:
    if conn:
        conn.close()