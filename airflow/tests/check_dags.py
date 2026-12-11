"""
DAG integrity check, run inside the built Airflow image in CI:

    docker run --rm -v "$PWD/airflow/tests:/opt/airflow/tests:ro" <image> \
        python /opt/airflow/tests/check_dags.py

Fails (exit 1) if any DAG file has an import error, or if the expected DAG is
missing. Catches typos like a missing comma in @dag(...) before deployment.
"""

import sys

try:  # Airflow 3.1+
    from airflow.dag_processing.dagbag import DagBag
except ImportError:  # older layout
    from airflow.models.dagbag import DagBag

EXPECTED_DAGS = {"orchestrate"}

bag = DagBag(dag_folder="/opt/airflow/dags", include_examples=False)

if bag.import_errors:
    print("✗ DAG import errors:")
    for path, err in bag.import_errors.items():
        print(f"--- {path}\n{err}")
    sys.exit(1)

missing = EXPECTED_DAGS - set(bag.dag_ids)
if missing:
    print(f"✗ Expected DAGs not found: {sorted(missing)} (found: {sorted(bag.dag_ids)})")
    sys.exit(1)

for dag_id in sorted(bag.dag_ids):
    dag = bag.dags[dag_id]
    print(f"✓ {dag_id}: {len(dag.tasks)} tasks")
print("✓ All DAGs import cleanly")
