"""
DAG integrity check, run inside the built Airflow image in CI:

    docker run --rm -v "$PWD/airflow/tests:/opt/airflow/tests:ro" <image> \
        python /opt/airflow/tests/check_dags.py

Imports every Python file in /opt/airflow/dags (the same thing Airflow does
when it parses DAGs) and fails with exit code 1 if any file raises an error,
or if an expected DAG is missing. It uses only the public DAG class, so it
keeps working across Airflow versions.
"""

import importlib.util
import sys
import traceback
from pathlib import Path

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow.models.dag import DAG

DAGS_FOLDER = Path("/opt/airflow/dags")
EXPECTED_DAGS = {"orchestrate"}

found: dict[str, DAG] = {}
errors: dict[str, str] = {}

for path in sorted(DAGS_FOLDER.rglob("*.py")):
    module_name = f"dag_check_{path.stem}"
    try:
        spec = importlib.util.spec_from_file_location(module_name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    except Exception:
        errors[str(path)] = traceback.format_exc()
        continue
    for obj in vars(module).values():
        if isinstance(obj, DAG):
            found[obj.dag_id] = obj

if errors:
    print("✗ DAG import errors:")
    for path, err in errors.items():
        print(f"--- {path}\n{err}")
    sys.exit(1)

missing = EXPECTED_DAGS - set(found)
if missing:
    print(f"✗ Expected DAGs not found: {sorted(missing)} (found: {sorted(found)})")
    sys.exit(1)

for dag_id, dag in sorted(found.items()):
    print(f"✓ {dag_id}: {len(dag.tasks)} tasks")
print("✓ All DAGs import cleanly")