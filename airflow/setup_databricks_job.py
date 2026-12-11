"""
One-time setup for the bronze ingestion job in Databricks.

Two pipelines are supported:
  --pipeline jdbc   full/watermark copy from Postgres over JDBC (ingest_bronze.py)
  --pipeline cdc    Debezium change events from Azure Event Hubs  (cdc_bronze.py)

For the chosen pipeline it:
  1. stores the needed secret in the Databricks secret scope "walmart",
  2. uploads the notebook to /Shared/walmart/,
  3. creates the job (or updates it if one with the same name exists),
  4. writes DATABRICKS_JOB_ID into your .env so Airflow triggers this job.

Run it from your Mac, from the folder that holds this file:
    pip install databricks-sdk python-dotenv
    python setup_databricks_job.py --pipeline cdc --run

Settings come from .env (next to this file) or your shell:
    DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_CATALOG (default walmart_dev)
    jdbc: PG_HOST, PG_PORT, PG_DATABASE, PG_USER, PG_PASSWORD (prompted if missing)
    cdc:  EVENTHUBS_NAMESPACE, EVENTHUBS_NAME, EVENTHUBS_CONNECTION_STRING (prompted if missing)
    EXISTING_CLUSTER_ID   optional; run on this cluster instead of a new job cluster
"""

import argparse
import base64
import getpass
import os
import re
from pathlib import Path

from dotenv import load_dotenv
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import ResourceAlreadyExists
from databricks.sdk.service import compute, jobs, workspace

HERE = Path(__file__).resolve().parent
ENV_FILE = Path(os.environ.get("ENV_FILE", HERE / ".env"))

SECRET_SCOPE = "walmart"
NODE_TYPE = "Standard_DS3_v2"  # 4 cores: fits a 4-vCPU Azure quota


def pipeline_config(name: str) -> dict:
    catalog = os.environ.get("DATABRICKS_CATALOG", "walmart_dev")
    if name == "jdbc":
        return {
            "job_name": "walmart_ingest_bronze",
            "notebook_file": "ingest_bronze.py",
            "notebook_path": "/Shared/walmart/ingest_bronze",
            "secret_key": "pg_password",
            "secret_env": "PG_PASSWORD",
            "secret_prompt": "Postgres password: ",
            "params": {
                "pg_host": os.environ["PG_HOST"],
                "pg_port": os.environ.get("PG_PORT", "5432"),
                "pg_database": os.environ.get("PG_DATABASE", "tsdb"),
                "pg_user": os.environ.get("PG_USER", "tsdbadmin"),
                "pg_schema": "raw",
                "catalog": catalog,
                "target_schema": "bronze",
                "secret_scope": SECRET_SCOPE,
                "secret_key": "pg_password",
            },
        }
    if name == "cdc":
        return {
            "job_name": "walmart_cdc_bronze",
            "notebook_file": "cdc_bronze.py",
            "notebook_path": "/Shared/walmart/cdc_bronze",
            "secret_key": "eventhubs_conn",
            "secret_env": "EVENTHUBS_CONNECTION_STRING",
            "secret_prompt": "Event Hubs connection string: ",
            "params": {
                "eh_namespace": os.environ["EVENTHUBS_NAMESPACE"],
                "eh_name": os.environ.get("EVENTHUBS_NAME", "walmart-cdc"),
                "catalog": catalog,
                "target_schema": "bronze",
                "secret_scope": SECRET_SCOPE,
                "eh_secret_key": "eventhubs_conn",
            },
        }
    raise ValueError(f"unknown pipeline {name!r}")


def client() -> WorkspaceClient:
    host = os.environ["DATABRICKS_HOST"].strip()
    if not host.startswith("http"):
        host = "https://" + host
    return WorkspaceClient(host=host, token=os.environ["DATABRICKS_TOKEN"].strip())


def store_secret(w: WorkspaceClient, cfg: dict) -> None:
    try:
        w.secrets.create_scope(scope=SECRET_SCOPE)
        print(f"✓ created secret scope '{SECRET_SCOPE}'")
    except ResourceAlreadyExists:
        print(f"• secret scope '{SECRET_SCOPE}' already exists")

    value = os.environ.get(cfg["secret_env"]) or getpass.getpass(cfg["secret_prompt"])
    w.secrets.put_secret(SECRET_SCOPE, cfg["secret_key"], string_value=value.strip())
    print(f"✓ stored secret {SECRET_SCOPE}/{cfg['secret_key']}")


def upload_notebook(w: WorkspaceClient, cfg: dict) -> None:
    source = (HERE / cfg["notebook_file"]).read_text()
    w.workspace.mkdirs(str(Path(cfg["notebook_path"]).parent))
    w.workspace.import_(
        cfg["notebook_path"],
        content=base64.b64encode(source.encode()).decode(),
        format=workspace.ImportFormat.SOURCE,
        language=workspace.Language.PYTHON,
        overwrite=True,
    )
    print(f"✓ uploaded notebook to {cfg['notebook_path']}")


def job_settings(w: WorkspaceClient, cfg: dict) -> jobs.JobSettings:
    task = jobs.Task(
        task_key="ingest_bronze",
        notebook_task=jobs.NotebookTask(
            notebook_path=cfg["notebook_path"],
            base_parameters=cfg["params"],
            source=jobs.Source.WORKSPACE,
        ),
        max_retries=1,
        timeout_seconds=3600,
    )

    existing = os.environ.get("EXISTING_CLUSTER_ID", "").strip()
    if existing:
        task.existing_cluster_id = existing
        job_clusters = None
    else:
        task.job_cluster_key = "single_node"
        job_clusters = [
            jobs.JobCluster(
                job_cluster_key="single_node",
                new_cluster=compute.ClusterSpec(
                    spark_version=w.clusters.select_spark_version(long_term_support=True),
                    node_type_id=NODE_TYPE,
                    num_workers=0,
                    spark_conf={
                        "spark.databricks.cluster.profile": "singleNode",
                        "spark.master": "local[*]",
                    },
                    custom_tags={"ResourceClass": "SingleNode"},
                    data_security_mode=compute.DataSecurityMode.SINGLE_USER,
                ),
            )
        ]

    return jobs.JobSettings(
        name=cfg["job_name"],
        tasks=[task],
        job_clusters=job_clusters,
        max_concurrent_runs=1,
    )


def create_or_update_job(w: WorkspaceClient, cfg: dict) -> int:
    settings = job_settings(w, cfg)
    found = list(w.jobs.list(name=cfg["job_name"]))
    if found:
        job_id = found[0].job_id
        w.jobs.reset(job_id, new_settings=settings)
        print(f"✓ updated job '{cfg['job_name']}' (id {job_id})")
    else:
        job_id = w.jobs.create(**settings.as_shallow_dict()).job_id
        print(f"✓ created job '{cfg['job_name']}' (id {job_id})")
    return job_id


def save_job_id(job_id: int) -> None:
    line = f"DATABRICKS_JOB_ID={job_id}"
    text = ENV_FILE.read_text() if ENV_FILE.exists() else ""
    if re.search(r"^DATABRICKS_JOB_ID=.*$", text, flags=re.M):
        text = re.sub(r"^DATABRICKS_JOB_ID=.*$", line, text, flags=re.M)
    else:
        text = text.rstrip("\n") + ("\n" if text else "") + line + "\n"
    ENV_FILE.write_text(text)
    print(f"✓ wrote {line} to {ENV_FILE} (Airflow will trigger this job)")


def run_once(w: WorkspaceClient, job_id: int) -> None:
    print("… running the job (a new cluster takes ~5 minutes to start)")
    run = w.jobs.run_now(job_id=job_id).result()
    state = run.state.result_state.value if run.state.result_state else run.state
    print(f"✓ run finished: {state}  {run.run_page_url}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pipeline", choices=["jdbc", "cdc"], default="jdbc")
    parser.add_argument("--run", action="store_true", help="start the job once and wait")
    args = parser.parse_args()

    load_dotenv(ENV_FILE)
    cfg = pipeline_config(args.pipeline)
    w = client()
    print(f"Connected to {w.config.host} as {w.current_user.me().user_name}")

    store_secret(w, cfg)
    upload_notebook(w, cfg)
    job_id = create_or_update_job(w, cfg)
    save_job_id(job_id)
    if args.run:
        run_once(w, job_id)


if __name__ == "__main__":
    main()
