import os
import time

from airflow.sdk import dag, task
from databricks.sdk import WorkspaceClient
from airflow.providers.standard.operators.bash import BashOperator
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
import pendulum

# @dag(
#     dag_id="orchestrate",
#     schedule="0 11 * * *",
#     catchup=False,
#     start_date=pendulum.datetime(year=2026, month=6, day=18, tz="America/Halifax")
#     )
@dag
def orchestrate():

    @task
    def ingest_cdc():
        host = os.environ["DATABRICKS_HOST"]
        if not host.startswith("http"):
            host = "https://" + host

        ws = WorkspaceClient(host=host, token=os.environ["DATABRICKS_TOKEN"])
        job_id = int(os.environ["DATABRICKS_JOB_ID"])

        run_id = ws.jobs.run_now(job_id=job_id).run_id
        run = ws.jobs.get_run(run_id)
        print(f"Started Databricks job {job_id}, run {run_id}: {run.run_page_url}")

        finished = {
            RunLifeCycleState.TERMINATED,
            RunLifeCycleState.SKIPPED,
            RunLifeCycleState.INTERNAL_ERROR,
        }
        timeout_s = 60 * 60   # give up after 1 hour
        start = time.time()

        while True:
            run = ws.jobs.get_run(run_id)
            state = run.state.life_cycle_state
            print(f"Run {run_id} state: {state.value if state else 'UNKNOWN'}")

            if state in finished:
                result = run.state.result_state
                if result == RunResultState.SUCCESS:
                    print("Bronze ingestion completed successfully")
                    return f"run {run_id} succeeded"
                raise RuntimeError(
                    f"Databricks run {run_id} ended with {result}: "
                    f"{run.state.state_message} — see {run.run_page_url}"
                )

            if time.time() - start > timeout_s:
                ws.jobs.cancel_run(run_id)
                raise TimeoutError(f"Run {run_id} took over 1 hour and was cancelled")

            time.sleep(30)   # a new cluster takes ~5 min to start
        
        #return "CDC ingestion Completed"

    # ... your other tasks (clean_target, source_freshness, silver_*, gold_*) stay the same ...

    #work with dbt and airflow
    #(1)dbt run everthing within terminal --bash tasks
    #use specific commands of dbt to run specific types of  models
    #break down 'dbt run' into different tasks
    #--run bash commands(use A.bash operator or B.task decorator)
    #(2)use managed library 'cosmos'
    #only want to get dependency and only want to segregate entire dbt projects into
    #form of lineage. it would fetch dependency from your dbt project.
    @task.bash 
    def source_freshness():
        #even though u only need to go up one level to refer that file, it is always
        #suggested you refer to that file from the root directory(start from opt/airflow).
        #manully set the working directory using cd command before running
        return "cd /opt/airflow/walmart_project && dbt source freshness"

    #use BashOperators
    # source_freshness =  BashOperator(
    #     task_id = 'source_freshness',
    #     cwd = '/opt/airflow/walmart_project',
    #     bash_command = 'dbt source freshness'
    #     #bash_command = "cd /opt/airflow/walmart_project && dbt source freshness"
    # )

    silver_technical = BashOperator(
        task_id = 'silver_technical',
        bash_command = 'cd /opt/airflow/walmart_project && dbt run --select silver_t'
    )

    silver_technical_tests = BashOperator(
            task_id = 'silver_technical_tests',
            bash_command = 'cd /opt/airflow/walmart_project && dbt test --select silver_t'
    )

    silver_business = BashOperator(
            task_id = 'silver_business',
            bash_command = 'cd /opt/airflow/walmart_project && dbt run --select silver_b'
    )

    silver_business_tests = BashOperator(
            task_id = 'silver_business_tests',
            bash_command = 'cd /opt/airflow/walmart_project && dbt test --select silver_b'
    )

    gold_ephemeral = BashOperator(
        task_id = 'gold_ephemeral',
        cwd = '/opt/airflow/walmart_project',
        bash_command = 'dbt run --select gold/ephemeral'
    )

    gold_dimensions = BashOperator(
            task_id='gold_dimensions',
            cwd='/opt/airflow/walmart_project',
            bash_command='dbt snapshot'
    )
    
    gold_facts = BashOperator(
            task_id='gold_facts',
            cwd='/opt/airflow/walmart_project',
            bash_command='dbt run --select gold/fact'
    )

    #use shift operator(>>) to define dependancy
    ingest_cdc() >> source_freshness() >> silver_technical >> silver_technical_tests  >> silver_business >> silver_business_tests >> gold_ephemeral >> gold_dimensions >> gold_facts

#register the dag
orchestrate_dag = orchestrate()