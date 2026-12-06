# goal: the dags of the pipeline: bootstrap (reference data once), flights_monthly (one month), gold_quarterly (one gold version)
# executed by: airflow (the dag processor reads this file, the scheduler runs the tasks)
from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import CronDataIntervalTimetable, TaskGroup, dag
from docker.types import Mount

# the images and the network that docker compose created for this project
INGEST_IMAGE = "projectdataengineering-dlmdsede02-ingest-{dataset}"
NETWORK = "projectdataengineering-dlmdsede02_default"

# reference datasets: silver/airports is needed by every monthly run (time zones)
REFERENCE_DATASETS = [
    "airports",
    "aircrafts"
]

# every task of every dag: a failed task is tried 2 more times, 1 minute apart
DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1)
}

# the month of a monthly run, i.e. logical date 2024-07-01 -> 2024-07
MONTH = "{{ logical_date.strftime('%Y-%m') }}"

# the quarter of a quarterly run, i.e. logical date 2024-07-01 -> 2024-Q3
QUARTER = "{{ logical_date.year }}-Q{{ (logical_date.month - 1) // 3 + 1 }}"


## TASKS

# one ingest service as a container next to airflow (through the docker socket)
# the source files come from the volume ingest-data (filled by data-init)
def ingest_job(dataset: str,
               args: list[str]) -> DockerOperator:
    return DockerOperator(
        task_id=f"ingest_{dataset}",
        image=INGEST_IMAGE.format(dataset=dataset),
        command=args,
        # read from /opt/airflow/ingest/<dataset>/.env (template_searchpath of the dag)
        env_file=f"ingest/{dataset}/.env",
        network_mode=NETWORK,
        mounts=[Mount(source="ingest-data", target="/data", type="volume", read_only=True)],
        mount_tmp_dir=False,
        auto_remove="success",
    )


# one spark job, sent to the cluster: the same command as the spark-submit service in docker-compose.yaml
def spark_job(task_id: str,
              job: str,
              args: list[str]) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"spark-submit --master spark://spark-master:7077 /opt/spark/jobs/{job} {' '.join(args)}",
        # one spark job at a time (pool "spark", created by the airflow command in docker-compose.yaml)
        pool="spark",
    )


# one reference dataset: ingest -> kafka-to-bronze -> bronze-to-silver, shown as one group in the ui
def reference_jobs(dataset: str) -> TaskGroup:
    with TaskGroup(group_id=f"reference_{dataset}") as group:
        ingest = ingest_job(dataset, [])
        kafka_to_bronze = spark_job("kafka_to_bronze", "kafka-to-bronze.py", [dataset])
        bronze_to_silver = spark_job("bronze_to_silver", "bronze-to-silver.py", [dataset])

        ingest >> kafka_to_bronze >> bronze_to_silver
    return group


# the logical dates of the quarter's three monthly runs, i.e. 2024-07-01 -> 07-01, 08-01, 09-01
def months_of_quarter(logical_date: datetime, **context) -> list[datetime]:
    months = []
    for n in range(3):
        months.append(logical_date.replace(month=logical_date.month + n))
    return months


## DAGS

# the reference data, once on an empty lake (every monthly run needs silver/airports), started by hand
@dag(
    schedule=None,
    # where ingest_job finds ingest/<dataset>/.env
    template_searchpath="/opt/airflow",
    default_args=DEFAULT_ARGS,
)
def bootstrap():
    for dataset in REFERENCE_DATASETS:
        reference_jobs(dataset)


# one run per month, it starts when the month is over (logical date = first day of the month)
@dag(
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2024, 7, 1),
    # TEMPORARY demo range: stop after 2024-12 (remove it for all 24 months)
    end_date=datetime(2024, 12, 1),
    # unpausing replays every month since start_date, in order, one at a time
    catchup=True,
    max_active_runs=1,
    template_searchpath="/opt/airflow",
    default_args=DEFAULT_ARGS,
)
def flights_monthly():
    ingest_flights = ingest_job("flights", [MONTH])
    kafka_to_bronze = spark_job("kafka_to_bronze", "kafka-to-bronze.py", ["flights"])
    bronze_to_silver = spark_job("bronze_to_silver", "bronze-to-silver.py", ["flights"])

    ingest_flights >> kafka_to_bronze >> bronze_to_silver


# one run per quarter, it starts when the quarter is over: refresh the reference data, build gold, load clickhouse
@dag(
    schedule=CronDataIntervalTimetable("0 0 1 1,4,7,10 *", timezone="UTC"),
    start_date=datetime(2024, 7, 1),
    # TEMPORARY demo range: stop after 2024-Q4 (remove it for all 24 months)
    end_date=datetime(2024, 10, 1),
    catchup=True,
    max_active_runs=1,
    template_searchpath="/opt/airflow",
    default_args=DEFAULT_ARGS,
)
def gold_quarterly():
    # wait until the three monthly runs of the quarter succeeded, fail if one of them failed
    wait_for_months = ExternalTaskSensor(
        task_id="wait_for_months",
        external_dag_id="flights_monthly",
        execution_date_fn=months_of_quarter,
        allowed_states=["success"],
        failed_states=["failed"],
        # frees its slot between the checks
        mode="reschedule",
        poke_interval=60,
    )
    silver_to_gold = spark_job("silver_to_gold", "silver-to-gold.py", [QUARTER])
    load_gold = BashOperator(
        task_id="load_gold",
        bash_command=f"python3 /opt/airflow/clickhouse/load-gold.py all {QUARTER}",
    )

    # the reference data is loaded quarterly: airports and aircrafts again, before gold is built
    for dataset in REFERENCE_DATASETS:
        reference = reference_jobs(dataset)
        wait_for_months >> reference >> silver_to_gold

    silver_to_gold >> load_gold


bootstrap()
flights_monthly()
gold_quarterly()
