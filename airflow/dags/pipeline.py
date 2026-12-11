# goal: dags for bootstrap (reference data once), flights_monthly (one month), gold_quarterly (one gold version)
# executed by: airflow
from datetime import datetime, timedelta, timezone

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.sdk import CronDataIntervalTimetable, TaskGroup, dag
from docker.types import Mount

# the images and the network from docker-compose.yaml (fixed names, independent of the project name)
INGEST_IMAGE = "dlmdsede02/ingest-{dataset}:1.0"
NETWORK = "dlmdsede02-flights-mspari"

# the spark cluster, the spark jobs are sent to
SPARK_MASTER = "spark://spark-master:7077"

# reference datasets: silver/airports is needed by every monthly run (time zones)
REFERENCE_DATASETS = [
    "airports",
    "aircrafts"
]

TEMPLATE_SEARCHPATH = "/opt/airflow"
DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1)
}

# templates: airflow fills them in when the task runs (each run has its own logical date)
MONTH = "{{ ds[:7] }}"
QUARTER = "{{ get_quarter(logical_date) }}"

# bootstrap's only run (schedule "@once" -> logical date = its start_date)
BOOTSTRAP_DATE = datetime(2024, 7, 1, tzinfo=timezone.utc)


## TASKS

# create ingest service as a container
# source files come from the volume ingest-data (filled by data-init)
def create_ingest_task(dataset: str,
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
        auto_remove="success"
    )


# one spark job, sent to the cluster
def create_spark_task(task_id: str,
                      job: str,
                      args: list[str]) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"spark-submit --master {SPARK_MASTER} /opt/spark/jobs/{job} {' '.join(args)}",
        # one spark job at a time (pool "spark", created by the airflow command in docker-compose.yaml)
        pool="spark"
    )


# one reference dataset: ingest -> kafka-to-bronze -> bronze-to-silver, shown as one group in the ui
def create_referencedata_tasks(dataset: str) -> TaskGroup:
    with TaskGroup(group_id=f"reference_{dataset}") as group:
        ingest = create_ingest_task(dataset, [])
        kafka_to_bronze = create_spark_task("kafka_to_bronze", "kafka-to-bronze.py", [dataset])
        bronze_to_silver = create_spark_task("bronze_to_silver", "bronze-to-silver.py", [dataset])

        ingest >> kafka_to_bronze >> bronze_to_silver
    return group


# the logical dates of the three monthly runs of a quarter
def get_months_for_quarter(logical_date: datetime,
                           **context) -> list[datetime]:
    return [logical_date.replace(month=logical_date.month + n) for n in range(3)]


# the quarter of a logical date
def get_quarter(logical_date: datetime) -> str:
    quarter = (logical_date.month - 1) // 3 + 1
    return f"{logical_date.year}-Q{quarter}"


## DAGS

# the reference data, once on an empty lake
@dag(schedule="@once",
     start_date=BOOTSTRAP_DATE,
     is_paused_upon_creation=False,
     template_searchpath=TEMPLATE_SEARCHPATH,
     default_args=DEFAULT_ARGS)
def bootstrap():
    for dataset in REFERENCE_DATASETS:
        create_referencedata_tasks(dataset)


# one run per month, it starts when the month is over
@dag(schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
     start_date=datetime(2024, 7, 1),
     end_date=datetime(2026, 6, 1),
     catchup=True,
     is_paused_upon_creation=False,
     max_active_runs=1,
     template_searchpath=TEMPLATE_SEARCHPATH,
     default_args=DEFAULT_ARGS)
def flights_monthly():
    wait_for_bootstrap = ExternalTaskSensor(
        task_id="wait_for_bootstrap",
        external_dag_id="bootstrap",
        execution_date_fn=lambda *_: BOOTSTRAP_DATE,
        allowed_states=["success"],
        failed_states=["failed"],
        mode="reschedule",
        poke_interval=60
    )

    ingest_flights = create_ingest_task("flights", [MONTH])
    kafka_to_bronze = create_spark_task("kafka_to_bronze", "kafka-to-bronze.py", ["flights"])
    bronze_to_silver = create_spark_task("bronze_to_silver", "bronze-to-silver.py", ["flights"])

    wait_for_bootstrap >> ingest_flights >> kafka_to_bronze >> bronze_to_silver


# one run per quarter, it starts when the quarter is over
@dag(schedule=CronDataIntervalTimetable("0 0 1 1,4,7,10 *", timezone="UTC"),
     start_date=datetime(2024, 7, 1),
     end_date=datetime(2026, 6, 1),
     catchup=True,
     is_paused_upon_creation=False,
     max_active_runs=1,
     # makes get_quarter usable in the templates (QUARTER)
     user_defined_macros={"get_quarter": get_quarter},
     template_searchpath=TEMPLATE_SEARCHPATH,
     default_args=DEFAULT_ARGS)
def gold_quarterly():
    # wait until the three monthly runs of the quarter succeeded, fail if one of them failed
    wait_for_months = ExternalTaskSensor(
        task_id="wait_for_months",
        external_dag_id="flights_monthly",
        execution_date_fn=get_months_for_quarter,
        allowed_states=["success"],
        failed_states=["failed"],
        # frees its slot between the checks
        mode="reschedule",
        poke_interval=60
    )
    silver_to_gold = create_spark_task("silver_to_gold", "silver-to-gold.py", [QUARTER])
    # load the new gold version into clickhouse (the same command as in README.md)
    load_gold = BashOperator(
        task_id="load_gold",
        bash_command=f"python /opt/airflow/clickhouse/load-gold.py all {QUARTER}"
    )

    # the reference data is loaded quarterly: airports and aircrafts again, before gold is built
    for dataset in REFERENCE_DATASETS:
        reference = create_referencedata_tasks(dataset)
        wait_for_months >> reference >> silver_to_gold

    silver_to_gold >> load_gold


bootstrap()
flights_monthly()
gold_quarterly()
