# Project Data Engineering (DLMDSEDE02): US flight delays, batch data backend

This project builds a batch data backend using Docker containers (configured via Docker Compose as IaC in a Git repo) for an ML app that predicts US flight delays.

## Requirements

- Docker Desktop (tested on macOS) with at least 12 GB of memory for Docker
- About 10 GB of free disk space (the first build downloads about 3 GB)
- Free local ports 8080, 8090, 8100, 8110, 8120

## How to run it

```bash
docker compose --profile '*' build
docker compose up -d
```

Airflow needs 1-2 minutes until http://localhost:8120 answers (login: `admin`, password: `changeme`) and can be used to
track the progress of the DAGs (Directed Acyclic Graphs) that run the data flow.

Airflow starts the pipeline by itself: `bootstrap` once, then all 24 months and 8 quarters, one after the other.
It is finished when `gold_quarterly` shows 8 successful runs.

Once finished, results are available in ClickHouse http://localhost:8110/play (login: `admin`, password: `changeme`):

```sql
SELECT gold_version, count()
FROM machinelearning.training
GROUP BY gold_version
```

### Shorter run

By default Airflow processes all 24 months (July 2024 - June 2026) and 8 quarters. For a shorter run, set an
earlier `end_date` in `airflow/dags/pipeline.py` **before** `docker compose up -d`, e.g. 8 months and 2 quarters
(2024-Q3, 2024-Q4):

- `flights_monthly`: `end_date=datetime(2025, 2, 1)`
- `gold_quarterly`: `end_date=datetime(2024, 10, 1)`

## Web UIs

| Service           | URL                                                | Login                |
|-------------------|----------------------------------------------------|----------------------|
| Kafka UI          | http://localhost:8080/ui/clusters/kafka/all-topics | -                    |
| RustFS console    | http://localhost:8090/rustfs/console/browser/      | `admin` / `changeme` |
| Spark master      | http://localhost:8100                              | -                    |
| ClickHouse        | http://localhost:8110/play                         | `admin` / `changeme` |
| Airflow           | http://localhost:8120                              | `admin` / `changeme` |
## Manual runs

Single steps by hand, e.g. for testing or debugging. Airflow starts the whole pipeline on `docker compose up -d`, so
run single steps only after it has finished, or after pausing all three DAGs in the Airflow UI.

### Build custom images

Builds all custom images (incl. profiles). Needed before the first start and after Dockerfile changes.

```bash
docker compose --profile '*' build
```

### Cleanup & Start the stack

Removes all containers and volumes (= all data), then starts all services without a profile.

```bash
docker compose down -v && docker compose up -d
```

### Ingest (flights, airports, aircrafts)

Sends each row of the source files to Kafka. Flights takes a month (`YYYY-MM`).

```bash
docker compose run --rm --name ingest-flights ingest-flights 2024-07
docker compose run --rm --name ingest-airports ingest-airports
docker compose run --rm --name ingest-aircrafts ingest-aircrafts
```

### Spark job: Kafka → bronze

Copies all new Kafka messages of a dataset 1:1 into bronze.

```bash
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/kafka-to-bronze.py flights
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/kafka-to-bronze.py airports
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/kafka-to-bronze.py aircrafts
```

### Spark job: bronze → silver

Checks one dataset and writes the valid rows into silver. Flights need `silver/airports`, so they run last.

```bash
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/bronze-to-silver.py airports
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/bronze-to-silver.py aircrafts
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/bronze-to-silver.py flights
```

### Spark job: silver → gold

Builds one gold version (`YYYY-QN`): all flights up to the end of the quarter.

```bash
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/silver-to-gold.py 2024-Q4
```

### ClickHouse: gold → ClickHouse

Loads one gold version (`YYYY-QN`) and switches both tables live together. `rollback` restores the previous one.

```bash
docker compose exec airflow python /opt/airflow/clickhouse/load-gold.py all 2024-Q4
docker compose exec airflow python /opt/airflow/clickhouse/load-gold.py rollback
```

### DuckDB (query the data lake)

Opens a read-only SQL prompt on RustFS.

```bash
docker compose run --rm duckdb
```

```sql
SELECT gold_version, count(*) FROM 's3://gold/training/**/*.parquet' GROUP BY gold_version ORDER BY gold_version;
```

## Data sources

- Flights: U.S. DOT, Bureau of Transportation Statistics, Marketing Carrier On-Time Performance (public domain)
- Aircrafts: FAA Aircraft Registration Database (public domain)
- Airports: OpenFlights airports.dat, Open Database License (ODbL)

## Note on AI use 🤖

Developed with the help of AI tools (mainly Claude Opus 5.5) for research, code improvements, debugging and reviews.