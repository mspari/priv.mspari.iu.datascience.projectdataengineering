# priv.mspari.iu.datascience.projectdataengineering
DLMDSEDE02 Project Data Engineering (IU): batch pipeline for US flight-delay ML - Kafka, Spark, S3 data lake, ClickHouse, Airflow

## Web UIs

Bound to `127.0.0.1` only. Host ports go up in steps of 10, following the data flow.

| Service | URL |
|---|---|
| Kafka UI | http://localhost:8080/ui/clusters/kafka/all-topics |
| RustFS console | http://localhost:8090/rustfs/console/browser/ |
| Spark master | http://localhost:8100 |
| ClickHouse (play) | http://localhost:8110/play |
| Airflow | http://localhost:8120 |

## Manual runs

Airflow orchestrates the pipeline. The commands below run single steps by hand, e.g. for testing or debugging.

### Cleanup (fresh start)

Removes all containers **and volumes** (Kafka messages, data lake, ClickHouse, Airflow state), then starts the stack again.

```bash
docker compose down -v && docker compose up -d
```

### Ingest (flights, airports, aircrafts)

Reads the source files and sends each row as a message to Kafka. The flights ingest takes a month (`YYYY-MM`) as argument.

The ingest services (manual and Airflow) read from the volume `ingest-data`, which `data-init` fills with a copy of `./data`. After adding or changing files in `./data`, copy them again with `docker compose up data-init`.

```bash
docker compose build ingest-flights ingest-airports ingest-aircrafts
docker compose run --rm --name ingest-flights ingest-flights 2024-07
docker compose run --rm --name ingest-airports ingest-airports
docker compose run --rm --name ingest-aircrafts ingest-aircrafts
```

### Spark job: Kafka → bronze

```bash
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/kafka-to-bronze.py flights
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/kafka-to-bronze.py airports
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/kafka-to-bronze.py aircrafts
```

### Spark job: bronze → silver

Airports and aircrafts run before flights.

```bash
docker compose build spark-master
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/bronze-to-silver.py airports
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/bronze-to-silver.py aircrafts
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/bronze-to-silver.py flights
```

### Spark job: silver → gold

Takes a quarter (`YYYY-QN`) as argument.

```bash
docker compose build spark-master
docker compose run --rm --name spark-submit spark-submit /opt/spark/jobs/silver-to-gold.py 2024-Q4
```

### DuckDB (query the data lake)

Opens a SQL prompt with read-only access to all buckets in RustFS. Leave it with `.quit`.

```bash
docker compose run --rm --name duckdb duckdb
```

```sql
SELECT * FROM 's3://gold/**/*.parquet' LIMIT 10;
```
