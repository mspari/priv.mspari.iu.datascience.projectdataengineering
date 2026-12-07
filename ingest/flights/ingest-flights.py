# goal: ingest one month of flights to kafka
# executed by: ingest-flights
import os
import re
import sys
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd
import pyarrow.parquet as pq
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer

RELEVANT_COLUMNS = [
    "FlightDate",
    "CRSDepTime",
    "Operating_Airline",
    "Tail_Number",
    "Flight_Number_Operating_Airline",
    "Origin",
    "Dest",
    "Distance",
    "DepDelayMinutes",
    "ArrDelayMinutes",
    "Cancelled",
    "Diverted"
]

KEY_FIELDS = [
    "FlightDate",
    "Operating_Airline",
    "Flight_Number_Operating_Airline",
    "Origin"
]


@dataclass(frozen=True)
class EnvConfig:
    kafka_address: str
    kafka_topic: str
    data_dir: str
    batch_size: int


@dataclass(frozen=True)
class IngestMetadata:
    ingest_ts: str
    source_file: str
    batch_id: str


@dataclass
class SendResult:
    rows: int
    failed: list


# invalid usage of the script (i.e. missing or invalid command line argument)
class UsageError(ValueError):
    pass


# missing or invalid value in the .env file
class ConfigError(Exception):
    pass


# validate contents from .env file
def validate_env() -> EnvConfig:
    kafka_address = os.environ.get("KAFKA_ADDRESS")
    if not kafka_address:
        raise ConfigError("KAFKA_ADDRESS not set in .env file")

    kafka_topic = os.environ.get("KAFKA_TOPIC")
    if not kafka_topic:
        raise ConfigError("KAFKA_TOPIC not set in .env file")

    data_dir = os.environ.get("DATA_DIR")
    if not data_dir:
        raise ConfigError("DATA_DIR not set in .env file")

    batch_size_raw = os.environ.get("BATCH_SIZE")
    if not batch_size_raw:
        raise ConfigError("BATCH_SIZE not set in .env file")

    try:
        batch_size = int(batch_size_raw)
    except ValueError as e:
        raise ConfigError("BATCH_SIZE must be an integer") from e

    if batch_size <= 0:
        raise ConfigError("BATCH_SIZE must be greater than zero")

    return EnvConfig(
        kafka_address=kafka_address,
        kafka_topic=kafka_topic,
        data_dir=data_dir,
        batch_size=batch_size
    )


# read month from command line (i.e. 2024-07)
def read_yearmonth_from_cli() -> str:
    if len(sys.argv) != 2:
        raise UsageError("invalid number of arguments! usage: python ingest-flights.py YYYY-MM")

    if not re.fullmatch(r"\d{4}-\d{2}", sys.argv[1]):
        raise UsageError("invalid argument! usage: python ingest-flights.py YYYY-MM")

    return sys.argv[1]


# create metadata for every message of this run (batch_id is the yearmonth of the flights, i.e. 2024-07)
def create_metadata(path: str,
                    yearmonth: str) -> IngestMetadata:
    return IngestMetadata(
        datetime.now(timezone.utc).isoformat(),
        os.path.basename(path),
        yearmonth
    )


# bootstrap kafka producer
def bootstrap_kafka_producer(kafka_address: str) -> KafkaProducer:
    producer = KafkaProducer(
        bootstrap_servers=kafka_address,
        key_serializer=DefaultSerializer(),
        value_serializer=JsonSerializer(),
        enable_idempotence=True,
        acks="all")
    return producer


# read a parquet file and send each row to kafka
def process_month(path: str,
                  batch_size: int,
                  kafka_topic: str,
                  metadata: IngestMetadata,
                  producer: KafkaProducer) -> SendResult:
    if not os.path.exists(path):
        raise FileNotFoundError(f"file not found: {path}")

    parquet_file = pq.ParquetFile(path)
    batches = parquet_file.iter_batches(
        batch_size=batch_size,
        columns=RELEVANT_COLUMNS
    )

    rows = 0
    failed = []
    for curr_batch in batches:
        df_batch = curr_batch.to_pandas(
            types_mapper=pd.ArrowDtype
        )

        for row in df_batch.to_dict("records"):
            rows += 1
            send_row(
                producer,
                kafka_topic,
                row,
                metadata,
                failed
            )

        print(f"flights [{metadata.source_file}]: {rows} rows sent so far")

    # ensure all messages are sent before exiting
    producer.flush()

    return SendResult(
        rows=rows,
        failed=failed
    )


# send a single row to kafka, adding metadata and formatting the date
def send_row(producer: KafkaProducer,
             kafka_topic: str,
             row: dict,
             metadata: IngestMetadata,
             failed: list) -> None:
    # format date to iso-string for json serialization
    row["FlightDate"] = row["FlightDate"].isoformat()

    # build a key for the message by concatenating the values of the key fields
    key = "_".join(str(row[field]) for field in KEY_FIELDS)

    # add metadata to the row
    row["ingest_ts"] = metadata.ingest_ts
    row["source_file"] = metadata.source_file
    row["batch_id"] = metadata.batch_id

    future = producer.send(
        kafka_topic,
        key=key,
        value=row
    )

    # if the send fails, append the row to the failed list
    future.add_errback(failed.append)


def main() -> int:
    try:
        env = validate_env()

        month = read_yearmonth_from_cli()
        path = os.path.join(env.data_dir, f"flights_{month}.parquet")

        producer = bootstrap_kafka_producer(env.kafka_address)

        metadata = create_metadata(path, month)
        exec_result = process_month(path, env.batch_size, env.kafka_topic, metadata, producer)
        producer.close()

        print(f"{path}: {exec_result.rows} rows processed, {len(exec_result.failed)} failed")

        if exec_result.failed:
            print(f"first error: {exec_result.failed[0]}")
            return os.EX_IOERR

        return os.EX_OK

    except UsageError as e:
        print(f"usage error: {e}")
        return os.EX_USAGE

    except ConfigError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except Exception as e:
        print(f"error running ingest: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
