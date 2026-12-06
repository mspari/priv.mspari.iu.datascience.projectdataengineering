# goal: ingest one month of flights to kafka
# executed by: ingest-flights
import re
import sys
import os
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


class UsageError(ValueError):
    pass


# validate contents from .env file
def validate_env() -> EnvConfig:
    kafka_address = os.environ.get("KAFKA_ADDRESS")
    if not kafka_address:
        raise ValueError("KAFKA_ADDRESS not set in .env file")

    kafka_topic = os.environ.get("KAFKA_TOPIC")
    if not kafka_topic:
        raise ValueError("KAFKA_TOPIC not set in .env file")

    data_dir = os.environ.get("DATA_DIR")
    if not data_dir:
        raise ValueError("DATA_DIR not set in .env file")

    batch_size_raw = os.environ.get("BATCH_SIZE")
    if not batch_size_raw:
        raise ValueError("BATCH_SIZE not set in .env file")

    try:
        batch_size = int(batch_size_raw)
    except ValueError as e:
        raise ValueError("BATCH_SIZE must be an integer") from e

    if batch_size <= 0:
        raise ValueError("BATCH_SIZE must be greater than zero")

    return EnvConfig(
        kafka_address=kafka_address,
        kafka_topic=kafka_topic,
        data_dir=data_dir,
        batch_size=batch_size
    )


# read path from command line
def read_path_from_cli(data_dir: str) -> str:
    if len(sys.argv) != 2:
        raise UsageError("invalid number of arguments! usage: python ingest-flights.py YYYY-MM")

    if not re.fullmatch(r"\d{4}-\d{2}", sys.argv[1]):
        raise UsageError("invalid argument! usage: python ingest-flights.py YYYY-MM")

    selected_month = f"flights_{sys.argv[1]}.parquet"
    path = os.path.join(data_dir, selected_month)

    return path


# create metadata for every message of this run (batch_id = the month, i.e. 2024-07)
def create_metadata(path: str,
                    month: str) -> IngestMetadata:
    return IngestMetadata(
        datetime.now(timezone.utc).isoformat(),
        os.path.basename(path),
        month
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


# send month of flights to kafka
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
        columns=RELEVANT_COLUMNS)

    rows = 0
    failed = []
    for curr_batch in batches:
        df_batch = curr_batch.to_pandas(
            types_mapper=pd.ArrowDtype)

        for row in df_batch.to_dict("records"):
            rows += 1
            send_row(
                producer,
                kafka_topic,
                row,
                metadata,
                failed)

        print(f"flights [{metadata.source_file}]: {rows} rows sent so far")

    # ensure all messages are sent before exiting
    producer.flush()

    return SendResult(rows=rows, failed=failed)


def send_row(producer: KafkaProducer,
             kafka_topic: str,
             row: dict,
             metadata: IngestMetadata,
             failed: list) -> None:
    # format date to iso-string for json serialization
    row["FlightDate"] = row["FlightDate"].isoformat()
    key = "|".join(str(row[field]) for field in KEY_FIELDS)

    # add metadata to the row
    row["ingest_ts"] = metadata.ingest_ts
    row["source_file"] = metadata.source_file
    row["batch_id"] = metadata.batch_id

    future = producer.send(
        kafka_topic,
        key=key,
        value=row)
    # if the send fails, append the row to the failed list
    future.add_errback(failed.append)


def main() -> int:
    try:
        env = validate_env()

        path = read_path_from_cli(env.data_dir)

        producer = bootstrap_kafka_producer(env.kafka_address)

        metadata = create_metadata(path, sys.argv[1])
        exec_result = process_month(path, env.batch_size, env.kafka_topic, metadata, producer)
        print(f"{path}: {exec_result.rows} rows read, {len(exec_result.failed)} failed")

        if exec_result.failed:
            print(f"first error: {exec_result.failed[0]}")
            return os.EX_IOERR

        return os.EX_OK

    except UsageError as e:
        print(f"usage error: {e}")
        return os.EX_USAGE

    except ValueError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except Exception as e:
        print(f"error running ingest: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
