# goal: ingest airports data to kafka
# executed by: ingest-airports
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer

# input file has no headers, so columns are defined here
SOURCE_COLUMNS = [
    "airport_id",
    "name",
    "city",
    "country",
    "iata",
    "icao",
    "latitude",
    "longitude",
    "altitude_ft",
    "timezone_offset_utc",
    "dst",
    "tz_database_timezone",
    "type",
    "source"
]

RELEVANT_COLUMNS = [
    "airport_id",
    "name",
    "city",
    "country",
    "iata",
    "icao",
    "latitude",
    "longitude",
    "tz_database_timezone"
]

KEY_FIELDS = [
    "airport_id"
]


@dataclass(frozen=True)
class EnvConfig:
    kafka_address: str
    kafka_topic: str
    data_dir: str
    file_name: str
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

    file_name = os.environ.get("FILE_NAME")
    if not file_name:
        raise ConfigError("FILE_NAME not set in .env file")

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
        file_name=file_name,
        batch_size=batch_size
    )


# create metadata for every message of this run (batch_id is the ingest date, i.e. 2026-12-07)
def create_metadata(path: str) -> IngestMetadata:
    now = datetime.now(timezone.utc)
    return IngestMetadata(
        now.isoformat(),
        os.path.basename(path),
        now.strftime("%Y-%m-%d")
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


# read a csv file and send each row to kafka
def process_airports(path: str,
                     batch_size: int,
                     kafka_topic: str,
                     metadata: IngestMetadata,
                     producer: KafkaProducer) -> SendResult:
    if not os.path.exists(path):
        raise FileNotFoundError(f"file not found: {path}")

    # read every value as text, so it stays as in the file
    batches = pd.read_csv(
        path,
        header=None,
        names=SOURCE_COLUMNS,
        usecols=RELEVANT_COLUMNS,
        dtype=str,
        # ensure texts stay as they are in the file (no conversion here -> done by silver)
        keep_default_na=False,
        chunksize=batch_size
    )

    rows = 0
    failed = []
    for df_batch in batches:
        for row in df_batch.to_dict("records"):
            rows += 1
            send_row(
                producer,
                kafka_topic,
                row,
                metadata,
                failed
            )

        print(f"airports [{metadata.source_file}]: {rows} rows sent so far")

    # ensure all messages are sent before exiting
    producer.flush()

    return SendResult(
        rows=rows,
        failed=failed
    )


# send a single row to kafka, with metadata and key
def send_row(producer: KafkaProducer,
             kafka_topic: str,
             row: dict,
             metadata: IngestMetadata,
             failed: list) -> None:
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

        path = os.path.join(env.data_dir, env.file_name)

        producer = bootstrap_kafka_producer(env.kafka_address)

        metadata = create_metadata(path)
        exec_result = process_airports(path, env.batch_size, env.kafka_topic, metadata, producer)
        producer.close()

        print(f"{path}: {exec_result.rows} rows processed, {len(exec_result.failed)} failed")

        if exec_result.failed:
            print(f"first error: {exec_result.failed[0]}")
            return os.EX_IOERR

        return os.EX_OK

    except ConfigError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except Exception as e:
        print(f"error running ingest: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
