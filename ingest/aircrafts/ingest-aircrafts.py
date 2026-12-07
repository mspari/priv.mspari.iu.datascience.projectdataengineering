# goal: ingest aircrafts data (faa registry: master + acftref) to kafka
# executed by: ingest-aircrafts
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd
import pyarrow.parquet as pq
from kafka import KafkaProducer
from kafka.serializer import DefaultSerializer, JsonSerializer

# master file: one row per aircraft
RELEVANT_COLUMNS_MASTER = [
    "N-NUMBER",
    "MFR MDL CODE",
    "YEAR MFR",
    "TYPE ENGINE",
    "CERT ISSUE DATE"
]

KEY_FIELDS_MASTER = [
    "N-NUMBER"
]

# acftref file: one row per aircraft model
RELEVANT_COLUMNS_ACFTREF = [
    "CODE",
    "MFR",
    "MODEL",
    "NO-ENG",
    "NO-SEATS"
]

KEY_FIELDS_ACFTREF = [
    "CODE"
]


@dataclass(frozen=True)
class FAAFile:
    record_type: str
    columns: list[str]
    key: list[str]


# both files go to the same topic, record_type tells them apart
FAA_FILES = [
    FAAFile(record_type="master",
            columns=RELEVANT_COLUMNS_MASTER,
            key=KEY_FIELDS_MASTER),
    FAAFile(record_type="acftref",
            columns=RELEVANT_COLUMNS_ACFTREF,
            key=KEY_FIELDS_ACFTREF)
]


@dataclass(frozen=True)
class EnvConfig:
    kafka_address: str
    kafka_topic: str
    data_dir: str
    master_file_name: str
    acftref_file_name: str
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

    master_file_name = os.environ.get("MASTER_FILE_NAME")
    if not master_file_name:
        raise ConfigError("MASTER_FILE_NAME not set in .env file")

    acftref_file_name = os.environ.get("ACFTREF_FILE_NAME")
    if not acftref_file_name:
        raise ConfigError("ACFTREF_FILE_NAME not set in .env file")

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
        master_file_name=master_file_name,
        acftref_file_name=acftref_file_name,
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


# read a parquet file and send each row to kafka
def process_file(path: str,
                 faa_file: FAAFile,
                 batch_size: int,
                 kafka_topic: str,
                 metadata: IngestMetadata,
                 producer: KafkaProducer) -> SendResult:
    parquet_file = pq.ParquetFile(path)
    batches = parquet_file.iter_batches(
        batch_size=batch_size,
        columns=faa_file.columns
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
                faa_file,
                row,
                metadata,
                failed
            )

        print(f"aircrafts [{metadata.source_file}]: {rows} rows sent so far")

    # ensure all messages are sent before the next file
    producer.flush()

    return SendResult(
        rows=rows,
        failed=failed
    )


# send a single row to kafka, with key and metadata
def send_row(producer: KafkaProducer,
             kafka_topic: str,
             faa_file: FAAFile,
             row: dict,
             metadata: IngestMetadata,
             failed: list) -> None:
    # build a key for the message by concatenating the values of the key fields
    key = "_".join(str(row[field]) for field in faa_file.key)

    # add record_type to the row (master or acftref)
    value = {"record_type": faa_file.record_type} | row

    # add metadata to the row
    value["ingest_ts"] = metadata.ingest_ts
    value["source_file"] = metadata.source_file
    value["batch_id"] = metadata.batch_id

    future = producer.send(
        kafka_topic,
        key=key,
        value=value
    )

    # if the send fails, append the row to the failed list
    future.add_errback(failed.append)


def main() -> int:
    try:
        env = validate_env()

        file_names = {"master": env.master_file_name, "acftref": env.acftref_file_name}
        paths = [os.path.join(env.data_dir, file_names[faa_file.record_type]) for faa_file in FAA_FILES]

        # check both files first
        for path in paths:
            if not os.path.exists(path):
                raise FileNotFoundError(f"file not found: {path}")

        producer = bootstrap_kafka_producer(env.kafka_address)

        failed = []
        for faa_file, path in zip(FAA_FILES, paths):
            metadata = create_metadata(path)

            exec_result = process_file(path,
                                       faa_file,
                                       env.batch_size,
                                       env.kafka_topic,
                                       metadata,
                                       producer)
            print(f"{path}: {exec_result.rows} rows processed, {len(exec_result.failed)} failed")

            failed.extend(exec_result.failed)
        producer.close()

        if failed:
            print(f"first error: {failed[0]}")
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
