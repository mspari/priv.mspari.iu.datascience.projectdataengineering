# goal: ingest aircrafts data (faa registry: master + acftref) to kafka
# executed by: ingest-aircrafts
import argparse
import sys
import os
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
class FaaFile:
    record_type: str
    default_file_name: str
    columns: list[str]
    key: list[str]


# both files go to the same topic, record_type tells them apart
FAA_FILES = [
    FaaFile(record_type="master",
            default_file_name="faa_master.parquet",
            columns=RELEVANT_COLUMNS_MASTER,
            key=KEY_FIELDS_MASTER),
    FaaFile(record_type="acftref",
            default_file_name="faa_acftref.parquet",
            columns=RELEVANT_COLUMNS_ACFTREF,
            key=KEY_FIELDS_ACFTREF)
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


# argparse would exit on its own, so raise a UsageError instead
class CliParser(argparse.ArgumentParser):
    def error(self, message):
        raise UsageError(f"{message}! {self.format_usage().strip()}")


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


# only plain file names are allowed, so the path stays inside DATA_DIR
def plain_file_name(value: str) -> str:
    if not value or os.path.basename(value) != value:
        raise argparse.ArgumentTypeError(f"invalid file name '{value}'")
    return value


# read optional file names from command line
def read_paths_from_cli(data_dir: str) -> list:
    parser = CliParser(prog="ingest-aircrafts.py")
    for faa_file in FAA_FILES:
        parser.add_argument(
            f"--{faa_file.record_type}",
            default=faa_file.default_file_name,
            type=plain_file_name,
            metavar="FILE_NAME")
    args = vars(parser.parse_args())

    return [os.path.join(data_dir, args[faa_file.record_type]) for faa_file in FAA_FILES]


# create metadata for every message of this run (batch_id = the ingest date, i.e. 2024-10-01)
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


# send one faa file to kafka
def process_file(path: str,
                 faa_file: FaaFile,
                 batch_size: int,
                 kafka_topic: str,
                 metadata: IngestMetadata,
                 producer: KafkaProducer) -> SendResult:
    parquet_file = pq.ParquetFile(path)
    batches = parquet_file.iter_batches(
        batch_size=batch_size,
        columns=faa_file.columns)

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
                faa_file,
                row,
                metadata,
                failed)

        print(f"aircrafts [{faa_file.record_type}]: {rows} rows sent so far")

    # ensure all messages are sent before the next file
    producer.flush()

    return SendResult(rows=rows, failed=failed)


def send_row(producer: KafkaProducer,
             kafka_topic: str,
             faa_file: FaaFile,
             row: dict,
             metadata: IngestMetadata,
             failed: list) -> None:
    key = "|".join(str(row[field]) for field in faa_file.key)

    # add record_type to the row (master or acftref)
    value = {"record_type": faa_file.record_type} | row

    # add metadata to the row
    value["ingest_ts"] = metadata.ingest_ts
    value["source_file"] = metadata.source_file
    value["batch_id"] = metadata.batch_id

    future = producer.send(
        kafka_topic,
        key=key,
        value=value)
    # if the send fails, append the row to the failed list
    future.add_errback(failed.append)


def main() -> int:
    try:
        env = validate_env()

        paths = read_paths_from_cli(env.data_dir)

        # check both files first
        for path in paths:
            if not os.path.exists(path):
                raise FileNotFoundError(f"file not found: {path}")

        producer = bootstrap_kafka_producer(env.kafka_address)

        failed = []
        for faa_file, path in zip(FAA_FILES, paths):
            metadata = create_metadata(path)
            exec_result = process_file(path, faa_file, env.batch_size, env.kafka_topic, metadata, producer)
            print(f"{path}: {exec_result.rows} rows read, {len(exec_result.failed)} failed")
            failed.extend(exec_result.failed)

        if failed:
            print(f"first error: {failed[0]}")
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
