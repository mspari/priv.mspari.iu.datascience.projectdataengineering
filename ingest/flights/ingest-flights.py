# goal: ingest one month of flights to kafka
# executed by: TODO
import re
import sys
import os
from dataclasses import dataclass

from dotenv import load_dotenv
import pandas as pd
import pyarrow.parquet as pq
from kafka import KafkaProducer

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

KEY = [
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
        raise TypeError("invalid number of arguments! usage: python ingest-flights.py <path-to-parquet-file>")

    if not re.fullmatch(r"\d{4}-\d{2}", sys.argv[1]):
        raise ValueError("invalid argument! usage: python ingest-flights.py <path-to-parquet-file>")

    selected_month = f"flights_{sys.argv[1]}.parquet"
    path = os.path.join(data_dir, selected_month)

    return path


# bootstrap kafka producer
def bootstrap_kafka_producer(kafka_address: str) -> KafkaProducer:
    producer = KafkaProducer(
        bootstrap_servers=kafka_address,
        value_serializer=lambda v: str(v).encode('utf-8'),
        idempotent=True)
    return producer


# send month of flights to kafka
def process_month(path: str,
                  batch_size: int,
                  kafka_topic: str,
                  producer: KafkaProducer) -> int:
    if not os.path.exists(path):
        raise FileNotFoundError(f"file not found: {path}")

    rows = 0
    parquet_file = pq.ParquetFile(path)

    batches = parquet_file.iter_batches(
        batch_size=batch_size,
        columns=RELEVANT_COLUMNS)

    for curr_batch in batches:
        df_batch = curr_batch.to_pandas(
            types_mapper=pd.ArrowDtype)

        for row in df_batch.to_dict("records"):
            rows += 1
            send_row(producer, kafka_topic, row)

    # ensure all messages are sent before exiting
    producer.flush()

    print(f"{path}: {rows} rows read, sent to {kafka_topic}")
    return os.EX_OK


def send_row(producer: KafkaProducer, kafka_topic: str, row: dict) -> None:
    # todo continue here
    return


def main() -> int:
    try:
        load_dotenv()
        env = validate_env()

        path = read_path_from_cli(env.data_dir)

        producer = bootstrap_kafka_producer(env.kafka_address)
        result = process_month(path, env.batch_size, env.kafka_topic, producer)

        return result
    except Exception as e:
        print(f"error running ingest: {e}")
        return -1


if __name__ == "__main__":
    result = main()
    sys.exit(result)
