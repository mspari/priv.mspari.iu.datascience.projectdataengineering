# goal: ingest one month of flights to kafka
# executed by: TODO
import sys
import pandas as pd
import pyarrow.parquet as pq

KAFKA_TOPIC = "flights.raw"
DATA_DIR = "/data/flights"
BATCH_SIZE = 10_000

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
    "Flight_Number_Operating_Airline"
]

def read_args():
    return

def send_month(path: str) -> int:
    rows = 0
    parquet_file = pq.ParquetFile(path)

    batches = parquet_file.iter_batches(
        batch_size=BATCH_SIZE,
        columns=RELEVANT_COLUMNS)

    for curr_batch in batches:
        df_batch = curr_batch.to_pandas(
            types_mapper=pd.ArrowDtype)

        for row in df_batch.to_dict("records"):
            rows += 1
            # TODO: to_message(row) + producer.produce(...)

    print(f"{path}: {rows} rows read, sent to {KAFKA_TOPIC}")
    return 0

def main() -> int:
    send_month("/Users/marinaspari/git/priv.mspari.iu.datascience.projectdataengineering/data/flights/flights_2024-07.parquet")
    return -1

if __name__ == "__main__":
    result = main()
    sys.exit(result)