# goal: copy all new messages of a kafka topic (<dataset>.raw) 1:1 into bronze
# executed by: spark-submit
import os
import sys
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, functions

# datasets that can be copied, each has its topic <dataset>.raw
DATASETS = [
    "flights",
    "airports",
    "aircrafts"
]


@dataclass(frozen=True)
class EnvConfig:
    kafka_address: str
    checkpoint_base_dir: str
    bronze_base_dir: str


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

    checkpoint_base_dir = os.environ.get("CHECKPOINT_BASE_DIR")
    if not checkpoint_base_dir:
        raise ConfigError("CHECKPOINT_BASE_DIR not set in .env file")

    bronze_base_dir = os.environ.get("BRONZE_BASE_DIR")
    if not bronze_base_dir:
        raise ConfigError("BRONZE_BASE_DIR not set in .env file")

    return EnvConfig(
        kafka_address=kafka_address,
        checkpoint_base_dir=checkpoint_base_dir,
        bronze_base_dir=bronze_base_dir
    )


# read dataset from command line (i.e. flights)
def read_dataset_from_cli() -> str:
    usage = f"usage: kafka-to-bronze.py {'|'.join(DATASETS)}"

    if len(sys.argv) != 2:
        raise UsageError(f"invalid number of arguments! {usage}")

    dataset = sys.argv[1]
    if dataset not in DATASETS:
        raise UsageError(f"unknown dataset '{dataset}'! {usage}")

    return dataset


# read the kafka topic as a streaming dataframe
def read_topic_from_kafka(spark: SparkSession,
                          kafka_address: str,
                          kafka_topic: str) -> DataFrame:
    df_messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_address)
        .option("subscribe", kafka_topic)
        # stop if messages were deleted (retention) before they were copied
        .option("failOnDataLoss", "true")
        # first run: start at the first message, afterwards the checkpoint knows where to continue
        .option("startingOffsets", "earliest")
        .load()
    )

    return df_messages


# message as text + where it came from in kafka
def convert_to_bronze(df_messages: DataFrame) -> DataFrame:
    df_bronze = df_messages.select(
        functions.col("key").cast("string").alias("key"),
        functions.col("value").cast("string").alias("value"),
        functions.col("partition").alias("partition"),
        functions.col("offset").alias("offset"),
        functions.col("timestamp").alias("kafka_timestamp")
    )

    return df_bronze


# write parquet into bronze, returns number of rows written
def store_bronze(df_bronze: DataFrame,
                 bronze_path: str,
                 checkpoint_path: str) -> int:
    query = (
        df_bronze.writeStream.format("parquet")
        .option("path", bronze_path)
        .option("checkpointLocation", checkpoint_path)
        # read all new messages, then stop (batch instead of endless stream)
        .trigger(availableNow=True)
        .start()
    )

    # wait for stream to finish
    query.awaitTermination()

    num_rows = sum(progress["numInputRows"] for progress in query.recentProgress)
    return num_rows


def main() -> int:
    try:
        env = validate_env()
        dataset = read_dataset_from_cli()

        # one topic, one bronze folder and one checkpoint per dataset
        kafka_topic = f"{dataset}.raw"
        bronze_path = f"{env.bronze_base_dir}/{dataset}"
        checkpoint_path = f"{env.checkpoint_base_dir}/{dataset}"

        spark = SparkSession.builder.appName(f"kafka_to_bronze_{dataset}").getOrCreate()

        df_messages = read_topic_from_kafka(spark, env.kafka_address, kafka_topic)
        df_bronze = convert_to_bronze(df_messages)

        num_rows = store_bronze(df_bronze, bronze_path, checkpoint_path)
        spark.stop()

        print(f"kafka_to_bronze: {dataset}: {num_rows} messages written to {bronze_path}")

        return os.EX_OK

    except UsageError as e:
        print(f"usage error: {e}")
        return os.EX_USAGE

    except ConfigError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except Exception as e:
        print(f"error running kafka_to_bronze: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
