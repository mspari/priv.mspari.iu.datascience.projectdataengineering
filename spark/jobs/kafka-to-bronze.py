# goal: copy all new messages of the kafka topic flights.raw 1:1 into bronze
# executed by: spark-submit
import os
import sys
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions


@dataclass(frozen=True)
class EnvConfig:
    kafka_address: str
    kafka_topic: str
    checkpoint_path: str
    bronze_path: str


# validate contents from .env file
def validate_env() -> EnvConfig:
    kafka_address = os.environ.get("KAFKA_ADDRESS")
    if not kafka_address:
        raise ValueError("KAFKA_ADDRESS not set in .env file")

    kafka_topic = os.environ.get("KAFKA_TOPIC")
    if not kafka_topic:
        raise ValueError("KAFKA_TOPIC not set in .env file")

    checkpoint_path = os.environ.get("CHECKPOINT_PATH")
    if not checkpoint_path:
        raise ValueError("CHECKPOINT_PATH not set in .env file")

    bronze_path = os.environ.get("BRONZE_PATH")
    if not bronze_path:
        raise ValueError("BRONZE_PATH not set in .env file")

    return EnvConfig(
        kafka_address=kafka_address,
        kafka_topic=kafka_topic,
        checkpoint_path=checkpoint_path,
        bronze_path=bronze_path
    )


# read the kafka topic as a streaming dataframe
def read_topic_from_kafka(spark: SparkSession,
                          kafka_address: str,
                          kafka_topic: str) -> DataFrame:
    df_results = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_address)
        .option("subscribe", kafka_topic)
        .option("failOnDataLoss", "true")
        .option("startingOffsets", "earliest")
        .load()
    )

    return df_results


# message as text + where it came from in kafka
def convert_to_bronze(df_messages: DataFrame) -> DataFrame:
    df_bronze = df_messages.select(
        functions.col("key").cast("string").alias("key"),
        functions.col("value").cast("string").alias("value"),
        "partition",
        "offset",
        functions.col("timestamp").alias("kafka_timestamp"),
    )
    return df_bronze


# write parquet into bronze
def store_bronze(df_bronze: DataFrame,
                 bronze_path: str,
                 checkpoint_path: str) -> int:
    query = (
        df_bronze.writeStream.format("parquet")
        .option("path", bronze_path)
        .option("checkpointLocation", checkpoint_path)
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

        spark = SparkSession.builder.appName("kafka_to_bronze").getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

        df_messages = read_topic_from_kafka(spark, env.kafka_address, env.kafka_topic)
        df_bronze = convert_to_bronze(df_messages)

        num_rows = store_bronze(df_bronze, env.bronze_path, env.checkpoint_path)
        print(f"kafka_to_bronze: {num_rows} messages written to {env.bronze_path}")

        return os.EX_OK

    except ValueError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except Exception as e:
        print(f"error running kafka_to_bronze: {e}")
        return os.EX_SOFTWARE

if __name__ == "__main__":
    result = main()
    sys.exit(result)
