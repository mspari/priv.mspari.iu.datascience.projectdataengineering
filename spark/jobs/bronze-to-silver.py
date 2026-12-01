# goal: parse the bronze flights, check them against 4 rules and write the good rows into silver
# executed by: spark-submit
import os
import sys
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions
from pyspark.sql.types import StringType, StructField, StructType

# fields that have been ingested into bronze (from ingest-flights)
BRONZE_FIELDS = [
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


@dataclass(frozen=True)
class EnvConfig:
    bronze_path: str
    silver_path: str


# validate contents from .env file
def validate_env() -> EnvConfig:
    bronze_path = os.environ.get("BRONZE_PATH")
    if not bronze_path:
        raise ValueError("BRONZE_PATH not set in .env file")

    silver_path = os.environ.get("SILVER_PATH")
    if not silver_path:
        raise ValueError("SILVER_PATH not set in .env file")

    return EnvConfig(
        bronze_path=bronze_path,
        silver_path=silver_path
    )


# read bronze parquet into a dataframe (batch)
def read_bronze(spark: SparkSession,
                bronze_path: str) -> DataFrame:
    df_bronze = spark.read.parquet(bronze_path)
    return df_bronze


# parse the json text, rename to snake_case and set the types
def convert_to_silver(df_bronze: DataFrame) -> DataFrame:
    # read every field as string
    schema = StructType([StructField(name, StringType()) for name in BRONZE_FIELDS])
    df_parsed = df_bronze.select(
        functions
        .from_json("value", schema)
        .alias("flight"),
        functions.col("partition")
        .alias("partition"),
        functions.col("offset")
        .alias("offset")
    )

    df_silver = df_parsed.select(
        functions.col("flight.FlightDate")
        .try_cast("date")
        .alias("flight_date"),
        functions.col("flight.CRSDepTime")
        .alias("crs_dep_time"),
        functions.col("flight.Operating_Airline")
        .alias("operating_airline"),
        functions.col("flight.Flight_Number_Operating_Airline")
        .try_cast("int")
        .alias("flight_number"),
        functions.col("flight.Origin")
        .alias("origin"),
        functions.col("flight.Dest")
        .alias("destination"),
        functions.col("flight.Tail_Number")
        .alias("tail_number"),
        functions.col("flight.Distance")
        .try_cast("double")
        .alias("distance"),
        functions.col("flight.DepDelayMinutes")
        .try_cast("double")
        .alias("dep_delay_minutes"),
        functions.col("flight.ArrDelayMinutes")
        .try_cast("double")
        .alias("arr_delay_minutes"),
        functions.col("flight.Cancelled")
        .try_cast("double")
        .alias("cancelled"),
        functions.col("flight.Diverted")
        .try_cast("double")
        .alias("diverted"),
        functions.col("partition")
        .alias("partition"),
        functions.col("offset")
        .alias("offset")
    )
    return df_silver


# rule 1: the flight date could be read
def is_flight_date_valid() -> Column:
    return functions.col("flight_date").isNotNull()


# rule 2: the departure time is hhmm, i.e. 0000 to 2359
def is_crs_dep_time_valid() -> Column:
    crs_dep_time = functions.col("crs_dep_time")
    hour = functions.substring(crs_dep_time, 1, 2).try_cast("int")
    minute = functions.substring(crs_dep_time, 3, 2).try_cast("int")

    return (
            crs_dep_time.isNotNull()
            & crs_dep_time.rlike("^[0-9]{4}$")
            & (hour <= 23)
            & (minute <= 59)
    )


# rule 3: the distance is set and positive
def is_distance_valid() -> Column:
    distance = functions.col("distance")
    return (
            distance.isNotNull()
            & (distance > 0)
    )


# rule 4: a flag is 0.0 or 1.0
def is_flag_valid(flag: str) -> Column:
    return (
            functions.col(flag).isNotNull()
            & functions.col(flag).isin(0.0, 1.0)
    )


# add reject_reason: the first failing rule wins, null = good row
def validate_df(df_silver: DataFrame) -> DataFrame:
    reject_reason = (
        functions.when(~is_flight_date_valid(), "flight_date_missing")
        .when(~is_crs_dep_time_valid(), "crs_dep_time_invalid")
        .when(~is_distance_valid(), "distance_not_positive")
        .when(~(is_flag_valid("cancelled") & is_flag_valid("diverted")), "flag_not_binary")
    )
    return df_silver.withColumn("reject_reason", reject_reason)


# write the good rows as parquet into silver (overwrite, so a rerun gives the same result)
def store_silver(df_checked: DataFrame,
                 silver_path: str) -> None:
    # keep only the good rows and convert the flags to boolean
    df_prepared = (
        df_checked
        .filter(functions.col("reject_reason").isNull())
        .drop("reject_reason")
        .withColumn("cancelled", functions.col("cancelled") == 1.0)
        .withColumn("diverted", functions.col("diverted") == 1.0)
    )

    (df_prepared.write
     .format("parquet")
     .option("path", silver_path)
     .mode("overwrite")
     .save())


def main() -> int:
    try:
        env = validate_env()

        spark = SparkSession.builder.appName("bronze_to_silver").getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

        df_bronze = read_bronze(spark, env.bronze_path)
        df_silver = convert_to_silver(df_bronze)
        df_checked = validate_df(df_silver).cache()

        store_silver(df_checked, env.silver_path)

        # number of rows per reject_reason (None = good rows)
        rows = df_checked.groupBy("reject_reason").count().collect()
        counts = {row["reject_reason"]: row["count"] for row in rows}

        total_rows = sum(counts.values())
        silver_rows = counts.get(None, 0)
        rejected = {reason: num for reason, num in counts.items() if reason is not None}
        print(f"bronze_to_silver: {total_rows} bronze rows, {silver_rows} written to {env.silver_path}, "
              f"{total_rows - silver_rows} rejected {rejected}")

        return os.EX_OK

    except ValueError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except Exception as e:
        print(f"error running bronze_to_silver: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
