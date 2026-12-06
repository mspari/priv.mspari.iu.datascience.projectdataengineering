# goal: parse one bronze dataset (airports, aircrafts or flights), check it against the rules and write the good rows into silver
# executed by: spark-submit
import os
import sys
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions
from pyspark.sql.types import StringType, StructField, StructType

# datasets in bronze that can be converted to silver
DATASETS = [
    "airports",
    "aircrafts",
    "flights"
]

# fields that every ingest script adds to a message
METADATA_FIELDS = [
    "ingest_ts",
    "source_file",
    "batch_id"
]


## ENV & CLI

@dataclass(frozen=True)
class EnvConfig:
    bronze_base_dir: str
    silver_base_dir: str
    quarantine_base_dir: str
    max_quarantine_share: float


class UsageError(ValueError):
    pass


class QualityGateException(Exception):
    pass


# validate contents from .env file
def validate_env() -> EnvConfig:
    bronze_base_dir = os.environ.get("BRONZE_BASE_DIR")
    if not bronze_base_dir:
        raise ValueError("BRONZE_BASE_DIR not set in .env file")

    silver_base_dir = os.environ.get("SILVER_BASE_DIR")
    if not silver_base_dir:
        raise ValueError("SILVER_BASE_DIR not set in .env file")

    quarantine_base_dir = os.environ.get("QUARANTINE_BASE_DIR")
    if not quarantine_base_dir:
        raise ValueError("QUARANTINE_BASE_DIR not set in .env file")

    max_quarantine_share_raw = os.environ.get("MAX_QUARANTINE_SHARE")
    if not max_quarantine_share_raw:
        raise ValueError("MAX_QUARANTINE_SHARE not set in .env file")

    try:
        max_quarantine_share = float(max_quarantine_share_raw)
    except ValueError as e:
        raise ValueError("MAX_QUARANTINE_SHARE must be a number") from e

    if not 0 <= max_quarantine_share <= 1:
        raise ValueError("MAX_QUARANTINE_SHARE must be between 0 and 1")

    return EnvConfig(
        bronze_base_dir=bronze_base_dir,
        silver_base_dir=silver_base_dir,
        quarantine_base_dir=quarantine_base_dir,
        max_quarantine_share=max_quarantine_share
    )


# read the dataset from command line
def read_dataset_from_cli() -> str:
    usage = f"usage: bronze-to-silver.py {'|'.join(DATASETS)}"

    if len(sys.argv) != 2:
        raise UsageError(f"invalid number of arguments! {usage}")

    dataset = sys.argv[1]
    if dataset not in DATASETS:
        raise UsageError(f"unknown dataset '{dataset}'! {usage}")

    return dataset


## READ BRONZE

# read bronze parquet into a dataframe (batch)
def read_bronze(spark: SparkSession,
                bronze_path: str) -> DataFrame:
    df_bronze = spark.read.parquet(bronze_path)
    return df_bronze


# typed metadata columns from the parsed struct
def metadata_columns(alias: str) -> list[Column]:
    return [
        functions.col(f"{alias}.ingest_ts").try_cast("timestamp").alias("ingest_ts"),
        functions.col(f"{alias}.source_file").alias("source_file"),
        clean_text(f"{alias}.batch_id").alias("batch_id")
    ]


## (1) AIRPORTS

# fields that have been ingested into bronze (from ingest-airports)
BRONZE_AIRPORT_FIELDS = [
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


# trimmed text; empty and \N ("no value" in airports.dat) become null
def clean_text(column: str) -> Column:
    text = functions.trim(functions.col(column))
    return (
        functions.when(text.isNull() | (text == "") | (text == "\\N"), None)
        .otherwise(text)
    )


# parse the json text, keep snake_case, set the types and turn \N into null
def convert_airports_to_silver(df_bronze: DataFrame) -> DataFrame:
    # read every field (+ metadata) as string
    schema = StructType([StructField(name, StringType()) for name in BRONZE_AIRPORT_FIELDS + METADATA_FIELDS])
    df_parsed = df_bronze.select(
        functions.from_json("value", schema).alias("airport"),
        functions.col("key").alias("key"),
        functions.col("value").alias("value"),
        functions.col("partition").alias("partition"),
        functions.col("offset").alias("offset")
    )

    df_silver = df_parsed.select(
        functions.col("airport.airport_id").try_cast("int").alias("airport_id"),
        clean_text("airport.name").alias("name"),
        clean_text("airport.city").alias("city"),
        clean_text("airport.country").alias("country"),
        clean_text("airport.iata").alias("iata"),
        clean_text("airport.icao").alias("icao"),
        functions.col("airport.latitude").try_cast("double").alias("latitude"),
        functions.col("airport.longitude").try_cast("double").alias("longitude"),
        clean_text("airport.tz_database_timezone").alias("tz_database_timezone"),
        *metadata_columns("airport"),
        functions.col("key").alias("key"),
        functions.col("value").alias("value"),
        functions.col("partition").alias("partition"),
        functions.col("offset").alias("offset")
    )
    return df_silver


# rule 1: the airport has an iata code
def is_iata_valid() -> Column:
    return functions.col("iata").isNotNull()


# rule 2: the airport has a time zone
def is_tz_valid() -> Column:
    return functions.col("tz_database_timezone").isNotNull()


# rule 3: the airport has coordinates
def is_coordinates_valid() -> Column:
    return functions.col("latitude").isNotNull() & functions.col("longitude").isNotNull()


# add reject_reason: the first failing rule wins, null = good row
def validate_airports_df(df_silver: DataFrame) -> DataFrame:
    reject_reason = (
        functions.when(~is_ingest_ts_valid(), "ingest_ts_missing")
        .when(~is_iata_valid(), "iata_missing")
        .when(~is_tz_valid(), "tz_missing")
        .when(~is_coordinates_valid(), "coordinates_missing")
        .when(~is_batch_id_valid(), "batch_id_missing")
    )
    return df_silver.withColumn("reject_reason", reject_reason)


# write the good rows as parquet into silver, one row per iata (the lowest airport_id wins)
def store_airports_silver(df_checked: DataFrame,
                          silver_path: str) -> None:
    window = Window.partitionBy("iata").orderBy(functions.col("airport_id").asc())
    df_prepared = (
        df_checked
        .filter(functions.col("reject_reason").isNull())
        .drop("reject_reason")
        .drop("key")
        .drop("value")
        .withColumn("version", functions.row_number().over(window))
        .filter(functions.col("version") == 1)
        .drop("version")
    )

    (df_prepared.write
     .format("parquet")
     .option("path", silver_path)
     .mode("overwrite")
     .save())


## (2) AIRCRAFTS

# fields that have been ingested into bronze (from ingest-aircrafts, master and acftref in one topic)
BRONZE_AIRCRAFT_FIELDS = [
    "record_type",
    # master
    "N-NUMBER",
    "MFR MDL CODE",
    "YEAR MFR",
    "TYPE ENGINE",
    "CERT ISSUE DATE",
    # acftref
    "CODE",
    "MFR",
    "MODEL",
    "NO-ENG",
    "NO-SEATS"
]


# faa n-number / bts tail number: trim, upper case, N in front if missing; empty becomes null
def normalise_registration(column: str) -> Column:
    registration = functions.upper(functions.trim(functions.col(column)))
    return (
        functions.when(registration.isNull() | (registration == ""), None)
        .when(registration.startswith("N"), registration)
        .otherwise(functions.concat(functions.lit("N"), registration))
    )


# parse the json text, trim the faa values, rename to snake_case and set the types
def convert_aircrafts_to_silver(df_bronze: DataFrame) -> DataFrame:
    # read every field (+ metadata) as string
    schema = StructType([StructField(name, StringType()) for name in BRONZE_AIRCRAFT_FIELDS + METADATA_FIELDS])
    df_parsed = df_bronze.select(
        functions.from_json("value", schema).alias("aircraft"),
        functions.col("key").alias("key"),
        functions.col("value").alias("value"),
        functions.col("partition").alias("partition"),
        functions.col("offset").alias("offset")
    )

    df_silver = df_parsed.select(
        functions.lower(clean_text("aircraft.record_type")).alias("record_type"),
        # master fields
        normalise_registration("aircraft.`N-NUMBER`").alias("n_number"),
        clean_text("aircraft.`MFR MDL CODE`").alias("mfr_mdl_code"),
        functions.trim("aircraft.`YEAR MFR`").try_cast("int").alias("year_mfr"),
        clean_text("aircraft.`TYPE ENGINE`").alias("type_engine"),
        functions.try_to_date(functions.trim("aircraft.`CERT ISSUE DATE`"), "yyyyMMdd").alias("cert_issue_date"),
        # acftref fields
        clean_text("aircraft.CODE").alias("code"),
        clean_text("aircraft.MFR").alias("manufacturer"),
        clean_text("aircraft.MODEL").alias("model"),
        functions.trim("aircraft.`NO-ENG`").try_cast("int").alias("no_eng"),
        functions.trim("aircraft.`NO-SEATS`").try_cast("int").alias("no_seats"),
        *metadata_columns("aircraft"),
        functions.col("key").alias("key"),
        functions.col("value").alias("value"),
        functions.col("partition").alias("partition"),
        functions.col("offset").alias("offset")
    )
    return df_silver


# rule 1: the record is master or acftref
def is_record_type_valid() -> Column:
    return functions.coalesce(functions.col("record_type").isin("master", "acftref"), functions.lit(False))


# rule 2: a master record has an n-number like N12345 (after normalising)
def is_n_number_valid() -> Column:
    return (
            (functions.col("record_type") != "master")
            | functions.coalesce(functions.col("n_number").rlike("^N[0-9A-Z]{1,5}$"), functions.lit(False))
    )


# rule 3: an acftref record has a code (the join key to master)
def is_acftref_code_valid() -> Column:
    return (
            (functions.col("record_type") != "acftref")
            | functions.col("code").isNotNull()
    )


# add reject_reason: the first failing rule wins, null = good row
def validate_aircrafts_df(df_silver: DataFrame) -> DataFrame:
    reject_reason = (
        functions.when(~is_ingest_ts_valid(), "ingest_ts_missing")
        .when(~is_record_type_valid(), "record_type_unknown")
        .when(~is_n_number_valid(), "n_number_invalid")
        .when(~is_acftref_code_valid(), "acftref_code_missing")
        .when(~is_batch_id_valid(), "batch_id_missing")
    )
    return df_silver.withColumn("reject_reason", reject_reason)


# write the good rows as parquet into silver: master joined with its model from acftref
# (an unknown model code keeps the aircraft, the model fields stay null)
def store_aircrafts_silver(df_checked: DataFrame,
                           silver_path: str) -> None:
    df_good = df_checked.filter(functions.col("reject_reason").isNull())

    df_master = df_good.filter(functions.col("record_type") == "master").select(
        "n_number",
        "mfr_mdl_code",
        "year_mfr",
        "type_engine",
        "cert_issue_date",
        "ingest_ts",
        "source_file",
        "batch_id",
        "partition",
        "offset"
    )
    df_models = df_good.filter(functions.col("record_type") == "acftref").select(
        functions.col("code")
        .alias("mfr_mdl_code"),
        "manufacturer",
        "model",
        "no_eng",
        "no_seats"
    )

    df_prepared = df_master.join(df_models, on="mfr_mdl_code", how="left").select(
        "n_number",
        "mfr_mdl_code",
        "year_mfr",
        "type_engine",
        "cert_issue_date",
        "manufacturer",
        "model",
        "no_eng",
        "no_seats",
        "ingest_ts",
        "source_file",
        "batch_id",
        "partition",
        "offset"
    )

    (df_prepared.write
     .format("parquet")
     .option("path", silver_path)
     .mode("overwrite")
     .save())


## (3) FLIGHTS

# fields that have been ingested into bronze (from ingest-flights)
BRONZE_FLIGHT_FIELDS = [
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


# parse the json text, rename to snake_case and set the types
def convert_flights_to_silver(df_bronze: DataFrame) -> DataFrame:
    # read every field (+ metadata) as string
    schema = StructType([StructField(name, StringType()) for name in BRONZE_FLIGHT_FIELDS + METADATA_FIELDS])
    df_parsed = df_bronze.select(
        functions.from_json("value", schema).alias("flight"),
        functions.col("key").alias("key"),
        functions.col("value").alias("value"),
        functions.col("partition").alias("partition"),
        functions.col("offset").alias("offset")
    )

    df_silver = df_parsed.select(
        clean_text("flight.FlightDate").try_cast("date").alias("flight_date"),
        clean_text("flight.CRSDepTime").alias("crs_dep_time"),
        clean_text("flight.Operating_Airline").alias("operating_airline"),
        clean_text("flight.Flight_Number_Operating_Airline").try_cast("int").alias("flight_number"),
        clean_text("flight.Origin").alias("origin"),
        clean_text("flight.Dest").alias("destination"),
        normalise_registration("flight.Tail_Number").alias("tail_number"),
        clean_text("flight.Distance").try_cast("double").alias("distance"),
        clean_text("flight.DepDelayMinutes").try_cast("double").alias("dep_delay_minutes"),
        clean_text("flight.ArrDelayMinutes").try_cast("double").alias("arr_delay_minutes"),
        clean_text("flight.Cancelled").try_cast("double").alias("cancelled"),
        clean_text("flight.Diverted").try_cast("double").alias("diverted"),
        *metadata_columns("flight"),
        functions.col("key").alias("key"),
        functions.col("value").alias("value"),
        functions.col("partition").alias("partition"),
        functions.col("offset").alias("offset")
    )
    return df_silver


# add the time zone of origin and destination from silver/airports
def add_time_zones(df_silver: DataFrame,
                   df_airports: DataFrame) -> DataFrame:
    df_origin = df_airports.select(
        functions.col("iata").alias("origin"),
        functions.col("tz_database_timezone").alias("origin_tz")
    )
    df_destination = df_airports.select(
        functions.col("iata").alias("destination"),
        functions.col("tz_database_timezone").alias("destination_tz")
    )

    df_with_tz = (
        df_silver
        .join(functions.broadcast(df_origin), on="origin", how="left")
        .join(functions.broadcast(df_destination), on="destination", how="left")
    )
    return df_with_tz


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


# rule 5: the airline is set
def is_airline_valid() -> Column:
    return functions.col("operating_airline").isNotNull()


# rule 6: the flight number could be read
def is_flight_number_valid() -> Column:
    return functions.col("flight_number").isNotNull()


# rule 7: origin and destination are set
def is_airport_code_valid() -> Column:
    return (
            functions.col("origin").isNotNull()
            & functions.col("destination").isNotNull()
    )


# rule 8: a delay is never negative (an empty delay is checked by rule 9)
def is_delay_valid() -> Column:
    dep_delay = functions.col("dep_delay_minutes")
    arr_delay = functions.col("arr_delay_minutes")
    return (
            (dep_delay.isNull() | (dep_delay >= 0))
            & (arr_delay.isNull() | (arr_delay >= 0))
    )


# rule 9: a flight that operated (not cancelled, not diverted) has both delays
def is_delay_present_when_operated() -> Column:
    operated = (functions.col("cancelled") == 0.0) & (functions.col("diverted") == 0.0)
    return (
            ~operated
            | (functions.col("dep_delay_minutes").isNotNull() & functions.col("arr_delay_minutes").isNotNull())
    )


# rule 10: the origin is in silver/airports (its time zone is needed for utc)
def is_origin_known() -> Column:
    return functions.col("origin_tz").isNotNull()


# rule 11: the destination is in silver/airports
def is_destination_known() -> Column:
    return functions.col("destination_tz").isNotNull()


# add reject_reason: the first failing rule wins, null = good row
def validate_flights_df(df_silver: DataFrame) -> DataFrame:
    reject_reason = (
        functions.when(~is_ingest_ts_valid(), "ingest_ts_missing")
        .when(~is_flight_date_valid(), "flight_date_missing")
        .when(~is_crs_dep_time_valid(), "crs_dep_time_invalid")
        .when(~is_distance_valid(), "distance_not_positive")
        .when(~(is_flag_valid("cancelled") & is_flag_valid("diverted")), "flag_not_binary")
        .when(~is_airline_valid(), "airline_missing")
        .when(~is_flight_number_valid(), "flight_number_missing")
        .when(~is_airport_code_valid(), "airport_code_missing")
        .when(~is_delay_valid(), "delay_negative")
        .when(~is_delay_present_when_operated(), "delay_missing_operated")
        .when(~is_origin_known(), "unknown_origin_airport")
        .when(~is_destination_known(), "unknown_dest_airport")
        .when(~is_batch_id_valid(), "batch_id_missing")
    )
    return df_silver.withColumn("reject_reason", reject_reason)


# scheduled departure as local clock time at the origin: flight date + hhmm
def crs_dep_local() -> Column:
    crs_dep_time = functions.col("crs_dep_time")
    hour = functions.substring(crs_dep_time, 1, 2)
    minute = functions.substring(crs_dep_time, 3, 2)

    # e.g. 2024-07-01 + 0905 -> "2024-07-01 09:05:00"
    date_and_time = functions.concat(
        functions.col("flight_date").cast("string"), functions.lit(" "),
        hour, functions.lit(":"),
        minute, functions.lit(":00")
    )
    return date_and_time.try_cast("timestamp")


# write the good rows as parquet into silver, one folder per batch_id (overwrite, so a rerun gives the same result)
def store_flights_silver(df_checked: DataFrame,
                         silver_path: str) -> None:
    # keep only the good rows and convert coumns
    df_prepared = (
        df_checked
        .filter(functions.col("reject_reason").isNull())
        .withColumn("cancelled", functions.col("cancelled") == 1.0)
        .withColumn("diverted", functions.col("diverted") == 1.0)
        .withColumn("crs_dep_local", crs_dep_local())
        .withColumn("crs_dep_utc", functions.to_utc_timestamp("crs_dep_local", functions.col("origin_tz")))
        .drop("reject_reason")
        .drop("key")
        .drop("value")
        .repartition("batch_id")
    )

    (df_prepared.write
     .format("parquet")
     .option("path", silver_path)
     .partitionBy("batch_id")
     .mode("overwrite")
     .save())


## QUARANTINE

# write the rejected rows into quarantine, one folder per batch_id
def store_quarantine(df_checked: DataFrame,
                     quarantine_path: str) -> None:
    df_rejected = (
        df_checked
        .filter(functions.col("reject_reason").isNotNull())
        .select(
            "reject_reason",
            "batch_id",
            "value",
            "partition",
            "offset"
        )
        # one file per batch_id instead of one per spark partition
        .repartition("batch_id")
    )

    (df_rejected.write
     .format("parquet")
     .option("path", quarantine_path)
     .partitionBy("batch_id")
     .mode("overwrite")
     .save())


## QUALITY GATE

# rule: no batch has more than max_share rejected rows, otherwise silver is not written
def check_quarantine_share(df_checked: DataFrame,
                           max_share: float) -> dict:
    # share of rejected rows per batch_id, i.e. {"2024-07": 0.012}
    rows = (df_checked
            .groupBy("batch_id")
            .agg(functions.avg(functions.col("reject_reason").isNotNull().cast("double")).alias("share"))
            .collect())
    shares = {row["batch_id"]: row["share"] for row in rows}

    too_many = []
    for batch_id, share in shares.items():
        if share > max_share:
            too_many.append(f"batch {batch_id} has {share:.2%} rejected rows")

    if len(too_many) > 0:
        raise QualityGateException(f"{', '.join(too_many)} (limit {max_share:.2%}), silver not written")

    return shares


## KEEP NEWEST

# keep only the newest version per kafka key
def keep_newest(df_silver: DataFrame) -> DataFrame:
    # newest = highest ingest_ts, then highest offset
    df_newest_offset = (
        df_silver
        .groupBy("key")
        .agg(functions.max(functions.struct("ingest_ts", "offset")).alias("newest"))
        .select("key", functions.col("newest.offset").alias("newest_offset"))
    )

    df_newest = (
        df_silver
        .join(df_newest_offset, on="key")
        .filter(functions.col("offset") == functions.col("newest_offset"))
        .drop("newest_offset")
    )
    return df_newest


# rule 0 (all datasets): the message says when it was sent (keep_newest needs it)
def is_ingest_ts_valid() -> Column:
    return functions.col("ingest_ts").isNotNull()


# rule 0 (all datasets): the message says which batch it belongs to (the quality gate needs it)
def is_batch_id_valid() -> Column:
    return functions.col("batch_id").isNotNull()


def main() -> int:
    try:
        env = validate_env()
        dataset = read_dataset_from_cli()

        bronze_path = f"{env.bronze_base_dir}/{dataset}"
        silver_path = f"{env.silver_base_dir}/{dataset}"
        quarantine_path = f"{env.quarantine_base_dir}/{dataset}"

        spark = SparkSession.builder.appName(f"bronze_to_silver_{dataset}").getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

        df_bronze = read_bronze(spark, bronze_path)

        # parse, then check the rules
        if dataset == "airports":
            df_parsed = convert_airports_to_silver(df_bronze)
            df_newest = keep_newest(df_parsed)
            df_checked = validate_airports_df(df_newest)
        elif dataset == "aircrafts":
            df_parsed = convert_aircrafts_to_silver(df_bronze)
            df_newest = keep_newest(df_parsed)
            df_checked = validate_aircrafts_df(df_newest)
        elif dataset == "flights":
            # flights need the time zones from silver/airports
            df_airports = spark.read.parquet(f"{env.silver_base_dir}/airports")
            df_parsed = convert_flights_to_silver(df_bronze)
            df_newest = keep_newest(df_parsed)
            df_checked = validate_flights_df(add_time_zones(df_newest, df_airports))
        else:
            raise UsageError(f"unknown dataset '{dataset}'! {'|'.join(DATASETS)}")

        df_checked = df_checked.cache()

        # write the rejected rows first
        store_quarantine(df_checked, quarantine_path)

        # quality gate (flights only): too many rejected rows in a month stops the run before silver
        if dataset == "flights":
            shares = check_quarantine_share(df_checked, env.max_quarantine_share)
            print(f"bronze_to_silver: {dataset}: rejected share per batch {shares}")

        if dataset == "airports":
            store_airports_silver(df_checked, silver_path)
        elif dataset == "aircrafts":
            store_aircrafts_silver(df_checked, silver_path)
        else:
            store_flights_silver(df_checked, silver_path)

        # number of rows per reject_reason (None = good rows)
        rows = df_checked.groupBy("reject_reason").count().collect()
        counts = {row["reject_reason"]: row["count"] for row in rows}

        bronze_rows = df_bronze.count()
        # count what was really written (airports drop duplicate iata, aircrafts join acftref into master)
        silver_rows = spark.read.parquet(silver_path).count()
        rejected = {reason: num for reason, num in counts.items() if reason is not None}
        print(f"bronze_to_silver: {dataset}: {bronze_rows} bronze rows, {silver_rows} written to {silver_path}, "
              f"{sum(rejected.values())} rejected {rejected}")

        quarantine_rows = sum(rejected.values())
        print(f"bronze_to_silver: {dataset}: {quarantine_rows} written to {quarantine_path}")

        return os.EX_OK

    except UsageError as e:
        print(f"usage error: {e}")
        return os.EX_USAGE

    except QualityGateException as e:
        print(f"quality gate failed: {e}")
        return os.EX_DATAERR

    except ValueError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except Exception as e:
        print(f"error running bronze_to_silver: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
