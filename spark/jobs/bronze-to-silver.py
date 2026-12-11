# goal: parse one bronze dataset (airports, aircrafts or flights), check it against the rules and write the good rows into silver
# executed by: spark-submit
import os
import sys
from dataclasses import dataclass
from typing import NamedTuple

from pyspark.sql import Column, DataFrame, SparkSession, Window, functions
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


## (1) ENV & CLI

@dataclass(frozen=True)
class EnvConfig:
    bronze_base_dir: str
    silver_base_dir: str
    quarantine_base_dir: str
    max_quarantine_share: float


# invalid usage of the script (i.e. missing or invalid command line argument)
class UsageError(ValueError):
    pass


# missing or invalid value in the .env file
class ConfigError(Exception):
    pass


# too many rejected rows in a batch (-> silver is not written)
class QualityError(Exception):
    pass


# validate contents from .env file
def validate_env() -> EnvConfig:
    bronze_base_dir = os.environ.get("BRONZE_BASE_DIR")
    if not bronze_base_dir:
        raise ConfigError("BRONZE_BASE_DIR not set in .env file")

    silver_base_dir = os.environ.get("SILVER_BASE_DIR")
    if not silver_base_dir:
        raise ConfigError("SILVER_BASE_DIR not set in .env file")

    quarantine_base_dir = os.environ.get("QUARANTINE_BASE_DIR")
    if not quarantine_base_dir:
        raise ConfigError("QUARANTINE_BASE_DIR not set in .env file")

    max_quarantine_share_raw = os.environ.get("MAX_QUARANTINE_SHARE")
    if not max_quarantine_share_raw:
        raise ConfigError("MAX_QUARANTINE_SHARE not set in .env file")

    try:
        max_quarantine_share = float(max_quarantine_share_raw)
    except ValueError as e:
        raise ConfigError("MAX_QUARANTINE_SHARE must be a number") from e

    if not 0 <= max_quarantine_share <= 1:
        raise ConfigError("MAX_QUARANTINE_SHARE must be between 0 and 1")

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


## (2) READ BRONZE

# read bronze parquet into a dataframe (batch)
def read_bronze(spark: SparkSession,
                bronze_path: str) -> DataFrame:
    df_bronze = spark.read.parquet(bronze_path)
    return df_bronze


## (3) USED FOR ALL DATASETS

# typed metadata columns of a message (added by every ingest script)
@dataclass(frozen=True)
class MetadataColumns:
    ingest_ts: Column
    source_file: Column
    batch_id: Column


# NamedTuple (not dataclass), so it can be unpacked with * in select
class KafkaColumns(NamedTuple):
    key: Column
    value: Column
    partition: Column
    offset: Column


# clean text
# -> perform trim
# -> empty and \N become null
def clean_text(column: str) -> Column:
    text = functions.trim(functions.col(column))
    return (
        functions.when(text.isNull() | (text == "") | (text == "\\N"), None)
        .otherwise(text)
    )


# prepare the metadata columns (ingest_ts, source_file, batch_id) for silver
def metadata_columns(alias: str) -> MetadataColumns:
    return MetadataColumns(
        ingest_ts=functions.col(f"{alias}.ingest_ts").try_cast("timestamp").alias("ingest_ts"),
        source_file=functions.col(f"{alias}.source_file").alias("source_file"),
        batch_id=clean_text(f"{alias}.batch_id").alias("batch_id")
    )


# kafka columns from bronze (key and offset for keep_newest, value for quarantine)
def kafka_columns() -> KafkaColumns:
    return KafkaColumns(
        key=functions.col("key"),
        value=functions.col("value"),
        partition=functions.col("partition"),
        offset=functions.col("offset")
    )


# parse the json text in value into a struct (every field + metadata as string), keep the kafka columns
def parse_json(df_bronze: DataFrame,
               fields: list[str],
               alias: str) -> DataFrame:
    schema = StructType([StructField(name, StringType()) for name in fields + METADATA_FIELDS])
    df_parsed = df_bronze.select(
        functions.from_json("value", schema).alias(alias),
        *kafka_columns()
    )
    return df_parsed


# rule (all datasets): message needs an ingest_ts
def is_ingest_ts_present() -> Column:
    return functions.col("ingest_ts").isNotNull()


# rule (all datasets): message needs a batch_id
def is_batch_id_present() -> Column:
    return functions.col("batch_id").isNotNull()


## (4) AIRPORTS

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


# parse the json text, keep snake_case, set the types and turn \N into null
def convert_airports_to_silver(df_bronze: DataFrame) -> DataFrame:
    df_parsed = parse_json(df_bronze,
                           BRONZE_AIRPORT_FIELDS,
                           "airport")

    metadata = metadata_columns("airport")
    df_silver = df_parsed.select(
        clean_text("airport.airport_id").try_cast("int").alias("airport_id"),
        clean_text("airport.name").alias("name"),
        clean_text("airport.city").alias("city"),
        clean_text("airport.country").alias("country"),
        clean_text("airport.iata").alias("iata"),
        clean_text("airport.icao").alias("icao"),
        clean_text("airport.latitude").try_cast("double").alias("latitude"),
        clean_text("airport.longitude").try_cast("double").alias("longitude"),
        clean_text("airport.tz_database_timezone").alias("tz_database_timezone"),
        metadata.ingest_ts,
        metadata.source_file,
        metadata.batch_id,
        *kafka_columns()
    )
    return df_silver


# rule: the airport has an id
def is_airport_id_present() -> Column:
    return functions.col("airport_id").isNotNull()


# rule: the airport has an iata code
def is_iata_present() -> Column:
    return functions.col("iata").isNotNull()


# rule: the iata code has three upper case letters, i.e. SZG
def is_iata_valid() -> Column:
    return functions.col("iata").rlike("^[A-Z]{3}$")


# rule: the airport has a time zone
def is_tz_present() -> Column:
    return functions.col("tz_database_timezone").isNotNull()


# rule: the airport has coordinates
def is_coordinates_present() -> Column:
    return functions.col("latitude").isNotNull() & functions.col("longitude").isNotNull()


# rule: the coordinates are on earth
def is_coordinates_valid() -> Column:
    return (
            functions.col("latitude").between(-90, 90)
            & functions.col("longitude").between(-180, 180)
    )


# add reject_reason: the first failing rule wins, null = good row
def validate_airports(df_silver: DataFrame) -> DataFrame:
    reject_reason = (
        functions.when(~is_ingest_ts_present(), "ingest_ts_missing")
        .when(~is_batch_id_present(), "batch_id_missing")
        .when(~is_airport_id_present(), "airport_id_missing")
        .when(~is_iata_present(), "iata_missing")
        .when(~is_iata_valid(), "iata_invalid")
        .when(~is_tz_present(), "tz_missing")
        .when(~is_coordinates_present(), "coordinates_missing")
        .when(~is_coordinates_valid(), "coordinates_out_of_range")
    )
    return df_silver.withColumn("reject_reason", reject_reason)


# write the good rows as parquet into silver, one row per iata
# if there are multiple rows with the same iata, keep the one with the lowest airport_id
def store_airports_silver(df_checked: DataFrame,
                          silver_path: str) -> None:
    window = Window.partitionBy("iata").orderBy(functions.col("airport_id").asc())
    df_prepared = (
        df_checked
        .filter(functions.col("reject_reason").isNull())
        .drop("reject_reason", "key", "value")
        .withColumn("version", functions.row_number().over(window))
        .filter(functions.col("version") == 1)
        .drop("version")
    )

    (df_prepared.write
     .format("parquet")
     .option("path", silver_path)
     .mode("overwrite")
     .save())


## (5) AIRCRAFTS

# fields that have been ingested into bronze
BRONZE_AIRCRAFT_FIELDS = [
    "record_type",
    # master-file
    "N-NUMBER",
    "MFR MDL CODE",
    "YEAR MFR",
    "TYPE ENGINE",
    "CERT ISSUE DATE",
    # acftref-file
    "CODE",
    "MFR",
    "MODEL",
    "NO-ENG",
    "NO-SEATS"
]


# normalise aircraft registration (n-number / tail number)
# -> to upper case
# -> trim
# -> N in front if missing
# -> empty becomes null
def normalise_registration(column: str) -> Column:
    registration = functions.upper(functions.trim(functions.col(column)))
    return (
        functions.when(registration.isNull() | (registration == ""), None)
        .when(registration.startswith("N"), registration)
        .otherwise(functions.concat(functions.lit("N"), registration))
    )


# parse the json text, trim the faa values, rename to snake_case and set the types
def convert_aircrafts_to_silver(df_bronze: DataFrame) -> DataFrame:
    df_parsed = parse_json(df_bronze,
                           BRONZE_AIRCRAFT_FIELDS,
                           "aircraft")

    metadata = metadata_columns("aircraft")
    df_silver = df_parsed.select(
        functions.lower(clean_text("aircraft.record_type")).alias("record_type"),
        # master fields
        normalise_registration("aircraft.`N-NUMBER`").alias("n_number"),
        clean_text("aircraft.`MFR MDL CODE`").alias("mfr_mdl_code"),
        clean_text("aircraft.`YEAR MFR`").try_cast("int").alias("year_mfr"),
        clean_text("aircraft.`TYPE ENGINE`").alias("type_engine"),
        functions.try_to_date(clean_text("aircraft.`CERT ISSUE DATE`"), "yyyyMMdd").alias("cert_issue_date"),
        # acftref fields
        clean_text("aircraft.CODE").alias("code"),
        clean_text("aircraft.MFR").alias("manufacturer"),
        clean_text("aircraft.MODEL").alias("model"),
        clean_text("aircraft.`NO-ENG`").try_cast("int").alias("no_eng"),
        clean_text("aircraft.`NO-SEATS`").try_cast("int").alias("no_seats"),
        metadata.ingest_ts,
        metadata.source_file,
        metadata.batch_id,
        *kafka_columns()
    )
    return df_silver


# rule: the record is master or acftref
def is_record_type_valid() -> Column:
    return functions.coalesce(functions.col("record_type").isin("master", "acftref"), functions.lit(False))


# rule: a master record has an n-number like N12345 (after normalising)
def is_n_number_valid() -> Column:
    return (
            (functions.col("record_type") != "master")
            | functions.coalesce(functions.col("n_number").rlike("^N[0-9A-Z]{1,5}$"), functions.lit(False))
    )


# rule: an acftref record needs to have a code (-> join key to master)
def is_acftref_code_present() -> Column:
    return (
            (functions.col("record_type") != "acftref")
            | functions.col("code").isNotNull()
    )


# add reject_reason: the first failing rule wins, null = good row
def validate_aircrafts(df_silver: DataFrame) -> DataFrame:
    reject_reason = (
        functions.when(~is_ingest_ts_present(), "ingest_ts_missing")
        .when(~is_batch_id_present(), "batch_id_missing")
        .when(~is_record_type_valid(), "record_type_unknown")
        .when(~is_n_number_valid(), "n_number_invalid")
        .when(~is_acftref_code_present(), "acftref_code_missing")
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
        functions.col("code").alias("mfr_mdl_code"),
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


## (6) FLIGHTS

# fields that have been ingested into bronze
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
    df_parsed = parse_json(df_bronze, BRONZE_FLIGHT_FIELDS, "flight")

    metadata = metadata_columns("flight")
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
        metadata.ingest_ts,
        metadata.source_file,
        metadata.batch_id,
        *kafka_columns()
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


# rule: the flight date could be read
def is_flight_date_present() -> Column:
    return functions.col("flight_date").isNotNull()


# rule: the departure time is hhmm, i.e. 0000 to 2359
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


# rule: the distance is set and positive
def is_distance_valid() -> Column:
    distance = functions.col("distance")
    return (
            distance.isNotNull()
            & (distance > 0)
    )


# rule: a flag is 0.0 or 1.0
def is_flag_valid(flag: str) -> Column:
    return (
            functions.col(flag).isNotNull()
            & functions.col(flag).isin(0.0, 1.0)
    )


# rule: the airline is set
def is_airline_present() -> Column:
    return functions.col("operating_airline").isNotNull()


# rule: the flight number could be read
def is_flight_number_present() -> Column:
    return functions.col("flight_number").isNotNull()


# rule: origin and destination are set
def is_airport_code_present() -> Column:
    return (
            functions.col("origin").isNotNull()
            & functions.col("destination").isNotNull()
    )


# rule: a delay is never negative
def is_delay_valid() -> Column:
    dep_delay = functions.col("dep_delay_minutes")
    arr_delay = functions.col("arr_delay_minutes")
    return (
            (dep_delay.isNull() | (dep_delay >= 0))
            & (arr_delay.isNull() | (arr_delay >= 0))
    )


# rule: a flight that operated (not cancelled, not diverted) has both delays
def is_delay_present_when_operated() -> Column:
    operated = (functions.col("cancelled") == 0.0) & (functions.col("diverted") == 0.0)
    return (
            ~operated
            | (functions.col("dep_delay_minutes").isNotNull() & functions.col("arr_delay_minutes").isNotNull())
    )


# rule: the origin is in silver/airports (-> its time zone is needed for utc)
def is_origin_known() -> Column:
    return functions.col("origin_tz").isNotNull()


# rule: the destination is in silver/airports
def is_destination_known() -> Column:
    return functions.col("destination_tz").isNotNull()


# add reject_reason: the first failing rule wins, null = good row
def validate_flights(df_silver: DataFrame) -> DataFrame:
    reject_reason = (
        functions.when(~is_ingest_ts_present(), "ingest_ts_missing")
        .when(~is_batch_id_present(), "batch_id_missing")
        .when(~is_flight_date_present(), "flight_date_missing")
        .when(~is_crs_dep_time_valid(), "crs_dep_time_invalid")
        .when(~is_distance_valid(), "distance_not_positive")
        .when(~(is_flag_valid("cancelled") & is_flag_valid("diverted")), "flag_not_binary")
        .when(~is_airline_present(), "airline_missing")
        .when(~is_flight_number_present(), "flight_number_missing")
        .when(~is_airport_code_present(), "airport_code_missing")
        .when(~is_delay_valid(), "delay_negative")
        .when(~is_delay_present_when_operated(), "delay_missing_operated")
        .when(~is_origin_known(), "unknown_origin_airport")
        .when(~is_destination_known(), "unknown_dest_airport")
    )
    return df_silver.withColumn("reject_reason", reject_reason)


# scheduled departure as local clock time at the origin: flight date + hhmm
def crs_dep_local() -> Column:
    crs_dep_time = functions.col("crs_dep_time")
    hour = functions.substring(crs_dep_time, 1, 2)
    minute = functions.substring(crs_dep_time, 3, 2)

    # combine flight_date + hh:mm:00 into a timestamp (local time at the origin)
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
        .drop("reject_reason", "key", "value")
        .repartition("batch_id")
    )

    (df_prepared.write
     .format("parquet")
     .option("path", silver_path)
     .partitionBy("batch_id")
     .mode("overwrite")
     .save())


## (7) QUARANTINE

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


## (8) QUALITY GATE

# share of rejected rows in one batch
@dataclass(frozen=True)
class BatchRejectionShare:
    batch_id: str
    share: float


# stop if a batch has more than max_share rejected rows (silver is not written)
def check_rejcection_share(df_checked: DataFrame,
                           max_share: float) -> list[BatchRejectionShare]:
    # share of rejected rows per batch_id
    rows = (
        df_checked
        .groupBy("batch_id")
        .agg(functions.avg(functions.col("reject_reason").isNotNull().cast("double")).alias("share"))
        .collect()
    )
    shares = [BatchRejectionShare(batch_id=row["batch_id"], share=row["share"]) for row in rows]

    too_many = []
    for batch in shares:
        if batch.share > max_share:
            too_many.append(f"batch {batch.batch_id} has {batch.share:.2%} rejected rows")

    if len(too_many) > 0:
        raise QualityError(f"{', '.join(too_many)} (limit {max_share:.2%}), silver not written")

    return shares


## (9) KEEP NEWEST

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


def main() -> int:
    try:
        env = validate_env()
        dataset = read_dataset_from_cli()

        bronze_path = f"{env.bronze_base_dir}/{dataset}"
        silver_path = f"{env.silver_base_dir}/{dataset}"
        quarantine_path = f"{env.quarantine_base_dir}/{dataset}"

        spark = SparkSession.builder.appName(f"bronze_to_silver_{dataset}").getOrCreate()

        df_bronze = read_bronze(spark, bronze_path)

        # parse, then check the rules (dataset is already checked by read_dataset_from_cli)
        if dataset == "airports":
            df_parsed = convert_airports_to_silver(df_bronze)
            df_newest = keep_newest(df_parsed)
            df_checked = validate_airports(df_newest)
        elif dataset == "aircrafts":
            df_parsed = convert_aircrafts_to_silver(df_bronze)
            df_newest = keep_newest(df_parsed)
            df_checked = validate_aircrafts(df_newest)
        elif dataset == "flights":
            df_airports = spark.read.parquet(f"{env.silver_base_dir}/airports")
            df_parsed = convert_flights_to_silver(df_bronze)
            df_newest = keep_newest(df_parsed)
            df_checked = validate_flights(add_time_zones(df_newest, df_airports))
        else:
            raise UsageError(f"unknown dataset '{dataset}'! {'|'.join(DATASETS)}")

        df_checked = df_checked.cache()

        # write the rejected rows first
        store_quarantine(df_checked, quarantine_path)

        # quality gate (flights only): too many rejected rows in a month stops the run before silver
        if dataset == "flights":
            shares = check_rejcection_share(df_checked, env.max_quarantine_share)
            shares_text = ", ".join(f"{batch.batch_id} {batch.share:.2%}" for batch in shares)
            print(f"bronze_to_silver: {dataset}: rejected share per batch {shares_text}")

        if dataset == "airports":
            store_airports_silver(df_checked, silver_path)
        elif dataset == "aircrafts":
            store_aircrafts_silver(df_checked, silver_path)
        elif dataset == "flights":
            store_flights_silver(df_checked, silver_path)

        # number of rows per reject_reason (None = good rows)
        rows = df_checked.groupBy("reject_reason").count().collect()
        counts = {row["reject_reason"]: row["count"] for row in rows}

        bronze_rows = df_bronze.count()
        # count what was really written
        silver_rows = spark.read.parquet(silver_path).count()
        rejected = {reason: num for reason, num in counts.items() if reason is not None}
        quarantine_rows = sum(rejected.values())
        spark.stop()

        print(f"bronze_to_silver: {dataset}: {bronze_rows} bronze rows, {silver_rows} written to {silver_path}, "
              f"{quarantine_rows} written to {quarantine_path} {rejected}")

        return os.EX_OK

    except UsageError as e:
        print(f"usage error: {e}")
        return os.EX_USAGE

    except ConfigError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except QualityError as e:
        print(f"quality gate failed: {e}")
        return os.EX_DATAERR

    except Exception as e:
        print(f"error running bronze_to_silver: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
