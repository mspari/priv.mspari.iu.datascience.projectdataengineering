# goal: build one gold version (YYYY-Qn) from silver: all flights up to the end of the quarter (full snapshot,
#       clickhouse serves one version at a time)
# executed by: spark-submit
import os
import re
import sys
from dataclasses import dataclass
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession, functions

# a flight is considered delayed if it arrives 15 minutes late or more
DELAY_THRESHOLD_MINUTES = 15

# the features of month M are built based on the history of the three months before
HISTORY_MONTHS = 3

# the history is built per entity: entity type -> its column in the flights
ENTITIES = {
    "origin": "origin",
    "airline": "operating_airline",
    "route": "route"
}

# the history values per entity
FEATURE_VALUES = [
    "flights",
    "avg_dep_delay",
    "avg_arr_delay",
    "cancel_rate"
]


## (1) ENV & CLI

@dataclass(frozen=True)
class EnvConfig:
    silver_base_dir: str
    gold_base_dir: str


# invalid usage of the script (i.e. missing or invalid command line argument)
class UsageError(ValueError):
    pass


# missing or invalid value in the .env file
class ConfigError(Exception):
    pass


# a month of the quarter is not in silver yet (-> gold is not written)
class MissingMonthError(Exception):
    pass


# validate contents from .env file
def validate_env() -> EnvConfig:
    silver_base_dir = os.environ.get("SILVER_BASE_DIR")
    if not silver_base_dir:
        raise ConfigError("SILVER_BASE_DIR not set in .env file")

    gold_base_dir = os.environ.get("GOLD_BASE_DIR")
    if not gold_base_dir:
        raise ConfigError("GOLD_BASE_DIR not set in .env file")

    return EnvConfig(
        silver_base_dir=silver_base_dir,
        gold_base_dir=gold_base_dir
    )


# read the year and quarter from command line (i.e. 2024-Q3)
def read_year_quarter_from_cli() -> str:
    usage = "usage: silver-to-gold.py YYYY-Qn"

    if len(sys.argv) != 2:
        raise UsageError(f"invalid number of arguments! {usage}")

    year_quarter = sys.argv[1]
    if not re.fullmatch(r"\d{4}-Q[1-4]", year_quarter):
        raise UsageError(f"invalid year and quarter '{year_quarter}'! {usage}")

    return year_quarter


## (2) MONTHS

# first day of the month n months later
def add_months(month: date,
               n: int) -> date:
    year = month.year
    month_number = month.month + n

    if month_number > 12:
        month_number -= 12
        year += 1
    if month_number < 1:
        month_number += 12
        year -= 1

    return date(year, month_number, 1)


# the three months of a quarter, i.e. 2024-Q3 -> 2024-07-01, 2024-08-01, 2024-09-01
def get_months_for_quarter(year_quarter: str) -> list[date]:
    year = int(year_quarter[:4])
    quarter = int(year_quarter[-1])
    first_month = date(year, 3 * quarter - 2, 1)
    return [add_months(first_month, n) for n in range(3)]


# the months that are in silver (first day of each month), oldest first
def find_months(df_flights: DataFrame) -> list[date]:
    rows = (
        df_flights
        .select("flight_month")
        .distinct()
        .orderBy("flight_month")
        .collect()
    )
    months = [row["flight_month"] for row in rows]
    return months


# rule: every month of the quarter is in silver, otherwise the version would be incomplete
def check_quarter_complete(year_quarter: str,
                           months_in_silver: list[date]) -> None:
    missing = []
    for month in get_months_for_quarter(year_quarter):
        if month not in months_in_silver:
            missing.append(month.strftime("%Y-%m"))

    if len(missing) > 0:
        missing_text = ", ".join(missing)
        raise MissingMonthError(f"{year_quarter} needs {missing_text}, not in silver/flights yet")


## (3) READ SILVER

# all silver flights up to the last month of the quarter, plus the month (first day) and the route
def read_flights(spark: SparkSession,
                 silver_base_dir: str,
                 last_month: date) -> DataFrame:
    df_flights = (
        spark.read.parquet(f"{silver_base_dir}/flights")
        .withColumn("flight_month", functions.trunc("flight_date", "month"))
        .filter(functions.col("flight_month") <= last_month)
        .withColumn("route", functions.concat_ws("->", "origin", "destination"))
    )
    return df_flights


# a flight operated: not cancelled and not diverted (used by the features and the training table)
def is_operated() -> Column:
    return ~functions.col("cancelled") & ~functions.col("diverted")


## (4) MONTH CALENDAR

# history_months of month M = how many of the months M-3 ... M-1 are in silver
def count_history_months(month: date,
                         months_in_silver: list[date]) -> int:
    count = 0
    for n in range(1, HISTORY_MONTHS + 1):
        if add_months(month, -n) in months_in_silver:
            count += 1
    return count


# one row per feature month: every silver month plus the month after the last one
def build_month_calendar(spark: SparkSession,
                         months_in_silver: list[date]) -> DataFrame:
    feature_months = months_in_silver + [add_months(months_in_silver[-1], 1)]
    rows = []
    for month in feature_months:
        rows.append(functions.struct(
            functions.lit(month).alias("feature_month"),
            functions.lit(count_history_months(month, months_in_silver)).alias("history_months")
        ))
    df_calendar = spark.range(1).select(functions.inline(functions.array(*rows)))
    return df_calendar


## (5) HISTORY FEATURES

# a value only for operated flights
def operated_only(column: str) -> Column:
    return functions.when(is_operated(), functions.col(column))


# sums and counts per entity and month, cancelled and diverted flights included
def aggregate_per_month(df_flights: DataFrame) -> DataFrame:
    entities = []
    for entity_type, column in ENTITIES.items():
        entities.append(functions.struct(
            functions.lit(entity_type).alias("entity_type"),
            functions.col(column).alias("entity_key")
        ))
    df_exploded = df_flights.select(
        "flight_month",
        "cancelled",
        "diverted",
        "dep_delay_minutes",
        "arr_delay_minutes",
        functions.explode(functions.array(*entities)).alias("entity")
    )

    df_monthly = df_exploded.groupBy("entity.entity_type", "entity.entity_key", "flight_month").agg(
        functions.count(functions.lit(1)).alias("flights"),
        functions.sum(functions.col("cancelled").cast("int")).alias("cancelled"),
        functions.sum(operated_only("dep_delay_minutes")).alias("dep_delay_sum"),
        functions.count(operated_only("dep_delay_minutes")).alias("dep_delay_count"),
        functions.sum(operated_only("arr_delay_minutes")).alias("arr_delay_sum"),
        functions.count(operated_only("arr_delay_minutes")).alias("arr_delay_count")
    )
    return df_monthly


# the shifted window: the sums of month M count for M+1, M+2 and M+3, never for M itself
def shift_to_feature_months(df_monthly: DataFrame) -> DataFrame:
    offsets = []
    for n in range(1, HISTORY_MONTHS + 1):
        offsets.append(functions.lit(n))
    df_shifted = (
        df_monthly
        .withColumn("offset", functions.explode(functions.array(*offsets)))
        .withColumn("feature_month", functions.add_months("flight_month", functions.col("offset")))
    )
    return df_shifted


# one row per entity and feature month; fewer than 3 months of history: values null (warm-up)
def build_features(df_monthly: DataFrame,
                   df_calendar: DataFrame,
                   year_quarter: str) -> DataFrame:
    df_summed = shift_to_feature_months(df_monthly).groupBy("entity_type", "entity_key", "feature_month").agg(
        functions.sum("flights").alias("flights"),
        functions.sum("cancelled").alias("cancelled"),
        functions.sum("dep_delay_sum").alias("dep_delay_sum"),
        functions.sum("dep_delay_count").alias("dep_delay_count"),
        functions.sum("arr_delay_sum").alias("arr_delay_sum"),
        functions.sum("arr_delay_count").alias("arr_delay_count")
    )

    # average over three months = sum of the sums / sum of the counts (not the average of three averages)
    full_history = functions.col("history_months") >= HISTORY_MONTHS
    df_features = df_summed.join(functions.broadcast(df_calendar), on="feature_month", how="inner").select(
        "entity_type",
        "entity_key",
        "feature_month",
        "history_months",
        functions.when(full_history, functions.col("flights")).alias("flights"),
        functions.when(full_history, functions.try_divide("dep_delay_sum", "dep_delay_count")).alias("avg_dep_delay"),
        functions.when(full_history, functions.try_divide("arr_delay_sum", "arr_delay_count")).alias("avg_arr_delay"),
        functions.when(full_history, functions.try_divide("cancelled", "flights")).alias("cancel_rate"),
        functions.lit(year_quarter).alias("gold_version")
    )
    return df_features


# the features of one entity type, renamed to hist_<entity>_<value>, ready to join to the flights
def entity_features(df_features: DataFrame,
                    entity_type: str) -> DataFrame:
    columns = [
        functions.col("entity_key").alias(ENTITIES[entity_type]),
        functions.col("feature_month").alias("flight_month")
    ]
    for value in FEATURE_VALUES:
        columns.append(functions.col(value).alias(f"hist_{entity_type}_{value}"))

    return df_features.filter(functions.col("entity_type") == entity_type).select(*columns)


## (6) TRAINING TABLE

# only the aircraft that appear in the flights
def aircrafts_used(df_aircrafts: DataFrame,
                   df_operated: DataFrame) -> DataFrame:
    # tail numbers that were flown
    df_tails = df_operated.select("tail_number").distinct()

    # rename the aircraft columns so they fit the flights
    df_renamed = (
        df_aircrafts
        .withColumnRenamed("n_number", "tail_number")
        .withColumnRenamed("manufacturer", "aircraft_manufacturer")
        .withColumnRenamed("model", "aircraft_model")
        .withColumnRenamed("no_seats", "aircraft_seats")
        .withColumnRenamed("no_eng", "aircraft_engines")
        .withColumnRenamed("type_engine", "aircraft_engine_type")
        .withColumn("aircraft_matched", functions.lit(True))
    )

    df_used = df_renamed.join(df_tails, on="tail_number", how="inner").select(
        "tail_number",
        "aircraft_matched",
        "year_mfr",
        "aircraft_manufacturer",
        "aircraft_model",
        "aircraft_seats",
        "aircraft_engines",
        "aircraft_engine_type"
    )
    return df_used


# one row per operated flight up to the end of the quarter (all quarters, not only the last one)
def build_training_table(df_operated: DataFrame,
                         df_aircrafts: DataFrame,
                         df_airports: DataFrame,
                         df_calendar: DataFrame,
                         df_features: DataFrame,
                         year_quarter: str) -> DataFrame:
    # add aircraft and airports to the flights
    df_origin = df_airports.select(
        functions.col("iata").alias("origin"),
        functions.col("latitude").alias("origin_latitude"),
        functions.col("longitude").alias("origin_longitude")
    )
    df_destination = df_airports.select(
        functions.col("iata").alias("destination"),
        functions.col("latitude").alias("destination_latitude"),
        functions.col("longitude").alias("destination_longitude")
    )
    df_joined = (
        df_operated
        .join(functions.broadcast(df_aircrafts), on="tail_number", how="left")
        .join(functions.broadcast(df_origin), on="origin", how="left")
        .join(functions.broadcast(df_destination), on="destination", how="left")
        .join(functions.broadcast(df_calendar.withColumnRenamed("feature_month", "flight_month")), on="flight_month",
              how="left")
    )

    # history of origin, airline and route for the flight's own month (= the sums of the 3 months before)
    full_history = functions.col("history_months") >= HISTORY_MONTHS
    for entity_type, column in ENTITIES.items():
        df_joined = df_joined.join(functions.broadcast(entity_features(df_features, entity_type)),
                                   on=[column, "flight_month"], how="left")
        # 3 months of history but no flight of this entity in them: 0 flights, the averages stay null
        df_joined = df_joined.withColumn(f"hist_{entity_type}_flights",
                                         functions.when(full_history,
                                                        functions.coalesce(f"hist_{entity_type}_flights",
                                                                           functions.lit(0))))

    # the names of the history columns, i.e. hist_origin_flights, hist_origin_avg_dep_delay, ...
    hist_columns = []
    for entity_type in ENTITIES:
        for value in FEATURE_VALUES:
            hist_columns.append(f"hist_{entity_type}_{value}")

    # pick and name the columns of the training table
    df_training = df_joined.select(
        # same fields as the kafka key
        functions.concat_ws("_", functions.date_format("flight_date", "yyyy-MM-dd"), "operating_airline",
                            functions.col("flight_number").cast("string"), "origin").alias("flight_id"),
        "flight_date",
        functions.year("flight_date").alias("year"),
        functions.month("flight_date").alias("month"),
        functions.quarter("flight_date").alias("quarter"),
        "crs_dep_utc",
        functions.hour("crs_dep_local").alias("dep_hour_local"),
        (functions.weekday("flight_date") + 1).alias("day_of_week"),
        "operating_airline",
        "flight_number",
        "origin",
        "destination",
        "route",
        "distance",
        "origin_latitude",
        "origin_longitude",
        "destination_latitude",
        "destination_longitude",
        functions.coalesce("tail_number", functions.lit("")).alias("tail_number"),
        functions.coalesce("aircraft_matched", functions.lit(False)).alias("aircraft_matched"),
        (functions.year("flight_date") - functions.col("year_mfr")).alias("aircraft_age_years"),
        functions.coalesce("aircraft_manufacturer", functions.lit("")).alias("aircraft_manufacturer"),
        functions.coalesce("aircraft_model", functions.lit("")).alias("aircraft_model"),
        "aircraft_seats",
        "aircraft_engines",
        functions.coalesce("aircraft_engine_type", functions.lit("")).alias("aircraft_engine_type"),
        *hist_columns,
        "history_months",
        "arr_delay_minutes",
        (functions.col("arr_delay_minutes") >= DELAY_THRESHOLD_MINUTES).cast("int").alias("delayed"),
        functions.lit(year_quarter).alias("gold_version")
    )
    return df_training


## (7) STORE GOLD

# (over-)write a gold table as parquet
def store_gold(df_gold: DataFrame,
               gold_path: str) -> None:
    (df_gold.write
     .format("parquet")
     .option("path", gold_path)
     .mode("overwrite")
     .save())


def main() -> int:
    try:
        env = validate_env()
        year_quarter = read_year_quarter_from_cli()

        training_path = f"{env.gold_base_dir}/training/year_quarter={year_quarter}"
        features_path = f"{env.gold_base_dir}/features/year_quarter={year_quarter}"

        spark = SparkSession.builder.appName(f"silver_to_gold_{year_quarter}").getOrCreate()

        # all months up to the end of the quarter, the quarter itself must be complete
        last_month = get_months_for_quarter(year_quarter)[-1]
        df_flights = read_flights(spark, env.silver_base_dir, last_month)
        df_airports = spark.read.parquet(f"{env.silver_base_dir}/airports")
        df_aircrafts = spark.read.parquet(f"{env.silver_base_dir}/aircrafts")

        months_in_silver = find_months(df_flights)
        check_quarter_complete(year_quarter, months_in_silver)

        # features: monthly sums, shifted to the next three months
        df_calendar = build_month_calendar(spark, months_in_silver)
        df_monthly = aggregate_per_month(df_flights)
        store_gold(build_features(df_monthly,
                                  df_calendar,
                                  year_quarter), features_path)

        # training table: operated flights + airports + aircraft + features + label
        df_operated = df_flights.filter(is_operated())
        df_features = spark.read.parquet(features_path)
        df_training = build_training_table(df_operated,
                                           aircrafts_used(df_aircrafts, df_operated),
                                           df_airports,
                                           df_calendar,
                                           df_features,
                                           year_quarter)
        store_gold(df_training, training_path)

        # count what was really written
        written = (
            spark.read.parquet(training_path)
            .agg(
                functions.count(functions.lit(1)).alias("rows"),
                functions.count_if(functions.col("tail_number") != "").alias("with_tail"),
                functions.count_if(functions.col("aircraft_matched")).alias("matched"),
                functions.coalesce(functions.avg("delayed"), functions.lit(0.0)).alias("delayed_rate"),
                functions.count_if(functions.col("history_months") < HISTORY_MONTHS).alias("warm_up_rows")
            )
            .first()
        )
        features_rows = df_features.count()
        spark.stop()

        # match rate: of the flights with a tail number, the share that found its aircraft
        match_rate = written["matched"] / written["with_tail"] if written["with_tail"] > 0 else 0.0

        print(f"silver_to_gold: {year_quarter}: months {months_in_silver[0]:%Y-%m}..{months_in_silver[-1]:%Y-%m}, "
              f"{written['rows']} written to {training_path}, {features_rows} written to {features_path}, "
              f"delayed rate {written['delayed_rate']:.2%}, {written['warm_up_rows']} rows in warm-up, "
              f"aircraft match rate {match_rate:.2%} ({written['matched']} of {written['with_tail']})")

        return os.EX_OK

    except UsageError as e:
        print(f"usage error: {e}")
        return os.EX_USAGE

    except ConfigError as e:
        print(f"invalid .env file: {e}")
        return os.EX_CONFIG

    except MissingMonthError as e:
        print(f"missing month: {e}")
        return os.EX_DATAERR

    except Exception as e:
        print(f"error running silver_to_gold: {e}")
        return os.EX_SOFTWARE


if __name__ == "__main__":
    result = main()
    sys.exit(result)
