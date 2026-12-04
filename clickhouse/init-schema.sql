CREATE DATABASE IF NOT EXISTS machinelearning;

CREATE TABLE IF NOT EXISTS machinelearning.training
(
    flight_id                  String,
    flight_date                Date,
    year                       UInt16,
    month                      UInt8,
    quarter                    UInt8,
    crs_dep_utc                DateTime('UTC'),
    dep_hour_local             UInt8,
    day_of_week                UInt8,
    operating_airline          String,
    flight_number              UInt16,
    origin                     String,
    origin_latitude            Float64,
    origin_longitude           Float64,
    destination                String,
    destination_latitude       Float64,
    destination_longitude      Float64,
    route                      String,
    distance                   Float64,
    tail_number                String,
    aircraft_matched           Bool,
    aircraft_age_years         Nullable(Int16),
    aircraft_manufacturer      String,
    aircraft_model             String,
    aircraft_seats             Nullable(UInt16),
    aircraft_engines           Nullable(UInt8),
    aircraft_engine_type       String,
    hist_origin_flights        Nullable(UInt32),
    hist_origin_avg_dep_delay  Nullable(Float64),
    hist_origin_avg_arr_delay  Nullable(Float64),
    hist_origin_cancel_rate    Nullable(Float64),
    hist_airline_flights       Nullable(UInt32),
    hist_airline_avg_dep_delay Nullable(Float64),
    hist_airline_avg_arr_delay Nullable(Float64),
    hist_airline_cancel_rate   Nullable(Float64),
    hist_route_flights         Nullable(UInt32),
    hist_route_avg_dep_delay   Nullable(Float64),
    hist_route_avg_arr_delay   Nullable(Float64),
    hist_route_cancel_rate     Nullable(Float64),
    history_months             UInt8,
    arr_delay_minutes          Float64,
    delayed                    UInt8,
    gold_version               String
)
    ENGINE = MergeTree
        ORDER BY (flight_date, flight_id);

CREATE TABLE IF NOT EXISTS machinelearning.features
(
    entity_type    String,
    entity_key     String,
    feature_month  Date,
    history_months UInt8,
    flights        Nullable(UInt32),
    avg_dep_delay  Nullable(Float64),
    avg_arr_delay  Nullable(Float64),
    cancel_rate    Nullable(Float64),
    gold_version   String
)
    ENGINE = MergeTree
        ORDER BY (entity_type, entity_key, feature_month);