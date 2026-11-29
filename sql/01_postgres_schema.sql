-- 01, 02, 03: -- Run in PostgreSQL
-- 04, 05, 06: -- Run in Amazon Athena
-- 07, 08: -- Run in a Snowflake worksheet
CREATE TABLE cities (
    city_id     SERIAL PRIMARY KEY,
    city_name   VARCHAR(100) NOT NULL UNIQUE,
    state       VARCHAR(100) NOT NULL,
    population  INTEGER
);

CREATE TABLE stations (
    station_id    SERIAL PRIMARY KEY,
    station_name  VARCHAR(200) NOT NULL,
    city_id       INTEGER NOT NULL REFERENCES cities(city_id),
    latitude      NUMERIC(9,6),
    longitude     NUMERIC(9,6),
    installed_on  DATE,
    is_active     BOOLEAN DEFAULT TRUE
);

CREATE TABLE aqi_thresholds (
    threshold_id  SERIAL PRIMARY KEY,
    pollutant     VARCHAR(20) NOT NULL,
    category      VARCHAR(30) NOT NULL,
    min_value     NUMERIC(8,2) NOT NULL,
    max_value     NUMERIC(8,2) NOT NULL
);