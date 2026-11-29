ALTER TABLE stations ADD COLUMN openaq_location_id INTEGER UNIQUE;

CREATE TABLE sensors (
    sensor_id   INTEGER PRIMARY KEY,   -- OpenAQ ka sensor id
    station_id  INTEGER NOT NULL REFERENCES stations(station_id),
    parameter   VARCHAR(20) NOT NULL,  -- pm25, pm10, no2 ...
    unit        VARCHAR(20)
);