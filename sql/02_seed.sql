INSERT INTO cities (city_name, state, population) VALUES
('Bengaluru', 'Karnataka', 13193000),
('Pune', 'Maharashtra', 7276000),
('Mumbai', 'Maharashtra', 21673000),
('Delhi', 'Delhi', 32941000),
('Nagpur', 'Maharashtra', 3000000);

INSERT INTO aqi_thresholds (pollutant, category, min_value, max_value) VALUES
('PM2.5', 'Good', 0, 30),
('PM2.5', 'Satisfactory', 30.01, 60),
('PM2.5', 'Moderate', 60.01, 90),
('PM2.5', 'Poor', 90.01, 120),
('PM2.5', 'Very Poor', 120.01, 250),
('PM2.5', 'Severe', 250.01, 9999);

SELECT c.city_name, COUNT(s.station_id) AS stations
FROM cities c LEFT JOIN stations s ON s.city_id = c.city_id
GROUP BY c.city_name;