SELECT city, parameter, count(*) AS files
FROM air_quality.raw_hours
GROUP BY 1, 2
ORDER BY 1, 2;

SELECT r.period.datetimefrom.local AS hour_local,
       r.value,
       r.coverage.percentcomplete AS pct_complete
FROM air_quality.raw_hours
CROSS JOIN UNNEST(results) AS t(r)
WHERE city = 'Nagpur' AND parameter = 'pm25'
  AND month = '2026-10' AND sensor_id = 12238213
ORDER BY hour_local
LIMIT 10;

SELECT city, month,
       round(avg(r.value), 1) AS avg_pm25,
       count(*) AS readings
FROM air_quality.raw_hours
CROSS JOIN UNNEST(results) AS t(r)
WHERE parameter = 'pm25' AND r.value >= 0
GROUP BY 1, 2
ORDER BY 1, 2;

SELECT sensor_id,
       r.period.datetimefrom.local AS hour_local,
       r.value
FROM air_quality.raw_hours
CROSS JOIN UNNEST(results) AS t(r)
WHERE city = 'Mumbai' AND parameter = 'pm25' AND month = '2026-05'
ORDER BY r.value DESC
LIMIT 15;

SELECT parameter,
       count(*) AS total_rows,
       count_if(r.value < 0) AS negatives,
       count_if(r.value > 1000) AS over_1000,
       count_if(r.value IS NULL) AS nulls,
       max(r.value) AS max_value
FROM air_quality.raw_hours
CROSS JOIN UNNEST(results) AS t(r)
GROUP BY 1
ORDER BY 1;

SELECT parameter, r.value, count(*) AS n
FROM air_quality.raw_hours
CROSS JOIN UNNEST(results) AS t(r)
WHERE parameter = 'no2' AND r.value >= 900
GROUP BY 1, 2
ORDER BY n DESC
LIMIT 10;