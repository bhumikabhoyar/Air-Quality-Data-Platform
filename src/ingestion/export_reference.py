import csv
import io
import os
import logging

import boto3
import psycopg2
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("export_reference")

BUCKET = os.environ["S3_BUCKET"]
TABLES = {
    "cities": "SELECT city_id, city_name, state, population FROM cities ORDER BY city_id",
    "stations": """SELECT station_id, station_name, city_id, latitude, longitude,
                          installed_on, is_active, openaq_location_id
                   FROM stations ORDER BY station_id""",
    "sensors": "SELECT sensor_id, station_id, parameter, unit FROM sensors ORDER BY sensor_id",
    "aqi_thresholds": """SELECT threshold_id, pollutant, category, min_value, max_value
                         FROM aqi_thresholds ORDER BY threshold_id""",
}


def main():
    conn = psycopg2.connect(host=os.environ["PG_HOST"], dbname=os.environ["PG_DB"],
                            user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])
    s3 = boto3.client("s3")
    cur = conn.cursor()
    for name, sql in TABLES.items():
        cur.execute(sql)
        buf = io.StringIO()
        writer = csv.writer(buf)
        writer.writerow([d[0] for d in cur.description])
        rows = cur.fetchall()
        writer.writerows(rows)
        key = f"curated/reference/{name}/{name}.csv"
        s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue().encode("utf-8"))
        log.info("%s: %s rows -> s3://%s/%s", name, len(rows), BUCKET, key)
    cur.close()
    conn.close()


if __name__ == "__main__":
    main()