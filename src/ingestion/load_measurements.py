import os
import json
import time
import logging
import argparse
from datetime import datetime, timezone

import boto3
import psycopg2
import requests
from botocore.exceptions import ClientError
from dotenv import load_dotenv

from openaq_client import get

load_dotenv()
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("load_measurements")

BUCKET = os.environ["S3_BUCKET"]
PARAMS = ("pm25", "pm10", "no2")
SLEEP = 1.5  # seconds between requests (rate limit se bachne ke liye)

SENSOR_SQL = """
SELECT DISTINCT ON (s.station_id, se.parameter)
       se.sensor_id, se.parameter, c.city_name
FROM sensors se
JOIN stations s ON s.station_id = se.station_id
JOIN cities c ON c.city_id = s.city_id
WHERE se.parameter IN %s {city_filter}
ORDER BY s.station_id, se.parameter, se.sensor_id
"""


def month_ranges(n):
    """Pichle n poore mahine, purane se naye."""
    now = datetime.now(timezone.utc)
    y, m = now.year, now.month
    out = []
    for _ in range(n):
        m -= 1
        if m == 0:
            y, m = y - 1, 12
        start = datetime(y, m, 1, tzinfo=timezone.utc)
        end = datetime(y + (m == 12), (m % 12) + 1, 1, tzinfo=timezone.utc)
        out.append((start, end))
    return out[::-1]


def get_sensors(city=None):
    conn = psycopg2.connect(host=os.environ["PG_HOST"], dbname=os.environ["PG_DB"],
                            user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])
    cur = conn.cursor()
    if city:
        cur.execute(SENSOR_SQL.format(city_filter="AND c.city_name = %s"),
                    (PARAMS, city))
    else:
        cur.execute(SENSOR_SQL.format(city_filter=""), (PARAMS,))
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows


def exists(s3, key):
    try:
        s3.head_object(Bucket=BUCKET, Key=key)
        return True
    except ClientError as e:
        if e.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def fetch_month(sensor_id, start, end):
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    out, page = [], 1
    while True:
        data = get(f"sensors/{sensor_id}/hours",
                   {"datetime_from": start.strftime(fmt),
                    "datetime_to": end.strftime(fmt),
                    "limit": 1000, "page": page})
        batch = data["results"]
        out.extend(batch)
        if len(batch) < 1000:
            return out
        page += 1
        time.sleep(SLEEP)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--city", default=None)
    ap.add_argument("--months", type=int, default=6)
    args = ap.parse_args()

    s3 = boto3.client("s3")
    sensors = get_sensors(args.city)
    months = month_ranges(args.months)
    total = len(sensors) * len(months)
    log.info("%s sensors x %s months = %s requests", len(sensors), len(months), total)

    done = skipped = failed = 0
    for sensor_id, param, city in sensors:
        for start, end in months:
            key = (f"raw/openaq/hours/city={city}/parameter={param}/"
                   f"month={start:%Y-%m}/sensor_{sensor_id}.json")
            if exists(s3, key):
                skipped += 1
                continue
            try:
                results = fetch_month(sensor_id, start, end)
            except requests.HTTPError as e:
                log.error("sensor %s %s: %s", sensor_id, start.date(), e)
                failed += 1
                continue
            except RuntimeError:
                log.error("Rate limit lag gayi. Thodi der baad dobara chalao, resume ho jayega.")
                log.info("done=%s skipped=%s failed=%s", done, skipped, failed)
                return
            body = json.dumps({"sensor_id": sensor_id, "parameter": param,
                               "city": city, "month": f"{start:%Y-%m}",
                               "results": results})
            s3.put_object(Bucket=BUCKET, Key=key, Body=body.encode("utf-8"))
            done += 1
            if done % 25 == 0:
                log.info("progress: done=%s skipped=%s failed=%s of %s",
                         done, skipped, failed, total)
            time.sleep(SLEEP)

    log.info("FINISHED done=%s skipped=%s failed=%s", done, skipped, failed)


if __name__ == "__main__":
    main()