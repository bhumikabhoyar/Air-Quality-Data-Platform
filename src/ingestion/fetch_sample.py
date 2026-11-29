"""Download a small sample of hourly OpenAQ data to one local JSON Lines file.

Used to run the same PySpark transformation on Databricks without any AWS setup.
Each line is one sensor-month API response, same shape as the S3 raw files.

Run from src/ingestion:
    python fetch_sample.py --city Nagpur --months 3
"""
import argparse
import json
import logging
import time
from pathlib import Path

from load_measurements import SLEEP, fetch_month, get_sensors, month_ranges

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("fetch_sample")

ap = argparse.ArgumentParser()
ap.add_argument("--city", default="Nagpur")
ap.add_argument("--months", type=int, default=3)
args = ap.parse_args()

out_dir = Path("data/sample")
out_dir.mkdir(parents=True, exist_ok=True)
out_file = out_dir / f"{args.city.lower()}_hours.jsonl"

sensors = get_sensors(args.city)
months = month_ranges(args.months)
log.info("%s sensors x %s months = %s requests",
         len(sensors), len(months), len(sensors) * len(months))

written = 0
with out_file.open("w", encoding="utf-8") as f:
    for sensor_id, param, city in sensors:
        for start, end in months:
            results = fetch_month(sensor_id, start, end)
            record = {"sensor_id": sensor_id, "parameter": param,
                      "city": city, "month": f"{start:%Y-%m}",
                      "results": results}
            f.write(json.dumps(record) + "\n")
            written += 1
            time.sleep(SLEEP)

size_mb = out_file.stat().st_size / 1_000_000
log.info("Wrote %s records to %s (%.1f MB)", written, out_file, size_mb)