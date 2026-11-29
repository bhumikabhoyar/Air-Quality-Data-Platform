import os
import json
import time
import logging
from pathlib import Path
from datetime import datetime, timedelta, timezone

import psycopg2
from dotenv import load_dotenv

from openaq_client import get

load_dotenv()
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("load_stations")

CITIES = {
    "Bengaluru": (12.9716, 77.5946),
    "Pune": (18.5204, 73.8567),
    "Mumbai": (19.0760, 72.8777),
    "Delhi": (28.6139, 77.2090),
    "Nagpur": (21.1458, 79.0882),
}
KEEP = {"pm25", "pm10", "no2", "so2", "co", "o3"}
RAW_DIR = Path("data/raw")


def fetch_locations(lat, lon):
    results, page = [], 1
    while True:
        data = get("locations", {"coordinates": f"{lat},{lon}",
                                 "radius": 25000, "limit": 100, "page": page})
        batch = data["results"]
        results.extend(batch)
        if len(batch) < 100:
            break
        page += 1
        time.sleep(1)
    return results

def is_recent(loc, days=30):
    last = (loc.get("datetimeLast") or {}).get("utc")
    if not last:
        return False
    last_dt = datetime.fromisoformat(last.replace("Z", "+00:00"))
    return last_dt > datetime.now(timezone.utc) - timedelta(days=days)

def main():
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    conn = psycopg2.connect(host=os.environ["PG_HOST"], dbname=os.environ["PG_DB"],
                            user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])
    cur = conn.cursor()

    for city, (lat, lon) in CITIES.items():
        locations = fetch_locations(lat, lon)
        # raw layer: API ka reply bina chhede save
        (RAW_DIR / f"locations_{city}.json").write_text(json.dumps(locations))
        total = len(locations)
        locations = [l for l in locations if is_recent(l)]
        log.info("%s: %s of %s stations are active", city, len(locations), total)

        cur.execute("SELECT city_id FROM cities WHERE city_name = %s", (city,))
        city_id = cur.fetchone()[0]

        n_sensors = 0
        for loc in locations:
            cur.execute("""
                INSERT INTO stations (station_name, city_id, latitude, longitude, openaq_location_id)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (openaq_location_id) DO UPDATE
                SET station_name = EXCLUDED.station_name,
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude
                RETURNING station_id
            """, (loc["name"], city_id,
                  loc["coordinates"]["latitude"], loc["coordinates"]["longitude"],
                  loc["id"]))
            station_id = cur.fetchone()[0]

            for s in loc.get("sensors", []):
                if s["parameter"]["name"] in KEEP:
                    cur.execute("""
                        INSERT INTO sensors (sensor_id, station_id, parameter, unit)
                        VALUES (%s, %s, %s, %s)
                        ON CONFLICT (sensor_id) DO NOTHING
                    """, (s["id"], station_id, s["parameter"]["name"],
                          s["parameter"]["units"]))
                    n_sensors += 1
        conn.commit()
        log.info("%s: %s stations, %s sensors", city, len(locations), n_sensors)
        time.sleep(1)

    cur.close()
    conn.close()


if __name__ == "__main__":
    main()