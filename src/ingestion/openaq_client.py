import os
import time
import logging
import requests
from dotenv import load_dotenv

load_dotenv()
BASE_URL = "https://api.openaq.org/v3"
log = logging.getLogger(__name__)


def get(endpoint, params=None, retries=5):
    headers = {"X-API-Key": os.environ["OPENAQ_API_KEY"]}
    for attempt in range(1, retries + 1):
        r = requests.get(f"{BASE_URL}/{endpoint}", headers=headers,
                         params=params, timeout=30)
        if r.status_code == 200:
            return r.json()
        if r.status_code == 429 or r.status_code >= 500:
            wait = 2 ** attempt
            log.warning("HTTP %s, retry %s/%s in %ss",
                        r.status_code, attempt, retries, wait)
            time.sleep(wait)
            continue
        r.raise_for_status()   # 401, 404 etc. turant error
    raise RuntimeError(f"Failed after {retries} retries: {endpoint}")