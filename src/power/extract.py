"""Download API responses to the landing zone.

One gzip JSON file per endpoint, country and period:
    landing/price/de/2024-01-01_2024-12-31.json.gz

Backfills skip files that already exist, so an interrupted run resumes where it stopped. Daily runs
overwrite their own window, so a retry never creates a second copy.
"""
import gzip
import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

import requests

from .config import API, COUNTRIES, ENDPOINTS, LANDING, LOOKBACK_DAYS, SECONDS_BETWEEN_CALLS

log = logging.getLogger(__name__)
REQUIRED = {"schema_version", "endpoint", "interval_minutes", "unit", "generated_at", "series", "data"}


class SchemaChanged(ValueError):
    """The API answered, but not in the shape this pipeline was built for."""


def validate(body: dict, endpoint: str) -> None:
    missing = REQUIRED - body.keys()
    if missing:
        raise SchemaChanged(f"{endpoint}: missing fields {sorted(missing)}")
    if body["endpoint"] != endpoint or not body["schema_version"].startswith("2."):
        raise SchemaChanged(f"{endpoint}: got {body['endpoint']} v{body['schema_version']}")
    if not body["data"]:
        raise SchemaChanged(f"{endpoint}: empty response")


def year_chunks(start: date, end: date) -> list[tuple[date, date]]:
    """Split a range at calendar years, both ends inclusive."""
    out = []
    while start <= end:
        stop = min(date(start.year, 12, 31), end)
        out.append((start, stop))
        start = stop + timedelta(days=1)
    return out


def fetch(session, endpoint: str, params: dict, attempts: int = 6, sleep=time.sleep) -> dict:
    """GET with retries. Honors Retry-After on 429 and backs off on network and server errors."""
    for n in range(attempts):
        wait = min(30 * 2 ** n, 300)
        try:
            r = session.get(f"{API}/{endpoint}", params=params, timeout=180)
            if r.status_code == 200:
                body = r.json()
                validate(body, endpoint)
                return body
            if r.status_code != 429 and r.status_code < 500:
                r.raise_for_status()       # our mistake; retrying will not help
            wait = float(r.headers.get("Retry-After") or wait) + 1
            log.warning("%s %s: HTTP %s, waiting %.0fs", endpoint, params, r.status_code, wait)
        except (requests.ConnectionError, requests.Timeout) as e:
            log.warning("%s %s: %s, waiting %.0fs", endpoint, params, type(e).__name__, wait)
        sleep(wait)
    raise RuntimeError(f"{endpoint} {params}: gave up after {attempts} attempts")


def write_atomic(path: Path, body: dict) -> None:
    """Write then rename, so a crash cannot leave a half-written file for Spark to read."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        json.dump(body, f, separators=(",", ":"))
    tmp.replace(path)


def run_endpoint(endpoint: str, chunks, overwrite: bool, landing: Path = LANDING) -> int:
    session, fetched, last = requests.Session(), 0, 0.0
    for start, end in chunks:
        for c in COUNTRIES:
            path = landing / endpoint / c.code / f"{start}_{end}.json.gz"
            if path.exists() and not overwrite:
                continue
            time.sleep(max(0.0, last + SECONDS_BETWEEN_CALLS - time.monotonic()))
            last = time.monotonic()
            where = {"bzn": c.zone} if endpoint == "price" else {"country": c.code}
            body = fetch(session, endpoint, {**where, "start": str(start), "end": str(end)})
            write_atomic(path, body)
            fetched += 1
            log.info("%s %s %s..%s: %d intervals", endpoint, c.code, start, end, len(body["data"]))
    return fetched


def run(chunks, overwrite: bool = False) -> int:
    with ThreadPoolExecutor(len(ENDPOINTS)) as pool:
        jobs = [pool.submit(run_endpoint, e, chunks, overwrite) for e in ENDPOINTS]
        return sum(j.result() for j in jobs)


def backfill(start: date, end: date) -> int:
    return run(year_chunks(start, end))


def daily(day: date) -> int:
    """Fetch the trailing window that ends on `day`."""
    return run([(day - timedelta(days=LOOKBACK_DAYS - 1), day)], overwrite=True)
