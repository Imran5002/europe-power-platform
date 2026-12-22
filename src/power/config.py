"""Settings shared by every step. Anything environment-specific comes from env vars."""
import os
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA = Path(os.environ.get("POWER_DATA_DIR", ROOT / "data"))
LANDING = DATA / "landing"      # raw API responses, never modified
LAKE = DATA / "lake"            # Delta tables written by Spark

API = "https://api.energy-charts.info/v2"
# The API allows 2 requests a minute per endpoint, so each endpoint gets its own paced worker.
SECONDS_BETWEEN_CALLS = float(os.environ.get("POWER_API_PAUSE", 31))
BACKFILL_START = "2023-01-01"
# Published values are revised for a few days, so each daily run re-reads a short window.
LOOKBACK_DAYS = 4


@dataclass(frozen=True)
class Country:
    code: str
    zone: str      # bidding zone whose prices are published under CC BY 4.0


COUNTRIES = [Country(*c) for c in [
    ("de", "DE-LU"), ("fr", "FR"), ("nl", "NL"), ("be", "BE"), ("at", "AT"),
    ("ch", "CH"), ("pl", "PL"), ("cz", "CZ"), ("hu", "HU"), ("si", "SI"),
]]
ENDPOINTS = ["price", "public_power", "cbpf"]


def pg() -> dict:
    """PostgreSQL connection settings."""
    return {
        "host": os.environ.get("PGHOST", "localhost"),
        "port": int(os.environ.get("PGPORT", 5432)),
        "dbname": os.environ.get("PGDATABASE", "power"),
        "user": os.environ.get("PGUSER", "power"),
        "password": os.environ.get("PGPASSWORD", "power"),
    }
