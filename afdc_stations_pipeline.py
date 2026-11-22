#!/usr/bin/env python3
"""
AFDC Alternative Fuel Station Infrastructure Pipeline.

Tracks the growth of alternative fueling infrastructure in the United States
via the Alt-Fuel Stations API on developer.nlr.gov. NREL was renamed the
National Laboratory of the Rockies (NLR); developer.nrel.gov no longer resolves
(checked 2026-11-21). The AFDC powers the Station Locator at afdc.energy.gov.

A single API call (API key optional, DEMO_KEY works with rate limits)
returns the total station count plus a per-fuel-type breakdown,
giving one snapshot row per run. History accumulates as the pipeline
runs each month.

Env: NREL_API_KEY (optional; DEMO_KEY is used without it, ~10 req/hour).
Exits 1 when no row is written, so run_all records the failure.

CLI:
  python afdc_stations_pipeline.py  # single current-month snapshot

Outputs:
  storage/raw/afdc/afdc_station_counts/**/*.parquet  (CATALOG: afdc_station_counts)
"""

import datetime
import os
import sys
import time

import pandas as pd
import requests
from dotenv import load_dotenv

from storage_utils import write_partitioned

load_dotenv()

NREL_API_KEY = os.environ.get("NREL_API_KEY")
BASE_URL     = "https://developer.nlr.gov/api/alt-fuel-stations/v1"
STATION_DIR  = os.path.join("storage", "raw", "afdc", "afdc_station_counts")
MAX_RETRIES  = 3

# AFDC fuel type codes and human-readable names
FUEL_CODES = ["ELEC", "E85", "CNG", "LPG", "BD", "LNG", "HY", "RD"]
FUEL_NAMES = {
    "ELEC": "Electric",
    "E85":  "Ethanol (E85)",
    "CNG":  "Compressed Natural Gas",
    "LPG":  "Liquefied Petroleum Gas (Propane)",
    "BD":   "Biodiesel (B20+)",
    "LNG":  "Liquefied Natural Gas",
    "HY":   "Hydrogen",
    "RD":   "Renewable Diesel (R20+)",
}


def fetch_snapshot():
    snapshot_date = datetime.date.today()
    print(f"  Snapshot date: {snapshot_date}")

    if not NREL_API_KEY:
        print("  WARNING: NREL_API_KEY not set -- using DEMO_KEY (10 req/hour limit).")
        api_key = "DEMO_KEY"
    else:
        api_key = NREL_API_KEY

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(
                BASE_URL,
                params={
                    "api_key": api_key,
                    "format":  "json",
                    "limit":   1,
                    "status":  "E",       # E = "Open" stations per AFDC API (excludes planned/temporarily unavailable)
                    "country": "US",
                },
                timeout=(10, 60),         # (connect, read) -- avoid indefinite hang on slow body
                headers={"User-Agent": "Mozilla/5.0"},
            )
            if resp.status_code == 200:
                break
            if resp.status_code == 429:
                wait = 60 * attempt
                print(f"  429 -- waiting {wait}s")
                time.sleep(wait)
            else:
                print(f"  HTTP {resp.status_code}: {resp.text[:200]}")
                return 0
        except requests.RequestException as exc:
            print(f"  Request error (attempt {attempt}): {exc}")
            time.sleep(15 * attempt)
    else:
        print("  Failed after retries")
        return 0

    data = resp.json()
    total_stations = data.get("total_results")
    fuel_counts = data.get("station_counts", {}).get("fuels", {})
    if not total_stations or not fuel_counts:
        print("  Response has no station counts -- API shape changed? Nothing written.")
        return 0

    row = {
        "snapshot_date":  str(snapshot_date),
        "fetched_at":     datetime.datetime.utcnow().isoformat(timespec="seconds") + "Z",
        "country":        "US",
        "status":         "E",
        "total_stations": total_stations,
    }
    for code in FUEL_CODES:
        fuel_data = fuel_counts.get(code, {})
        if "stations" in fuel_data:
            row[f"count_{code.lower()}"] = fuel_data["stations"].get("total", 0)
        else:
            row[f"count_{code.lower()}"] = fuel_data.get("total", 0)
        print(f"    {FUEL_NAMES[code]}: {row[f'count_{code.lower()}']:,}")

    df = pd.DataFrame([row])
    path = write_partitioned(df, STATION_DIR, f"afdc_station_counts_{snapshot_date:%Y%m%d}.parquet")
    print(f"  Total stations: {total_stations:,}")
    print(f"  Wrote 1 snapshot row -> {path}")
    return 1


def main():
    print("== AFDC Alternative Fuel Station Counts ==")
    if not fetch_snapshot():
        sys.exit(1)
    print("Done.")


if __name__ == "__main__":
    main()