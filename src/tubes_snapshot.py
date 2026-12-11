"""Bekukan dan verifikasi input bersama ETL dan ELT untuk Tubes MTA."""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import hashlib
import json
import logging
import shutil
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

import soda

ROOT = Path(__file__).resolve().parents[1]
START = dt.date(2026, 1, 1)
END = dt.date(2026, 3, 1)  # eksklusif, waktu lokal NYC
SNAPSHOT_ID = "mta-weather-2026-01_02"
DEFAULT_PATH = ROOT / "data" / "raw" / "tubes" / SNAPSHOT_ID
MANIFEST = "manifest.json"
NYC = ZoneInfo("America/New_York")
HOUR = dt.timedelta(hours=1)
PAGE_SIZE = 100_000
WEATHER_URL = "https://archive-api.open-meteo.com/v1/archive"
WEATHER_FIELDS = ("temperature_2m", "precipitation", "rain", "snowfall", "weather_code")
WEATHER_PARAMS = {
    "latitude": 40.7829,
    "longitude": -73.9654,
    "models": "era5",
    "start_date": START.isoformat(),
    "end_date": END.isoformat(),
    "timezone": "GMT",
    "timeformat": "unixtime",
    "hourly": ",".join(WEATHER_FIELDS),
}
log = logging.getLogger("tubes_snapshot")


def date_range_filter(start: dt.date, end: dt.date) -> str:
    return f"transit_timestamp >= '{start}T00:00:00' AND transit_timestamp < '{end}T00:00:00'"


def day_fingerprint(where: str) -> dict:
    return soda.get(soda.RESOURCE + ".json", {
        "$select": (
            "count(*) AS n, sum(ridership) AS riders, sum(transfers) AS transfers, "
            "max(:updated_at) AS updated"
        ),
        "$where": where,
    }, timeout=(15, 90)).json()[0]


def file_record(root: Path, path: Path) -> dict:
    with path.open("rb") as src:
        sha256 = hashlib.file_digest(src, "sha256").hexdigest()
    return {"path": path.relative_to(root).as_posix(), "bytes": path.stat().st_size, "sha256": sha256}


def fetch_ridership_day(root: Path, day: dt.date) -> tuple[str, dict, list[dict]]:
    day_text = day.isoformat()
    where = date_range_filter(day, day + dt.timedelta(days=1))
    fingerprint = day_fingerprint(where)
    expected_rows = int(fingerprint["n"])
    if not expected_rows:
        raise ValueError(f"Tanggal ridership tanpa data: {day_text}")
    files = []
    totals = {"ridership": Decimal(0), "transfers": Decimal(0)}
    for offset in range(0, expected_rows, PAGE_SIZE):
        params = {"$where": where, "$limit": PAGE_SIZE}
        if expected_rows >= PAGE_SIZE:
            params.update({"$order": ":id", "$offset": offset})
        started = time.perf_counter()
        csv_body = soda.get(soda.RESOURCE + ".csv", params, timeout=(15, 180)).content
        table = soda.csv_to_table(csv_body)
        if table.num_rows != min(PAGE_SIZE, expected_rows - offset):
            raise ValueError(f"Jumlah baris MTA berubah untuk {day_text}, offset {offset}")
        for column in totals:
            totals[column] += Decimal(str(pc.sum(table[column]).as_py() or 0))
        path = root / "mta_ridership" / f"{day_text}-{offset:06d}.csv.gz"
        path.write_bytes(gzip.compress(csv_body, mtime=0))
        files.append(file_record(root, path) | {
            "rows": table.num_rows,
            "columns": table.num_columns,
            "raw_bytes": len(csv_body),
            "duration_seconds": round(time.perf_counter() - started, 3),
        })
    server_totals = {"ridership": Decimal(fingerprint["riders"]), "transfers": Decimal(fingerprint["transfers"])}
    if totals != server_totals:
        raise ValueError(f"Total penumpang atau transfer berbeda dari fingerprint SODA untuk {day_text}")
    log.info("MTA %s tersimpan: %s baris", day_text, f"{expected_rows:,}")
    return day_text, fingerprint, files


def extract_etl_source1(root: Path, workers: int) -> dict:
    started = time.perf_counter()
    (root / "mta_ridership").mkdir()
    days = [START + dt.timedelta(days=i) for i in range((END - START).days)]
    with ThreadPoolExecutor(max_workers=workers) as executor:
        results = list(executor.map(lambda day: fetch_ridership_day(root, day), days))
    files = [page for _, _, pages in results for page in pages]
    return {
        "source": "MTA Subway Hourly Ridership: Beginning 2025",
        "url": f"{soda.DOMAIN}/d/{soda.DATASET_ID}",
        "endpoint": soda.RESOURCE + ".csv",
        "format": "CSV (gzip)",
        "rows": sum(f["rows"] for f in files),
        "columns": soda.COLUMNS,
        "files": files,
        "output_bytes": sum(f["bytes"] for f in files),
        "duration_seconds": round(time.perf_counter() - started, 3),
        "status": "SUCCESS",
        "daily_source_fingerprints": {day: fingerprint for day, fingerprint, _ in results},
    }


def read_weather(path: Path) -> dict:
    data = json.loads(path.read_bytes())
    series = data["hourly"]
    hours = series["time"]
    if data["utc_offset_seconds"] != 0 or any(b - a != 3600 for a, b in zip(hours, hours[1:])):
        raise ValueError("Jam cuaca harus unik, berurutan, dan UTC.")
    if not hours or set(series) != {"time", *WEATHER_FIELDS}:
        raise ValueError("Kolom cuaca berbeda dari skema snapshot.")
    if any(len(values) != len(hours) for values in series.values()):
        raise ValueError("Panjang kolom cuaca tidak konsisten.")
    return data


def extract_etl_source2(root: Path) -> dict:
    started = time.perf_counter()
    folder = root / "open_meteo"
    folder.mkdir()
    retry = Retry(total=5, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504))
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=retry))
        response = session.get(WEATHER_URL, params=WEATHER_PARAMS, timeout=(15, 60))
        response.raise_for_status()
    path = folder / "era5_hourly.json"
    path.write_bytes(response.content)
    weather = read_weather(path)
    log.info("Open-Meteo tersimpan: %d jam UTC", len(weather["hourly"]["time"]))
    return {
        "source": "Open-Meteo Historical Weather API / Copernicus ERA5",
        "url": "https://open-meteo.com/en/docs/historical-weather-api",
        "endpoint": WEATHER_URL,
        "format": "JSON",
        "rows": len(weather["hourly"]["time"]),
        "columns": list(weather["hourly"]),
        "units": weather["hourly_units"],
        "requested": WEATHER_PARAMS,
        "returned_grid": {k: weather[k] for k in ("latitude", "longitude", "elevation")},
        "files": [file_record(root, path)],
        "output_bytes": path.stat().st_size,
        "duration_seconds": round(time.perf_counter() - started, 3),
        "status": "SUCCESS",
    }


def profile(root: Path, ridership: dict, weather: dict) -> dict:
    series = read_weather(root / weather["files"][0]["path"])["hourly"]
    utc_hours = [dt.datetime.fromtimestamp(value, dt.UTC) for value in series["time"]]
    available_hours = set(utc_hours)
    # Akumulasi hujan/salju berlabel akhir jam. Suhu berlabel awal jam.
    joinable_starts = [hour.astimezone(NYC).replace(tzinfo=None) for hour in utc_hours
                       if hour + HOUR in available_hours
                       and START <= hour.astimezone(NYC).date() < END]
    if len(set(joinable_starts)) != 24 * (END - START).days or len(set(joinable_starts)) != len(joinable_starts):
        raise ValueError("Cuaca belum mencakup semua jam lokal snapshot secara unik.")
    paths = [str(root / item["path"]) for item in ridership["files"]]
    with duckdb.connect(config={"threads": 4, "memory_limit": "2GB"}) as con:
        con.register("weather_hours", pa.table({"local_hour": joinable_starts}))
        con.read_csv(paths, header=True, all_varchar=True).create_view("raw_mta")
        null_counts = ", ".join(f'count(*) FILTER (WHERE "{c}" IS NULL)' for c in soda.COLUMNS)
        row_count, *nulls = con.execute(f"SELECT count(*), {null_counts} FROM raw_mta").fetchone()
        duplicates = con.execute(f"""
            SELECT coalesce(sum(n - 1), 0)
            FROM (SELECT count(*) AS n FROM raw_mta GROUP BY {", ".join(soda.SORT_KEYS)})
        """).fetchone()[0]
        hours, begin, end, matched = con.execute("""
            WITH hourly AS (
                SELECT transit_timestamp::timestamp AS local_hour, count(*) AS n
                FROM raw_mta GROUP BY 1
            )
            SELECT count(*), min(hourly.local_hour), max(hourly.local_hour),
                   sum(n) FILTER (WHERE weather_hours.local_hour IS NOT NULL)
            FROM hourly LEFT JOIN weather_hours USING (local_hour)
        """).fetchone()
    if row_count != ridership["rows"] or row_count != matched:
        raise ValueError(f"Validasi baris/join gagal: sumber={ridership['rows']}, snapshot={row_count}, cocok={matched}")
    if row_count - duplicates < 200_000:
        raise ValueError("Volume snapshot setelah deduplikasi di bawah 200.000 baris.")
    return {
        "ridership_rows": row_count,
        "ridership_columns": len(ridership["columns"]),
        "ridership_first_local_hour": begin.isoformat(),
        "ridership_last_local_hour": end.isoformat(),
        "ridership_distinct_hours": hours,
        "ridership_nulls_by_column": dict(zip(soda.COLUMNS, nulls)),
        "ridership_duplicate_key_rows": int(duplicates),
        "weather_raw_hours_utc": len(utc_hours),
        "weather_unique_join_hours_local": len(joinable_starts),
        "weather_nulls_by_column": {field: values.count(None) for field, values in series.items()},
        "matched_ridership_rows": matched,
        "unmatched_ridership_rows": row_count - matched,
    }


def fetch(target: Path, workers: int) -> dict:
    if target.exists():
        raise FileExistsError(f"Snapshot sudah ada di {target}. Gunakan verify untuk mengecek isinya.")
    target.parent.mkdir(parents=True, exist_ok=True)
    temp = Path(tempfile.mkdtemp(prefix=".building-", dir=target.parent))
    try:
        started = dt.datetime.now(dt.UTC)
        source_update = soda.get(soda.VIEW_META).json()["rowsUpdatedAt"]
        with ThreadPoolExecutor(max_workers=1) as executor:
            weather_download = executor.submit(extract_etl_source2, temp)
            ridership = extract_etl_source1(temp, workers)
            weather = weather_download.result()
        current_update = soda.get(soda.VIEW_META, {"_": int(time.time())}).json()["rowsUpdatedAt"]
        if source_update != current_update:
            raise ValueError("Versi dataset SODA berubah selama ekstraksi. Ulangi setelah sumber stabil.")
        ridership["source_rows_updated_at_utc"] = dt.datetime.fromtimestamp(
            source_update, dt.UTC
        ).isoformat(timespec="seconds")
        validation = profile(temp, ridership, weather)
        manifest = {
            "snapshot_id": SNAPSHOT_ID,
            "created_at_utc": started.isoformat(timespec="seconds"),
            "completed_at_utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
            "start_local": START.isoformat(),
            "end_local_exclusive": END.isoformat(),
            "local_timezone": NYC.key,
            "sources": {"ridership": ridership, "weather": weather},
            "validation": validation,
        }
        (temp / MANIFEST).write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        temp.rename(target)
    finally:
        if temp.exists():
            shutil.rmtree(temp)
    return validation


def read_verified_manifest(target: Path, *, expected_bytes: bytes | None = None) -> dict:
    """Baca manifest dan pastikan setiap berkas cocok dengan SHA-256-nya."""
    manifest_bytes = (target / MANIFEST).read_bytes()
    if expected_bytes is not None and manifest_bytes != expected_bytes:
        raise ValueError("Manifest berbeda dari snapshot Tubes yang dikunci di repo.")
    manifest = json.loads(manifest_bytes)
    if manifest["snapshot_id"] != SNAPSHOT_ID:
        raise ValueError(f"Snapshot ID tidak dikenal: {manifest['snapshot_id']}")
    ridership = manifest["sources"]["ridership"]
    weather = manifest["sources"]["weather"]
    for item in ridership["files"] + weather["files"]:
        actual = file_record(target, target / item["path"])
        if actual["bytes"] != item["bytes"] or actual["sha256"] != item["sha256"]:
            raise ValueError(f"Ukuran atau SHA-256 berbeda: {item['path']}")
    return manifest


def verify(target: Path) -> dict:
    manifest = read_verified_manifest(target)
    ridership = manifest["sources"]["ridership"]
    weather = manifest["sources"]["weather"]
    validation = profile(target, ridership, weather)
    if validation != manifest["validation"]:
        raise ValueError("Hasil profil berbeda dari manifest.")
    return validation


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("fetch", "verify"))
    parser.add_argument("--snapshot-dir", type=Path, default=DEFAULT_PATH)
    parser.add_argument("--workers", type=int, choices=range(1, 13), default=6)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    validation = fetch(args.snapshot_dir, args.workers) if args.action == "fetch" else verify(args.snapshot_dir)
    print(json.dumps(validation, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
