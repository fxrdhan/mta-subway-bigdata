"""Arsip perjalanan GTFS-RT dan dua referensi MTA untuk snapshot Tubes."""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import hashlib
import io
import json
import tarfile
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from tubes_snapshot import DEFAULT_PATH, END, ROOT, SNAPSHOT_ID, START, file_record

HISTORY = DEFAULT_PATH.parent / "history"
MANIFEST = ROOT / "tubes" / "gtfs-history-2026-01_02.manifest.json"
BASE = ROOT / "tubes" / f"{SNAPSHOT_ID}.manifest.json"
DAY = dt.timedelta(days=1)
SCHEDULE = "mdb-516-202512050000"
URLS = {
    "schedule.zip": f"https://storage.googleapis.com/mobilitydata-datasets-prod/mdb-516/{SCHEDULE}/{SCHEDULE}.zip",
    "stations.csv": "https://data.ny.gov/resource/5f5g-n3cz.csv?$limit=5000",
    **{f"{day}.tar.xz": f"https://subwaydata.nyc/data/subwaydatanyc_{day}_csv.tar.xz"
       for day in (START - DAY + i * DAY for i in range((END - START).days + 2))},
}
# Preserve source order. Only these named members are read, never unpack the archive to disk.
COLUMNS = {
    "complexes": "complex_id is_complex number_of_stations_in_complex stop_name display_name "
                 "constituent_station_names station_ids gtfs_stop_ids borough cbd daytime_routes "
                 "structure_type latitude longitude ada ada_notes",
    "calendar": "service_id monday tuesday wednesday thursday friday saturday sunday start_date end_date",
    "calendar_dates": "service_id date exception_type",
    "trips": "route_id trip_id service_id trip_headsign direction_id shape_id",
    "stop_times": "trip_id stop_id arrival_time departure_time stop_sequence",
    "rt_trips": "trip_uid trip_id route_id direction_id start_time vehicle_id last_observed marked_past "
                "num_updates num_schedule_changes num_schedule_rewrites",
    "rt_stop_times": "trip_uid stop_id track arrival_time departure_time last_observed marked_past",
}


def read_csvs(path: Path):
    if path.name == "stations.csv":
        yield "complexes", path.read_bytes()
    elif path.name == "schedule.zip":
        with zipfile.ZipFile(path) as archive:
            for name in ("calendar", "calendar_dates", "trips", "stop_times"):
                yield name, archive.read(name + ".txt")
    else:
        with tarfile.open(path, mode="r|xz") as archive:
            expected = {f"subwaydatanyc_{path.name[:10]}_{name}.csv": "rt_" + name
                        for name in ("trips", "stop_times")}
            for member in archive:
                if member.name not in expected or not member.isfile():
                    raise ValueError(f"Anggota tidak dikenal di {path.name}")
                yield expected.pop(member.name), archive.extractfile(member).read()
            if expected:
                raise ValueError(f"CSV hilang di {path.name}")


def inspect_file(path: Path) -> dict:
    counts = {}
    for name, raw in read_csvs(path):
        header = next(csv.reader(io.StringIO(raw.split(b"\n", 1)[0].decode("utf-8-sig"))))
        if header != COLUMNS[name].split():
            raise ValueError(f"Skema {path.name} / {name} berbeda: {header}")
        # These feeds use one record per line. Check actual parsed counts on load.
        counts[name] = raw.rstrip(b"\r\n").count(b"\n")
        if not counts[name]:
            raise ValueError(f"CSV kosong di {path.name}")
    return file_record(path.parent, path) | {"rows": counts}


def inventory(directory: Path) -> dict:
    with ThreadPoolExecutor(max_workers=3) as pool:
        files = list(pool.map(inspect_file, [directory / name for name in URLS]))
    return {
        "snapshot_id": "mta-weather-gtfs-2026-01_02",
        "base_manifest_sha256": hashlib.sha256(BASE.read_bytes()).hexdigest(),
        "start_local": str(START), "end_local_exclusive": str(END),
        "journal": "Subway Data NYC / https://subwaydata.nyc/data-schema",
        "url_template": "https://subwaydata.nyc/data/subwaydatanyc_YYYY-MM-DD_csv.tar.xz",
        "schedule_url": URLS["schedule.zip"], "complexes_url": URLS["stations.csv"], "files": files,
    }


def verified_files(directory: Path, *, fetch: bool = False) -> tuple[Path, ...]:
    manifest = json.loads(MANIFEST.read_bytes())
    if manifest["base_manifest_sha256"] != hashlib.sha256(BASE.read_bytes()).hexdigest():
        raise ValueError("Manifest ridership dan ERA5 telah berubah")
    if [entry["path"] for entry in manifest["files"]] != list(URLS):
        raise ValueError("Inventaris GTFS tidak lengkap")
    if fetch:
        directory.mkdir(parents=True, exist_ok=True)

    def verify_one(entry):
        path = directory / entry["path"]
        if fetch and not path.exists():
            with TemporaryDirectory(dir=directory) as temp, requests.Session() as session:
                session.mount("https://", HTTPAdapter(max_retries=Retry(
                    total=4, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504))))
                response = session.get(URLS[path.name], timeout=(15, 90))
                response.raise_for_status()
                download = Path(temp) / path.name
                download.write_bytes(response.content)
                if inspect_file(download) != entry:
                    raise ValueError(f"Versi sumber berubah: {path.name}. Gunakan arsip tim.")
                download.rename(path)
        if file_record(directory, path) != {k: entry[k] for k in ("path", "bytes", "sha256")}:
            raise ValueError(f"Checksum GTFS berbeda: {path.name}")
        return path

    with ThreadPoolExecutor(max_workers=3) as pool:
        return tuple(pool.map(verify_one, manifest["files"]))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("fetch", "verify", "inventory"))
    parser.add_argument("--directory", type=Path, default=HISTORY)
    args = parser.parse_args()
    if args.action == "inventory":
        print(json.dumps(inventory(args.directory), indent=2))
    else:
        paths = verified_files(args.directory, fetch=args.action == "fetch")
        print(f"{len(paths)-2} jurnal GTFS-RT, jadwal dan peta stasiun terverifikasi.")
