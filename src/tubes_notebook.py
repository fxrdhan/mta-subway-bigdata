"""Jalankan bagian snapshot Tubes dari notebook ETL dan ELT."""

from __future__ import annotations

import datetime as dt
import gzip
import hashlib
import time
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import soda
from tubes_snapshot import ROOT, SNAPSHOT_ID, read_verified_manifest, read_weather

UTC_HOUR = "transit_hour_utc"
WEATHER_COLUMNS = {
    "temperature_2m_c": "temperature_2m",
    "weather_code": "weather_code",
    "precipitation_mm": "precipitation",
    "rain_mm": "rain",
    "snowfall_cm": "snowfall",
}
ACCUMULATIONS = ("precipitation", "rain", "snowfall")
OUTPUT_SCHEMA = soda.SCHEMA.append(pa.field(UTC_HOUR, pa.timestamp("us", "UTC")))
for column in WEATHER_COLUMNS:
    OUTPUT_SCHEMA = OUTPUT_SCHEMA.append(
        pa.field(column, pa.int64() if column == "weather_code" else pa.float64())
    )


@dataclass(frozen=True)
class Snapshot:
    ridership_paths: tuple[Path, ...]
    weather_path: Path
    timezone: str
    manifest_sha256: str
    rows: int
    ridership_total: int
    transfers_total: int
    raw_weather_hours: int
    staging_weather_hours: int


def open_snapshot(directory: Path) -> Snapshot:
    """Ambil daftar input persis dari manifest yang dipakai kedua notebook."""
    directory = directory.resolve()
    manifest_bytes = (ROOT / "tubes" / f"{SNAPSHOT_ID}.manifest.json").read_bytes()
    manifest = read_verified_manifest(directory, expected_bytes=manifest_bytes)
    ridership = manifest["sources"]["ridership"]
    weather = manifest["sources"]["weather"]
    daily = ridership["daily_source_fingerprints"].values()
    return Snapshot(
        ridership_paths=tuple(directory / entry["path"] for entry in ridership["files"]),
        weather_path=directory / weather["files"][0]["path"],
        timezone=manifest["local_timezone"],
        manifest_sha256=hashlib.sha256(manifest_bytes).hexdigest(),
        rows=ridership["rows"],
        ridership_total=int(sum(Decimal(day["riders"]) for day in daily)),
        transfers_total=int(sum(Decimal(day["transfers"]) for day in daily)),
        raw_weather_hours=weather["rows"],
        staging_weather_hours=manifest["validation"]["weather_unique_join_hours_local"],
    )


def weather_for_etl(path: Path) -> pa.Table:
    """Bentangkan array JSON; pindahkan akumulasi ke awal intervalnya."""
    hourly = read_weather(path)["hourly"]
    records = [{
        UTC_HOUR: dt.datetime.fromtimestamp(hourly["time"][i], tz=dt.UTC),
        **{name: hourly[field][i + int(field in ACCUMULATIONS)] for name, field in WEATHER_COLUMNS.items()},
    } for i in range(len(hourly["time"]) - 1)]
    return pa.Table.from_pylist(records, schema=pa.schema(list(OUTPUT_SCHEMA)[len(soda.COLUMNS):]))


def write_etl_parquet(snapshot: Snapshot, path: Path) -> tuple[float, float]:
    """Join halaman sumber di Python dan ukur waktu baca serta transformasi."""
    started = time.perf_counter()
    weather = weather_for_etl(snapshot.weather_path)
    extract_seconds = 0.0
    with pq.ParquetWriter(path, OUTPUT_SCHEMA, compression="zstd") as writer:
        for source in snapshot.ridership_paths:
            reading = time.perf_counter()
            with gzip.open(source, "rb") as raw:
                page = soda.csv_to_table(raw.read())
            extract_seconds += time.perf_counter() - reading
            hour = pc.assume_timezone(page["transit_timestamp"], snapshot.timezone)
            page = page.append_column(UTC_HOUR, hour.cast(OUTPUT_SCHEMA.field(UTC_HOUR).type))
            enriched = page.join(weather, keys=UTC_HOUR, join_type="left outer")
            if enriched.num_rows != page.num_rows or any(enriched[c].null_count for c in WEATHER_COLUMNS):
                raise ValueError(f"Join ERA5 mengubah jumlah baris atau menghasilkan cuaca kosong: {source.name}")
            writer.write_table(enriched.select(OUTPUT_SCHEMA.names))
    return extract_seconds, time.perf_counter() - started - extract_seconds


def run_etl_snapshot(snapshot: Snapshot, output: Path) -> dict:
    """Verifikasi hasil join Python sebelum memublikasikan berkas Parquet."""
    output = output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp_dir:
        staging = Path(temp_dir) / output.name
        write_etl_parquet(snapshot, staging)
        summary = check_output(snapshot, staging)
        staging.replace(output)
    return summary


def check_output(snapshot: Snapshot, path: Path) -> dict:
    missing = " OR ".join(f"{c} IS NULL" for c in WEATHER_COLUMNS)
    with duckdb.connect() as con:
        rows, missing_weather, total_ridership, total_transfers = con.execute(f"""
            SELECT count(*), count(*) FILTER (WHERE {missing}),
                sum(ridership)::bigint, sum(transfers)::bigint
            FROM read_parquet(?)
        """, [str(path)]).fetchone()
    expected = (snapshot.rows, 0, snapshot.ridership_total, snapshot.transfers_total)
    if (rows, missing_weather, total_ridership, total_transfers) != expected:
        raise ValueError(
            f"Hasil berbeda dari manifest: {rows} baris, {missing_weather} tanpa cuaca, "
            f"ridership {total_ridership}, transfers {total_transfers}."
        )
    return {
        "manifest_sha256": snapshot.manifest_sha256,
        "rows": rows,
        "columns": len(OUTPUT_SCHEMA),
        "weather_matched": rows - missing_weather,
        "weather_missing": missing_weather,
        "total_ridership": total_ridership,
        "total_transfers": total_transfers,
    }
