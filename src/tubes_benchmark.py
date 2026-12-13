"""Benchmark berpasangan dari snapshot Tubes ke fakta PostgreSQL."""

from __future__ import annotations

import argparse
import datetime as dt
import csv
import gzip
import hashlib
import io
import itertools
import json
import os
import subprocess
import sys
import time
from contextlib import redirect_stdout
from dataclasses import asdict, replace
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import psutil
import pyarrow as pa

from tubes_gtfs import HISTORY, verified_files
from tubes_service import etl_service, load_service, stream_journal, stage_journal, verify_service
from tubes_notebook import Snapshot, open_snapshot, write_etl_parquet
from tubes_snapshot import DEFAULT_PATH, ROOT, read_verified_manifest
from tubes_warehouse import (
    ELT_SCHEMA, psql_command, script, sha256, sql, stream_parquet,
    stream_raw, transaction, verify,
)

SCALES = (25, 50, 75, 100)
BENCH_ROOT = ROOT / "data/raw/tubes/benchmark"
CPU_LIMIT = 4
PG_MEMORY = "3g"


def prepare(directory: Path, snapshot_dir: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    snapshot = open_snapshot(snapshot_dir)
    manifest = read_verified_manifest(snapshot_dir)
    files = verified_files(HISTORY)
    ridership = manifest["sources"]["ridership"]
    daily = ridership["daily_source_fingerprints"]
    for scale in SCALES:
        target = snapshot.rows * scale // 100
        plan = directory / f"sample-{scale}.json"
        if plan.exists():
            existing = sample_at(directory, scale)
            if existing.rows != target or existing.manifest_sha256 != snapshot.manifest_sha256:
                raise ValueError(f"Subset skala {scale}% berbeda dari snapshot saat ini.")
            continue
        paths = []
        totals = {"ridership": Decimal(0), "transfers": Decimal(0)}
        seen = 0
        for item in ridership["files"]:
            source = snapshot_dir / item["path"]
            if seen == target:
                break
            take = min(target - seen, item["rows"])
            if not take:
                break
            if take == item["rows"] and daily[source.name[:10]]["n"] == str(take):
                day = daily[source.name[:10]]
                paths.append(source)
                totals["ridership"] += Decimal(day["riders"])
                totals["transfers"] += Decimal(day["transfers"])
            else:
                part = directory / f"boundary-{scale}.csv.gz"
                paths.append(part)
                with gzip.open(source, "rt", encoding="utf-8", newline="") as source_csv, part.open("wb") as packed, \
                     gzip.GzipFile(filename="", fileobj=packed, mode="wb", mtime=0) as compressed, \
                     io.TextIOWrapper(compressed, encoding="utf-8", newline="") as dest:
                    raw = csv.DictReader(source_csv)
                    writer = csv.DictWriter(dest, raw.fieldnames, quoting=csv.QUOTE_ALL, lineterminator="\n")
                    writer.writeheader()
                    copied = 0
                    for row in itertools.islice(raw, take):
                        writer.writerow(row)
                        for column in totals:
                            totals[column] += Decimal(row[column])
                        copied += 1
                    assert copied == take
            seen += take
        assert seen == target
        sample = replace(snapshot, ridership_paths=tuple(paths), rows=target,
                         ridership_total=int(totals["ridership"]), transfers_total=int(totals["transfers"]))
        # Include adjacent journal days, just as for the full two-month snapshot.
        until = dt.date.fromisoformat(source.name[:10]) + dt.timedelta(days=1)
        journals = [path for path in files if path.suffix != ".xz" or dt.date.fromisoformat(path.name[:10]) <= until]
        value = asdict(sample) | {
            "gtfs_paths": [str(path) for path in journals],
            "ridership_paths": [str(path) for path in paths],
            "weather_path": str(sample.weather_path),
            "input_sha256": {str(path): sha256(path) for path in [*paths, sample.weather_path, *journals]},
        }
        plan.write_text(json.dumps(value, indent=2) + "\n")


def sample_at(directory: Path, scale: int) -> Snapshot:
    data = json.loads((directory / f"sample-{scale}.json").read_text())
    data.pop("gtfs_paths")
    hashes = data.pop("input_sha256")
    for file, expected in hashes.items():
        if sha256(Path(file)) != expected:
            raise ValueError(f"Input benchmark berubah pada skala {scale}%: {Path(file).name}")
    data["ridership_paths"] = tuple(map(Path, data["ridership_paths"]))
    data["weather_path"] = Path(data["weather_path"])
    return Snapshot(**data)


def start_mart(stream, schema: str, source: str) -> None:
    sql(stream, f"\\set warehouse_schema {schema}")
    sql(stream, f"\\set detail_input {source}")
    script(stream, "detail_schema.sql")
    # Both measured routes build the same keys in bulk on an empty table.
    sql(stream, """
        CREATE TEMP TABLE benchmark_keys ON COMMIT DROP AS
        SELECT format('%I.%I', :'warehouse_schema', 'fact_ridership_detail') AS relation,
               conname, contype, pg_get_constraintdef(oid) AS definition
        FROM pg_constraint
        WHERE conrelid=to_regclass(format('%I.fact_ridership_detail', :'warehouse_schema'))
          AND contype IN ('p', 'f');
    """)
    sql(stream, r"SELECT format('ALTER TABLE %s DROP CONSTRAINT %I', relation, conname) FROM benchmark_keys \gexec")


def finish_mart(stream) -> None:
    script(stream, "detail_load.sql")
    sql(stream, r"""SELECT format('ALTER TABLE %s ADD CONSTRAINT %I %s', relation, conname, definition)
                     FROM benchmark_keys ORDER BY contype DESC, conname \gexec""")


def pg_json(command: list[str], query: str) -> dict:
    return json.loads(subprocess.check_output([*command, "-Atc", query], text=True))


def run_worker(directory: Path, scale: int, method: str, container: str, result: Path) -> None:
    snapshot = sample_at(directory, scale)
    command = psql_command(container, "mta_benchmark")
    files = tuple(map(Path, json.loads((directory / f"sample-{scale}.json").read_text())["gtfs_paths"]))
    pa.set_cpu_count(CPU_LIMIT)
    if method == "ETL":
        with TemporaryDirectory(dir=directory) as temp:
            parquet = Path(temp) / "etl.parquet"
            started = time.perf_counter()
            extract, transform = write_etl_parquet(snapshot, parquet)
            service = parquet.with_name("station_hour.parquet")
            gtfs_start = time.perf_counter()
            etl_service(files, parquet, service)
            load_started = time.perf_counter()
            transform += load_started - gtfs_start
            with transaction(command, snapshot, write=True) as stream:
                start_mart(stream, "tubes_etl", "ridership_detail_stage")
                stream_parquet(stream, parquet)
                finish_mart(stream)
                load_service(stream, "tubes_etl", service)
            finished = time.perf_counter()
            timing = {"extract_s": extract, "transform_s": transform, "load_s": finished - load_started}
            intermediate_bytes = sum(path.stat().st_size for path in parquet.parent.glob("*.parquet"))
    else:
        messages = io.StringIO()
        started = time.perf_counter()
        with redirect_stdout(messages), transaction(command, snapshot, write=True) as stream:
            sql(stream, r"SELECT clock_timestamp() AS bench_raw_start \gset")
            script(stream, "elt_raw.sql")
            stream_raw(stream, snapshot)
            stream_journal(stream, files)
            sql(stream, "UPDATE tubes_elt_raw.snapshot_run SET raw_loaded_at=clock_timestamp();")
            script(stream, "elt_staging.sql")
            start_mart(stream, ELT_SCHEMA, "tubes_elt_staging.ridership_weather")
            finish_mart(stream)
            sql(stream, r"SELECT clock_timestamp() AS gtfs_start \gset")
            stage_journal(stream)
            sql(stream, r"SELECT clock_timestamp() AS gtfs_finish \gset")
            load_service(stream, ELT_SCHEMA)
            sql(stream, """
                UPDATE tubes_elt_raw.snapshot_run SET mart_published_at = clock_timestamp()
                WHERE snapshot_id = :'snapshot_id';
            """)
            sql(stream, r"""
                SELECT extract(epoch FROM raw_loaded_at - :'bench_raw_start'::timestamptz) AS raw_s,
                       extract(epoch FROM staging_built_at - raw_loaded_at + (:'gtfs_finish'::timestamptz - :'gtfs_start'::timestamptz)) AS stage_s,
                       extract(epoch FROM mart_published_at - staging_built_at - (:'gtfs_finish'::timestamptz - :'gtfs_start'::timestamptz)) AS mart_s
                FROM tubes_elt_raw.snapshot_run \gset
            """)
            sql(stream, r"\echo bench-time :raw_s :stage_s :mart_s")
        finished = time.perf_counter()
        report_line = next(line for line in messages.getvalue().splitlines() if line.startswith("bench-time "))
        raw, staging, mart = map(float, report_line.split()[1:])
        timing = {"load_s": raw, "transform_s": staging + mart, "staging_s": staging, "mart_s": mart}
        intermediate_bytes = 0
    if method == "ELT":
        print(messages.getvalue())
    result.write_text(json.dumps(timing | {"total_s": finished - started, "intermediate_bytes": intermediate_bytes}))


def measure_worker(directory: Path, scale: int, repeat: int, method: str, container: str) -> dict:
    record = directory / f"time-{scale}-{repeat}-{method}.json"
    record.unlink(missing_ok=True)
    sampler = subprocess.Popen([
        "docker", "exec", container, "sh", "-c",
        """while :; do awk '$1=="anon" || $1=="shmem" {s+=$2} END {print s}' /sys/fs/cgroup/memory.stat || exit; sleep 0.2; done""",
    ], stdout=subprocess.PIPE, text=True)
    assert sampler.stdout is not None
    baseline = int(sampler.stdout.readline())
    client_peak = postgres_peak = combined_peak = 0
    samples = 0
    try:
        with (directory / f"run-{scale}-{repeat}-{method}.log").open("w") as log:
            with subprocess.Popen([
                sys.executable, __file__, "worker", "--directory", str(directory), "--scale", str(scale),
                "--method", method, "--container", container, "--result", str(record),
            ], stdout=log, stderr=subprocess.STDOUT) as worker:
                client = psutil.Process(worker.pid)
                while worker.poll() is None:
                    reading = sampler.stdout.readline()
                    if not reading:
                        raise RuntimeError("Sampler memori PostgreSQL berhenti.")
                    try:
                        client_rss = client.memory_info().rss
                    except psutil.NoSuchProcess:
                        break
                    postgres_memory = int(reading)
                    client_peak = max(client_peak, client_rss)
                    postgres_peak = max(postgres_peak, postgres_memory)
                    combined_peak = max(combined_peak, client_rss + postgres_memory)
                    samples += 1
                if worker.wait():
                    raise RuntimeError(f"Worker {method} gagal. Lihat {log.name}")
    finally:
        sampler.terminate()
        sampler.wait(timeout=10)
        sampler.stdout.close()
    assert samples
    return json.loads(record.read_text()) | {
        "scale_pct": scale, "repeat": repeat, "method": method,
        "memory_samples": samples, "postgres_baseline_bytes": baseline,
        "client_peak_rss_bytes": client_peak, "postgres_peak_bytes": postgres_peak,
        "combined_peak_bytes": combined_peak,
    }


def docker(*args: str, **kwargs):
    return subprocess.run(["docker", *args], check=True, **kwargs)


def wait_for_postgres(container: str) -> None:
    for _ in range(60):
        status = subprocess.run([
            "docker", "exec", container, "sh", "-c",
            'test "$(cat /proc/1/comm)" = postgres && pg_isready -U postgres -d mta_benchmark',
        ], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        if status.returncode == 0:
            return
        time.sleep(0.5)
    raise TimeoutError("PostgreSQL benchmark belum siap.")


def capture_evidence(command, directory, scale, repeat):
    """Keep the evidence after removing the disposable PostgreSQL volume."""
    tables = {
        "loads": "SELECT * FROM meta.load_log ORDER BY event_id",
        "quality": "SELECT 'ETL' AS pipeline,* FROM tubes_etl.quality_result UNION ALL "
                   "SELECT 'ELT',* FROM tubes_elt_mart.quality_result ORDER BY 1,2 DESC,3",
        "profile": "SELECT 'ETL' AS pipeline,* FROM tubes_etl.journal_profile UNION ALL "
                   "SELECT 'ELT',* FROM tubes_elt_mart.journal_profile",
    }
    for key, query in tables.items():
        out = directory / f"{key}-{scale}-{repeat}.csv"
        out.write_bytes(subprocess.check_output([*command, "-c", f"COPY ({query}) TO STDOUT WITH CSV HEADER"]))
    with (directory / f"loads-{scale}-{repeat}.csv").open() as handle:
        logs = list(csv.DictReader(handle))
    if any(int(r["rows_loaded"]) <= 0 for r in logs):
        raise ValueError("Unexpected empty load")
    if scale == 100 and repeat == 1:
        for path in sorted((ROOT / "tubes/sql/analysis").glob("*.sql")):
            statement = path.read_text().strip().rstrip(";")
            (directory / (path.stem + ".csv")).write_bytes(subprocess.check_output(
                [*command, "-c", f"COPY ({statement}) TO STDOUT WITH CSV HEADER"]))


def measure_pair(directory: Path, scale: int, repeat: int) -> None:
    snapshot = sample_at(directory, scale)
    container = f"mta-tubes-bench-{os.getpid()}-{scale}-{repeat}"
    order = ("ETL", "ELT") if (scale // 25 + repeat) % 2 == 0 else ("ELT", "ETL")
    print(f"Mulai skala {scale}% (baris={snapshot.rows:,}), pengulangan {repeat}, urutan {' → '.join(order)}", flush=True)
    docker("run", "--detach", "--pull=never", "--name", container, "--network", "none",
           "--cpus", str(CPU_LIMIT), "--memory", PG_MEMORY, "--env", "POSTGRES_DB=mta_benchmark",
           "--env", "POSTGRES_HOST_AUTH_METHOD=trust", "postgres:16.14", "-c", "autovacuum=off",
           "-c", "wal_level=minimal", "-c", "max_wal_senders=0", "-c", "max_wal_size=192MB",
           "-c", "min_wal_size=32MB", "-c", "jit=off",
           "-c", "shared_buffers=128MB", "-c", "work_mem=64MB", "-c", "maintenance_work_mem=256MB",
           stdout=subprocess.DEVNULL)
    records = []
    command = psql_command(container, "mta_benchmark")
    try:
        for position, method in enumerate(order, start=1):
            if position == 2:
                docker("restart", container, stdout=subprocess.DEVNULL)
            wait_for_postgres(container)
            result = measure_worker(directory, scale, repeat, method, container)
            result["order"] = position
            records.append(result)
            print(f"  {method} selesai dalam {result['total_s']:.2f} detik", flush=True)
        verify(command, snapshot)
        sample_data = json.loads((directory / f"sample-{scale}.json").read_text())
        files = tuple(map(Path, sample_data["gtfs_paths"]))
        verify_service(command, snapshot, files, benchmark=True)
        capture_evidence(command, directory, scale, repeat)
        stats = pg_json(command, """
            WITH sizes AS (
                SELECT n.nspname, sum(pg_total_relation_size(c.oid)) AS bytes
                FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE c.relkind='r' AND n.nspname IN ('tubes_etl','tubes_elt_raw','tubes_elt_staging','tubes_elt_mart')
                GROUP BY n.nspname
            )
            SELECT json_object_agg(nspname, bytes) FROM sizes
        """)
        input_hash = sha256_of_inventory(sample_data["input_sha256"])
        for raw in records:
            etl = raw["method"] == "ETL"
            raw["postgres_raw_bytes"] = 0 if etl else stats["tubes_elt_raw"]
            raw["postgres_staging_bytes"] = 0 if etl else stats["tubes_elt_staging"]
            raw["postgres_mart_bytes"] = stats["tubes_etl" if etl else "tubes_elt_mart"]
            raw["postgres_total_bytes"] = sum(raw[key] for key in
                                               ("postgres_raw_bytes", "postgres_staging_bytes", "postgres_mart_bytes"))
            schema = "tubes_etl" if etl else ELT_SCHEMA
            quality = pg_json(command, f"""
                SELECT json_build_object('rules_passed',count(*) FILTER(WHERE status='PASS'),
                    'violations',sum(violations),'station_hours',(SELECT count(*) FROM {schema}.station_features))
                FROM {schema}.quality_result WHERE phase='after'
            """)
            if quality["rules_passed"] != 6 or quality["violations"]:
                raise ValueError("Quality checks failed")
            raw |= quality
            raw |= {"journal_days": len(files)-2, "rows": snapshot.rows, "ridership_total": snapshot.ridership_total,
                    "transfers_total": snapshot.transfers_total, "differing_rows": 0, "input_sha256": input_hash}
        pair_output = directory / f"pair-{scale}-{repeat}.json"
        tmp = pair_output.with_suffix(".tmp")
        tmp.write_text(json.dumps(records, indent=2) + "\n")
        tmp.replace(pair_output)
        print(f"Pasangan {scale}% / {repeat} lulus: hasil identik.", flush=True)
    finally:
        docker("rm", "-f", "-v", container, stdout=subprocess.DEVNULL)


def sha256_of_inventory(items: dict[str, str]) -> str:
    return hashlib.sha256("\n".join(items.values()).encode()).hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("run", "worker"))
    parser.add_argument("--directory", type=Path, default=BENCH_ROOT)
    parser.add_argument("--snapshot-dir", type=Path, default=DEFAULT_PATH)
    parser.add_argument("--scale", type=int, choices=SCALES)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--method", choices=("ETL", "ELT"))
    parser.add_argument("--container")
    parser.add_argument("--result", type=Path)
    args = parser.parse_args()
    if args.action == "worker":
        run_worker(args.directory, args.scale, args.method, args.container, args.result)
        return
    if args.repeats < 1:
        parser.error("--repeats harus positif")
    directory = args.directory.resolve()
    prepare(directory, args.snapshot_dir.resolve())
    for scale in (args.scale,) if args.scale else SCALES:
        for repeat in range(1, args.repeats + 1):
            recorded = directory / f"pair-{scale}-{repeat}.json"
            if not recorded.is_file():
                measure_pair(directory, scale, repeat)
            else:
                inventory = json.loads((directory / f"sample-{scale}.json").read_text())["input_sha256"]
                expected = sha256_of_inventory(inventory)
                if any(row["input_sha256"] != expected for row in json.loads(recorded.read_text())):
                    raise ValueError(f"Hasil {scale}% / {repeat} memakai subset lain.")


if __name__ == "__main__":
    main()
