"""Muat snapshot Tubes ke fakta ETL dan ELT PostgreSQL, lalu bandingkan hasilnya."""

from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import io
import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryFile
from typing import BinaryIO

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

import soda
from tubes_notebook import OUTPUT_SCHEMA, Snapshot, check_output, open_snapshot
from tubes_snapshot import DEFAULT_PATH, END, ROOT, SNAPSHOT_ID, START

SQL = ROOT / "tubes" / "sql"
DEFAULT_ETL = ROOT / "data/raw/tubes/notebook-output/etl.parquet"
INPUT_COLUMNS = ", ".join(OUTPUT_SCHEMA.names)
CSV_OPTIONS = pacsv.WriteOptions(include_header=False, quoting_style="needed")
ELT_SCHEMA = "tubes_elt_mart"


def sql(stream: BinaryIO, statement: str) -> None:
    stream.write(statement.encode("utf-8") + b"\n")


def script(stream: BinaryIO, filename: str) -> None:
    sql(stream, (SQL / filename).read_text())


def sha256(path: Path) -> str:
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def psql_command(container: str | None, database: str) -> list[str]:
    command = ["psql", "-X", "--quiet", "--set=ON_ERROR_STOP=1", "--dbname", database]
    if container:
        return ["docker", "exec", "-i", container, *command, "--username", "postgres"]
    return command


@contextmanager
def transaction(command: list[str], snapshot: Snapshot, *, write: bool = False):
    with TemporaryFile() as messages, subprocess.Popen(command, stdin=subprocess.PIPE, stdout=messages) as process:
        stream = process.stdin
        assert stream is not None
        try:
            sql(stream, "BEGIN;" if write else "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;")
            if write:
                sql(stream, r"SELECT pg_advisory_xact_lock(hashtext('mta-tubes-detail')) AS lock_acquired \gset")
            sql(stream, "SET LOCAL TIME ZONE 'UTC';")
            sql(stream, f"\\set snapshot_id '{SNAPSHOT_ID}'")
            sql(stream, f"\\set manifest_sha256 '{snapshot.manifest_sha256}'")
            sql(stream, f"\\set snapshot_timezone '{snapshot.timezone}'")
            sql(stream, f"\\set snapshot_start '{START.isoformat()}'")
            sql(stream, f"\\set snapshot_end '{END.isoformat()}'")
            sql(stream, f"\\set expected_rows {snapshot.rows}")
            sql(stream, f"\\set expected_ridership {snapshot.ridership_total}")
            sql(stream, f"\\set expected_transfers {snapshot.transfers_total}")
            sql(stream, f"\\set expected_raw_weather_hours {snapshot.raw_weather_hours}")
            sql(stream, f"\\set expected_staging_weather_hours {snapshot.staging_weather_hours}")
            sql(stream, f"\\set input_columns '{INPUT_COLUMNS}'")
            if write:
                script(stream, "metadata.sql")
            yield stream
            sql(stream, "COMMIT;")
        except BrokenPipeError:
            raise subprocess.CalledProcessError(process.wait() or 1, command) from None
        finally:
            try:
                stream.close()
            except BrokenPipeError:
                pass
        status = process.wait()
        messages.seek(0)
        print(messages.read().decode().rstrip())
        if status:
            raise subprocess.CalledProcessError(status, command)


def stream_parquet(stream: BinaryIO, path: Path) -> None:
    parquet = pq.ParquetFile(path)
    if parquet.schema_arrow != OUTPUT_SCHEMA:
        raise ValueError(f"Skema Parquet berbeda dari keluaran notebook snapshot: {path.name}")
    sql(stream, 'CREATE TEMP TABLE ridership_detail_stage ON COMMIT DROP AS '
        f'SELECT {INPUT_COLUMNS} FROM tubes_etl.fact_ridership_detail WITH NO DATA;')
    sql(stream, f"COPY ridership_detail_stage ({INPUT_COLUMNS}) FROM STDIN WITH (FORMAT csv);")
    for batch in parquet.iter_batches(batch_size=65_536):
        for column, data_type in (("ridership", pa.int64()), ("transfers", pa.int64()), ("weather_code", pa.int16())):
            index = batch.schema.get_field_index(column)
            batch = batch.set_column(index, column, batch.column(index).cast(data_type, safe=True))
        buffer = pa.BufferOutputStream()
        pacsv.write_csv(batch, buffer, write_options=CSV_OPTIONS)
        stream.write(memoryview(buffer.getvalue()))
    sql(stream, r"\.")


def load_etl(command: list[str], snapshot: Snapshot, path: Path) -> None:
    digest = sha256(path)
    check_output(snapshot, path)
    with transaction(command, snapshot, write=True) as stream:
        sql(stream, r"\set warehouse_schema tubes_etl")
        sql(stream, r"\set detail_input ridership_detail_stage")
        sql(stream, f"\\set parquet_sha256 '{digest}'")
        script(stream, "detail_schema.sql")
        sql(stream, """
            CREATE TABLE IF NOT EXISTS tubes_etl.snapshot_load (
                snapshot_id text PRIMARY KEY,
                manifest_sha256 text NOT NULL,
                parquet_sha256 text NOT NULL,
                row_count bigint NOT NULL,
                loaded_at timestamptz NOT NULL DEFAULT clock_timestamp()
            );
        """)
        stream_parquet(stream, path)
        if sha256(path) != digest:
            raise ValueError(f"Parquet berubah saat diperiksa atau dimuat: {path.name}")
        sql(stream, r"SELECT NOT EXISTS (SELECT FROM tubes_etl.snapshot_load) AS first_load \gset")
        sql(stream, r"\if :first_load")
        script(stream, "detail_load.sql")
        sql(stream, """
            INSERT INTO tubes_etl.snapshot_load (snapshot_id, manifest_sha256, parquet_sha256, row_count)
            VALUES (:'snapshot_id', :'manifest_sha256', :'parquet_sha256', :expected_rows);
        """)
        sql(stream, r"\endif")
        script(stream, "etl_provenance.sql")
        script(stream, "detail_verify.sql")


def start_load(stream, source):
    name = source.replace("'", "''")
    sql(stream, f"SET LOCAL mta.source_file = '{name}';")
    sql(stream, r"SELECT clock_timestamp() AS load_started \gset")


def log_load(stream, table, fmt, size="NULL"):
    sql(stream, f"""SELECT meta.log_load(:'snapshot_id','{table}',current_setting('mta.source_file'),
        '{fmt}',:ROW_COUNT,{size},:'load_started') AS logged \\gset""")


def stream_raw(stream: BinaryIO, snapshot: Snapshot) -> None:
    raw_columns = ", ".join(soda.COLUMNS)
    for path in snapshot.ridership_paths:
        start_load(stream, path.name)
        sql(stream, f"COPY tubes_elt_raw.ridership ({raw_columns}) FROM STDIN WITH (FORMAT csv, HEADER true);")
        ends_with_newline = False
        with gzip.open(path, "rb") as source:
            for part in iter(lambda: source.read(1 << 20), b""):
                stream.write(part)
                ends_with_newline = part.endswith(b"\n")
        if not ends_with_newline:
            stream.write(b"\n")
        sql(stream, r"\.")

        log_load(stream, "tubes_elt_raw.ridership", "CSV.gz", path.stat().st_size)

    start_load(stream, snapshot.weather_path.name)
    payload = io.StringIO(newline="")
    csv.writer(payload, lineterminator="\n", quoting=csv.QUOTE_ALL).writerow(
        [snapshot.weather_path.read_bytes().decode("utf-8")]
    )
    sql(stream, "COPY tubes_elt_raw.weather_response (payload) FROM STDIN WITH (FORMAT csv);")
    stream.write(payload.getvalue().encode("utf-8"))
    sql(stream, r"\.")
    log_load(stream, "tubes_elt_raw.weather_response", "JSON", snapshot.weather_path.stat().st_size)
    sql(stream, """
        INSERT INTO tubes_elt_raw.snapshot_run (snapshot_id, manifest_sha256, raw_loaded_at)
        VALUES (:'snapshot_id', :'manifest_sha256', clock_timestamp());
    """)


def check_elt(stream: BinaryIO) -> None:
    sql(stream, f"\\set warehouse_schema {ELT_SCHEMA}")
    script(stream, "elt_verify.sql")
    script(stream, "detail_verify.sql")


def run_elt(snapshot: Snapshot, container: str | None, database: str) -> None:
    """COPY sumber asli, buat staging dan mart di PostgreSQL, lalu periksa hasil."""
    command = psql_command(container, database)
    loaded = subprocess.check_output([
        *command, "-Atc", "SELECT to_regclass('tubes_elt_raw.snapshot_run') IS NOT NULL"
    ], text=True).strip() == "t"
    with transaction(command, snapshot, write=not loaded) as stream:
        if not loaded:
            script(stream, "elt_raw.sql")
            stream_raw(stream, snapshot)
            script(stream, "elt_staging.sql")
            sql(stream, f"\\set warehouse_schema {ELT_SCHEMA}")
            sql(stream, r"\set detail_input tubes_elt_staging.ridership_weather")
            script(stream, "detail_schema.sql")
            script(stream, "detail_load.sql")
            sql(stream, """
                UPDATE tubes_elt_raw.snapshot_run SET mart_published_at = clock_timestamp()
                WHERE snapshot_id = :'snapshot_id';
            """)
        check_elt(stream)


def verify(command: list[str], snapshot: Snapshot) -> None:
    with transaction(command, snapshot) as stream:
        sql(stream, r"\set warehouse_schema tubes_etl")
        script(stream, "detail_verify.sql")
        check_elt(stream)
        script(stream, "elt_parity.sql")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("load", "elt", "verify"))
    parser.add_argument("--container", help="Nama container PostgreSQL. Jika kosong, pakai psql lokal.")
    parser.add_argument("--database", default="mta_tubes")
    parser.add_argument("--snapshot-dir", type=Path, default=DEFAULT_PATH)
    parser.add_argument("--etl", type=Path, default=DEFAULT_ETL)
    parser.add_argument("--gtfs-dir", type=Path, help="Tambahkan fakta stasiun per jam dari jurnal GTFS-RT.")
    args = parser.parse_args()
    snapshot = open_snapshot(args.snapshot_dir)
    command = psql_command(args.container, args.database)
    if args.gtfs_dir:
        from tubes_gtfs import verified_files
        from tubes_service import add_service, verify_service
        files = verified_files(args.gtfs_dir)
    if args.action == "load":
        load_etl(command, snapshot, args.etl)
        if args.gtfs_dir:
            add_service(command, snapshot, "tubes_etl", files, args.etl.with_name("station_hour.parquet"))
    if args.action in ("load", "elt"):
        run_elt(snapshot, args.container, args.database)
        if args.gtfs_dir:
            add_service(command, snapshot, ELT_SCHEMA, files)
    if args.action in ("load", "verify"):
        verify(command, snapshot)
        if args.gtfs_dir:
            verify_service(command, snapshot, files)


if __name__ == "__main__":
    main()
