"""Muat hasil join kedua notebook Tubes ke PostgreSQL dan validasi tabel faktanya."""

from __future__ import annotations

import argparse
import hashlib
import subprocess
from pathlib import Path
from typing import BinaryIO

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from tubes_notebook import OUTPUT_SCHEMA, check_output, open_snapshot
from tubes_snapshot import DEFAULT_PATH, ROOT, SNAPSHOT_ID

SQL = ROOT / "tubes" / "sql"
DEFAULT_RESULTS = ROOT / "data/raw/tubes/notebook-output"
SCHEMAS = ("tubes_etl", "tubes_elt")
INPUT_COLUMNS = ", ".join(OUTPUT_SCHEMA.names)
CSV_OPTIONS = pacsv.WriteOptions(include_header=False, quoting_style="needed")


def sql(stream: BinaryIO, statement: str) -> None:
    stream.write(statement.encode("utf-8") + b"\n")


def sha256(path: Path) -> str:
    with path.open("rb") as src:
        return hashlib.file_digest(src, "sha256").hexdigest()


def stream_parquet(stream: BinaryIO, path: Path) -> None:
    parquet = pq.ParquetFile(path)
    if parquet.schema_arrow != OUTPUT_SCHEMA:
        raise ValueError(f"Skema Parquet berbeda dari keluaran notebook snapshot: {path.name}")
    sql(stream, 'CREATE TEMP TABLE ridership_detail_stage ON COMMIT DROP AS '
        f'SELECT {INPUT_COLUMNS} FROM :"warehouse_schema".fact_ridership_detail WITH NO DATA;')
    sql(stream, f"COPY ridership_detail_stage ({INPUT_COLUMNS}) FROM STDIN WITH (FORMAT csv);")
    for batch in parquet.iter_batches(batch_size=65_536):
        # Cast dengan safe=True menolak konversi yang menghilangkan nilai pecahan.
        for column, data_type in (("ridership", pa.int64()), ("transfers", pa.int64()), ("weather_code", pa.int16())):
            index = batch.schema.get_field_index(column)
            batch = batch.set_column(index, column, batch.column(index).cast(data_type, safe=True))
        buffer = pa.BufferOutputStream()
        pacsv.write_csv(batch, buffer, write_options=CSV_OPTIONS)
        stream.write(memoryview(buffer.getvalue()))
    sql(stream, r"\.")


def run(args: argparse.Namespace) -> None:
    snapshot = open_snapshot(args.snapshot_dir)
    inputs = {"tubes_etl": args.etl, "tubes_elt": args.elt}
    digests = {}
    if args.action == "load":
        for schema, path in inputs.items():
            before = sha256(path)
            check_output(snapshot, path)
            if sha256(path) != before:
                raise ValueError(f"Parquet berubah saat diperiksa: {path.name}")
            digests[schema] = before

    command = ["psql", "-X", "--quiet", "--set=ON_ERROR_STOP=1", "--dbname", args.database]
    if args.container:
        command = ["docker", "exec", "-i", args.container, *command, "--username", "postgres"]
    ddl = (SQL / "detail_schema.sql").read_text()
    load = (SQL / "detail_load.sql").read_text()
    verify = (SQL / "detail_verify.sql").read_text()
    with subprocess.Popen(command, stdin=subprocess.PIPE) as process:
        stream = process.stdin
        assert stream is not None
        try:
            sql(stream, "BEGIN;" if args.action == "load" else "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;")
            if args.action == "load":
                sql(stream, r"SELECT pg_advisory_xact_lock(hashtext('mta-tubes-detail')) AS lock_acquired \gset")
                sql(stream, "SET LOCAL TIME ZONE 'UTC';")
            sql(stream, f"\\set snapshot_id '{SNAPSHOT_ID}'")
            sql(stream, f"\\set manifest_sha256 '{snapshot.manifest_sha256}'")
            sql(stream, f"\\set expected_rows {snapshot.rows}")
            sql(stream, f"\\set expected_ridership {snapshot.ridership_total}")
            sql(stream, f"\\set expected_transfers {snapshot.transfers_total}")
            sql(stream, f"\\set input_columns '{INPUT_COLUMNS}'")
            for schema in SCHEMAS:
                sql(stream, f"\\set warehouse_schema {schema}")
                if args.action == "load":
                    path, digest = inputs[schema], digests[schema]
                    sql(stream, f"\\set parquet_sha256 '{digest}'")
                    sql(stream, ddl)
                    stream_parquet(stream, path)
                    if sha256(path) != digest:
                        raise ValueError(f"Parquet berubah saat dimuat: {path.name}")
                    sql(stream, load)
                    sql(stream, "DROP TABLE pg_temp.ridership_detail_stage;")
                sql(stream, verify)
            sql(stream, "COMMIT;")
        except BrokenPipeError:
            status = process.wait()
            raise subprocess.CalledProcessError(status or 1, command) from None
        finally:
            try:
                stream.close()
            except BrokenPipeError:
                pass
        status = process.wait()
        if status:
            raise subprocess.CalledProcessError(status, command)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("load", "verify"))
    parser.add_argument("--container", help="Nama container PostgreSQL lokal. Jika kosong, pakai psql lokal.")
    parser.add_argument("--database", default="mta_tubes")
    parser.add_argument("--snapshot-dir", type=Path, default=DEFAULT_PATH)
    parser.add_argument("--etl", type=Path, default=DEFAULT_RESULTS / "etl.parquet")
    parser.add_argument("--elt", type=Path, default=DEFAULT_RESULTS / "elt.parquet")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
