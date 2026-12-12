"""Three-source fact: external ETL in Python and in-database ELT in PostgreSQL."""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from tubes_features import build_features
from tubes_gtfs import COLUMNS, MANIFEST, read_csvs
from tubes_warehouse import CSV_OPTIONS, SQL, log_load, script, sql, start_load, transaction

SERVICE_COLUMNS = (
    "transit_hour_utc", "station_complex_id", "service_date", "local_hour", "ridership", "transfers",
    "temperature_2m_c", "weather_code", "precipitation_mm", "rain_mm", "snowfall_cm",
    "arrivals", "scheduled_matches", "late_arrivals", "sum_delay_s",
)


def raw_ddl():
    for table, header in COLUMNS.items():
        fields = ", ".join(f'"{name}" text' for name in header.split())
        yield f"CREATE TABLE tubes_elt_raw.gtfs_{table} ({fields});"


def stream_journal(stream, files):
    for statement in raw_ddl():
        sql(stream, statement[:-2] + ", _source_file text NOT NULL DEFAULT current_setting('mta.source_file'), "
            "_loaded_at timestamptz NOT NULL DEFAULT statement_timestamp());")
    for path in files:
        for table, raw in read_csvs(path):
            start_load(stream, path.name)
            names = ",".join(COLUMNS[table].split())
            sql(stream, f'COPY tubes_elt_raw.gtfs_{table} ({names}) FROM STDIN WITH (FORMAT csv, HEADER MATCH);')
            stream.write(raw)
            if not raw.endswith(b"\n"):
                stream.write(b"\n")
            sql(stream, r"\.")
            log_load(stream, "tubes_elt_raw.gtfs_" + table, "CSV", len(raw))


def stage_journal(stream):
    sql(stream, """
        SET LOCAL work_mem = '96MB';
        SET LOCAL jit = off;
        SET LOCAL temp_file_limit = '1800MB';
        CREATE TEMP TABLE gtfs_period AS
        SELECT min(service_date) AS start_day, max(service_date)+1 AS end_day
        FROM tubes_elt_mart.fact_ridership_detail;
        ANALYZE gtfs_period;
        ANALYZE tubes_elt_raw.gtfs_rt_stop_times;
    """)
    script(stream, "gtfs_staging.sql")


def etl_service(files, detail: Path, output: Path):
    """Process journal outside PostgreSQL. PyArrow joins without multiplying fare rows."""
    with TemporaryDirectory(dir=output.parent) as temp, duckdb.connect(config={
        "threads": 4, "memory_limit": "1600MB", "temp_directory": temp,
    }) as db:
        db.execute("SET TimeZone='UTC'; CREATE SCHEMA tubes_elt_raw; CREATE SCHEMA tubes_elt_staging;")
        for statement in raw_ddl():
            db.execute(statement)
        for path in files:
            for table, raw in read_csvs(path):
                source = pacsv.read_csv(pa.BufferReader(raw), convert_options=pacsv.ConvertOptions(
                    column_types={name: pa.string() for name in COLUMNS[table].split()},
                    strings_can_be_null=True, null_values=[""]))
                db.register("source_csv", source)
                db.execute(f"INSERT INTO tubes_elt_raw.gtfs_{table} SELECT * FROM source_csv")
                db.unregister("source_csv")
        volumes = db.execute("""
            SELECT transit_hour_utc, station_complex_id, transit_timestamp::date AS service_date,
                   hour(transit_timestamp)::smallint AS local_hour,
                   sum(ridership)::bigint AS ridership, sum(transfers)::bigint AS transfers,
                   max(temperature_2m_c) AS temperature_2m_c, max(weather_code)::smallint AS weather_code,
                   max(precipitation_mm) AS precipitation_mm, max(rain_mm) AS rain_mm, max(snowfall_cm) AS snowfall_cm
            FROM read_parquet(?) GROUP BY ALL
        """, [str(detail)]).to_arrow_table()
        db.register("volumes", volumes)
        db.execute("CREATE TEMP TABLE gtfs_period AS SELECT min(service_date) AS start_day, "
                   "max(service_date)+1 AS end_day FROM volumes")
        db.execute((SQL / "gtfs_staging.sql").read_text())
        profile = db.execute((SQL / "journal_profile.sql").read_text().replace(":profile_prefix", "")).to_arrow_table().to_pylist()[0]
        hourly = db.execute("SELECT * FROM tubes_elt_staging.gtfs_hourly").to_arrow_table()
        keys = ["transit_hour_utc", "station_complex_id"]
        result = volumes.join(hourly, keys=keys, join_type="left outer").select(SERVICE_COLUMNS)
        if result.num_rows != volumes.num_rows or result["scheduled_matches"].null_count == result.num_rows:
            raise ValueError("Join GTFS-RT tidak valid")
        result = result.sort_by([(k, "ascending") for k in keys])
        stage = Path(temp) / "station_hour.parquet"
        pq.write_table(result, stage, compression="zstd")
        # ETL gate runs before writing or loading results.
        db.register("joined_hours", result)
        tested = db.execute("""
            SELECT count(*)-count(DISTINCT (transit_hour_utc,station_complex_id)),
                   count(*)-count(ridership), count(*) FILTER(WHERE transfers NOT BETWEEN 0 AND ridership),
                   count(*) FILTER(WHERE transit_hour_utc IS NULL OR station_complex_id IS NULL),
                   (sum(ridership)<>(SELECT sum(ridership) FROM volumes))::int
            FROM joined_hours
        """).fetchone()
        if any(tested) or result["ridership"].type != pa.int64():
            raise ValueError(f"ETL station quality failure: {tested}")
        output.with_name("profile.json").write_text(json.dumps(profile, sort_keys=True)+"\n")
        features = Path(temp) / "features.parquet"
        pq.write_table(build_features(result), features, compression="zstd")
        features.replace(output.with_name("features.parquet"))
        stage.replace(output)
        return result.num_rows


def load_service(stream, schema, parquet=None):
    sql(stream, f"\\set warehouse_schema {schema}")
    script(stream, "service_schema.sql")
    start_load(stream, "gtfs_hourly + fact_ridership_detail" if parquet is None else parquet.name)
    if parquet is None:
        script(stream, "service_load.sql")
    else:
        source = pq.ParquetFile(parquet)
        if source.schema_arrow.names != list(SERVICE_COLUMNS):
            raise ValueError("Skema ETL station_hour berbeda")
        sql(stream, "COPY tubes_etl.fact_station_hour FROM STDIN WITH (FORMAT csv);")
        for batch in source.iter_batches():
            buffer = pa.BufferOutputStream()
            pacsv.write_csv(batch, buffer, write_options=CSV_OPTIONS)
            stream.write(memoryview(buffer.getvalue()))
        sql(stream, r"\.")
    log_load(stream, schema + ".fact_station_hour", "SQL" if parquet is None else "Parquet")
    script(stream, "features.sql")
    start_load(stream, "fact_station_hour" if parquet is None else "features.parquet")
    if parquet is None:
        script(stream, "elt_features.sql")
    else:
        source = pq.ParquetFile(parquet.with_name("features.parquet"))
        sql(stream, "COPY tubes_etl.station_features FROM STDIN WITH (FORMAT csv);")
        for batch in source.iter_batches():
            buffer = pa.BufferOutputStream()
            pacsv.write_csv(batch, buffer, write_options=CSV_OPTIONS)
            stream.write(memoryview(buffer.getvalue()))
        sql(stream, r"\.")
    log_load(stream, schema + ".station_features", "SQL" if parquet is None else "Parquet")
    sql(stream, f"ANALYZE {schema}.fact_station_hour;")
    if parquet is None:
        sql(stream, r"\set profile_prefix 'CREATE TABLE tubes_elt_mart.journal_profile AS'")
        script(stream, "journal_profile.sql")
    else:
        profile = json.loads(parquet.with_name("profile.json").read_text())
        fields = "trips_raw trips_unique bad_start unknown_station stops_raw missing_arrival missing_mark missing_any stale stops_clean hours_gtfs"
        values = ", ".join(f"{int(profile[k])}::bigint AS {k}" for k in fields.split())
        sql(stream, "CREATE TABLE tubes_etl.journal_profile AS SELECT " + values + ";")
    script(stream, "expected_types.sql")
    script(stream, "quality.sql")


def add_service(command, snapshot, schema, files, parquet=None):
    """Add to an existing verified base. Reuse only an identical journal and snapshot."""
    etl = schema == "tubes_etl"
    if schema not in ("tubes_etl", "tubes_elt_mart") or etl != (parquet is not None):
        raise ValueError("Pasangan skema dan sumber tidak valid")
    digest = hashlib.sha256(MANIFEST.read_bytes()).hexdigest()
    base_table = "tubes_etl.snapshot_load" if etl else "tubes_elt_raw.snapshot_run"
    created = subprocess.check_output([
        *command, "-Atc", f"SELECT to_regclass('{schema}.service_snapshot') IS NOT NULL"
    ], text=True).strip() == "t"
    with transaction(command, snapshot, write=not created) as stream:
        if not created:
            sql(stream, f"""CREATE TABLE {schema}.service_snapshot (
                id boolean PRIMARY KEY CHECK(id), base_sha256 text NOT NULL, gtfs_sha256 text NOT NULL
            );
            INSERT INTO {schema}.service_snapshot VALUES(true, :'manifest_sha256', '{digest}');""")
        sql(stream, f"""
            SET LOCAL work_mem = '96MB';
            SELECT EXISTS (SELECT FROM {base_table} WHERE manifest_sha256=:'manifest_sha256')
                AND EXISTS (SELECT FROM {schema}.service_snapshot WHERE
                    base_sha256 = :'manifest_sha256' AND gtfs_sha256 = '{digest}') AS compatible \\gset
            \\if :compatible
            \\else
              DO $$ BEGIN RAISE EXCEPTION 'Snapshot dasar atau GTFS berbeda'; END $$;
            \\endif
        """)
        if not created:
            if not etl:
                stream_journal(stream, files)
                stage_journal(stream)
            load_service(stream, schema, parquet)
        if not etl:
            check_raw(stream, files)
        check_service(stream, schema)


def check_service(stream, schema):
    sql(stream, f"\\set warehouse_schema {schema}")
    script(stream, "service_verify.sql")


def check_raw(stream, files):
    selected = {path.name for path in files}
    inventory = [f for f in json.loads(MANIFEST.read_bytes())["files"] if f["path"] in selected]
    for table in COLUMNS:
        expected = sum(f["rows"].get(table, 0) for f in inventory)
        sql(stream, f"""DO $$ BEGIN
            IF (SELECT count(*) FROM tubes_elt_raw.gtfs_{table}) <> {expected}
            THEN RAISE EXCEPTION 'Jumlah raw GTFS tidak sesuai: {table}'; END IF;
        END $$;""")


def verify_service(command, snapshot, files, *, benchmark=False):
    with transaction(command, snapshot) as stream:
        check_raw(stream, files)
        for schema in ("tubes_etl", "tubes_elt_mart"):
            if not benchmark:
                digest = hashlib.sha256(MANIFEST.read_bytes()).hexdigest()
                sql(stream, f"""SELECT EXISTS (SELECT FROM {schema}.service_snapshot
                    WHERE base_sha256=:'manifest_sha256' AND gtfs_sha256='{digest}') AS pinned \\gset
                    \\if :pinned
                    \\else
                        DO $$ BEGIN RAISE EXCEPTION 'Manifest GTFS berbeda'; END $$;
                    \\endif
                """)
            check_service(stream, schema)
        script(stream, "service_parity.sql")
        script(stream, "features_parity.sql")
