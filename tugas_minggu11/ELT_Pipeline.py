# %% [markdown] tags=["tubes-snapshot"]
# # Tugas Minggu 11 — ELT snapshot Tubes
#
# Baca CSV dan JSON yang tercatat di manifest, muat keduanya ke tabel temporer PostgreSQL, lalu selaraskan jam dan lakukan left join di SQL. Simpan hasil query ke Parquet.
#
# Mode ini aktif saat `TUBES_SNAPSHOT_DIR` menunjuk ke snapshot yang dikunci. Jalankan dua sel kode di bagian ini. Untuk eksekusi otomatis, buang sel bertag `mta-live` dengan nbconvert seperti pada panduan Tubes.

# %% tags=["tubes-snapshot"]
import os
import sys
from pathlib import Path

tubes_snapshot_dir = os.environ.get("TUBES_SNAPSHOT_DIR")
if tubes_snapshot_dir:
    cwd = Path.cwd()
    repo = next((p for p in (cwd, *cwd.parents) if (p / "src/tubes_notebook.py").is_file()), None)
    if repo is None:
        raise FileNotFoundError("Jalankan notebook snapshot dari checkout repo MTA.")
    sys.path.insert(0, str(repo / "src"))
    from tubes_notebook import open_snapshot

    snapshot = open_snapshot(Path(tubes_snapshot_dir))
    output_dir = Path(os.environ.get("TUBES_OUTPUT_DIR", repo / "data/raw/tubes/notebook-output"))
    print(f"Manifest SHA-256: {snapshot.manifest_sha256}")
    print(f"Input: {len(snapshot.ridership_paths)} berkas CSV + 1 JSON ERA5, {snapshot.rows:,} baris ridership")

# %% tags=["tubes-snapshot"]
if tubes_snapshot_dir:
    import json
    from tubes_notebook import run_elt_snapshot

    result = run_elt_snapshot(snapshot, os.environ['TUBES_PG_DSN'], output_dir / 'elt.parquet')
    print(json.dumps(result, indent=2))

# %% [markdown] tags=["mta-live"]
# # Tugas Minggu 11 — Implementasi ELT Pipeline
# **Mata kuliah Big Data · Kelompok Smile (TK47G06)**
#
# Notebook ini mengimplementasikan rancangan ELT Minggu 9 dengan dataset, studi kasus, dan target storage yang sama
# dengan Minggu 10:
#
# * **Bagian A — jalur batch** untuk dataset **MTA Subway Hourly Ridership** (data.ny.gov, `5wq4-mkjj`), seluruh riwayat;
# * **Bagian B — jalur streaming** untuk feed **GTFS-Realtime** MTA (posisi dan prediksi kedatangan kereta setiap 30 detik)
#   melalui Apache Kafka dan Spark Structured Streaming.
#
# | Tahap (batch) | Implementasi |
# |---|---|
# | Extract | SODA API → berkas Parquet per hari di area *landing* sementara, isinya apa adanya |
# | Load | Berkas mentah diunggah tanpa perubahan ke MinIO `s3://mta/elt/bronze/` dan dicatat di katalog PostgreSQL |
# | Transform | DuckDB membaca bronze langsung dari MinIO → `silver` (baris bersih) dan `gold` (agregat) di MinIO → salinan gold di PostgreSQL skema `elt` |
#
# Berbeda dengan ETL Minggu 10, data mentah **disimpan permanen** di target storage sebelum diolah, dan transformasi
# dijalankan **setelah** data tersimpan, langsung di atas storage. Data mentah (bronze) dan hasil transformasi
# (silver, gold, PostgreSQL) berada di lokasi yang terpisah. Notebook dijalankan di klaster laboratorium (tempat MinIO,
# PostgreSQL, dan Kafka berada). Kredensial dibaca dari variabel lingkungan (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
# `PGUSER`, `PGPASSWORD`, dan seterusnya); tidak ada kredensial yang ditulis di notebook.

# %% tags=["mta-live"]
import datetime as dt
import hashlib
import io
import logging
import os
import random
import shutil
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import NamedTuple
from zoneinfo import ZoneInfo

if os.environ.get("TUBES_SNAPSHOT_DIR"):
    raise RuntimeError(
        "Mode snapshot: jalankan bagian Tubes saja atau gunakan nbconvert dengan tag mta-live dihapus."
    )

import boto3
import duckdb
import pandas as pd
import psycopg
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests
from boto3.s3.transfer import TransferConfig
from botocore.config import Config

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                    stream=sys.stdout, force=True)
log = logging.getLogger("elt")
pd.set_option("display.max_columns", 20)
pd.set_option("display.width", 160)
pd.set_option("display.max_colwidth", 120)

SOURCE_URL = "https://data.ny.gov/resource/5wq4-mkjj"
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "minio.s3.svc.cluster.local:9000")
BUCKET = os.environ.get("LAKE_BUCKET", "mta")
PREFIX = os.environ.get("LAKE_PREFIX", "elt")  # semua objek tugas ini berada di s3://mta/elt/
LANDING = Path(os.environ.get("ELT_LANDING", "/tmp/elt_landing"))   # area landing sementara hasil Extract
DUCK_TMP = Path(os.environ.get("ELT_DUCKDB_TMP", "/tmp/elt_duckdb"))  # tempat DuckDB menumpahkan data antara
OUTPUT = Path(os.environ.get("ELT_OUTPUT", "output"))               # salinan dataset untuk dikumpulkan
WORKERS = int(os.environ.get("ELT_WORKERS", "6"))                   # unduhan dan unggahan paralel
# Uji cepat: isi ELT_DAY_LIMIT (misalnya 3) agar hanya N hari terakhir yang diproses.
# Bila kosong, seluruh hari diproses.
DAY_LIMIT = int(os.environ["ELT_DAY_LIMIT"]) if os.environ.get("ELT_DAY_LIMIT") else None
SCHEMA = "elt"
print(f"target storage = s3://{BUCKET}/{PREFIX}/ dan PostgreSQL skema {SCHEMA} | landing = {LANDING} | "
      f"workers = {WORKERS} | batas hari = {DAY_LIMIT or 'tanpa batas'}")

# %% [markdown] tags=["mta-live"]
# # Bagian A — Jalur Batch
# ## 1. Extract — Data Extraction
# ### 1a. Mengidentifikasi dan mengakses sumber data
# | Hal | Keterangan |
# |---|---|
# | Sumber | MTA Subway Hourly Ridership: Beginning 2025, portal data.ny.gov |
# | Lokasi | `https://data.ny.gov/resource/5wq4-mkjj` (SODA API) |
# | Format | CSV per halaman (maksimal 500.000 baris), diurutkan menurut `:id` |
# | Akses | HTTP GET tanpa autentikasi; *retry* dengan jeda eksponensial untuk HTTP 429/5xx |
# | Pembaruan | Mingguan; setiap pembaruan juga merevisi baris beberapa bulan terakhir |
#
# Agar ekstraksi bisa dibuat inkremental, server lebih dahulu ditanya *fingerprint* tiap hari:
# jumlah baris, total `ridership`, total `transfers`, dan `max(:updated_at)`.

# %% tags=["mta-live"]
SOURCE_SCHEMA = pa.schema([
    ("transit_timestamp", pa.timestamp("us")),
    ("transit_mode", pa.string()),
    ("station_complex_id", pa.string()),
    ("station_complex", pa.string()),
    ("borough", pa.string()),
    ("payment_method", pa.string()),
    ("fare_class_category", pa.string()),
    ("ridership", pa.float64()),
    ("transfers", pa.float64()),
    ("latitude", pa.float64()),
    ("longitude", pa.float64()),
    ("georeference", pa.string()),
])
COLUMNS = SOURCE_SCHEMA.names
_thread_local = threading.local()  # satu requests.Session untuk setiap thread unduhan


def http_get(url: str, params: dict | None = None, retries: int = 8) -> requests.Response:
    """GET dengan jeda eksponensial bila server sibuk (HTTP 429/5xx) atau jaringan bermasalah."""
    if not hasattr(_thread_local, "session"):
        _thread_local.session = requests.Session()
    for attempt in range(retries + 1):
        try:
            response = _thread_local.session.get(url, params=params, timeout=(15, 600))
            if response.status_code == 200:
                _ = response.content  # unduh isinya sekarang agar galat jaringan ikut diulang
                return response
            if response.status_code != 429 and response.status_code < 500:
                raise ValueError(f"HTTP {response.status_code}: {response.text[:200]}")
            reason = f"HTTP {response.status_code}"
        except requests.RequestException as error:
            reason = type(error).__name__
        if attempt == retries:
            raise RuntimeError(f"{url} gagal setelah {retries + 1} percobaan: {reason}")
        time.sleep(min(2 ** attempt, 120) + random.random())


def as_utc(text: str) -> pd.Timestamp:
    """Timestamp dari server; yang tidak berzona waktu dianggap UTC."""
    timestamp = pd.Timestamp(text)
    return timestamp.tz_localize("UTC") if timestamp.tzinfo is None else timestamp


FINGERPRINT_QUERY = {
    "$select": "date_trunc_ymd(transit_timestamp) AS day_start, count(*) AS row_count, "
               "sum(ridership) AS ridership_sum, sum(transfers) AS transfers_sum, "
               "max(:updated_at) AS last_updated",
    "$group": "day_start",
    "$order": "day_start",
    "$limit": 10000,
}


def server_fingerprints() -> pd.DataFrame:
    """Fingerprint tiap hari menurut server: jumlah baris, total ridership dan transfers,
    serta waktu revisi terakhir. Hari yang fingerprint-nya berubah perlu diekstraksi ulang."""
    rows = http_get(SOURCE_URL + ".json", FINGERPRINT_QUERY).json()
    return pd.DataFrame({
        "day": [dt.date.fromisoformat(row["day_start"][:10]) for row in rows],
        "rows": [int(row["row_count"]) for row in rows],
        "ridership": [round(float(row["ridership_sum"])) for row in rows],
        "transfers": [round(float(row["transfers_sum"])) for row in rows],
        "updated_at": [as_utc(row["last_updated"]) for row in rows],
    })


started = time.time()
server = server_fingerprints()
log.info("Sumber dapat diakses: %d hari (%s s.d. %s), %s baris di server (%.0f detik)",
         len(server), server.day.min(), server.day.max(), f"{server.rows.sum():,}",
         time.time() - started)
server.tail()

# %% [markdown] tags=["mta-live"]
# ### 1b. Menentukan hari yang perlu diekstraksi
# Setiap berkas mentah yang sudah dimuat tercatat di katalog `elt.raw_ridership_file` beserta fingerprint server saat
# diekstraksi. Hari yang fingerprint-nya berbeda (atau belum ada di katalog) perlu diekstraksi. Karena data mentah
# hari lain sudah tersimpan di target storage, **hanya hari yang berubah** yang diambil ulang; ETL Minggu 10 harus
# mengekstraksi ulang seluruh hari pada bulan yang berubah karena data mentahnya tidak disimpan.

# %% tags=["mta-live"]
DDL = f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA};

-- Katalog data mentah: satu baris per berkas bronze. Revisi MTA menjadi berkas baru;
-- berkas lama tetap tersimpan dengan is_current = false.
CREATE TABLE IF NOT EXISTS {SCHEMA}.raw_ridership_file (
    object_key        text PRIMARY KEY,
    day               date NOT NULL,
    rows              bigint NOT NULL,
    ridership         bigint NOT NULL,
    transfers         bigint NOT NULL,
    source_updated_at timestamptz NOT NULL,
    bytes             bigint NOT NULL,
    md5               text NOT NULL,
    extracted_at      timestamptz NOT NULL,
    loaded_at         timestamptz NOT NULL,
    is_current        boolean NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS raw_ridership_file_current
    ON {SCHEMA}.raw_ridership_file (day) WHERE is_current;

-- Bulan silver dan kapan dibangun dari bronze
CREATE TABLE IF NOT EXISTS {SCHEMA}.silver_month (
    month     date PRIMARY KEY,
    rows      bigint NOT NULL,
    ridership bigint NOT NULL,
    raw_files integer NOT NULL,
    built_at  timestamptz NOT NULL
);

-- Salinan gold: dimensi
CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_station (
    station_complex_id text PRIMARY KEY,
    station_complex    text NOT NULL,
    borough            text NOT NULL,
    transit_mode       text NOT NULL,
    latitude           double precision NOT NULL,
    longitude          double precision NOT NULL
);
CREATE TABLE IF NOT EXISTS {SCHEMA}.dim_date (
    date        date PRIMARY KEY,
    year        smallint NOT NULL,
    month       smallint NOT NULL,
    day         smallint NOT NULL,
    day_of_week smallint NOT NULL,
    is_weekend  boolean NOT NULL
);

-- Salinan gold: fakta (agregat)
CREATE TABLE IF NOT EXISTS {SCHEMA}.fact_ridership_hourly (
    hour              timestamp NOT NULL,
    payment_method    text NOT NULL,
    ridership         bigint NOT NULL,
    transfers         bigint NOT NULL,
    is_dst_transition boolean NOT NULL,
    PRIMARY KEY (hour, payment_method)
);
CREATE TABLE IF NOT EXISTS {SCHEMA}.fact_ridership_daily_station (
    day                date NOT NULL,
    station_complex_id text NOT NULL,
    ridership          bigint NOT NULL,
    transfers          bigint NOT NULL,
    omny_ridership     bigint NOT NULL,
    PRIMARY KEY (day, station_complex_id)
);
CREATE TABLE IF NOT EXISTS {SCHEMA}.fact_ridership_daily_fare_class (
    day                 date NOT NULL,
    fare_class_category text NOT NULL,
    ridership           bigint NOT NULL,
    PRIMARY KEY (day, fare_class_category)
);

-- Hasil inspeksi kualitas per bulan dan log setiap run pipeline
CREATE TABLE IF NOT EXISTS {SCHEMA}.quality_month (
    month date NOT NULL,
    rule  text NOT NULL,
    rows  bigint NOT NULL,
    PRIMARY KEY (month, rule)
);
CREATE TABLE IF NOT EXISTS {SCHEMA}.pipeline_run (
    run_id             uuid PRIMARY KEY,
    started_at         timestamptz NOT NULL,
    finished_at        timestamptz,
    status             text NOT NULL,
    stage              text,
    days_extracted     integer,
    rows_extracted     bigint,
    files_loaded       integer,
    months_transformed text,
    message            text
);
"""

pg = psycopg.connect(application_name="elt-notebook", autocommit=True)
version = pg.execute("SELECT version()").fetchone()[0]
log.info("Terhubung ke PostgreSQL: database %s di %s (%s)",
         pg.info.dbname, pg.info.host, version.split(",")[0])
pg.execute(DDL)


def pg_value(sql: str, params: tuple = ()):
    """Satu nilai dari kueri PostgreSQL."""
    return pg.execute(sql, params).fetchone()[0]


def pg_frame(sql: str, columns: list[str], params: tuple = ()) -> pd.DataFrame:
    """Hasil kueri PostgreSQL sebagai DataFrame."""
    return pd.DataFrame(pg.execute(sql, params).fetchall(), columns=columns)


def stored_fingerprints() -> pd.DataFrame:
    """Fingerprint server untuk berkas mentah yang sedang aktif di katalog."""
    return pg_frame(
        f"SELECT day, rows, ridership, transfers, source_updated_at "
        f"FROM {SCHEMA}.raw_ridership_file WHERE is_current",
        ["day", "rows", "ridership", "transfers", "updated_at"])


def month_start(day: dt.date) -> dt.date:
    return day.replace(day=1)


def next_month(month: dt.date) -> dt.date:
    return month_start(month + dt.timedelta(days=32))


def plan_days(server: pd.DataFrame, stored: pd.DataFrame) -> tuple[list[dt.date], list[dt.date]]:
    """Hari yang perlu diekstraksi (baru atau fingerprint-nya berubah) dan hari yang hilang dari server."""
    columns = ["rows", "ridership", "transfers", "updated_at"]
    now = server.set_index("day")[columns]
    before = stored.set_index("day")[columns] if len(stored) else now.iloc[0:0]
    joined = now.merge(before, left_index=True, right_index=True, how="left",
                       suffixes=("", "_before"))
    changed = pd.Series(False, index=joined.index)
    for column in columns:
        changed |= joined[column] != joined[f"{column}_before"]
    removed = sorted(set(before.index) - set(now.index))
    return sorted(joined.index[changed]), removed


stored = stored_fingerprints()
days_to_extract, removed_days = plan_days(server, stored)
if DAY_LIMIT:  # uji cepat: hanya N hari terakhir
    days_to_extract = days_to_extract[-DAY_LIMIT:]
log.info("%d hari sudah ada di bronze; perlu ekstraksi %d hari (baru atau direvisi); "
         "%d hari hilang dari server", len(stored), len(days_to_extract), len(removed_days))

# %% [markdown] tags=["mta-live"]
# ### 1c. Melakukan ekstraksi data
# Setiap hari diambil per halaman 500.000 baris dan dicek jumlah barisnya terhadap fingerprint server (diulang sampai
# tiga kali bila berbeda). Hasilnya ditulis apa adanya sebagai Parquet di area *landing*, satu berkas per hari, dengan
# 12 kolom dan tipe data sumber. Tidak ada baris atau nilai yang diubah; area landing hanya tempat transit sebelum Load.

# %% tags=["mta-live"]
PAGE_SIZE = 500_000  # baris per halaman SODA


class Extracted(NamedTuple):
    """Satu berkas hasil Extract di area landing."""
    day: dt.date
    rows: int
    path: Path
    bytes: int
    md5: str
    extracted_at: dt.datetime


def csv_to_table(content: bytes) -> pa.Table:
    """CSV dari SODA → tabel Arrow dengan skema sumber. Halaman kosong → tabel kosong."""
    if not content.strip():
        return SOURCE_SCHEMA.empty_table()
    options = pacsv.ConvertOptions(column_types=SOURCE_SCHEMA, include_columns=COLUMNS,
                                   strings_can_be_null=True)
    table = pacsv.read_csv(io.BytesIO(content), convert_options=options)
    return table.select(COLUMNS).cast(SOURCE_SCHEMA)


def download_day(day: dt.date) -> pa.Table:
    """Semua baris satu hari, diambil per halaman."""
    next_day = day + dt.timedelta(days=1)
    where = (f"transit_timestamp >= '{day}T00:00:00' "
             f"AND transit_timestamp < '{next_day}T00:00:00'")
    pages, offset = [], 0
    while True:
        params = {"$where": where, "$order": ":id", "$limit": PAGE_SIZE, "$offset": offset}
        page = csv_to_table(http_get(SOURCE_URL + ".csv", params).content)
        pages.append(page)
        if page.num_rows < PAGE_SIZE:  # halaman terakhir
            return pa.concat_tables(pages)
        offset += PAGE_SIZE


def md5_of(path: Path) -> str:
    return hashlib.md5(path.read_bytes()).hexdigest()


def extract_day(day: dt.date, expected_rows: int) -> Extracted:
    """Mengunduh satu hari ke berkas Parquet di landing. Bila jumlah barisnya berbeda dengan
    fingerprint server, unduhan diulang (paling banyak tiga kali)."""
    for attempt in range(3):
        table = download_day(day)
        if table.num_rows == expected_rows:
            path = LANDING / f"{day}.parquet"
            pq.write_table(table, path, compression="zstd")
            return Extracted(day, table.num_rows, path, path.stat().st_size, md5_of(path),
                             dt.datetime.now(dt.timezone.utc))
        time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"{day}: jumlah baris tetap berbeda dengan server")


def extract(days: list[dt.date], fingerprints: pd.DataFrame) -> dict[dt.date, Extracted]:
    """Tahap Extract: mengunduh hari-hari yang diminta secara paralel ke area landing."""
    log.info("Proses Extract dimulai: %d hari", len(days))
    shutil.rmtree(LANDING, ignore_errors=True)
    LANDING.mkdir(parents=True)
    expected = fingerprints.set_index("day")["rows"]
    files = {}
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = [pool.submit(extract_day, day, int(expected[day])) for day in days]
        for done, future in enumerate(as_completed(futures), start=1):
            item = future.result()
            files[item.day] = item
            if done % 50 == 0 or done == len(futures):
                rows = sum(f.rows for f in files.values())
                log.info("  %d/%d hari diekstraksi (%s baris)", done, len(futures), f"{rows:,}")
    total = sum(f.rows for f in files.values())
    log.info("Proses Extract selesai: %s baris dari %d hari di area landing %s",
             f"{total:,}", len(files), LANDING)
    return dict(sorted(files.items()))


started = time.time()
extracted = extract(days_to_extract, server)
extract_seconds = time.time() - started
extracted_rows = sum(item.rows for item in extracted.values())
expected_rows = int(server[server.day.isin(days_to_extract)].rows.sum())  # menurut server
landing_mb = sum(item.bytes for item in extracted.values()) / 1e6
print(f"Waktu ekstraksi: {extract_seconds / 60:.1f} menit | {len(extracted)} berkas | "
      f"ukuran: {landing_mb:.0f} MB")

# %% [markdown] tags=["mta-live"]
# ### 1d. Pemeriksaan awal data
# Pemeriksaan dilakukan dengan DuckDB langsung di atas berkas Parquet hasil ekstraksi, sebelum data dimuat ke target
# storage. Pemeriksaan ini hanya membaca: tidak ada pembersihan atau transformasi.

# %% tags=["mta-live"]
DUCK_TMP.mkdir(parents=True, exist_ok=True)
duck = duckdb.connect()
duck.execute("SET memory_limit = '2GB'")
duck.execute("SET threads = 4")
duck.execute("SET preserve_insertion_order = false")
duck.execute("SET enable_progress_bar = false")
duck.execute("SET TimeZone = 'UTC'")
duck.execute(f"SET temp_directory = '{DUCK_TMP}'")


def duck_value(sql: str, params: list | None = None):
    """Satu nilai dari kueri DuckDB."""
    return duck.execute(sql, params or []).fetchone()[0]


def create_landing_view() -> None:
    """View `landing` = semua berkas Parquet hasil Extract."""
    duck.execute(f"CREATE OR REPLACE VIEW landing AS SELECT * FROM read_parquet('{LANDING}/*.parquet')")


create_landing_view()
n_rows = duck_value("SELECT count(*) FROM landing")
raw_columns = duck.execute("DESCRIBE landing").df()[["column_name", "column_type"]]
n_cols = len(raw_columns)
print(f"Jumlah baris: {n_rows:,} | jumlah kolom: {n_cols}")
raw_columns

# %% tags=["mta-live"]
print("Contoh 5 baris data hasil ekstraksi:")
duck.execute("SELECT * FROM landing LIMIT 5").df()

# %% tags=["mta-live"]
KEY_COLUMNS = ["transit_timestamp", "station_complex_id", "payment_method", "fare_class_category"]


def count_duplicates(columns: list[str], table: str) -> int:
    """Jumlah baris duplikat pada kolom tertentu.

    Agar hemat memori, yang dihitung lebih dahulu adalah hash 64-bit tiap baris. Hasilnya batas
    atas: bila tidak nol, baris yang hash-nya sama dibandingkan lagi dengan nilai aslinya.
    """
    cols = ", ".join(columns)
    upper_bound = duck_value(f"SELECT count(*) - count(DISTINCT hash({cols})) FROM {table}")
    if upper_bound == 0:
        return 0
    return int(duck_value(f"""
        SELECT coalesce(sum(n - 1), 0)
        FROM (
            SELECT count(*) AS n
            FROM {table}
            WHERE hash({cols}) IN (
                SELECT hash({cols}) FROM {table} GROUP BY 1 HAVING count(*) > 1)
            GROUP BY {cols}
            HAVING count(*) > 1
        )"""))


null_counts = ", ".join(f"count(*) - count({column}) AS {column}" for column in COLUMNS)
missing = duck.execute(f"SELECT {null_counts} FROM landing").df().iloc[0].to_frame("nilai_kosong")
dup_rows = count_duplicates(COLUMNS, "landing")
dup_keys = count_duplicates(KEY_COLUMNS, "landing")
print(f"Baris duplikat persis: {dup_rows:,} | "
      f"duplikat kunci (timestamp, stasiun, metode, kategori tarif): {dup_keys:,}")
missing.T

# %% tags=["mta-live"]
summary_before = {
    "baris": n_rows,
    "kolom": n_cols,
    "nilai_kosong": int(missing["nilai_kosong"].sum()),
    "duplikat_kunci": dup_keys,
    "tipe ridership/transfers": duck_value("SELECT typeof(any_value(ridership)) FROM landing"),
    "total ridership": duck_value("SELECT sum(ridership) FROM landing"),
    "total transfers": duck_value("SELECT sum(transfers) FROM landing"),
}
pd.Series(summary_before, name="kondisi awal")

# %% [markdown] tags=["mta-live"]
# ## 2. Load — Raw Data Loading
# ### 2a. Menghubungkan program dengan target storage
# Target storage yang dipilih pada Minggu 9 adalah **MinIO** (penyimpanan objek kompatibel S3) sebagai *data lake*
# dan **PostgreSQL** sebagai *warehouse*. Program terhubung ke MinIO lewat `boto3` (unggah dan daftar objek) dan lewat
# ekstensi `httpfs` DuckDB (membaca dan menulis Parquet langsung di MinIO).

# %% tags=["mta-live"]
s3 = boto3.client(
    "s3", endpoint_url=f"http://{S3_ENDPOINT}", region_name="us-east-1",
    config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 8, "mode": "standard"},
                  max_pool_connections=2 * WORKERS))
# Berkas harian < 64 MB diunggah dalam satu bagian, sehingga ETag di MinIO = MD5 isi berkas.
SINGLE_PART = TransferConfig(multipart_threshold=64 * 2**20)
bucket_info = s3.head_bucket(Bucket=BUCKET)["ResponseMetadata"]["HTTPHeaders"]
log.info("Terhubung ke MinIO: endpoint %s, bucket %s (server %s)",
         S3_ENDPOINT, BUCKET, bucket_info.get("server", "?"))

duck.execute("INSTALL httpfs; LOAD httpfs")


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


duck.execute(f"""
    CREATE OR REPLACE SECRET lake (
        TYPE s3, KEY_ID {sql_literal(os.environ['AWS_ACCESS_KEY_ID'])},
        SECRET {sql_literal(os.environ['AWS_SECRET_ACCESS_KEY'])},
        ENDPOINT {sql_literal(S3_ENDPOINT)}, URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")


def list_objects(prefix: str) -> pd.DataFrame:
    """Objek di bawah prefix (kunci, ukuran, ETag, waktu ubah)."""
    items = [
        (item["Key"], item["Size"], item["ETag"].strip('"'), item["LastModified"])
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
        for item in page.get("Contents", [])
    ]
    return pd.DataFrame(items, columns=["key", "bytes", "etag", "last_modified"])


def subprefixes(prefix: str) -> list[str]:
    """Folder langsung di bawah prefix."""
    page = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, Delimiter="/")
    return [item["Prefix"].removeprefix(prefix) for item in page.get("CommonPrefixes", [])]


for layer in ["bronze", "silver", "gold"]:
    print(f"Isi s3://{BUCKET}/{PREFIX}/{layer}/ sebelum Load:", subprefixes(f"{PREFIX}/{layer}/") or "kosong")
print("(gtfs-rt dan gtfs-static adalah data jalur streaming di Bagian B; ridership belum ada)")
print("DuckDB dapat membaca MinIO:",
      duck_value(f"SELECT count(*) FROM glob('s3://{BUCKET}/{PREFIX}/*/*')") >= 0)

# %% [markdown] tags=["mta-live"]
# ### 2b. Menentukan struktur penyimpanan raw data
# | Lokasi | Isi | Lapisan |
# |---|---|---|
# | `s3://mta/elt/bronze/ridership/YYYY-MM/YYYY-MM-DD/<waktu ekstraksi>.parquet` | Data mentah per hari, 12 kolom sumber, apa adanya. Revisi MTA disimpan sebagai berkas baru; berkas lama tidak ditimpa | **Raw** (bronze) |
# | PostgreSQL `elt.raw_ridership_file` | Katalog berkas mentah: hari, jumlah baris, fingerprint server, ukuran, MD5, versi aktif | Katalog raw |
# | `s3://mta/elt/silver/ridership/year=YYYY/month=MM/part-0.parquet` | Baris bersih dan fitur turunan | Hasil transformasi |
# | `s3://mta/elt/gold/<mart>/…` | Agregat dan dimensi | Hasil transformasi |
# | PostgreSQL `elt.fact_*`, `elt.dim_*` | Salinan gold untuk dibaca dashboard | Hasil transformasi |
#
# Nama lapisan mengikuti rancangan Minggu 9: **bronze = data mentah**, **silver dan gold = hasil transformasi**.
# Data mentah dan hasil transformasi berada di prefix yang berbeda sehingga keduanya tidak tercampur.

# %% tags=["mta-live"]
TABLE_COLUMNS_SQL = """
    SELECT table_name,
           string_agg(column_name || ' ' || data_type, ', ' ORDER BY ordinal_position)
    FROM information_schema.columns
    WHERE table_schema = %s AND table_name LIKE %s
    GROUP BY table_name
    ORDER BY table_name"""
pg_frame(TABLE_COLUMNS_SQL, ["tabel", "kolom dan tipe"], (SCHEMA, "raw%"))

# %% [markdown] tags=["mta-live"]
# ### 2c. Melakukan loading raw data
# Berkas hasil Extract diunggah **byte demi byte** ke bronze (tanpa dibaca ulang atau diubah). Setelah diunggah,
# ETag objek di MinIO dibandingkan dengan MD5 berkas lokal; berkas baru dicatat di katalog dan versi lama hari yang
# sama ditandai `is_current = false` dalam satu transaksi.

# %% tags=["mta-live"]
INSERT_RAW_FILE = f"""
    INSERT INTO {SCHEMA}.raw_ridership_file
        (object_key, day, rows, ridership, transfers, source_updated_at, bytes, md5,
         extracted_at, loaded_at, is_current)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, now(), true)"""


def bronze_key(item: Extracted) -> str:
    return (f"{PREFIX}/bronze/ridership/{item.day:%Y-%m}/{item.day}/"
            f"{item.extracted_at:%Y%m%dT%H%M%SZ}.parquet")


def upload(item: Extracted) -> str:
    """Mengunggah satu berkas apa adanya, lalu memastikan isi di MinIO identik (ETag = MD5)."""
    key = bronze_key(item)
    s3.upload_file(str(item.path), BUCKET, key, Config=SINGLE_PART)
    etag = s3.head_object(Bucket=BUCKET, Key=key)["ETag"].strip('"')
    if etag != item.md5:
        raise RuntimeError(f"{key}: isi di MinIO berbeda dengan berkas hasil Extract")
    return key


def load_raw(files: dict[dt.date, Extracted], fingerprints: pd.DataFrame,
             removed: list[dt.date]) -> int:
    """Tahap Load: data mentah ke bronze, lalu katalog di PostgreSQL. Mengembalikan jumlah berkas."""
    log.info("Proses Load dimulai: %d berkas mentah ke s3://%s/%s/bronze/ridership/",
             len(files), BUCKET, PREFIX)
    fingerprint = fingerprints.set_index("day")
    keys = {}
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futures = {pool.submit(upload, item): day for day, item in files.items()}
        for future in as_completed(futures):
            keys[futures[future]] = future.result()
    with pg.transaction(), pg.cursor() as cur:
        cur.execute(f"UPDATE {SCHEMA}.raw_ridership_file SET is_current = false "
                    "WHERE is_current AND day = ANY(%s)", (list(files) + list(removed),))
        cur.executemany(INSERT_RAW_FILE, [
            (keys[day], day, item.rows, int(fingerprint.ridership[day]),
             int(fingerprint.transfers[day]), fingerprint.updated_at[day].to_pydatetime(),
             item.bytes, item.md5, item.extracted_at)
            for day, item in files.items()])
    log.info("Raw data berhasil dimuat ke storage: %d berkas, %s baris, %.0f MB",
             len(keys), f"{sum(i.rows for i in files.values()):,}",
             sum(i.bytes for i in files.values()) / 1e6)
    return len(keys)


started = time.time()
files_loaded = load_raw(extracted, server, removed_days)
load_seconds = time.time() - started
print(f"Waktu load: {load_seconds:.0f} detik")

# %% [markdown] tags=["mta-live"]
# ### 2d. Memeriksa hasil penyimpanan
# Pemeriksaan membandingkan katalog, daftar objek di MinIO, dan isi yang dibaca kembali oleh DuckDB **dari MinIO**.

# %% tags=["mta-live"]
def current_raw_files() -> pd.DataFrame:
    """Berkas mentah aktif menurut katalog, satu per hari."""
    files = pg_frame(f"""
        SELECT object_key, day, rows, bytes, md5, loaded_at
        FROM {SCHEMA}.raw_ridership_file WHERE is_current ORDER BY day""",
        ["object_key", "day", "rows", "bytes", "md5", "loaded_at"])
    files["month"] = files.day.map(month_start)
    return files


def s3_list(keys) -> str:
    """Daftar URL s3:// untuk read_parquet DuckDB."""
    return "[" + ", ".join(f"'s3://{BUCKET}/{key}'" for key in keys) + "]"


def create_bronze_view(keys, name: str = "bronze") -> None:
    """View DuckDB di atas berkas mentah di MinIO."""
    duck.execute(f"CREATE OR REPLACE VIEW {name} AS SELECT * FROM read_parquet({s3_list(keys)})")


def check_raw_storage() -> dict:
    """Katalog vs objek di MinIO: keberadaan, ukuran, dan MD5 (ETag) setiap berkas mentah aktif."""
    catalog = current_raw_files()
    objects = list_objects(f"{PREFIX}/bronze/ridership/").set_index("key")
    found = catalog.object_key.isin(objects.index)
    same_md5 = catalog.object_key.map(objects.etag).eq(catalog.md5)
    same_size = catalog.object_key.map(objects.bytes).eq(catalog.bytes)
    return {
        "berkas aktif di katalog": len(catalog),
        "berkas mentah di MinIO (semua versi)": len(objects),
        "berkas aktif ditemukan di MinIO": int(found.sum()),
        "ukuran sama": int(same_size.sum()),
        "MD5 sama (isi identik)": int(same_md5.sum()),
        "ukuran total MinIO (MB)": round(objects.bytes.sum() / 1e6, 1),
    }


raw_storage = check_raw_storage()
catalog = current_raw_files()
create_bronze_view(catalog.object_key)
stored_rows = duck_value("SELECT count(*) FROM bronze")
rows_per_day = duck.execute("""
    SELECT CAST(transit_timestamp AS DATE) AS day, count(*) AS rows
    FROM bronze GROUP BY 1""").df()
rows_per_day["day"] = pd.to_datetime(rows_per_day.day).dt.date
day_mismatch = (catalog.set_index("day").rows
                .sub(rows_per_day.set_index("day").rows, fill_value=0).ne(0).sum())
bronze_columns = duck.execute("DESCRIBE bronze").df()[["column_name", "column_type"]]
same_structure = bronze_columns.equals(raw_columns)
load_check = pd.Series({
    **raw_storage,
    "baris dibaca kembali dari MinIO": f"{stored_rows:,}",
    "baris hasil Extract": f"{extracted_rows:,}",
    "hari dengan jumlah baris berbeda": int(day_mismatch),
    "kolom dan tipe sama dengan hasil Extract": same_structure,
}, name="hasil Load")
load_check

# %% tags=["mta-live"]
print("Contoh 5 baris data mentah yang dibaca kembali dari MinIO:")
duck.execute("SELECT * FROM bronze ORDER BY transit_timestamp DESC LIMIT 5").df()

# %% [markdown] tags=["mta-live"]
# Data mentah sudah tersimpan dan terbukti identik di target storage, sehingga area landing dihapus. Mulai titik ini
# satu-satunya salinan data mentah adalah bronze di MinIO, dan seluruh transformasi membaca dari sana.

# %% tags=["mta-live"]
shutil.rmtree(LANDING, ignore_errors=True)
print("Area landing dihapus:", not LANDING.exists())

# %% [markdown] tags=["mta-live"]
# ## 3. Transform — Data Transformation
# ### 3a. Data Inspection — identifikasi kondisi dan permasalahan data
# DuckDB membaca bronze langsung dari MinIO. Dua belas aturan kualitas dari bagian IV notebook proyek diperiksa
# sekaligus per bulan; kolom *dampak* menjelaskan akibatnya bila tidak ditangani.

# %% tags=["mta-live"]
NY = ZoneInfo("America/New_York")


def dst_transition_hours(first: dt.datetime, last: dt.datetime) -> list[dt.datetime]:
    """Jam lokal New York yang tidak ada atau terjadi dua kali karena peralihan DST."""
    hours = []
    hour = first.replace(minute=0, second=0, microsecond=0)
    while hour <= last:
        offset_first = hour.replace(tzinfo=NY, fold=0).utcoffset()
        offset_second = hour.replace(tzinfo=NY, fold=1).utcoffset()
        if offset_first != offset_second:
            hours.append(hour)
        hour += dt.timedelta(hours=1)
    return hours


# Baris pada jam peralihan DST. Daftar jamnya ada di tabel bantu dst_hour yang dibangun ulang setiap run.
IS_DST_HOUR = "transit_timestamp IN (SELECT hour FROM dst_hour)"


def build_helper_tables() -> None:
    """Tabel bantu dari seluruh bronze aktif, dibangun ulang setiap run:
    `station_mode` (moda dominan tiap kompleks stasiun) dan `dst_hour` (jam peralihan DST)."""
    duck.execute("""
        CREATE OR REPLACE TABLE station_mode AS
        SELECT station_complex_id, arg_max(transit_mode, n) AS station_mode
        FROM (
            SELECT station_complex_id, transit_mode, count(*) AS n
            FROM bronze
            GROUP BY ALL
        )
        GROUP BY ALL""")
    first, last = duck.execute(
        "SELECT min(transit_timestamp), max(transit_timestamp) FROM bronze").fetchone()
    duck.execute("CREATE OR REPLACE TABLE dst_hour (hour TIMESTAMP)")
    hours = dst_transition_hours(first, last)
    if hours:
        duck.executemany("INSERT INTO dst_hour VALUES (?)", [(hour,) for hour in hours])


build_helper_tables()


class Rule(NamedTuple):
    condition: str  # kondisi SQL untuk baris yang melanggar
    impact: str     # akibatnya bila tidak ditangani
    blocking: bool  # True = tidak bisa diperbaiki otomatis, pipeline berhenti


GEO_POINT = "string_split(trim(georeference, 'POINT ()'), ' ')"  # "POINT (lon lat)" → [lon, lat]
RULES = {
    "missing_value": Rule(
        " OR ".join(f"{column} IS NULL" for column in COLUMNS),
        "Baris tidak lengkap tidak bisa diagregasi", blocking=True),
    "invalid_category": Rule(
        "transit_mode NOT IN ('subway', 'staten_island_railway', 'tram') "
        "OR payment_method NOT IN ('omny', 'metrocard') "
        "OR borough NOT IN ('Bronx', 'Brooklyn', 'Manhattan', 'Queens', 'Staten Island')",
        "Kategori salah membuat grup baru", blocking=True),
    "nonpositive_ridership": Rule(
        "ridership <= 0",
        "Baris tanpa penumpang tidak bermakna", blocking=True),
    "negative_transfers": Rule(
        "transfers < 0",
        "Total transfer menjadi lebih kecil dari seharusnya", blocking=False),
    "transfers_exceed_ridership": Rule(
        "transfers > ridership",
        "Transfer tidak mungkin melebihi penumpang", blocking=True),
    "non_integer_count": Rule(
        "ridership <> floor(ridership) OR transfers <> floor(transfers)",
        "Hitungan orang harus bilangan bulat", blocking=True),
    "outside_nyc": Rule(
        "latitude NOT BETWEEN 40.47 AND 40.92 OR longitude NOT BETWEEN -74.26 AND -73.70",
        "Peta stasiun salah", blocking=True),
    "not_on_hour": Rule(
        "date_trunc('hour', transit_timestamp) <> transit_timestamp",
        "Data per jam tidak sejajar", blocking=True),
    "fare_class_payment_mismatch": Rule(
        "lower(split_part(fare_class_category, ' - ', 1)) <> payment_method",
        "Kategori tarif bertentangan dengan metode", blocking=True),
    "station_mode_mismatch": Rule(
        "transit_mode <> station_mode",
        "Satu stasiun tercatat dengan dua moda", blocking=False),
    "georeference_mismatch": Rule(
        f"CAST({GEO_POINT}[1] AS DOUBLE) <> longitude "
        f"OR CAST({GEO_POINT}[2] AS DOUBLE) <> latitude",
        "Koordinat ganda tidak konsisten", blocking=True),
    "dst_transition_hour": Rule(
        IS_DST_HOUR,
        "Jam peralihan DST bisa berisi dua jam atau kosong", blocking=False),
}


def violations_by_month(table: str = "bronze") -> pd.DataFrame:
    """Jumlah baris yang melanggar tiap aturan, per bulan."""
    filters = ", ".join(f"count(*) FILTER ({rule.condition}) AS {name}"
                        for name, rule in RULES.items())
    frame = duck.execute(f"""
        SELECT CAST(date_trunc('month', transit_timestamp) AS DATE) AS month, {filters}
        FROM {table} JOIN station_mode USING (station_complex_id)
        GROUP BY 1 ORDER BY 1""").df()
    frame["month"] = pd.to_datetime(frame.month).dt.date
    return frame.set_index("month")


started = time.time()
monthly_violations = violations_by_month()
violations = monthly_violations.sum()
bronze_dup_keys = count_duplicates(KEY_COLUMNS, "bronze")
inspection = pd.DataFrame({
    "pelanggaran": violations,
    "dampak": {name: rule.impact for name, rule in RULES.items()},
})
print(f"Inspeksi {stored_rows:,} baris mentah di MinIO selesai dalam {time.time() - started:.0f} detik | "
      f"duplikat kunci: {bronze_dup_keys:,} | tipe ridership/transfers: "
      f"{bronze_columns.set_index('column_name').column_type['ridership']}")
inspection

# %% [markdown] tags=["mta-live"]
# **Permasalahan yang ditemukan dan penanganannya**
#
# | Masalah | Atribut | Penanganan | Alasan |
# |---|---|---|---|
# | Moda tidak konsisten dalam satu kompleks | `transit_mode` | Diganti moda dominan kompleks (*standardization*) | Kompleks St George adalah stasiun Staten Island Railway |
# | `transfers` negatif (nilai tidak valid) | `transfers` | Diubah menjadi 0 (*invalid data handling*) | Hitungan orang tidak mungkin negatif; jumlah perubahannya dicatat |
# | Tipe data tidak sesuai (hitungan bertipe desimal) | `ridership`, `transfers` | Diubah ke bilangan bulat (*type conversion*) | Tidak ada pecahan (aturan `non_integer_count` = 0) |
# | Jam peralihan DST | `transit_timestamp` | Tidak dihapus, ditandai `is_dst_transition` | Datanya asli; menghapusnya menghilangkan penumpang |
# | Atribut tidak relevan (berulang) | `georeference` | Dibuang setelah divalidasi | Isinya sama dengan `latitude` dan `longitude` |
#
# Aturan lain (nilai kosong, kategori salah, koordinat di luar NYC, dan seterusnya) serta duplikat kunci bernilai 0
# sehingga tidak perlu penanganan; pipeline akan berhenti bila aturan tersebut dilanggar pada data baru.

# %% tags=["mta-live"]
def check_blocking(violations: pd.Series) -> None:
    """Menghentikan pipeline bila ada pelanggaran aturan blocking (tidak bisa diperbaiki otomatis)."""
    blocking = {name: int(violations[name])
                for name, rule in RULES.items() if rule.blocking and violations[name]}
    if blocking:
        raise RuntimeError(f"Pelanggaran yang tidak bisa diperbaiki otomatis: {blocking}")


check_blocking(violations)
print("Tidak ada pelanggaran yang menghentikan pipeline.")

# %% [markdown] tags=["mta-live"]
# ### 3b–3c. Data Cleaning dan Data Transformation
# Transformasi berjalan **di dalam storage**: untuk setiap bulan, DuckDB membaca berkas bronze bulan itu dari MinIO,
# membersihkannya, lalu menulis hasilnya kembali ke MinIO sebagai `silver`. Agregat bulanan (`gold`) dibangun dari
# silver bulan yang sama, dan dimensi dibangun dari seluruh silver. Bronze hanya dibaca, tidak pernah ditulis.

# %% tags=["mta-live"]
LAKE = f"s3://{BUCKET}/{PREFIX}"
SILVER_GLOB = f"{LAKE}/silver/ridership/*/*/*.parquet"


def silver_path(month: dt.date) -> str:
    return f"{LAKE}/silver/ridership/year={month:%Y}/month={month:%m}/part-0.parquet"


def gold_month_path(mart: str, month: dt.date) -> str:
    return f"{LAKE}/gold/{mart}/year={month:%Y}/month={month:%m}/part-0.parquet"


def gold_path(mart: str) -> str:
    return f"{LAKE}/gold/{mart}/part-0.parquet"


# Data Cleaning dan fitur turunan: bronze satu bulan → silver
CLEAN_SQL = f"""
    SELECT
        transit_timestamp,
        -- fitur turunan
        CAST(transit_timestamp AS DATE) AS date,
        hour(transit_timestamp)         AS hour_of_day,
        isodow(transit_timestamp)       AS day_of_week,
        isodow(transit_timestamp) >= 6  AS is_weekend,
        {IS_DST_HOUR} AS is_dst_transition,
        -- standardisasi: moda dominan kompleks stasiun
        station_mode AS transit_mode,
        station_complex_id, station_complex, borough, payment_method, fare_class_category,
        -- konversi tipe; transfers negatif menjadi 0
        CAST(ridership AS INTEGER)              AS ridership,
        CAST(greatest(transfers, 0) AS INTEGER) AS transfers,
        latitude, longitude
        -- georeference dibuang karena isinya sama dengan latitude dan longitude
    FROM bronze_month JOIN station_mode USING (station_complex_id)
    ORDER BY transit_timestamp, station_complex_id, payment_method, fare_class_category
"""

# Data Transformation: agregat bulanan dari silver satu bulan → gold
MONTHLY_MARTS = {
    # jam × metode pembayaran
    "ridership_hourly": """
        SELECT transit_timestamp AS hour, payment_method,
               sum(ridership)::BIGINT     AS ridership,
               sum(transfers)::BIGINT     AS transfers,
               bool_or(is_dst_transition) AS is_dst_transition
        FROM {src}
        GROUP BY ALL ORDER BY ALL""",
    # hari × stasiun, termasuk penumpang OMNY
    "ridership_daily_station": """
        SELECT date AS day, station_complex_id,
               sum(ridership)::BIGINT AS ridership,
               sum(transfers)::BIGINT AS transfers,
               coalesce(sum(ridership) FILTER (payment_method = 'omny'), 0)::BIGINT
                   AS omny_ridership
        FROM {src}
        GROUP BY ALL ORDER BY ALL""",
    # hari × kategori tarif
    "ridership_daily_fare_class": """
        SELECT date AS day, fare_class_category, sum(ridership)::BIGINT AS ridership
        FROM {src}
        GROUP BY ALL ORDER BY ALL""",
}
# Dimensi dari seluruh silver → gold
FULL_MARTS = {
    # atribut terbaru tiap stasiun
    "dim_station": """
        SELECT station_complex_id,
               arg_max(station_complex, transit_timestamp) AS station_complex,
               arg_max(borough, transit_timestamp)         AS borough,
               any_value(transit_mode)                     AS transit_mode,
               arg_max(latitude, transit_timestamp)        AS latitude,
               arg_max(longitude, transit_timestamp)       AS longitude
        FROM {src}
        GROUP BY ALL ORDER BY ALL""",
    "dim_date": """
        SELECT DISTINCT date, year(date) AS year, month(date) AS month, day(date) AS day,
               day_of_week, is_weekend
        FROM {src}
        ORDER BY date""",
}


def copy_to_lake(query: str, path: str) -> None:
    duck.execute(f"COPY ({query}) TO '{path}' (FORMAT parquet, COMPRESSION zstd)")


def transform(months: list[dt.date]) -> dict[dt.date, tuple[int, int, int]]:
    """Tahap Transform: bronze (MinIO) → silver dan gold (MinIO) untuk bulan yang diminta.

    Mengembalikan {bulan: (baris silver, total ridership, jumlah berkas bronze)}.
    """
    log.info("Proses Transform dimulai: %d bulan", len(months))
    files = current_raw_files()
    built = {}
    for month in months:
        keys = files[files.month == month].object_key
        create_bronze_view(keys, "bronze_month")
        copy_to_lake(CLEAN_SQL, silver_path(month))  # Data Cleaning
        src = f"read_parquet('{silver_path(month)}', hive_partitioning = false)"
        for mart, sql in MONTHLY_MARTS.items():      # Data Transformation (agregasi)
            copy_to_lake(sql.format(src=src), gold_month_path(mart, month))
        rows, ridership = duck.execute(f"SELECT count(*), sum(ridership) FROM {src}").fetchone()
        built[month] = (rows, int(ridership), len(keys))
    for mart, sql in FULL_MARTS.items():
        copy_to_lake(sql.format(src=f"read_parquet('{SILVER_GLOB}', hive_partitioning = false)"),
                     gold_path(mart))
    log.info("Data berhasil ditransformasi: %d bulan silver, %d mart gold di %s",
             len(built), len(MONTHLY_MARTS) + len(FULL_MARTS), LAKE)
    return built


def create_transformed_views() -> None:
    """View DuckDB di atas hasil transformasi di MinIO: `silver` dan `gold_<mart>`."""
    duck.execute(f"CREATE OR REPLACE VIEW silver AS "
                 f"SELECT * FROM read_parquet('{SILVER_GLOB}', hive_partitioning = false)")
    for mart in MONTHLY_MARTS:
        duck.execute(f"CREATE OR REPLACE VIEW gold_{mart} AS SELECT * FROM "
                     f"read_parquet('{LAKE}/gold/{mart}/*/*/*.parquet', hive_partitioning = false)")
    for mart in FULL_MARTS:
        duck.execute(f"CREATE OR REPLACE VIEW gold_{mart} AS "
                     f"SELECT * FROM read_parquet('{gold_path(mart)}')")


months_to_transform = sorted({month_start(day) for day in extracted} |
                             {month_start(day) for day in removed_days})
started = time.time()
built = transform(months_to_transform)
transform_seconds = time.time() - started
create_transformed_views()
print(f"Waktu transformasi: {transform_seconds / 60:.1f} menit")
duck.execute("DESCRIBE silver").df()[["column_name", "column_type"]].T

# %% tags=["mta-live"]
print("Contoh data bersih dengan fitur turunan (dibaca dari silver di MinIO):")
duck.execute("SELECT * FROM silver WHERE is_dst_transition LIMIT 3").df()

# %% [markdown] tags=["mta-live"]
# **Transformasi yang diterapkan**
#
# | Transformasi | Hasil | Tujuan |
# |---|---|---|
# | *Feature creation* | `date`, `hour_of_day`, `day_of_week`, `is_weekend`, `is_dst_transition` | Analisis pola jam dan hari |
# | *Standardization*, *type conversion* | `transit_mode` seragam per stasiun; `ridership`/`transfers` INTEGER | Data konsisten untuk agregasi |
# | *Data aggregation* | gold `ridership_hourly` (jam × metode) | Grafik jam sibuk seluruh jaringan |
# | *Data aggregation* | gold `ridership_daily_station` (hari × stasiun, termasuk OMNY) | Analisis per stasiun |
# | *Data aggregation* | gold `ridership_daily_fare_class` (hari × kategori tarif) | Analisis kategori tarif |
# | *Attribute transformation* | gold `dim_station`, `dim_date` | Atribut stasiun dan tanggal tidak diulang di setiap baris fakta |
#
# *Encoding* atribut kategorikal tidak diterapkan karena kategori (moda, wilayah, metode pembayaran, kategori tarif)
# dibaca sebagai teks oleh analisis dan dashboard. Penggabungan sumber juga tidak diperlukan di jalur batch karena
# datanya berasal dari satu *dataset*; penggabungan dua sumber terjadi di jalur streaming (bagian B3).

# %% [markdown] tags=["mta-live"]
# ### 3d. Data Validation — validasi hasil transformasi
# Validasi membaca kembali silver dan gold dari MinIO dan membandingkannya dengan bronze. Gold hanya disalin ke
# PostgreSQL bila kesepuluh cek lulus.

# %% tags=["mta-live"]
def count_rows(where: str, table: str = "silver") -> int:
    return duck_value(f"SELECT count(*) FROM {table} WHERE {where}")


REQUIRED = ["transit_timestamp", "station_complex_id", "payment_method", "ridership", "transfers"]


def measure_transformed() -> dict:
    """Besaran silver dan gold yang diperiksa validasi."""
    types = {row[0]: row[1] for row in duck.execute("DESCRIBE silver").fetchall()}
    return {
        "rows": duck_value("SELECT count(*) FROM silver"),
        "columns": len(types),
        "count_type": types["ridership"],
        "transfers_type": types["transfers"],
        "missing": count_rows(" OR ".join(f"{column} IS NULL" for column in REQUIRED)),
        "negative_transfers": count_rows("transfers < 0"),
        "duplicate_keys": count_duplicates(KEY_COLUMNS, "silver"),
        "max_modes_per_station": duck_value("""
            SELECT max(n) FROM (
                SELECT count(DISTINCT transit_mode) AS n FROM silver GROUP BY station_complex_id)"""),
        "duplicate_station_days": duck_value(
            "SELECT count(*) - count(DISTINCT (day, station_complex_id)) "
            "FROM gold_ridership_daily_station"),
        "ridership": duck_value("SELECT sum(ridership) FROM silver"),
        "transfers": duck_value("SELECT sum(transfers) FROM silver"),
        "ridership_hourly": duck_value("SELECT sum(ridership) FROM gold_ridership_hourly"),
        "ridership_daily_station": duck_value(
            "SELECT sum(ridership) FROM gold_ridership_daily_station"),
    }


def validate(after: dict, raw_rows: int, raw_ridership: float) -> dict[str, bool]:
    """Sepuluh cek setelah transformasi. Gold hanya disalin ke PostgreSQL bila semuanya lulus."""
    return {
        "jumlah baris silver = jumlah baris bronze": after["rows"] == raw_rows,
        "tidak ada nilai kosong": after["missing"] == 0,
        "ridership dan transfers bertipe INTEGER":
            after["count_type"] == after["transfers_type"] == "INTEGER",
        "tidak ada transfers negatif": after["negative_transfers"] == 0,
        "satu moda per stasiun": after["max_modes_per_station"] == 1,
        "total ridership tidak berubah": after["ridership"] == raw_ridership,
        "total ridership gold jam = silver": after["ridership_hourly"] == after["ridership"],
        "total ridership gold harian stasiun = silver":
            after["ridership_daily_station"] == after["ridership"],
        "kunci agregat unik": after["duplicate_station_days"] == 0,
        "tidak ada duplikat kunci": after["duplicate_keys"] == 0,
    }


raw_ridership = duck_value("SELECT sum(ridership) FROM bronze")
after = measure_transformed()
validation = validate(after, stored_rows, raw_ridership)
pd.Series(validation, name="lulus")

# %% tags=["mta-live"]
before_after = {  # aspek: (bronze, silver/gold)
    "baris": (f"{stored_rows:,}", f"{after['rows']:,}"),
    "kolom": (n_cols, after["columns"]),
    "nilai kosong": (int(violations["missing_value"]), after["missing"]),
    "duplikat kunci": (bronze_dup_keys, after["duplicate_keys"]),
    # sesudah = 0 karena setiap stasiun tinggal satu moda (validasi "satu moda per stasiun")
    "moda tidak konsisten": (int(violations["station_mode_mismatch"]), 0),
    "transfers negatif": (int(violations["negative_transfers"]), after["negative_transfers"]),
    "tipe ridership/transfers": (summary_before["tipe ridership/transfers"], after["count_type"]),
    "total ridership": (f"{raw_ridership:,.0f}", f"{after['ridership']:,}"),
    "total transfers": (f"{duck_value('SELECT sum(transfers) FROM bronze'):,.0f}",
                        f"{after['transfers']:,}"),
    "atribut berulang": ("georeference ada", "dibuang (sama dengan lat/lon)"),
    "fitur baru": ("-", "date, hour_of_day, day_of_week, is_weekend, is_dst_transition"),
}
comparison = pd.DataFrame.from_dict(before_after, orient="index",
                                    columns=["bronze (mentah)", "silver/gold (hasil transformasi)"])
comparison

# %% [markdown] tags=["mta-live"]
# Jumlah baris tidak berubah karena tidak ada baris yang dihapus. Total `transfers` naik karena nilai negatif
# diubah menjadi 0; total `ridership` tetap sama persis.

# %% [markdown] tags=["mta-live"]
# ### 3e. Menyimpan hasil transformasi
# Silver dan gold sudah tersimpan di MinIO, terpisah dari bronze. Gold yang lolos validasi kemudian disalin ke
# PostgreSQL skema `elt`: tabel fakta diganti per bulan dalam **satu transaksi** per bulan (aman dijalankan ulang tanpa
# duplikasi), dimensi diganti seluruhnya, dan hasil inspeksi serta versi silver dicatat.

# %% tags=["mta-live"]
class Fact(NamedTuple):
    mart: str          # mart gold di MinIO
    date_column: str   # kolom untuk memilih data satu bulan
    columns: list[str]


FACTS = {
    "fact_ridership_hourly": Fact(
        "ridership_hourly", "hour",
        ["hour", "payment_method", "ridership", "transfers", "is_dst_transition"]),
    "fact_ridership_daily_station": Fact(
        "ridership_daily_station", "day",
        ["day", "station_complex_id", "ridership", "transfers", "omny_ridership"]),
    "fact_ridership_daily_fare_class": Fact(
        "ridership_daily_fare_class", "day",
        ["day", "fare_class_category", "ridership"]),
}
DIMENSIONS = ["dim_station", "dim_date"]


def copy_rows(cur, table: str, columns: list[str], path: str) -> int:
    """Menyalin isi satu berkas gold di MinIO ke tabel PostgreSQL."""
    rows = duck.execute(f"SELECT {', '.join(columns)} "
                        f"FROM read_parquet('{path}', hive_partitioning = false)").fetchall()
    with cur.copy(f"COPY {SCHEMA}.{table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
    return len(rows)


def publish(built: dict, quality: pd.DataFrame) -> dict[str, int]:
    """Menyalin gold ke PostgreSQL. Mengembalikan jumlah baris yang ditulis per tabel."""
    log.info("Menyimpan hasil transformasi ke PostgreSQL: %d bulan", len(built))
    written = {}
    for month, (rows, ridership, raw_files) in built.items():
        with pg.transaction(), pg.cursor() as cur:
            for table, fact in FACTS.items():
                column, period = fact.date_column, (month, next_month(month))
                cur.execute(f"DELETE FROM {SCHEMA}.{table} "
                            f"WHERE {column} >= %s AND {column} < %s", period)
                n = copy_rows(cur, table, fact.columns, gold_month_path(fact.mart, month))
                written[table] = written.get(table, 0) + n
            cur.execute(f"DELETE FROM {SCHEMA}.quality_month WHERE month = %s", (month,))
            if month in quality.index:
                cur.executemany(f"INSERT INTO {SCHEMA}.quality_month VALUES (%s, %s, %s)",
                                [(month, rule, int(n)) for rule, n in quality.loc[month].items()])
            cur.execute(f"""
                INSERT INTO {SCHEMA}.silver_month VALUES (%s, %s, %s, %s, now())
                ON CONFLICT (month) DO UPDATE SET rows = EXCLUDED.rows,
                    ridership = EXCLUDED.ridership, raw_files = EXCLUDED.raw_files,
                    built_at = EXCLUDED.built_at""", (month, rows, ridership, raw_files))
    with pg.transaction(), pg.cursor() as cur:
        for table in DIMENSIONS:
            columns = [row[0] for row in duck.execute(
                f"DESCRIBE SELECT * FROM read_parquet('{gold_path(table)}')").fetchall()]
            cur.execute(f"TRUNCATE {SCHEMA}.{table}")
            written[table] = copy_rows(cur, table, columns, gold_path(table))
    log.info("Data hasil transformasi berhasil disimpan: %s",
             {table: f"{n:,}" for table, n in written.items()})
    return written


check_failed = [name for name, passed in validation.items() if not passed]
if check_failed:
    raise RuntimeError(f"validasi gagal, gold tidak disalin: {check_failed}")
started = time.time()
written = publish(built, monthly_violations)
publish_seconds = time.time() - started
print(f"Waktu penyimpanan ke PostgreSQL: {publish_seconds:.0f} detik")
pd.Series(written, name="baris ditulis")

# %% tags=["mta-live"]
def lake_layers() -> pd.DataFrame:
    """Jumlah dan ukuran objek per lapisan di MinIO."""
    layers = {
        "bronze (data mentah)": f"{PREFIX}/bronze/ridership/",
        "silver (baris bersih)": f"{PREFIX}/silver/ridership/",
        "gold (agregat dan dimensi)": f"{PREFIX}/gold/",
    }
    rows = []
    for name, prefix in layers.items():
        objects = list_objects(prefix)
        rows.append((name, f"s3://{BUCKET}/{prefix}", len(objects),
                     round(objects.bytes.sum() / 1e6, 1)))
    return pd.DataFrame(rows, columns=["lapisan", "lokasi", "berkas", "MB"])


BATCH_TABLES = [*FACTS, *DIMENSIONS, "raw_ridership_file", "silver_month", "quality_month"]
stored_counts = {table: pg_value(f"SELECT count(*) FROM {SCHEMA}.{table}")
                 for table in BATCH_TABLES}
layers = lake_layers()
print(pd.Series(stored_counts, name="baris di PostgreSQL").to_string())
layers

# %% tags=["mta-live"]
def compare_fact(table: str, fact: Fact) -> dict:
    """Jumlah baris dan total ridership: gold di MinIO vs PostgreSQL."""
    lake_rows, lake_total = duck.execute(
        f"SELECT count(*), sum(ridership) FROM gold_{fact.mart}").fetchone()
    pg_rows, pg_total = pg.execute(
        f"SELECT count(*), sum(ridership) FROM {SCHEMA}.{table}").fetchone()
    return {
        "tabel": table,
        "baris gold (MinIO)": lake_rows,
        "baris PostgreSQL": pg_rows,
        "total ridership gold": lake_total,
        "total ridership PostgreSQL": pg_total,
        "sama": lake_rows == pg_rows and lake_total == pg_total,
    }


consistency = pd.DataFrame([compare_fact(table, fact) for table, fact in FACTS.items()])
consistency

# %% tags=["mta-live"]
print("Contoh hasil transformasi yang dibaca dari PostgreSQL:")
pg_frame(f"""
    SELECT f.day, s.station_complex, s.borough, f.ridership, f.omny_ridership
    FROM {SCHEMA}.fact_ridership_daily_station f
    JOIN {SCHEMA}.dim_station s USING (station_complex_id)
    ORDER BY f.day DESC, f.ridership DESC
    LIMIT 5""", ["day", "station", "borough", "ridership", "omny"])

# %% [markdown] tags=["mta-live"]
# **Bukti data mentah tetap tersedia dan terpisah.** Setelah transformasi, katalog dicocokkan lagi dengan MinIO:
# setiap berkas bronze aktif harus masih ada dengan MD5 yang sama (tidak tertimpa), dan jumlah baris mentah tidak
# berubah.

# %% tags=["mta-live"]
raw_after = check_raw_storage()
raw_rows_after = duck_value("SELECT count(*) FROM bronze")
raw_preserved = pd.DataFrame({
    "setelah Load": pd.Series({**raw_storage, "baris mentah": stored_rows}, dtype=object),
    "setelah Transform": pd.Series({**raw_after, "baris mentah": raw_rows_after}, dtype=object),
})
raw_preserved["sama"] = raw_preserved["setelah Load"] == raw_preserved["setelah Transform"]
raw_preserved

# %% [markdown] tags=["mta-live"]
# Salinan dataset untuk dikumpulkan: `transformed_dataset.csv` berisi gold harian per stasiun (seluruh riwayat) dan
# `raw_dataset.csv` berisi baris mentah tujuh hari terakhir yang dibaca dari bronze (seluruh data mentah berjumlah
# puluhan juta baris dan tetap berada di MinIO).

# %% tags=["mta-live"]
OUTPUT.mkdir(parents=True, exist_ok=True)
transformed_csv = OUTPUT / "transformed_dataset.csv"
duck.execute(f"""
    COPY (
        SELECT d.day, d.station_complex_id, s.station_complex, s.borough,
               d.ridership, d.transfers, d.omny_ridership
        FROM gold_ridership_daily_station d
        JOIN gold_dim_station s USING (station_complex_id)
        ORDER BY d.day, d.station_complex_id
    ) TO '{transformed_csv}' (HEADER)""")
raw_csv = OUTPUT / "raw_dataset.csv"
last_raw_days = catalog.day.sort_values().tail(7)
create_bronze_view(catalog[catalog.day.isin(last_raw_days)].object_key, "bronze_sample")
duck.execute(f"""
    COPY (SELECT * FROM bronze_sample ORDER BY {', '.join(KEY_COLUMNS)})
    TO '{raw_csv}' (HEADER)""")
for path in [raw_csv, transformed_csv]:
    lines = duck_value(f"SELECT count(*) FROM read_csv('{path}')")
    print(f"{path}: {path.stat().st_size / 1e6:.1f} MB, {lines:,} baris")
print(f"raw_dataset.csv mencakup {last_raw_days.min()} s.d. {last_raw_days.max()}")

# %% [markdown] tags=["mta-live"]
# ## 4. ELT Pipeline Integration
# Seluruh tahapan digabung dalam fungsi `run_elt()` dengan urutan **Extract → Load → Transform**. Load hanya berjalan
# bila Extract berhasil; Transform hanya berjalan setelah data mentah tersimpan dan terbukti identik di MinIO, membaca
# data mentah dari MinIO (bukan dari landing); dan gold hanya disalin ke PostgreSQL bila sepuluh cek validasi lulus.
# Setiap run dicatat di `elt.pipeline_run` beserta tahap tempat kegagalan terjadi.
#
# Dua run dijalankan setelah run pertama yang bertahap di atas:
#
# * **Run kedua** memakai `run_elt(force_days=1)`: hari terakhir diekstraksi ulang walaupun tidak berubah, sehingga
#   seluruh tahap benar-benar dijalankan oleh `run_elt()` dari awal sampai akhir. Run ini sekaligus menguji bahwa
#   berkas mentah versi lama tidak ditimpa ketika hari yang sama dimuat lagi.
# * **Run ketiga** memakai `run_elt()` biasa: karena seluruh hari sudah ada di bronze, hanya hari yang direvisi MTA sejak
#   run sebelumnya yang diekstraksi, dan hanya bulan yang memuat hari tersebut yang ditransformasi ulang.

# %% tags=["mta-live"]
def finish_run(run_id, status: str, stage: str, days=None, rows=None, files=None,
               months=None, message=None) -> None:
    """Melengkapi catatan satu run di elt.pipeline_run."""
    pg.execute(f"""
        UPDATE {SCHEMA}.pipeline_run
        SET finished_at = now(), status = %s, stage = %s, days_extracted = %s,
            rows_extracted = %s, files_loaded = %s, months_transformed = %s, message = %s
        WHERE run_id = %s""", (status, stage, days, rows, files, months, message, run_id))


def run_elt(force_days: int = 0) -> dict:
    """Extract → Load → Transform untuk hari yang berubah sejak run sebelumnya.

    `force_days` > 0 memaksa N hari terakhir diekstraksi ulang walaupun fingerprint-nya tidak berubah;
    berkas mentah lamanya tetap tersimpan sebagai versi sebelumnya. Transform berhenti bila ada
    pelanggaran aturan blocking, dan gold hanya disalin ke PostgreSQL bila sepuluh cek validasi lulus.
    Hasil run dan tahap tempat kegagalan dicatat di elt.pipeline_run.
    """
    run_id, stage = uuid.uuid4(), "extract"
    pg.execute(f"INSERT INTO {SCHEMA}.pipeline_run (run_id, started_at, status, stage) "
               "VALUES (%s, now(), 'running', %s)", (run_id, stage))
    result = {"run_id": str(run_id), "hari": 0, "baris_extract": 0, "berkas_load": 0, "bulan": [],
              "tanggal": []}
    try:
        fingerprints, stored = server_fingerprints(), stored_fingerprints()
        if DAY_LIMIT:  # uji cepat: hanya hari yang sudah ada di bronze yang dibandingkan
            fingerprints = fingerprints[fingerprints.day.isin(stored.day)]
        days, removed = plan_days(fingerprints, stored)
        if force_days:
            days = sorted(set(days) | set(fingerprints.day.sort_values().tail(force_days)))
        result["tanggal"] = [f"{day}" for day in days]
        if not days and not removed:
            log.info("Tidak ada hari yang berubah; data mentah dan hasil transformasi sudah terbaru")
        else:
            files = extract(days, fingerprints) if days else {}
            result["hari"] = len(files)
            result["baris_extract"] = sum(item.rows for item in files.values())

            stage = "load"
            result["berkas_load"] = load_raw(files, fingerprints, removed)
            shutil.rmtree(LANDING, ignore_errors=True)

            stage = "transform"
            create_bronze_view(current_raw_files().object_key)  # data mentah dari MinIO
            build_helper_tables()
            months = sorted({month_start(day) for day in [*days, *removed]})
            quality = violations_by_month()
            check_blocking(quality.loc[quality.index.isin(months)].sum())
            built_now = transform(months)
            create_transformed_views()
            raw = duck.execute("SELECT count(*), sum(ridership) FROM bronze").fetchone()
            checks = validate(measure_transformed(), *raw)
            failed = [name for name, passed in checks.items() if not passed]
            if failed:
                raise RuntimeError(f"validasi gagal: {', '.join(failed)}")
            publish(built_now, quality)
            result["bulan"] = [f"{month:%Y-%m}" for month in months]

        finish_run(run_id, "success", "done", days=result["hari"], rows=result["baris_extract"],
                   files=result["berkas_load"], months=",".join(result["bulan"]) or None,
                   message=f"run_elt(force_days={force_days})" if force_days else None)
        log.info("ELT Pipeline selesai dijalankan")
        return result
    except Exception as error:
        finish_run(run_id, "failed", stage, message=f"{type(error).__name__}: {error}"[:500])
        log.error("ELT Pipeline gagal pada tahap %s: %s", stage, error)
        raise


# Run pertama di atas dijalankan bertahap sel demi sel; catat juga di log run.
first_run_seconds = extract_seconds + load_seconds + transform_seconds + publish_seconds
pg.execute(f"""
    INSERT INTO {SCHEMA}.pipeline_run (run_id, started_at, finished_at, status, stage, days_extracted,
                                       rows_extracted, files_loaded, months_transformed, message)
    VALUES (%s, now() - make_interval(secs => %s), now(), 'success', 'done', %s, %s, %s, %s, %s)""",
    (uuid.uuid4(), first_run_seconds, len(extracted), extracted_rows, files_loaded,
     ",".join(f"{month:%Y-%m}" for month in months_to_transform), "run pertama (bertahap di notebook)"))
second = run_elt(force_days=1)  # seluruh tahap dijalankan untuk hari terakhir
third = run_elt()               # inkremental: hanya hari yang berubah di server
pd.DataFrame([second, third], index=["run kedua: run_elt(force_days=1)", "run ketiga: run_elt()"]).drop(
    columns="run_id")

# %% tags=["mta-live"]
# months_transformed "2025-01,2025-02,...,2026-11" ditampilkan sebagai "2025-01 s.d. 2026-11"
run_log = pg_frame(rf"""
    SELECT started_at::timestamp(0),
           finished_at::timestamp(0),
           status,
           stage,
           days_extracted,
           rows_extracted,
           files_loaded,
           coalesce(regexp_replace(months_transformed, '^([^,]+),.*,([^,]+)$', '\1 s.d. \2'), '-'),
           coalesce(message, 'run_elt()')
    FROM {SCHEMA}.pipeline_run
    ORDER BY started_at""",
    ["mulai", "selesai", "status", "tahap", "hari", "baris", "berkas", "bulan", "keterangan"])
stage_seconds = pd.Series({
    "Extract": extract_seconds, "Load": load_seconds,
    "Transform (silver dan gold)": transform_seconds, "Simpan ke PostgreSQL": publish_seconds,
}, name="detik (run pertama)").round(0)
print(stage_seconds.to_string())
run_log

# %% [markdown] tags=["mta-live"]
# Urutan Extract → Load → Transform juga dapat dibuktikan dari jejak waktu di target storage: setiap bulan silver
# harus dibangun **setelah** seluruh berkas mentah bulan tersebut dimuat.

# %% tags=["mta-live"]
order_check = pg_frame(f"""
    SELECT s.month, r.files, r.last_loaded::timestamp(0), s.built_at::timestamp(0),
           s.built_at > r.last_loaded AS transform_setelah_load
    FROM {SCHEMA}.silver_month s
    JOIN (
        SELECT date_trunc('month', day)::date AS month, count(*) AS files, max(loaded_at) AS last_loaded
        FROM {SCHEMA}.raw_ridership_file
        WHERE is_current
        GROUP BY 1
    ) r USING (month)
    ORDER BY s.month""",
    ["bulan", "berkas mentah", "terakhir dimuat", "silver dibangun", "transform setelah load"])
print(f"Bulan yang ditransformasi setelah data mentahnya dimuat: "
      f"{int(order_check['transform setelah load'].sum())} dari {len(order_check)}")
order_check.tail(4)

# %% [markdown] tags=["mta-live"]
# **Revisi tidak menimpa data mentah.** Hari yang diekstraksi ulang pada run kedua kini memiliki dua berkas di bronze:
# versi lama tetap tersimpan dengan `is_current = false`, dan versi baru menjadi versi aktif. Jumlah baris tabel fakta
# tidak bertambah karena bulan yang dimuat ulang diganti dalam satu transaksi.

# %% tags=["mta-live"]
refreshed_day = dt.date.fromisoformat(second["tanggal"][-1])  # hari yang diekstraksi ulang pada run kedua
versions = pg_frame(f"""
    SELECT object_key, rows, md5, loaded_at::timestamp(0), is_current
    FROM {SCHEMA}.raw_ridership_file WHERE day = %s ORDER BY loaded_at""",
    ["object_key", "rows", "md5", "loaded_at", "is_current"], (refreshed_day,))
day_objects = list_objects(f"{PREFIX}/bronze/ridership/{refreshed_day:%Y-%m}/{refreshed_day}/").set_index("key")
versions["ada di MinIO"] = versions.object_key.isin(day_objects.index)
versions["MD5 cocok"] = versions.object_key.map(day_objects.etag).eq(versions.md5)
facts_before_runs = sum(stored_counts[table] for table in FACTS)
counts_after_runs = {table: pg_value(f"SELECT count(*) FROM {SCHEMA}.{table}") for table in FACTS}
print(f"Versi berkas mentah untuk {refreshed_day}: {len(versions)} | baris fakta sebelum run kedua dan ketiga: "
      f"{facts_before_runs:,}, sesudah: {sum(counts_after_runs.values()):,}")
versions.assign(object_key=versions.object_key.str.replace(f"{PREFIX}/bronze/ridership/", "", regex=False))

# %% [markdown] tags=["mta-live"]
# ## 5. ELT Pipeline Testing and Validation

# %% tags=["mta-live"]
day_mismatches = pg_value(f"""
    SELECT count(*)
    FROM {SCHEMA}.raw_ridership_file r
    LEFT JOIN (
        SELECT day, sum(ridership) AS ridership
        FROM {SCHEMA}.fact_ridership_daily_station
        GROUP BY day
    ) f USING (day)
    WHERE r.is_current AND f.ridership IS DISTINCT FROM r.ridership""")
fact_counts = ", ".join(f"{table.removeprefix('fact_ridership_')}={n:,}"
                        for table, n in stored_counts.items() if table.startswith("fact"))
gold_files = int(layers.set_index("lapisan").berkas["gold (agregat dan dimensi)"])
silver_files = int(layers.set_index("lapisan").berkas["silver (baris bersih)"])

tests = [  # (tahapan, aspek yang diuji, hasil yang diharapkan, hasil aktual, lulus)
    ("Extract", "Akses sumber data", "SODA API dapat diakses",
     f"{len(server)} hari tersedia", len(server) > 0),
    ("Extract", "Jumlah baris", "Sama dengan fingerprint server",
     f"{extracted_rows:,} dari {expected_rows:,}", extracted_rows == expected_rows),
    ("Extract", "Struktur data", "12 kolom sumber",
     f"{n_cols} kolom", n_cols == 12),
    ("Load", "Koneksi", "Terhubung ke MinIO dan PostgreSQL",
     f"bucket {BUCKET}, {version.split(',')[0]}", True),
    ("Load", "Penyimpanan raw data", "Semua berkas mentah tersimpan",
     f"{raw_storage['berkas aktif ditemukan di MinIO']} dari {raw_storage['berkas aktif di katalog']} berkas",
     raw_storage["berkas aktif ditemukan di MinIO"] == raw_storage["berkas aktif di katalog"] > 0),
    ("Load", "Tanpa transformasi", "Isi identik dengan hasil Extract (MD5)",
     f"{raw_storage['MD5 sama (isi identik)']} berkas identik",
     raw_storage["MD5 sama (isi identik)"] == raw_storage["berkas aktif di katalog"]),
    ("Load", "Pembacaan kembali", "Jumlah dan struktur sama dengan Extract",
     f"{stored_rows:,} baris, {len(bronze_columns)} kolom",
     stored_rows == extracted_rows and same_structure and day_mismatch == 0),
    ("Load", "Revisi tidak menimpa raw", "Versi lama tetap tersimpan",
     f"{len(versions)} versi untuk {refreshed_day}, {int(versions['ada di MinIO'].sum())} ada di MinIO",
     len(versions) >= 2 and bool(versions["ada di MinIO"].all() and versions["MD5 cocok"].all())
     and int(versions.is_current.sum()) == 1),
    ("Transform", "Nilai kosong", "0 setelah transformasi",
     str(after["missing"]), validation["tidak ada nilai kosong"]),
    ("Transform", "Duplikasi", "0 duplikat kunci",
     f"{bronze_dup_keys} sebelum, {after['duplicate_keys']} sesudah",
     validation["tidak ada duplikat kunci"]),
    ("Transform", "Transfers negatif", "Diubah menjadi 0",
     f"{int(violations['negative_transfers'])} baris diperbaiki",
     validation["tidak ada transfers negatif"]),
    ("Transform", "Moda stasiun", "Satu moda per stasiun",
     f"{int(violations['station_mode_mismatch'])} baris diseragamkan",
     validation["satu moda per stasiun"]),
    ("Transform", "Tipe data", "ridership/transfers INTEGER",
     after["count_type"], validation["ridership dan transfers bertipe INTEGER"]),
    ("Transform", "Kehilangan data", "Total ridership tetap",
     f"{raw_ridership:,.0f}", validation["total ridership tidak berubah"]),
    ("Transform", "Penyimpanan hasil", "Silver, gold, dan PostgreSQL terisi",
     f"silver {silver_files} berkas, gold {gold_files} berkas; {fact_counts}",
     silver_files > 0 and gold_files > 0 and all(stored_counts[table] > 0 for table in FACTS)),
    ("Transform", "Konsistensi gold", "Gold MinIO = PostgreSQL",
     f"{int(consistency['sama'].sum())}/{len(consistency)} tabel sama",
     bool(consistency["sama"].all())),
    ("Transform", "Raw data tetap tersedia", "Bronze tidak tertimpa",
     f"{raw_after['MD5 sama (isi identik)']} berkas, {raw_rows_after:,} baris",
     bool(raw_preserved["sama"].all())),
    ("End-to-End", "Eksekusi pipeline", "run_elt() menjalankan Extract → Load → Transform",
     f"run kedua: {second['hari']} hari, {second['berkas_load']} berkas, bulan {', '.join(second['bulan']) or '-'}",
     bool(second["bulan"]) and second["berkas_load"] == second["hari"] > 0),
    ("End-to-End", "Run ulang", "Tidak ada duplikasi data",
     f"baris fakta {facts_before_runs:,} → {sum(counts_after_runs.values()):,}; "
     f"run ketiga: {', '.join(third['bulan']) or 'tidak ada perubahan'}",
     counts_after_runs == {table: stored_counts[table] for table in FACTS} or bool(third["bulan"])),
    ("End-to-End", "Urutan proses", "Transform setelah Load",
     f"{int(order_check['transform setelah load'].sum())}/{len(order_check)} bulan",
     bool(order_check["transform setelah load"].all())),
    ("End-to-End", "Kesesuaian dengan server", "Total harian = fingerprint server",
     f"{day_mismatches} hari berbeda", day_mismatches == 0),
]
TEST_COLUMNS = ["Tahapan", "Aspek yang diuji", "Hasil yang diharapkan", "Hasil aktual", "Status"]
test_table = pd.DataFrame(tests, columns=TEST_COLUMNS)
test_table["Status"] = test_table["Status"].map({True: "Berhasil", False: "Gagal"})
test_table

# %% tags=["mta-live"]
gold_fact_rows = sum(duck_value(f"SELECT count(*) FROM gold_{fact.mart}") for fact in FACTS.values())
row_flow = pd.DataFrame([
    ("Setelah Extract", f"{extracted_rows:,}", "Data awal dari SODA API (berkas landing)"),
    ("Setelah Load", f"{stored_rows:,}", "Raw data yang tersimpan di bronze MinIO, dibaca kembali"),
    ("Setelah Transform (silver)", f"{after['rows']:,}",
     "Data setelah cleaning; tidak ada baris yang dihapus"),
    ("Setelah Transform (gold)", f"{gold_fact_rows:,}",
     "Agregat jam, harian stasiun, dan harian tarif di MinIO"),
    ("Di PostgreSQL", f"{sum(stored_counts[table] for table in FACTS):,}",
     "Salinan gold di tabel fakta skema elt"),
], columns=["Tahapan", "Jumlah baris", "Keterangan"])
row_flow

# %% [markdown] tags=["mta-live"]
# Jumlah baris setelah Extract, setelah Load, dan silver sama karena data mentah dimuat utuh dan pembersihan tidak
# menghapus baris. Jumlah baris gold lebih kecil karena gold berisi **agregat**; kesesuaiannya dibuktikan dengan total
# `ridership` yang sama persis antara bronze, silver, gold, PostgreSQL, dan fingerprint server.

# %% [markdown] tags=["mta-live"]
# **Perbandingan dengan ETL Minggu 10.** Skema `etl` hasil Minggu 10 masih tersimpan di PostgreSQL, sehingga hasil kedua
# pendekatan dapat dibandingkan untuk hari yang sama. Hari yang totalnya berbeda dicocokkan dengan waktu revisi server:
# bila berbeda, artinya MTA merevisi hari itu setelah run ETL.

# %% tags=["mta-live"]
etl_exists = pg_value("SELECT to_regclass('etl.fact_ridership_daily_station') IS NOT NULL")
if etl_exists:
    etl_vs_elt = pg_frame(f"""
        WITH etl_day AS (
            SELECT f.day, sum(f.ridership) AS ridership, max(i.source_updated_at) AS updated_at
            FROM etl.fact_ridership_daily_station f JOIN etl.ingest_day i USING (day)
            GROUP BY f.day),
        elt_day AS (
            SELECT f.day, sum(f.ridership) AS ridership, max(r.source_updated_at) AS updated_at
            FROM {SCHEMA}.fact_ridership_daily_station f
            JOIN {SCHEMA}.raw_ridership_file r ON r.day = f.day AND r.is_current
            GROUP BY f.day)
        SELECT count(*),
               count(*) FILTER (WHERE e.ridership = l.ridership),
               count(*) FILTER (WHERE e.ridership <> l.ridership),
               count(*) FILTER (WHERE e.ridership <> l.ridership AND e.updated_at <> l.updated_at)
        FROM etl_day e JOIN elt_day l USING (day)""",
        ["hari yang sama", "total sama", "total berbeda", "berbeda karena revisi MTA"])
else:
    etl_vs_elt = pd.DataFrame()
approach = pd.DataFrame({
    "ETL (Minggu 10)": [
        "Tidak; berkas staging dihapus setelah Load",
        "Di area staging, sebelum data masuk storage",
        "Agregat di PostgreSQL",
        "Seluruh hari pada bulan yang berubah",
        "Harus mengekstraksi ulang dari sumber",
    ],
    "ELT (Minggu 11)": [
        f"Ya; bronze MinIO, {raw_storage['ukuran total MinIO (MB)']} MB",
        "DuckDB membaca bronze di MinIO, setelah Load",
        "Silver dan gold di MinIO, salinan gold di PostgreSQL",
        "Hanya hari yang berubah",
        "Cukup transformasi ulang dari bronze",
    ],
}, index=["Data mentah disimpan", "Lokasi transformasi", "Hasil transformasi",
          "Yang diekstraksi saat MTA merevisi data", "Bila aturan transformasi berubah"])
print(etl_vs_elt.to_string(index=False) if etl_exists else "Skema etl tidak ditemukan")
approach

# %% tags=["mta-live"]
passed = (test_table["Status"] == "Berhasil").sum()
failed = (test_table["Status"] == "Gagal").sum()
print(f"Jumlah uji: {len(test_table)}, berhasil: {passed}, gagal: {failed}")

# %% [markdown] tags=["mta-live"]
# # Bagian B — Jalur Streaming (GTFS-Realtime)
# Jalur streaming dari rancangan ELT Minggu 9 berjalan terus-menerus di klaster sebagai layanan Kubernetes:
#
# | Tahap | Komponen di klaster | Implementasi |
# |---|---|---|
# | Extract | `mta-gtfs-producer` (Deployment, Python) | Mengambil 8 feed GTFS-RT MTA setiap 30 detik dan mengirimnya ke Kafka |
# | Penyangga | `mta-kafka` (StatefulSet, Apache Kafka 4.3 mode KRaft) | Topik `mta-gtfs-stream`, satu partisi, retensi 24 jam |
# | Load | `mta-spark-elt`, query `gtfs-raw-load` (Spark 4.2 Structured Streaming) | Setiap menit, pesan baru disalin **apa adanya** ke MinIO `s3://mta/elt/bronze/gtfs-rt/` |
# | Transform | `mta-spark-elt`, query `gtfs-transform` | Membaca berkas bronze yang sudah di-commit, lalu menulis silver ke MinIO dan gold ke PostgreSQL `elt.gtfs_*` |
#
# Query Transform tidak membaca Kafka: sumbernya hanya log berkas (`_spark_metadata`) milik query Load, sehingga
# transformasi selalu berjalan setelah data mentah tersimpan. Jadwal statis GTFS yang dipakai untuk menghitung
# keterlambatan juga dimuat mentah lebih dahulu ke `s3://mta/elt/bronze/gtfs-static/`. Notebook tidak menjalankan
# ulang layanan tersebut: notebook memeriksa data mentah di bronze, menerapkan fungsi transformasi yang **sama**
# (modul `gtfs_transform.py`) pada data mentah yang dibaca dari MinIO, lalu membandingkan hasilnya dengan silver dan gold
# yang ditulis Spark.

# %% tags=["mta-live"]
import inspect

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource
from nyct_gtfs.compiled_gtfs import gtfs_realtime_pb2, nyct_subway_pb2

# Kode yang sama dengan yang dijalankan layanan streaming di klaster
sys.path.insert(0, str(Path(os.environ.get("STREAMING_CODE", "streaming"))))
import gtfs_transform as gt  # aturan transformasi (dipakai Spark dan notebook)
import producer              # Extract: Deployment mta-gtfs-producer
import spark_elt             # Load dan Transform: Deployment mta-spark-elt


def as_utc_series(values) -> pd.Series:
    """Waktu UTC berpresisi mikrodetik, agar bisa dibandingkan dengan data dari PostgreSQL."""
    return pd.to_datetime(pd.Series(values), utc=True).astype("datetime64[us, UTC]")


KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
TOPIC = os.environ.get("KAFKA_TOPIC", "mta-gtfs-stream")
BRONZE_RT = f"{LAKE}/bronze/gtfs-rt"
SILVER_RT = f"{LAKE}/silver/gtfs-rt"
print(f"Kafka {KAFKA_BOOTSTRAP}, topik {TOPIC} | bronze {BRONZE_RT} | silver {SILVER_RT}")

# %% [markdown] tags=["mta-live"]
# ## B1. Extract — Data Extraction
# | Hal | Keterangan |
# |---|---|
# | Sumber | MTA GTFS-Realtime Subway Feeds (8 feed: 1234567S, ACE, BDFM, G, JZ, NQRW, L, SIR) |
# | Lokasi | `https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/nyct%2Fgtfs…` |
# | Format | Protocol Buffers (GTFS-Realtime 2.0 dengan ekstensi NYCT): `trip_update`, `vehicle`, `alert` |
# | Akses | HTTP GET tanpa kunci API; feed diperbarui MTA sekitar setiap 30 detik |
#
# Producer mengambil kedelapan feed secara paralel dan mengirim setiap feed sebagai satu pesan Kafka
# (*key* = nama feed, *value* = bytes protobuf, *header* `fetched_at`, kompresi zstd):

# %% tags=["mta-live"]
print(inspect.getsource(producer.fetch))
print(inspect.getsource(producer.main))

# %% tags=["mta-live"]
admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
partitions = admin.list_topics(TOPIC, timeout=20).topics[TOPIC].partitions
topic_resource = ConfigResource("topic", TOPIC)
topic_config = admin.describe_configs([topic_resource])[topic_resource].result()
consumer = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": f"elt-notebook-{uuid.uuid4().hex[:8]}",  # grup sementara, tidak mengganggu Spark
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest",
})
PARTITION = TopicPartition(TOPIC, 0)
low, high = consumer.get_watermark_offsets(PARTITION, timeout=20)
pd.Series({
    "partisi": len(partitions),
    "retensi (jam)": int(topic_config["retention.ms"].value) / 3.6e6,
    "offset terendah tersimpan": low,
    "offset tertinggi": high,
    "pesan tersimpan di Kafka": high - low,
}, name="Kafka", dtype=object)

# %% [markdown] tags=["mta-live"]
# ### Pemeriksaan awal data hasil Extract
# Pemeriksaan dilakukan langsung pada pesan di Kafka, yaitu data hasil Extract sebelum melewati tahap Load. Jendela
# pemeriksaan adalah 320 pesan terakhir yang sudah ditransformasi Spark (±20 menit, 8 feed × 2 putaran per menit);
# 240 pesan sebelumnya dipakai untuk menyiapkan *state* transformasi di bagian B3.

# %% tags=["mta-live"]
TRANSFORM_COLUMNS = ["batch_id", "processed_at", "raw_files", "messages", "skipped", "offset_from",
                     "offset_to", "feed_time_from", "feed_time_to", "observations", "minute_rows",
                     "hour_rows", "arrivals", "alerts", "seconds"]


def read_transform_log() -> pd.DataFrame:
    """Log batch Transform Spark (elt.gtfs_transform_batch), satu baris per batch."""
    columns = [c if c != "skipped" else "skipped_snapshots" for c in TRANSFORM_COLUMNS]
    return pg_frame(f"SELECT {', '.join(columns)} FROM {SCHEMA}.gtfs_transform_batch "
                    "ORDER BY batch_id", TRANSFORM_COLUMNS)


def read_messages(start: int, end: int) -> list:
    """Pesan Kafka dengan start ≤ offset < end."""
    consumer.assign([TopicPartition(TOPIC, 0, start)])
    messages = []
    while len(messages) < end - start:
        message = consumer.poll(15)
        if message is None:
            break
        if message.error():
            raise RuntimeError(message.error())
        if message.offset() >= end:
            break
        messages.append(message)
    return messages


WINDOW = 320  # pesan yang diperiksa: ±20 menit (8 feed × 2 putaran per menit)
PRIME = 240   # pesan sebelumnya, untuk menyiapkan state seperti milik Spark
transform_log = read_transform_log()
window_end = int(transform_log.offset_to.max()) + 1  # offset pertama yang belum ditransformasi
first_offset = max(int(transform_log.offset_from.min()), low)
window_start = max(first_offset, window_end - WINDOW)
prime_start = max(first_offset, window_start - PRIME)
started = time.time()
messages = read_messages(prime_start, window_end)
log.info("Extract streaming: %d pesan dibaca dari Kafka dalam %.1f detik (offset %d–%d)",
         len(messages), time.time() - started, prime_start, window_end - 1)
message_attributes = pd.DataFrame([
    ("key", "string", "nama feed, misalnya ACE"),
    ("value", "bytes", "isi feed apa adanya (protobuf GTFS-Realtime + ekstensi NYCT)"),
    ("header fetched_at", "string", "waktu pengambilan oleh producer (detik Unix)"),
    ("partition, offset", "integer", "posisi pesan di topik"),
    ("timestamp", "integer", "waktu pesan masuk Kafka (milidetik Unix)"),
], columns=["atribut pesan", "tipe", "isi"])
print(f"Jumlah pesan: {len(messages)} | jumlah atribut per pesan: {len(message_attributes)}")
print(message_attributes.to_string(index=False))
print("\nContoh 8 pesan terakhir (value tidak ditampilkan, hanya ukurannya):")
pd.DataFrame([{
    "offset": m.offset(),
    "partition": m.partition(),
    "key": m.key().decode(),
    "timestamp": pd.Timestamp(m.timestamp()[1], unit="ms", tz="UTC"),
    "fetched_at": int(dict(m.headers())["fetched_at"]),
    "value (KB)": round(len(m.value()) / 1024, 1),
} for m in messages[-8:]])

# %% [markdown] tags=["mta-live"]
# Satu pesan berisi satu *snapshot* feed. Ringkasan setiap snapshot diperoleh dengan men-decode `value` tanpa mengubah
# apa pun, termasuk nilai kosong (arah dan status) dan *snapshot* berulang (duplikat):

# %% tags=["mta-live"]
def parse_feed(value: bytes):
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(value)
    return feed


def has_direction(trip_update) -> bool:
    """Apakah ekstensi NYCT mengisi arah perjalanan."""
    nyct = trip_update.trip.Extensions[nyct_subway_pb2.nyct_trip_descriptor]
    return nyct.HasField("direction")


def profile(offset: int, feed_name: str, payload: bytes, fetched_at: int) -> dict:
    """Ringkasan satu snapshot mentah, tanpa transformasi apa pun."""
    feed = parse_feed(payload)
    feed_time = feed.header.timestamp
    trips = [entity.trip_update for entity in feed.entity if entity.HasField("trip_update")]
    vehicles = [entity.vehicle for entity in feed.entity if entity.HasField("vehicle")]
    updates = [update for trip in trips for update in trip.stop_time_update]

    def is_past(update) -> bool:  # prediksi yang sudah lewat
        return gt.predicted_time(update) < feed_time - 30

    return {
        "offset": offset,
        "feed": feed_name,
        "kb": round(len(payload) / 1024, 1),
        "fetched_at": fetched_at,
        "feed_timestamp": feed_time,
        "entitas": len(feed.entity),
        "trip_update": len(trips),
        "vehicle": len(vehicles),
        "alert": sum(entity.HasField("alert") for entity in feed.entity),
        "stop_time_update": len(updates),
        "arah_kosong": sum(not has_direction(trip) for trip in trips),
        "status_kosong": sum(not vehicle.HasField("current_status") for vehicle in vehicles),
        "prediksi_lampau": sum(is_past(update) for update in updates),
        "trip_tanpa_prediksi": sum(all(is_past(u) for u in t.stop_time_update) for t in trips),
        "trip_id_tidak_baku": sum(not gt.TRIP_KEY.match(t.trip.trip_id) for t in trips),
    }


def is_repeated(timestamps: pd.Series) -> pd.Series:
    """Snapshot berulang: tidak lebih baru dari snapshot sebelumnya pada feed yang sama."""
    return timestamps <= timestamps.cummax().shift(fill_value=0)


raw_profile = pd.DataFrame(profile(m.offset(), m.key().decode(), m.value(),
                                   int(dict(m.headers())["fetched_at"])) for m in messages)
raw_profile["snapshot_berulang"] = (raw_profile.groupby("feed")["feed_timestamp"]
                                   .transform(is_repeated))
minute_start = raw_profile.feed_timestamp - raw_profile.feed_timestamp % 60
raw_profile["menit"] = as_utc_series(pd.to_datetime(minute_start, unit="s", utc=True))
window_profile = raw_profile[raw_profile.offset >= window_start].reset_index(drop=True)
print("Delapan snapshot terakhir di jendela:")
window_profile.tail(8)[["offset", "feed", "kb", "fetched_at", "feed_timestamp",
                        "entitas", "trip_update", "vehicle", "alert"]]

# %% tags=["mta-live"]
def local_time(seconds: int) -> str | None:
    return dt.datetime.fromtimestamp(seconds, NY).strftime("%H:%M:%S") if seconds else None


# perjalanan terakhir di jendela yang memiliki minimal tiga prediksi stasiun
sample_trip = next(entity.trip_update for m in reversed(messages) for entity in parse_feed(m.value()).entity
                   if entity.HasField("trip_update") and len(entity.trip_update.stop_time_update) >= 3)
print("Contoh isi satu trip_update setelah di-decode (waktu lokal New York):")
pd.DataFrame([
    {
        "trip_id": sample_trip.trip.trip_id,
        "route_id": sample_trip.trip.route_id,
        "start_date": sample_trip.trip.start_date,
        "stop_id": update.stop_id,
        "arrival": local_time(update.arrival.time),
        "departure": local_time(update.departure.time),
    }
    for update in sample_trip.stop_time_update[:5]
])

# %% tags=["mta-live"]
ISSUE_COLUMNS = ["snapshot_berulang", "arah_kosong", "status_kosong", "prediksi_lampau",
                 "trip_tanpa_prediksi", "trip_id_tidak_baku"]
summary_stream = pd.Series({
    "pesan (snapshot feed)": len(window_profile),
    "feed berbeda": window_profile.feed.nunique(),
    "ukuran total (MB)": round(window_profile.kb.sum() / 1024, 1),
    "rentang waktu feed":
        f"{window_profile.menit.min():%H:%M}–{window_profile.menit.max():%H:%M} UTC",
    "entitas": int(window_profile.entitas.sum()),
    "trip_update": int(window_profile.trip_update.sum()),
    "vehicle": int(window_profile.vehicle.sum()),
    "alert": int(window_profile.alert.sum()),
    "stop_time_update": int(window_profile.stop_time_update.sum()),
    **{column: int(window_profile[column].sum()) for column in ISSUE_COLUMNS},
    "kolom keterlambatan di feed": "tidak ada",
}, name="kondisi awal")
summary_stream

# %% [markdown] tags=["mta-live"]
# ## B2. Load — Raw Data Loading
# Query Load Spark membaca Kafka dan menulis setiap pesan ke bronze tanpa decode, pembersihan, atau agregasi. Kolom
# yang disimpan adalah nama feed, bytes protobuf asli (`payload`), partisi/offset/waktu Kafka, dan header `fetched_at`;
# berkas Parquet dipartisi per tanggal (UTC). Log `_spark_metadata` dan checkpoint menjamin setiap pesan ditulis tepat
# satu kali. Sumber ketiga, jadwal statis GTFS, juga diekstraksi dan dimuat mentah oleh aplikasi yang sama: satu ZIP per
# hari ke `s3://mta/elt/bronze/gtfs-static/`, dicatat beserta MD5-nya di `elt.gtfs_static_file`.

# %% tags=["mta-live"]
print(inspect.getsource(spark_elt.start_load))
print(inspect.getsource(spark_elt.load_static_gtfs))

# %% tags=["mta-live"]
static_files = pg_frame(f"""
    SELECT service_date, object_key, bytes, md5, loaded_at::timestamp(0)
    FROM {SCHEMA}.gtfs_static_file ORDER BY service_date""",
    ["tanggal layanan", "objek", "bytes", "md5", "dimuat"])
static_objects = list_objects(f"{PREFIX}/bronze/gtfs-static/").set_index("key")
static_files["ada di MinIO"] = static_files.objek.isin(static_objects.index)
print("ZIP jadwal statis yang dimuat mentah ke bronze:")
static_files

# %% tags=["mta-live"]
LOAD_COLUMNS = ["batch_id", "processed_at", "rows", "offset_from", "offset_to", "seconds"]
load_log = pg_frame(f"SELECT {', '.join(LOAD_COLUMNS)} FROM {SCHEMA}.gtfs_raw_load_batch "
                    "ORDER BY batch_id", LOAD_COLUMNS)
bronze_objects = list_objects(f"{PREFIX}/bronze/gtfs-rt/")
bronze_files = bronze_objects[bronze_objects.key.str.endswith(".parquet")]
bronze_files = bronze_files.assign(date=bronze_files.key.str.extract(r"date=([\d-]+)/")[0])
duck.execute(f"""
    CREATE OR REPLACE VIEW raw_stream AS
    SELECT * FROM read_parquet('{BRONZE_RT}/date=*/*.parquet', hive_partitioning = true)""")
raw_rows, raw_first, raw_last, raw_distinct = duck.execute("""
    SELECT count(*), min(kafka_offset), max(kafka_offset), count(DISTINCT kafka_offset)
    FROM raw_stream""").fetchone()
print(pd.Series({
    "batch Load tercatat": len(load_log),
    "pesan dimuat (log Load)": int(load_log.rows.sum()),
    "berkas Parquet di bronze": len(bronze_files),
    "ukuran bronze (MB)": round(bronze_files.bytes.sum() / 1e6, 1),
    "partisi tanggal": bronze_files.date.nunique(),
    "baris di bronze": raw_rows,
    "offset bronze": f"{raw_first}–{raw_last}",
    "offset unik": raw_distinct,
    "offset tanpa celah": raw_distinct == raw_last - raw_first + 1,
}, name="bronze GTFS-RT").to_string())
duck.execute("""
    SELECT date, count(*) AS pesan, count(DISTINCT feed) AS feed,
           round(sum(octet_length(payload)) / 1e6, 1) AS mb_payload,
           min(kafka_timestamp) AS dari, max(kafka_timestamp) AS sampai
    FROM raw_stream GROUP BY date ORDER BY date""").df()

# %% tags=["mta-live"]
print("Struktur data mentah GTFS-RT di bronze (dibaca dari MinIO):")
print(duck.execute("DESCRIBE raw_stream").df()[["column_name", "column_type"]].to_string(index=False))
print("\nContoh 5 baris terakhir di bronze (payload ditampilkan sebagai ukuran dan 12 byte pertama):")
duck.execute("""
    SELECT kafka_offset, feed, kafka_partition, kafka_timestamp, fetched_at, date,
           octet_length(payload) AS payload_bytes, substr(hex(payload), 1, 24) AS payload_awal
    FROM raw_stream ORDER BY kafka_offset DESC LIMIT 5""").df()

# %% [markdown] tags=["mta-live"]
# **Bukti data mentah disimpan apa adanya.** Untuk setiap offset di jendela pemeriksaan, MD5 `payload` di bronze
# dibandingkan dengan MD5 pesan yang sama di Kafka (hasil Extract yang diperiksa di B1). Data mentah jendela ini juga
# menjadi masukan Transform di B3.

# %% tags=["mta-live"]
raw_window = duck.execute("""
    SELECT kafka_offset, feed, payload, fetched_at, kafka_timestamp
    FROM raw_stream WHERE kafka_offset >= ? AND kafka_offset < ?
    ORDER BY kafka_offset""", [prime_start, window_end]).fetchall()
kafka_md5 = {m.offset(): hashlib.md5(m.value()).hexdigest()
             for m in messages if m.offset() >= window_start}
bronze_md5 = {offset: hashlib.md5(payload).hexdigest()
              for offset, _, payload, _, _ in raw_window if offset >= window_start}
identical = sum(kafka_md5.get(offset) == digest for offset, digest in bronze_md5.items())
bronze_decoded = sum(1 for _, _, payload, _, _ in raw_window if parse_feed(payload).header.timestamp)
log.info("Jendela offset %d–%d: %d pesan di bronze, %d di Kafka, %d identik",
         window_start, window_end - 1, len(bronze_md5), len(kafka_md5), identical)
pd.Series({
    "jendela pemeriksaan": f"offset {window_start}–{window_end - 1}",
    "pesan di bronze": len(bronze_md5),
    "pesan di Kafka": len(kafka_md5),
    "payload identik (MD5)": identical,
    "payload bronze dapat di-decode": f"{bronze_decoded} dari {len(raw_window)}",
}, name="bronze vs Kafka")

# %% [markdown] tags=["mta-live"]
# ## B3. Transform — Data Transformation
# ### Inspeksi dan penanganan
# | Masalah pada data mentah | Penanganan di `gtfs_transform.py` | Alasan |
# |---|---|---|
# | Snapshot berulang (feed belum diperbarui MTA saat diambil) | Dilewati (*duplicate handling*) | Kereta yang sama tidak boleh terhitung dua kali |
# | Arah kosong pada ekstensi NYCT | Diambil dari `trip_id` (`..S`), selain itu `N` (*missing value*) | Agregat dipisah per arah |
# | Status kendaraan kosong | Diisi `IN_TRANSIT_TO`, nilai bawaan GTFS-RT (*missing value*) | Penghitungan kereta yang berhenti |
# | Prediksi yang sudah lewat | Dibuang; dipakai prediksi stasiun berikutnya (*invalid data*) | Prediksi lampau bukan informasi baru |
# | Feed tidak memiliki kolom keterlambatan | Dihitung: prediksi − jadwal statis GTFS (*feature creation*) | Metrik utama analisis keterlambatan |
# | Keterlambatan lebih dari 3 jam | Dikosongkan (*outlier*) | Bukan perjalanan yang sama (batas hari layanan) |
# | Trip tidak ada di jadwal statis (pola `trip_id` lain, mis. SIR, atau trip tambahan) | Keterlambatan dibiarkan kosong; observasi tetap dihitung | Tidak ada jadwal pembanding |
# | `stop_id` berakhiran arah (`127N`) | Dipotong menjadi kode stasiun (`127`) (*standardization*) | Agregat per stasiun |
# | Data realtime dan jadwal berasal dari dua sumber | Digabung lewat kunci waktu berangkat, rute, dan arah pada `trip_id` serta layanan yang berlaku pada tanggal perjalanan (*data integration*) | Keterlambatan butuh jadwal pembanding |
# | Satu snapshot berisi ratusan perjalanan | Diagregasi per menit × rute × arah dan per jam × stasiun × rute (*aggregation*) | Gold ringkas untuk analisis dan dashboard |
#
# Fungsi batch Transform yang dijalankan Spark, diikuti aturan transformasinya:

# %% tags=["mta-live"]
for function in [spark_elt.start_transform, spark_elt.transform_batch, spark_elt.write_silver]:
    print(inspect.getsource(function))

# %% tags=["mta-live"]
for function in [gt.decode, gt.observe_trip, gt.delay_seconds, gt.aggregate]:
    print(inspect.getsource(function))

# %% tags=["mta-live"]
# Jadwal statis dibaca dari salinan mentahnya di bronze, sama seperti Spark.
static_key, static_bytes, static_md5 = pg.execute(f"""
    SELECT object_key, bytes, md5 FROM {SCHEMA}.gtfs_static_file
    ORDER BY service_date DESC LIMIT 1""").fetchone()
static_zip = s3.get_object(Bucket=BUCKET, Key=static_key)["Body"].read()
gt.schedule.load(static_key, static_zip)
static_md5_ok = hashlib.md5(static_zip).hexdigest() == static_md5
print(f"Jadwal statis: {static_key} ({static_bytes / 1e6:.1f} MB, MD5 cocok: "
      f"{static_md5_ok}) | {gt.schedule.trip_count:,} trip, "
      f"{len(gt.schedule.arrivals):,} jadwal kedatangan")

log.info("Proses Transform streaming dimulai (data mentah dari bronze)")
prime = [(feed, payload) for offset, feed, payload, _, _ in raw_window if offset < window_start]
window = [(feed, payload) for offset, feed, payload, _, _ in raw_window if offset >= window_start]
gt.reset_state()
gt.aggregate(prime)       # state sama dengan milik Spark saat jendela dimulai
agg = gt.aggregate(window)
obs = pd.DataFrame(agg["observations"], columns=gt.Observation._fields)
log.info("Data streaming ditransformasi: %d observasi, %d baris menit, %d baris jam, "
         "%d kedatangan, %d gangguan", len(obs), len(agg["minute"]), len(agg["hour"]),
         len(agg["arrivals"]), len(agg["alerts"]))
print("Contoh observasi (baris silver) sebelum agregasi:")
obs.dropna()[["minute", "feed", "trip_id", "route_id", "direction", "stop_id", "delay_s"]].sample(
    5, random_state=1)

# %% tags=["mta-live"]
MINUTE_COLUMNS = ["minute", "route_id", "direction", "observations", "delay_observations",
                  "late_observations", "sum_delay_s", "max_delay_s", "stopped_at"]
nb_minute = pd.DataFrame(gt.as_rows(agg["minute"]), columns=MINUTE_COLUMNS)
nb_minute["minute"] = as_utc_series(nb_minute.minute)

by_route = (obs.dropna(subset=["delay_s"])
            .groupby("route_id").delay_s
            .agg(observasi="size", median_s="median", p90_s=lambda s: s.quantile(0.9))
            .round(0))
print("Keterlambatan per rute pada jendela (detik; negatif = lebih awal dari jadwal):")
by_route.sort_values("observasi", ascending=False).head(10).T

# %% [markdown] tags=["mta-live"]
# ### Validasi dan perbandingan sebelum–sesudah

# %% tags=["mta-live"]
used = window_profile[~window_profile.snapshot_berulang]  # snapshot yang benar-benar diproses
running_trips = int((used.trip_update - used.trip_tanpa_prediksi).sum())
counts_ordered = ((nb_minute.late_observations <= nb_minute.delay_observations)
                  & (nb_minute.delay_observations <= nb_minute.observations))
validation_stream = {
    "snapshot berulang dilewati": int(window_profile.snapshot_berulang.sum()) == agg["skipped"],
    "satu observasi per trip yang masih berjalan": len(obs) == running_trips,
    "arah hanya N atau S": set(obs.direction) <= {"N", "S"},
    "rute dan stasiun tidak kosong": bool((obs.route_id != "").all() and (obs.stop != "").all()),
    "keterlambatan dalam ±3 jam": bool(obs.delay_s.dropna().abs().max() <= 3 * 3600),
    "observasi terlambat ≤ observasi berketerlambatan ≤ observasi": bool(counts_ordered.all()),
    "kedatangan unik per id": len(agg["arrivals"]) == len({a["arrival_id"] for a in agg["arrivals"]}),
}
pd.Series(validation_stream, name="lulus")

# %% tags=["mta-live"]
matched = obs.delay_s.notna().mean()  # porsi observasi yang punya jadwal pembanding
raw_totals = window_profile[["trip_update", "stop_time_update", "snapshot_berulang",
                             "arah_kosong", "status_kosong", "prediksi_lampau"]].sum().astype(int)
before_after = {  # aspek: (sebelum, sesudah)
    "data": (f"{len(window_profile)} snapshot mentah", f"{len(used)} snapshot dipakai"),
    "snapshot berulang": (raw_totals.snapshot_berulang, 0),
    "unit": (f"{raw_totals.trip_update:,} trip_update", f"{len(obs):,} observasi (silver)"),
    "prediksi stasiun": (f"{raw_totals.stop_time_update:,}", "1 per trip (stasiun berikutnya)"),
    "arah kosong": (f"{raw_totals.arah_kosong:,}", 0),
    "status kosong": (f"{raw_totals.status_kosong:,}", 0),
    "prediksi lampau": (f"{raw_totals.prediksi_lampau:,}", 0),
    "keterlambatan": ("tidak ada", f"ada untuk {matched:.0%} observasi (cocok dengan jadwal)"),
    "bentuk data": ("protobuf biner per feed",
                    f"{len(agg['minute']):,} baris menit, {len(agg['hour']):,} baris jam (gold), "
                    f"{len(agg['arrivals'])} kedatangan"),
}
comparison_stream = pd.DataFrame.from_dict(
    before_after, orient="index",
    columns=["sebelum (data mentah)", "sesudah (silver dan gold)"])
comparison_stream

# %% [markdown] tags=["mta-live"]
# ### Hasil transformasi yang tersimpan
# | Lapisan | Lokasi | Isi |
# |---|---|---|
# | Silver | `s3://mta/elt/silver/gtfs-rt/observations/date=…/batch=…/` | Satu baris per kereta yang masih berjalan per snapshot |
# | Silver | `s3://mta/elt/silver/gtfs-rt/arrivals/…`, `…/alerts/…` | Kedatangan kereta di stasiun dan gangguan layanan |
# | Gold | PostgreSQL `elt.gtfs_delay_minute` | Observasi, keterlambatan, dan kereta berhenti per menit × rute × arah (*upsert* aditif) |
# | Gold | PostgreSQL `elt.gtfs_delay_hourly` | Keterlambatan per jam × stasiun × rute (*upsert* aditif) |
# | Log | PostgreSQL `elt.gtfs_raw_load_batch`, `elt.gtfs_transform_batch` | Setiap batch Load dan Transform |
#
# *Upsert* aditif dipilih karena satu menit dapat tersebar di dua batch. Agar penjumlahan tidak terulang ketika Spark
# memutar ulang batch setelah *restart*, baris log `batch_id` ditulis dalam transaksi yang sama dan batch yang sudah
# tercatat dilewati (*exactly-once*). Silver ditulis dengan mode *overwrite* per folder batch, sehingga penulisan ulang
# menghasilkan isi yang sama.

# %% tags=["mta-live"]
structure_stream = pg_frame(TABLE_COLUMNS_SQL, ["tabel / view", "kolom dan tipe"],
                            (SCHEMA, "gtfs%"))
silver_objects = list_objects(f"{PREFIX}/silver/gtfs-rt/")
silver_parquet = silver_objects[silver_objects.key.str.endswith(".parquet")]
silver_summary = (silver_parquet.assign(tabel=silver_parquet.key.str.split("/").str[3])
                  .groupby("tabel").agg(berkas=("key", "size"), MB=("bytes", "sum")))
silver_summary["MB"] = (silver_summary.MB / 1e6).round(1)
stream_counts = {
    "elt.gtfs_delay_minute": pg_value(f"SELECT count(*) FROM {SCHEMA}.gtfs_delay_minute"),
    "elt.gtfs_delay_hourly": pg_value(f"SELECT count(*) FROM {SCHEMA}.gtfs_delay_hourly"),
    "elt.gtfs_transform_batch": pg_value(f"SELECT count(*) FROM {SCHEMA}.gtfs_transform_batch"),
}
print(pd.Series(stream_counts, name="baris di PostgreSQL").to_string())
print("\nSilver GTFS-RT di MinIO:")
print(silver_summary.to_string())
structure_stream

# %% tags=["mta-live"]
print("Rata-rata keterlambatan 30 menit terakhir per rute (gold, view elt.gtfs_delay_minute_v):")
pg_frame(f"""
    SELECT route_id,
           sum(observations)       AS observasi,
           round(avg(avg_delay_s)) AS rata2_terlambat_s,
           round(100.0 * sum(late_observations) / nullif(sum(observations), 0), 1) AS persen
    FROM {SCHEMA}.gtfs_delay_minute_v
    WHERE minute >= (SELECT max(minute) FROM {SCHEMA}.gtfs_delay_minute) - interval '30 minutes'
    GROUP BY route_id
    ORDER BY observasi DESC
    LIMIT 10""", ["rute", "observasi", "rata-rata terlambat (s)", "% terlambat > 5 menit"])

# %% [markdown] tags=["mta-live"]
# ### Konsistensi hasil notebook dengan silver dan gold milik Spark
# Menit di tepi jendela dapat berisi pesan di luar jendela, sehingga perbandingan memakai menit lengkap (dua menit
# pertama dan dua menit terakhir jendela tidak dipakai).

# %% tags=["mta-live"]
full_minutes = sorted(nb_minute.minute.unique())[2:-2]
KEY_COLS = ["minute", "route_id", "direction"]
VALUE_COLS = ["observations", "delay_observations", "late_observations", "stopped_at",
              "sum_delay_s"]

pg_minute = pg_frame(
    f"SELECT {', '.join(KEY_COLS + VALUE_COLS)} FROM {SCHEMA}.gtfs_delay_minute "
    "WHERE minute = ANY(%s)",
    KEY_COLS + VALUE_COLS, ([minute.to_pydatetime() for minute in full_minutes],))
pg_minute["minute"] = as_utc_series(pg_minute.minute)
both = (nb_minute[nb_minute.minute.isin(full_minutes)]
        .merge(pg_minute, on=KEY_COLS, how="outer", suffixes=("_nb", "_pg"), indicator=True))

# Satu kunci berbeda bila hanya ada di satu sisi atau ada nilai yang tidak sama.
different = both["_merge"] != "both"
for column in VALUE_COLS:
    tolerance = 1e-6 if column == "sum_delay_s" else 0  # selisih pembulatan desimal
    gap = (both[f"{column}_nb"] - both[f"{column}_pg"]).abs().fillna(1)
    different |= gap > tolerance
keys_different = int(different.sum())

# Silver: jumlah observasi per menit di MinIO harus sama dengan hasil notebook.
window_dates = sorted({f"{minute:%Y-%m-%d}" for minute in full_minutes})
silver_minute = duck.execute(f"""
    SELECT minute, count(*) AS n
    FROM read_parquet('{SILVER_RT}/observations/date=*/batch=*/*.parquet', hive_partitioning = true)
    WHERE date IN ({', '.join(f"'{d}'" for d in window_dates)})
      AND minute IN (SELECT unnest(?::TIMESTAMPTZ[]))
    GROUP BY minute""", [[m.to_pydatetime() for m in full_minutes]]).df()
silver_minute["minute"] = as_utc_series(silver_minute.minute)
obs_minute = obs.assign(minute=as_utc_series(obs.minute)).groupby("minute").size()
silver_counts = silver_minute.set_index("minute").n.reindex(full_minutes, fill_value=0)
silver_same = int((silver_counts.values == obs_minute.reindex(full_minutes, fill_value=0).values).sum())

# Kedatangan pada menit yang sama harus ada di silver arrivals.
full_minute_set = set(full_minutes)
arrival_ids = [a["arrival_id"] for a in agg["arrivals"]
               if pd.Timestamp(a["observed_at"]).floor("min") in full_minute_set]
arrivals_found = duck_value(f"""
    SELECT count(DISTINCT arrival_id)
    FROM read_parquet('{SILVER_RT}/arrivals/date=*/batch=*/*.parquet', hive_partitioning = true)
    WHERE date IN ({', '.join(f"'{d}'" for d in window_dates)})
      AND arrival_id IN (SELECT unnest(?::VARCHAR[]))""", [arrival_ids]) if arrival_ids else 0

consistency_stream = (
    both.groupby("minute")
    .agg(baris_notebook=("observations_nb", "count"),
         baris_postgres=("observations_pg", "count"),
         observasi_notebook=("observations_nb", "sum"),
         observasi_postgres=("observations_pg", "sum"))
    .astype(int)
)
consistency_stream["observasi_silver"] = silver_counts.values
keys_different_per_minute = both.assign(different=different).groupby("minute").different.sum()
consistency_stream["sama"] = (keys_different_per_minute.eq(0)
                              & consistency_stream.observasi_silver.eq(
                                  consistency_stream.observasi_notebook))
consistency_stream.index = consistency_stream.index.strftime("%H:%M")
print(f"Gold: kunci (menit × rute × arah) yang berbeda {keys_different} dari {len(both)} | "
      f"silver: menit dengan jumlah observasi sama {silver_same} dari {len(full_minutes)} | "
      f"kedatangan ditemukan di silver {arrivals_found} dari {len(arrival_ids)}")
consistency_stream

# %% [markdown] tags=["mta-live"]
# ## B4. Integrasi Jalur Streaming
# Producer, Kafka, dan aplikasi Spark berjalan sebagai Deployment/StatefulSet Kubernetes (dimulai ulang otomatis bila
# gagal). Kedua query Spark menyimpan *checkpoint* di volume persisten. Query Transform baru dimulai setelah query Load
# meng-commit batch pertamanya, dan sesudahnya hanya membaca berkas yang sudah di-commit Load. Log di bawah membuktikan
# bahwa offset yang ditransformasi tidak pernah melampaui offset yang sudah dimuat ke bronze.

# %% tags=["mta-live"]
transform_log = read_transform_log()
load_log = pg_frame(f"SELECT {', '.join(LOAD_COLUMNS)} FROM {SCHEMA}.gtfs_raw_load_batch "
                    "ORDER BY batch_id", LOAD_COLUMNS)
_, high_now = consumer.get_watermark_offsets(PARTITION, timeout=20)
loaded_until = load_log.set_index("processed_at").offset_to.cummax()
# offset tertinggi yang sudah dimuat saat setiap batch Transform selesai
loaded_at_transform = loaded_until.reindex(
    loaded_until.index.union(transform_log.processed_at)).ffill().loc[transform_log.processed_at]
transform_after_load = (transform_log.offset_to.values <= loaded_at_transform.values)
latency = (transform_log.processed_at - transform_log.feed_time_to).dt.total_seconds()
# Saat pertama dijalankan, Load dan Transform mengejar pesan lama yang masih ditahan Kafka (batch besar berisi data
# berjam-jam lalu). Latensi dinilai pada batch kondisi normal: paling banyak dua putaran producer (32 pesan).
steady = transform_log.messages <= 32
steady_latency = latency[steady].median()
next_from = transform_log.offset_from.iloc[1:].values
previous_to = transform_log.offset_to.iloc[:-1].values
integration_stream = pd.Series({
    "batch Load tercatat": len(load_log),
    "batch Transform tercatat": len(transform_log),
    "batch_id Transform unik": transform_log.batch_id.is_unique,
    "offset Transform berurutan tanpa celah": bool((next_from == previous_to + 1).all()),
    "batch Transform yang menunggu Load": f"{int(transform_after_load.sum())} dari {len(transform_log)}",
    "pesan ditransformasi": int(transform_log.messages.sum()),
    "snapshot berulang dilewati": int(transform_log.skipped.sum()),
    "batch Transform saat mengejar pesan lama": int((~steady).sum()),
    "batch Transform kondisi normal (≤ 32 pesan)": int(steady.sum()),
    "rata-rata durasi batch Transform (s)": round(transform_log.seconds.mean(), 2),
    "latensi median feed → PostgreSQL, kondisi normal (s)": round(steady_latency, 0),
    "lag Load (pesan Kafka belum di bronze)": int(high_now - (load_log.offset_to.max() + 1)),
    "lag Transform (pesan bronze belum ditransformasi)":
        int(load_log.offset_to.max() - transform_log.offset_to.max()),
}, name="integrasi streaming")
print(integration_stream.to_string())
transform_log.tail(5).drop(columns=["feed_time_from", "feed_time_to", "hour_rows"])

# %% [markdown] tags=["mta-live"]
# ## B5. Pengujian Jalur Streaming

# %% tags=["mta-live"]
load_lag = integration_stream["lag Load (pesan Kafka belum di bronze)"]
transform_lag = integration_stream["lag Transform (pesan bronze belum ditransformasi)"]
exactly_once = (integration_stream["batch_id Transform unik"]
                and integration_stream["offset Transform berurutan tanpa celah"])

stream_tests = [  # (tahapan, aspek yang diuji, hasil yang diharapkan, hasil aktual, lulus)
    ("Extract", "Akses feed GTFS-RT", "8 feed terkirim setiap putaran",
     f"{window_profile.feed.nunique()} feed, {len(window_profile)} pesan di jendela",
     window_profile.feed.nunique() == 8),
    ("Extract", "Penyimpanan di Kafka", "Pesan tersimpan dan terbaca",
     f"{high - low:,} pesan tersimpan, {len(messages)} dibaca",
     len(messages) == window_end - prime_start),
    ("Extract", "Format data", "Seluruh pesan dapat di-decode",
     f"{len(raw_profile)} dari {len(messages)}", len(raw_profile) == len(messages)),
    ("Load", "Penyimpanan raw data", "Pesan tersimpan di bronze MinIO",
     f"{raw_rows:,} pesan, {len(bronze_files)} berkas", raw_rows > 0),
    ("Load", "Tanpa transformasi", "Payload bronze = pesan Kafka (MD5)",
     f"{identical} dari {len(kafka_md5)} identik",
     identical == len(kafka_md5) == len(bronze_md5) > 0),
    ("Load", "Kelengkapan", "Offset bronze tanpa celah dan tanpa duplikat",
     f"offset {raw_first}–{raw_last}, {raw_rows - raw_distinct} duplikat",
     raw_distinct == raw_rows == raw_last - raw_first + 1),
    ("Load", "Pembacaan kembali", "Payload di bronze dapat dibaca dan di-decode",
     f"{bronze_decoded} dari {len(raw_window)}", bronze_decoded == len(raw_window) == window_end - prime_start),
    ("Load", "Jadwal statis", "ZIP dimuat mentah ke bronze",
     f"{len(static_files)} ZIP, MD5 cocok: {'ya' if static_md5_ok else 'tidak'}",
     bool(static_files["ada di MinIO"].all()) and static_md5_ok),
    ("Transform", "Snapshot berulang", "Dilewati",
     f"{agg['skipped']} snapshot dilewati", validation_stream["snapshot berulang dilewati"]),
    ("Transform", "Nilai kosong (arah, status)", "Diisi nilai bawaan",
     f"{raw_totals.arah_kosong:,} arah, {raw_totals.status_kosong:,} status diisi",
     validation_stream["arah hanya N atau S"]),
    ("Transform", "Prediksi lampau", "Dibuang",
     f"{raw_totals.prediksi_lampau:,} prediksi dibuang",
     validation_stream["satu observasi per trip yang masih berjalan"]),
    ("Transform", "Keterlambatan", "Dihitung dari jadwal statis",
     f"{matched:.0%} observasi cocok jadwal", matched > 0.2),
    ("Transform", "Outlier", "Keterlambatan dalam ±3 jam",
     f"maks {obs.delay_s.abs().max():,.0f} detik",
     validation_stream["keterlambatan dalam ±3 jam"]),
    ("Transform", "Penyimpanan hasil", "Silver dan gold terisi",
     f"silver {int(silver_summary.berkas.sum())} berkas; "
     f"menit={stream_counts['elt.gtfs_delay_minute']:,}, jam={stream_counts['elt.gtfs_delay_hourly']:,}",
     len(silver_summary) > 0 and stream_counts["elt.gtfs_delay_minute"] > 0),
    ("Transform", "Konsistensi gold", "Hasil notebook = gold Spark",
     f"{len(full_minutes)} menit, {keys_different} kunci berbeda", keys_different == 0),
    ("Transform", "Konsistensi silver", "Hasil notebook = silver Spark",
     f"{silver_same}/{len(full_minutes)} menit sama; kedatangan {arrivals_found}/{len(arrival_ids)}",
     silver_same == len(full_minutes) and arrivals_found == len(arrival_ids)),
    ("Transform", "Raw data tetap tersedia", "Bronze jendela masih utuh",
     f"{len(bronze_md5)} pesan di bronze setelah Transform", len(bronze_md5) == window_end - window_start),
    ("End-to-End", "Urutan proses", "Transform hanya membaca data yang sudah dimuat",
     integration_stream["batch Transform yang menunggu Load"], bool(transform_after_load.all())),
    ("End-to-End", "Exactly-once", "batch_id unik, offset tanpa celah",
     f"{len(transform_log)} batch", bool(exactly_once)),
    ("End-to-End", "Latensi", "Kurang dari 3 menit (kondisi normal)",
     f"median {steady_latency:.0f} detik dari {int(steady.sum())} batch", steady_latency < 180),
    ("End-to-End", "Lag", "Load dan Transform mengikuti producer",
     f"Load {load_lag}, Transform {transform_lag} pesan", load_lag <= 400 and transform_lag <= 400),
]
stream_test_table = pd.DataFrame(stream_tests, columns=TEST_COLUMNS)
stream_test_table["Status"] = stream_test_table["Status"].map({True: "Berhasil", False: "Gagal"})
stream_test_table

# %% tags=["mta-live"]
in_full = window_profile[window_profile.menit.isin(full_minutes)]
obs_in_full = obs[as_utc_series(obs.minute).isin(full_minutes).values]
aggregated_rows = int(both._merge.isin(["both", "left_only"]).sum())
stream_row_flow = pd.DataFrame([
    ("Setelah Extract", f"{len(kafka_md5)} pesan", "Snapshot feed di Kafka untuk jendela pemeriksaan"),
    ("Setelah Load", f"{len(bronze_md5)} pesan", "Snapshot yang sama di bronze MinIO, payload identik"),
    ("Setelah Transform (silver)", f"{len(obs_in_full):,} observasi",
     "Satu observasi per trip yang masih berjalan per snapshot, untuk menit lengkap"),
    ("Setelah Transform (gold)", f"{aggregated_rows:,} baris", "Agregat menit × rute × arah"),
    ("Di PostgreSQL", f"{len(pg_minute):,} baris",
     "Baris elt.gtfs_delay_minute untuk menit yang sama"),
], columns=["Tahapan", "Jumlah", "Keterangan"])
stream_row_flow

# %% [markdown] tags=["mta-live"]
# Jumlah pesan setelah Extract dan setelah Load sama karena setiap pesan Kafka disalin utuh ke bronze. Satu pesan
# (snapshot feed) berisi ratusan perjalanan, sehingga Transform menghasilkan ribuan observasi silver; agregasi per menit
# × rute × arah kemudian meringkasnya menjadi gold, yang sama persis dengan isi PostgreSQL.

# %% tags=["mta-live"]
consumer.close()
all_tests = pd.concat([test_table.assign(Jalur="Batch"),
                       stream_test_table.assign(Jalur="Streaming")])
print(all_tests.groupby("Jalur").Status.value_counts().unstack(fill_value=0).to_string())
passed = (all_tests.Status == "Berhasil").sum()
failed = (all_tests.Status == "Gagal").sum()
print(f"\nTotal uji: {len(all_tests)}, berhasil: {passed}, gagal: {failed}")

# %% [markdown] tags=["mta-live"]
# ## Kesimpulan
# Ringkasan berikut disusun dari hasil yang dihitung di atas.

# %% tags=["mta-live"]
conclusion = [
    f"Batch: {extracted_rows:,} baris dari {len(extracted)} hari diekstraksi dari SODA API, dimuat apa adanya ke "
    f"bronze MinIO ({raw_storage['ukuran total MinIO (MB)']} MB; {raw_storage['MD5 sama (isi identik)']} dari "
    f"{raw_storage['berkas aktif di katalog']} berkas identik MD5), lalu DuckDB mentransformasinya dari bronze menjadi "
    f"{len(built)} bulan silver dan gold serta {facts_before_runs:,} baris fakta di PostgreSQL.",
    f"Data mentah batch tetap tersedia setelah transformasi: {'ya' if raw_preserved['sama'].all() else 'tidak'}; "
    f"bulan yang ditransformasi setelah data mentahnya dimuat: {int(order_check['transform setelah load'].sum())} "
    f"dari {len(order_check)}; run_elt() menjalankan seluruh tahap untuk {second['hari']} hari dan menyimpan "
    f"{len(versions)} versi berkas mentah hari tersebut tanpa menimpa yang lama.",
    f"Streaming: {identical} dari {len(kafka_md5)} pesan di jendela identik antara Kafka dan bronze; hasil Transform "
    f"dari bronze berbeda {keys_different} kunci dari gold Spark, dan jumlah observasi silver sama pada "
    f"{silver_same} dari {len(full_minutes)} menit.",
    f"Pengujian: {passed} dari {len(all_tests)} uji berhasil.",
]
print("\n\n".join(conclusion))

