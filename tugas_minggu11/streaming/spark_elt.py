"""ELT streaming GTFS-RT dengan Spark Structured Streaming: tahap Load dan Transform.

Dua query berjalan dalam satu aplikasi Spark, masing-masing dengan checkpoint sendiri:

  Load       Kafka → MinIO `elt/bronze/gtfs-rt/date=…/` (Parquet). Setiap pesan disimpan apa
             adanya: nama feed, bytes protobuf asli, partisi/offset/waktu Kafka, dan header fetched_at.
             Tidak ada decode, pembersihan, atau agregasi.
  Transform  MinIO bronze → silver (MinIO `elt/silver/gtfs-rt/`) dan gold (PostgreSQL `elt.gtfs_*`).
             Query ini tidak membaca Kafka sama sekali: sumbernya hanya berkas yang sudah di-commit query
             Load (log `_spark_metadata`), sehingga transformasi selalu terjadi setelah data mentah tersimpan.

Jadwal statis GTFS juga dimuat mentah lebih dahulu ke `elt/bronze/gtfs-static/` (satu ZIP per hari), lalu
dibaca dari sana untuk menghitung keterlambatan. Aturan transformasinya ada di gtfs_transform.py.

Setiap batch Transform dicatat di elt.gtfs_transform_batch dalam transaksi yang sama dengan upsert gold;
batch yang diputar ulang setelah restart dilewati (exactly-once). Batch Load dicatat di elt.gtfs_raw_load_batch.

Variabel lingkungan: KAFKA_BOOTSTRAP, KAFKA_TOPIC, S3_ENDPOINT, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
LAKE_BUCKET, LAKE_PREFIX, CHECKPOINT, PG* (libpq), RAW_RETENTION_DAYS, SILVER_RETENTION_DAYS.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import logging
import os
import time

import boto3
import psycopg
import requests
from botocore.config import Config
from botocore.exceptions import ClientError

import gtfs_transform as gt

UTC = dt.timezone.utc  # noqa: UP017  (Python image Spark < 3.11)
STATIC_GTFS_URL = "https://rrgtfsfeeds.s3.amazonaws.com/gtfs_subway.zip"
SCHEMA = "elt"

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "mta-kafka:9092")
TOPIC = os.environ.get("KAFKA_TOPIC", "mta-gtfs-stream")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "minio.s3.svc.cluster.local:9000")
BUCKET = os.environ.get("LAKE_BUCKET", "mta")
PREFIX = os.environ.get("LAKE_PREFIX", "elt")
CHECKPOINT = os.environ.get("CHECKPOINT", "/checkpoint")
RAW_RETENTION_DAYS = int(os.environ.get("RAW_RETENTION_DAYS", "2"))
SILVER_RETENTION_DAYS = int(os.environ.get("SILVER_RETENTION_DAYS", "14"))

BRONZE_RT_KEY = f"{PREFIX}/bronze/gtfs-rt"
BRONZE_STATIC_KEY = f"{PREFIX}/bronze/gtfs-static"
SILVER_RT_KEY = f"{PREFIX}/silver/gtfs-rt"
LOAD_QUERY, TRANSFORM_QUERY = "gtfs-raw-load", "gtfs-transform"

# Skema lapisan bronze GTFS-RT (date adalah kolom partisi dari waktu Kafka, UTC)
RAW_SCHEMA = ("feed STRING, payload BINARY, kafka_partition INT, kafka_offset BIGINT, "
              "kafka_timestamp TIMESTAMP, fetched_at BIGINT, date STRING")
SILVER_SCHEMAS = {
    "observations": "minute TIMESTAMP, route_id STRING, direction STRING, stop STRING, delay_s DOUBLE, "
                    "observed_at TIMESTAMP, feed STRING, trip_id STRING, stop_id STRING, "
                    "predicted_at TIMESTAMP",
    "arrivals": "arrival_id STRING, start_date STRING, trip_id STRING, route_id STRING, direction STRING, "
                "stop_id STRING, stop_name STRING, arrived_at TIMESTAMP, delay_s DOUBLE, feed STRING, "
                "observed_at TIMESTAMP",
    "alerts": "alert_id STRING, header STRING, routes STRING, trips INT, feed STRING, last_seen TIMESTAMP",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("spark-elt")

DDL = f"""
CREATE SCHEMA IF NOT EXISTS {SCHEMA};

-- Katalog ZIP jadwal statis yang dimuat mentah ke bronze
CREATE TABLE IF NOT EXISTS {SCHEMA}.gtfs_static_file (
    service_date date PRIMARY KEY,
    object_key   text NOT NULL,
    bytes        bigint NOT NULL,
    md5          text NOT NULL,
    loaded_at    timestamptz NOT NULL
);

-- Log setiap batch Load (Kafka → bronze)
CREATE TABLE IF NOT EXISTS {SCHEMA}.gtfs_raw_load_batch (
    batch_id     bigint PRIMARY KEY,
    processed_at timestamptz NOT NULL DEFAULT now(),
    rows         bigint NOT NULL,
    offset_from  bigint,
    offset_to    bigint,
    seconds      double precision
);

-- Log setiap batch Transform (bronze → silver dan gold); dasar exactly-once
CREATE TABLE IF NOT EXISTS {SCHEMA}.gtfs_transform_batch (
    batch_id          bigint PRIMARY KEY,
    processed_at      timestamptz NOT NULL DEFAULT now(),
    raw_files         integer NOT NULL,
    messages          integer NOT NULL,
    skipped_snapshots integer NOT NULL,
    offset_from       bigint,
    offset_to         bigint,
    feed_time_from    timestamptz,
    feed_time_to      timestamptz,
    observations      integer NOT NULL,
    minute_rows       integer NOT NULL,
    hour_rows         integer NOT NULL,
    arrivals          integer NOT NULL,
    alerts            integer NOT NULL,
    seconds           double precision NOT NULL
);

-- Gold: agregat per menit × rute × arah
CREATE TABLE IF NOT EXISTS {SCHEMA}.gtfs_delay_minute (
    minute             timestamptz NOT NULL,
    route_id           text NOT NULL,
    direction          text NOT NULL,
    observations       integer NOT NULL,
    delay_observations integer NOT NULL,
    late_observations  integer NOT NULL,
    sum_delay_s        double precision NOT NULL,
    max_delay_s        double precision,
    stopped_at         integer NOT NULL,
    PRIMARY KEY (minute, route_id, direction)
);

-- Gold: agregat per jam × stasiun × rute
CREATE TABLE IF NOT EXISTS {SCHEMA}.gtfs_delay_hourly (
    hour               timestamptz NOT NULL,
    stop_id            text NOT NULL,
    route_id           text NOT NULL,
    observations       integer NOT NULL,
    delay_observations integer NOT NULL,
    sum_delay_s        double precision NOT NULL,
    PRIMARY KEY (hour, stop_id, route_id)
);

-- Rata-rata keterlambatan per menit, siap dibaca
CREATE OR REPLACE VIEW {SCHEMA}.gtfs_delay_minute_v AS
SELECT minute, route_id, direction, observations, late_observations,
       CASE WHEN delay_observations > 0 THEN sum_delay_s / delay_observations END AS avg_delay_s,
       max_delay_s, stopped_at
FROM {SCHEMA}.gtfs_delay_minute;
"""

INSERT_TRANSFORM_LOG = f"""
    INSERT INTO {SCHEMA}.gtfs_transform_batch (
        batch_id, processed_at, raw_files, messages, skipped_snapshots, offset_from, offset_to,
        feed_time_from, feed_time_to, observations, minute_rows, hour_rows, arrivals, alerts, seconds)
    VALUES (
        %(batch_id)s, now(), %(raw_files)s, %(messages)s, %(skipped_snapshots)s, %(offset_from)s,
        %(offset_to)s, %(feed_time_from)s, %(feed_time_to)s, %(observations)s, %(minute_rows)s,
        %(hour_rows)s, %(arrivals)s, %(alerts)s, %(seconds)s)
    ON CONFLICT (batch_id) DO NOTHING
    RETURNING batch_id
"""

# Upsert aditif: satu menit/jam bisa tersebar di beberapa batch, jadi nilainya dijumlahkan.
UPSERT_MINUTE = f"""
    INSERT INTO {SCHEMA}.gtfs_delay_minute AS old
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (minute, route_id, direction) DO UPDATE SET
        observations       = old.observations + EXCLUDED.observations,
        delay_observations = old.delay_observations + EXCLUDED.delay_observations,
        late_observations  = old.late_observations + EXCLUDED.late_observations,
        sum_delay_s        = old.sum_delay_s + EXCLUDED.sum_delay_s,
        max_delay_s        = greatest(old.max_delay_s, EXCLUDED.max_delay_s),
        stopped_at         = old.stopped_at + EXCLUDED.stopped_at
"""
UPSERT_HOUR = f"""
    INSERT INTO {SCHEMA}.gtfs_delay_hourly AS old
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (hour, stop_id, route_id) DO UPDATE SET
        observations       = old.observations + EXCLUDED.observations,
        delay_observations = old.delay_observations + EXCLUDED.delay_observations,
        sum_delay_s        = old.sum_delay_s + EXCLUDED.sum_delay_s
"""

s3 = boto3.client("s3", endpoint_url=f"http://{S3_ENDPOINT}",
                  config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
                  region_name="us-east-1")
pg: psycopg.Connection     # dibuka di main(); dipakai batch Transform
spark = None
last_cleanup = 0.0


def s3a(key: str) -> str:
    return f"s3a://{BUCKET}/{key}"


# ---------------------------------------------------------------------------------------------
# Jadwal statis: Extract → Load mentah ke bronze → dibaca dari bronze
# ---------------------------------------------------------------------------------------------

def object_exists(key: str) -> bool:
    try:
        s3.head_object(Bucket=BUCKET, Key=key)
        return True
    except ClientError:
        return False


def load_static_gtfs() -> str:
    """Memastikan ZIP jadwal statis hari ini (waktu New York) sudah ada di bronze; mengembalikan kuncinya.

    Bila situs MTA gagal diakses, ZIP terbaru yang sudah tersimpan dipakai.
    """
    today = dt.datetime.now(gt.NY).date()
    key = f"{BRONZE_STATIC_KEY}/date={today}/gtfs_subway.zip"
    if object_exists(key):
        return key
    try:
        response = requests.get(STATIC_GTFS_URL, timeout=120)
        response.raise_for_status()
        body = response.content
    except requests.RequestException as error:
        stored = sorted(item["Key"] for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=BUCKET, Prefix=f"{BRONZE_STATIC_KEY}/") for item in page.get("Contents", []))
        if not stored:
            raise
        log.warning("static GTFS download failed (%s); using %s", error, stored[-1])
        return stored[-1]
    s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/zip")
    with pg.transaction():
        pg.execute(f"""
            INSERT INTO {SCHEMA}.gtfs_static_file VALUES (%s, %s, %s, %s, now())
            ON CONFLICT (service_date) DO NOTHING""",
            (today, key, len(body), hashlib.md5(body).hexdigest()))
    log.info("static GTFS loaded raw to %s (%.1f MB)", key, len(body) / 1e6)
    return key


def refresh_schedule() -> None:
    """Membaca ulang jadwal statis bila ada ZIP yang lebih baru di bronze."""
    key = load_static_gtfs()
    if gt.schedule.version == key:
        return
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    gt.schedule.load(key, body)
    log.info("schedule read from %s: %d trips, %d scheduled stop times",
             key, gt.schedule.trip_count, len(gt.schedule.arrivals))


# ---------------------------------------------------------------------------------------------
# Load: Kafka → bronze (pesan apa adanya)
# ---------------------------------------------------------------------------------------------

def start_load(session):
    from pyspark.sql import functions as F

    kafka = (
        session.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")  # run pertama: seluruh pesan yang masih ditahan Kafka
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "960")  # ±1 jam pesan per batch saat mengejar ketertinggalan
        .option("includeHeaders", "true")
        .load()
    )
    fetched_at = "filter(headers, h -> h.key = 'fetched_at')[0].value"
    raw = kafka.select(
        F.col("key").cast("string").alias("feed"),
        F.col("value").alias("payload"),  # bytes protobuf asli, tidak di-decode
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.expr(f"CAST(CAST({fetched_at} AS STRING) AS BIGINT)").alias("fetched_at"),
        F.date_format("timestamp", "yyyy-MM-dd").alias("date"),
    )
    return (
        raw.writeStream.format("parquet").queryName(LOAD_QUERY)
        .option("path", s3a(BRONZE_RT_KEY))
        .option("checkpointLocation", f"{CHECKPOINT}/load")
        # Entri berkas yang lebih tua dari masa retensi dikeluarkan dari log _spark_metadata.
        .option("retention", f"{RAW_RETENTION_DAYS * 24}h")
        # Satu berkas per batch (dua hanya bila batch melewati tengah malam UTC), sehingga urutan berkas
        # yang dibaca Transform sama dengan urutan offset Kafka.
        .partitionBy("date")
        .trigger(processingTime="1 minute")
        .start()
    )


def first_offset(offsets_json: str | None) -> int | None:
    """'{"mta-gtfs-stream":{"0":123}}' → 123; None bila offset tidak tersedia (batch pertama)."""
    try:
        partitions = next(iter(json.loads(offsets_json).values()))
        return int(next(iter(partitions.values())))
    except (TypeError, ValueError, AttributeError, StopIteration):
        return None


def make_load_logger():
    """Listener yang mencatat setiap batch Load ke elt.gtfs_raw_load_batch."""
    from pyspark.sql.streaming import StreamingQueryListener

    class LoadLogger(StreamingQueryListener):
        def __init__(self):
            self.pg = psycopg.connect(application_name="spark-elt-load-log", autocommit=True)

        def onQueryStarted(self, event):
            log.info("query %s started", event.name)

        def onQueryProgress(self, event):
            progress = event.progress
            if progress.name != LOAD_QUERY or progress.numInputRows == 0:
                return
            try:
                source = progress.sources[0]
                start, end = first_offset(source.startOffset), first_offset(source.endOffset)
                if start is None and end is not None:  # batch pertama: satu partisi, offset berurutan
                    start = end - progress.numInputRows
                self.pg.execute(f"""
                    INSERT INTO {SCHEMA}.gtfs_raw_load_batch VALUES (%s, now(), %s, %s, %s, %s)
                    ON CONFLICT (batch_id) DO NOTHING""",
                    (progress.batchId, progress.numInputRows, start,
                     end - 1 if end is not None else None,
                     progress.durationMs.get("triggerExecution", 0) / 1000))
                log.info("load batch %d: %d raw messages written to bronze (offset %s–%s)",
                         progress.batchId, progress.numInputRows, start, end - 1 if end else None)
            except Exception:  # pencatatan tidak boleh menghentikan Load
                log.exception("could not log load batch %d", progress.batchId)

        def onQueryIdle(self, event):
            pass

        def onQueryTerminated(self, event):
            log.warning("query %s terminated: %s", event.id, event.exception)

    return LoadLogger()


# ---------------------------------------------------------------------------------------------
# Transform: bronze → silver (MinIO) dan gold (PostgreSQL)
# ---------------------------------------------------------------------------------------------

def start_transform(session):
    bronze = (
        session.readStream.format("parquet").schema(RAW_SCHEMA)
        .option("maxFilesPerTrigger", "2")
        .load(s3a(BRONZE_RT_KEY))
    )
    return (
        bronze.writeStream.queryName(TRANSFORM_QUERY)
        .foreachBatch(transform_batch)
        .option("checkpointLocation", f"{CHECKPOINT}/transform")
        .trigger(processingTime="1 minute")
        .start()
    )


def already_transformed(batch_id: int) -> bool:
    return pg.execute(f"SELECT 1 FROM {SCHEMA}.gtfs_transform_batch WHERE batch_id = %s",
                      (batch_id,)).fetchone() is not None


def write_silver(batch_id: int, result: dict) -> None:
    """Baris bersih satu batch ke MinIO, satu folder per (tabel, tanggal, batch).

    Mode overwrite: batch yang diputar ulang menulis ulang folder yang sama, tidak menggandakan.
    """
    tables = {
        "observations": ([tuple(obs) for obs in result["observations"]], 5),  # indeks observed_at
        "arrivals": ([tuple(a.values()) for a in result["arrivals"]], 10),
        "alerts": ([tuple(a.values()) for a in result["alerts"]], 5),
    }
    for table, (rows, time_index) in tables.items():
        by_date: dict[str, list[tuple]] = {}
        for row in rows:
            by_date.setdefault(f"{row[time_index]:%Y-%m-%d}", []).append(row)
        for day, day_rows in by_date.items():
            path = s3a(f"{SILVER_RT_KEY}/{table}/date={day}/batch={batch_id:08d}")
            (spark.createDataFrame(day_rows, SILVER_SCHEMAS[table])
             .coalesce(1).write.mode("overwrite").parquet(path))


def transform_batch(batch_df, batch_id: int) -> None:
    """Transform satu micro-batch berkas bronze; dipanggil Spark lewat foreachBatch."""
    started = time.time()
    if already_transformed(batch_id):
        log.info("transform batch %d was already done before a restart; skipped", batch_id)
        return
    from pyspark.sql.functions import input_file_name

    rows = batch_df.select("feed", "payload", "kafka_offset", input_file_name().alias("file")).collect()
    if not rows:
        return
    rows.sort(key=lambda row: row.kafka_offset)  # urutan asli pesan di Kafka
    raw_files = len({row.file for row in rows})
    refresh_schedule()
    result = gt.aggregate((row.feed, row.payload) for row in rows)

    write_silver(batch_id, result)

    feed_times = result["feed_times"]
    batch_log = {
        "batch_id": batch_id,
        "raw_files": raw_files,
        "messages": len(rows),
        "skipped_snapshots": result["skipped"],
        "offset_from": rows[0].kafka_offset,
        "offset_to": rows[-1].kafka_offset,
        "feed_time_from": gt.utc_time(min(feed_times)) if feed_times else None,
        "feed_time_to": gt.utc_time(max(feed_times)) if feed_times else None,
        "observations": len(result["observations"]),
        "minute_rows": len(result["minute"]),
        "hour_rows": len(result["hour"]),
        "arrivals": len(result["arrivals"]),
        "alerts": len(result["alerts"]),
        "seconds": time.time() - started,
    }
    # Log batch dan agregat gold ditulis dalam satu transaksi (exactly-once).
    with pg.transaction(), pg.cursor() as cur:
        cur.execute(INSERT_TRANSFORM_LOG, batch_log)
        if cur.fetchone() is None:
            return
        cur.executemany(UPSERT_MINUTE, gt.as_rows(result["minute"]))
        cur.executemany(UPSERT_HOUR, gt.as_rows(result["hour"]))

    log.info("transform batch %d: %d raw files, %d messages (%d unchanged), %d observations, "
             "%d minute rows, %d hour rows, %d arrivals, %d alerts", batch_id, raw_files, len(rows),
             result["skipped"], len(result["observations"]), len(result["minute"]),
             len(result["hour"]), len(result["arrivals"]), len(result["alerts"]))
    if feed_times:
        cleanup(gt.utc_time(max(feed_times)).date())


# ---------------------------------------------------------------------------------------------
# Retensi
# ---------------------------------------------------------------------------------------------

def delete_prefix(prefix: str) -> int:
    deleted = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys = [{"Key": item["Key"]} for item in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys, "Quiet": True})
            deleted += len(keys)
    return deleted


def date_partitions(prefix: str) -> list[tuple[dt.date, str]]:
    """Folder date=YYYY-MM-DD/ langsung di bawah prefix."""
    found = []
    for page in s3.get_paginator("list_objects_v2").paginate(
            Bucket=BUCKET, Prefix=f"{prefix}/", Delimiter="/"):
        for common in page.get("CommonPrefixes", []):
            name = common["Prefix"].rstrip("/").rsplit("/", 1)[-1]
            if name.startswith("date="):
                found.append((dt.date.fromisoformat(name[5:]), common["Prefix"]))
    return found


def delete_old_raw(cutoff: dt.datetime, last_transformed: dt.date) -> int:
    """Menghapus berkas bronze GTFS-RT yang dimuat sebelum `cutoff` dan tanggal datanya sudah
    ditransformasi. Umur dihitung dari waktu muat (sama dengan opsi retention pada sink Load)."""
    deleted = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"{BRONZE_RT_KEY}/date="):
        for item in page.get("Contents", []):
            day = dt.date.fromisoformat(item["Key"].split("date=", 1)[1][:10])
            if item["LastModified"] < cutoff and day <= last_transformed:
                deleted.append({"Key": item["Key"]})
    for start in range(0, len(deleted), 1000):
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": deleted[start:start + 1000], "Quiet": True})
    return len(deleted)


def cleanup(last_transformed: dt.date) -> None:
    """Sekali per jam: hapus bronze GTFS-RT yang dimuat lebih dari RAW_RETENTION_DAYS lalu (dan sudah
    ditransformasi), silver dan ZIP jadwal yang lebih tua dari SILVER_RETENTION_DAYS, serta agregat menit
    dan log batch yang lebih tua dari 14 hari."""
    global last_cleanup
    if time.time() - last_cleanup < 3600:
        return
    now = dt.datetime.now(UTC)
    raw_deleted = delete_old_raw(now - dt.timedelta(days=RAW_RETENTION_DAYS), last_transformed)
    if raw_deleted:
        log.info("retention: deleted %d raw GTFS-RT files from bronze", raw_deleted)
    silver_cutoff = now.date() - dt.timedelta(days=SILVER_RETENTION_DAYS)
    targets = [BRONZE_STATIC_KEY] + [f"{SILVER_RT_KEY}/{table}" for table in SILVER_SCHEMAS]
    for prefix in targets:
        for day, folder in date_partitions(prefix):
            if day < silver_cutoff:
                log.info("retention: deleted %d objects under %s", delete_prefix(folder), folder)
    pg.execute(f"DELETE FROM {SCHEMA}.gtfs_delay_minute WHERE minute < now() - interval '14 days'")
    for table in ("gtfs_transform_batch", "gtfs_raw_load_batch"):
        pg.execute(f"DELETE FROM {SCHEMA}.{table} WHERE processed_at < now() - interval '14 days'")
    last_cleanup = time.time()


# ---------------------------------------------------------------------------------------------

def wait_for_first_load(query, timeout: int = 900) -> None:
    """Transform baru dimulai setelah Load meng-commit batch pertamanya ke bronze."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if any(p["numInputRows"] > 0 for p in query.recentProgress):
            return
        if not query.isActive:
            raise RuntimeError(f"load query stopped: {query.exception()}")
        time.sleep(5)
    raise TimeoutError("no raw data was loaded")


def main() -> None:
    global pg, spark
    pg = psycopg.connect(application_name="spark-elt", autocommit=True)
    pg.execute(DDL)
    refresh_schedule()

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName("mta-gtfs-elt")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "zstd")
        # MinIO lewat S3A; kunci akses dibaca dari AWS_ACCESS_KEY_ID dan AWS_SECRET_ACCESS_KEY.
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{S3_ENDPOINT}")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(make_load_logger())

    load_query = start_load(spark)
    wait_for_first_load(load_query)
    log.info("raw data is in bronze; starting the transform query")
    start_transform(spark)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
