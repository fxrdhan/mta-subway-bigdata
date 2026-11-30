# Source Code — Tugas Minggu 10 (Kelompok Smile)

Implementasi *pipeline* ETL untuk data MTA Subway dalam dua jalur yang berjalan di klaster Kubernetes:

| Jalur | Extract | Transform | Load |
|---|---|---|---|
| *Batch* (notebook) | SODA API data.ny.gov (`5wq4-mkjj`) → Parquet per hari di area *staging* | DuckDB: 12 aturan kualitas, pembersihan, fitur turunan, agregasi | PostgreSQL skema `etl`, diganti per bulan |
| *Streaming* (layanan) | `producer.py`: 8 *feed* GTFS-Realtime setiap 30 detik → Kafka | `spark_etl.py`: Spark Structured Streaming, keterlambatan terhadap jadwal statis GTFS | PostgreSQL `etl.gtfs_*` dan MongoDB `mta.arrivals`, `mta.alerts` |

## Isi folder

| Berkas | Keterangan |
|---|---|
| `ETL_Pipeline.ipynb` | Notebook ETL (Bagian A *batch*, Bagian B *streaming*) beserta hasil eksekusinya di klaster |
| `streaming/producer.py` | Extract jalur *streaming*: 8 *feed* GTFS-Realtime → topik Kafka `mta-gtfs-stream` |
| `streaming/spark_etl.py` | Transform dan Load jalur *streaming*; notebook memakai fungsi `decode()` dan `aggregate()` dari modul ini |
| `k8s/streaming.yaml` | Kafka (KRaft), MongoDB, *producer*, dan Spark |
| `k8s/etl-notebook-job.yaml` | Job yang mengeksekusi notebook dengan `jupyter nbconvert --execute` |

## Prasyarat

* Klaster Kubernetes dengan namespace `mta-pipeline` dan akses internet keluar (data.ny.gov, api-endpoint.mta.info,
  rrgtfsfeeds.s3.amazonaws.com, PyPI, Maven Central).
* PostgreSQL 16 dengan basis data `mta`; alamatnya diatur lewat `PGHOST` di kedua manifest.
* Secret `mta-postgres` (key `username`, `password`) dan `mta-mongo` (key `username`, `password`, `uri`).
* Node berlabel `workload=jupyter` untuk Job, Kafka, MongoDB, dan Spark, serta StorageClass `nfs-prod` untuk volume
  MongoDB dan *checkpoint* Spark. Sesuaikan `nodeSelector` dan `storageClassName` bila memakai klaster lain.

Contoh pembuatan Secret (ganti nilai dalam `<...>`):

```bash
kubectl -n mta-pipeline create secret generic mta-postgres --from-literal=username=<user> --from-literal=password=<password>
kubectl -n mta-pipeline create secret generic mta-mongo --from-literal=username=<user> --from-literal=password=<password> \
  --from-literal=uri='mongodb://<user>:<password>@mta-mongo.mta-pipeline.svc.cluster.local:27017/?authSource=admin'
```

## Cara menjalankan

Perintah dijalankan dari folder ini.

1. Jalankan layanan *streaming*:

   ```bash
   kubectl -n mta-pipeline create configmap streaming-code --from-file=streaming/producer.py --from-file=streaming/spark_etl.py
   kubectl apply -f k8s/streaming.yaml
   ```

2. Tunggu sampai Spark berjalan sekitar 35 menit tanpa *restart* (lihat Catatan), lalu jalankan notebook sebagai Job:

   ```bash
   kubectl -n mta-pipeline create configmap etl-notebook --from-file=ETL_Pipeline.ipynb
   kubectl apply -f k8s/etl-notebook-job.yaml
   kubectl -n mta-pipeline logs -f job/etl-notebook
   ```

3. Job selesai bila berkas `/work/done` berisi `nbconvert exit 0`. Salin hasilnya:

   ```bash
   POD=$(kubectl -n mta-pipeline get pod -l app=etl-notebook -o jsonpath='{.items[0].metadata.name}')
   kubectl -n mta-pipeline exec $POD -- cat /work/done
   kubectl -n mta-pipeline cp $POD:/work/ETL_Pipeline_executed.ipynb ETL_Pipeline_executed.ipynb
   kubectl -n mta-pipeline cp $POD:/work/output/transformed_dataset.csv transformed_dataset.csv
   ```

## Variabel lingkungan

| Variabel | Dipakai oleh | Nilai bawaan | Keterangan |
|---|---|---|---|
| `ETL_STAGING` | notebook | `/tmp/etl_staging` (Job: `/work/staging`) | Area *staging* berkas Parquet; dihapus setelah Load berhasil |
| `ETL_OUTPUT` | notebook | `output` (Job: `/work/output`) | Folder `transformed_dataset.csv` |
| `ETL_WORKERS` | notebook | `6` | Jumlah unduhan paralel dari SODA API |
| `ETL_DAY_LIMIT` | notebook | kosong | Uji cepat: hanya N hari terakhir yang diproses; kosong berarti seluruh hari |
| `STREAMING_CODE` | notebook | `streaming` (Job: `/streaming`) | Folder `producer.py` dan `spark_etl.py` yang diimpor notebook |
| `KAFKA_BOOTSTRAP` | semua | `mta-kafka:9092` (*producer*, Spark); wajib di notebook | Alamat *broker* Kafka |
| `KAFKA_TOPIC` | semua | `mta-gtfs-stream` | Topik pesan GTFS-Realtime |
| `POLL_SECONDS` | *producer* | `30` | Jeda antarpengambilan *feed* |
| `CHECKPOINT` | Spark | `/checkpoint/gtfs-etl` | Lokasi *checkpoint* offset Spark |
| `MONGO_URI` | notebook, Spark | dari Secret `mta-mongo` | *Connection string* MongoDB |
| `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` | notebook, Spark | dari manifest dan Secret `mta-postgres` | Koneksi PostgreSQL (libpq) |

## Komponen dan versi

| Komponen | Image | Paket Python |
|---|---|---|
| Job notebook | `python:3.13-slim` | duckdb 1.5.6, pyarrow 25.0.1, pandas 3.1.1, psycopg ≥ 3.2, requests ≥ 2.34.2, confluent-kafka 2.16.1, pymongo 4.x (≥ 4.15), nyct-gtfs ≥ 2.0, pytz, jupyter nbconvert, ipykernel |
| *Producer* | `python:3.13-slim` | confluent-kafka 2.16.1, requests ≥ 2.34.2 |
| Spark | `apache/spark:4.2.1-python3`, mode `local[2]`, konektor `spark-sql-kafka-0-10_2.13:4.2.1` | nyct-gtfs ≥ 2.0, psycopg ≥ 3.2, pymongo 4.x, requests ≥ 2.34.2 |
| Kafka | `apache/kafka:4.3.1`, satu *broker* KRaft, retensi 24 jam | – |
| MongoDB | `mongo:8.0.38` | – |
| PostgreSQL | 16 (layanan bersama di klaster) | – |

## Keluaran

| Tempat | Isi |
|---|---|
| PostgreSQL `etl` (*batch*) | `fact_ridership_hourly`, `fact_ridership_daily_station`, `fact_ridership_daily_fare_class`, `dim_station`, `dim_date`, `ingest_day` (*fingerprint* per hari), `quality_month` (pelanggaran per bulan), `pipeline_run` (log setiap run) |
| PostgreSQL `etl` (*streaming*) | `gtfs_delay_minute` (disimpan 14 hari), `gtfs_delay_hourly`, `gtfs_stream_batch` (log *micro-batch*), view `gtfs_delay_minute_v` |
| MongoDB `mta` | `arrivals` (kedatangan kereta) dan `alerts` (gangguan layanan), TTL 7 hari |
| Folder `/work` di pod Job | `ETL_Pipeline_executed.ipynb` dan `output/transformed_dataset.csv` |

## Peta isi notebook

| Bagian | Isi |
|---|---|
| A1. Extract (1a–1d) | Sumber data, *fingerprint* per hari dan rencana bulan, unduhan paralel ke Parquet, pemeriksaan awal |
| A2. Transform (2a–2e) | 12 aturan kualitas dan gerbang aturan *blocking*, pembersihan dan fitur turunan, agregasi, 10 cek validasi, perbandingan sebelum–sesudah |
| A3. Load (3a–3e) | Struktur tabel, Load per bulan dalam satu transaksi, pembacaan kembali, konsistensi DuckDB–PostgreSQL, ekspor CSV |
| A4. Integrasi | `run_etl()`: Extract → Transform → Load dengan gerbang di setiap tahap, log `etl.pipeline_run` |
| A5. Pengujian | 14 uji jalur *batch* |
| B1. Extract | *Feed* GTFS-Realtime, pesan di Kafka, pemeriksaan awal |
| B2. Transform | Inspeksi dan penanganan, fungsi `spark_etl` yang dijalankan Spark, validasi |
| B3. Load | Struktur PostgreSQL dan MongoDB, pembacaan kembali, konsistensi hasil notebook dengan hasil Spark |
| B4. Integrasi | Log *micro-batch*, latensi, dan *lag* Kafka |
| B5. Pengujian | 15 uji jalur *streaming* |

## Catatan

* Eksekusi penuh memakan waktu sekitar 20–45 menit; sebagian besar untuk Extract 674 hari, bergantung pada kecepatan
  SODA API.
* Bagian B membaca 560 pesan terakhir yang sudah diproses Spark dan menyiapkan *state* yang sama dengan milik Spark.
  Karena *state* Spark kosong setelah *restart*, Spark harus sudah berjalan sekitar 35 menit sejak *restart* terakhir.
* Run bertahap di notebook adalah run pertama, sehingga tabel *batch* di skema `etl` harus masih kosong atau belum ada. Untuk mengulang
  dari awal, pindahkan atau hapus tabel *batch* itu lebih dahulu; `run_etl()` sendiri aman dijalankan kapan pun karena
  hanya memproses bulan yang berubah.
* Pod Job tetap hidup 2 jam setelah notebook selesai, lalu dihapus 1 jam kemudian. Salin hasilnya sebelum itu.
* Kredensial tidak ditulis di kode; semuanya dibaca dari Secret melalui variabel lingkungan.
