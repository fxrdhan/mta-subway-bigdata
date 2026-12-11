# Snapshot bersama ETL dan ELT

Snapshot `mta-weather-2026-01_02` berisi data ridership MTA pada 1 Januari sampai 28 Februari 2026, waktu New York, serta cuaca ERA5 untuk seluruh jam pada rentang tersebut. Dua bulan kalender menyediakan perbandingan bulanan dan ruang untuk eksperimen pada pecahan data. Periode ini berada di musim dingin.

## Sumber dan kunci join

| Sumber | Isi | Granularitas |
| --- | --- | --- |
| [MTA Subway Hourly Ridership](https://data.ny.gov/d/5wq4-mkjj) melalui NY Open Data | 12 kolom asli, termasuk waktu, kompleks stasiun, metode pembayaran, kelas tarif, jumlah penumpang, dan transfer | Jam lokal × kompleks stasiun × metode pembayaran × kategori tarif |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), model ERA5 dari Copernicus | Suhu, presipitasi, hujan, salju, dan kode cuaca untuk satu grid di NYC yang dipilih dari koordinat Central Park | Satu rekaman per jam UTC |

Cuaca memberi konteks yang berubah tiap jam untuk analisis variasi penumpang. Satu grid kota memberi cakupan bagi seluruh kompleks di snapshot. Kondisi setempat bisa berbeda antarkawasan. Cakupan dua bulan musim dingin membatasi generalisasi ke musim lain. [MTA Subway Stations](https://data.ny.gov/Transportation/MTA-Subway-Stations/39hk-dx4f) berisi metadata stasiun pada kondisi saat ini. [NOAA GHCNh](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly) menyediakan observasi per stasiun dengan kelengkapan variabel yang bergantung pada stasiun dan sumber pengamatan.

Konversikan timestamp ridership lokal ke UTC memakai zona `America/New_York`. Untuk baris ridership dengan awal jam **H**, ambil suhu dan kode cuaca di **H**, lalu presipitasi, hujan, dan salju berlabel **H + 1 jam** karena nilai akumulasi Open-Meteo merujuk jam sebelumnya. Contoh: ridership berlabel 10.00 New York pada Januari berpadanan dengan suhu pukul 15.00 UTC dan hujan pukul 16.00 UTC untuk interval 15.00–16.00 UTC.

ETL meratakan JSON dan melakukan `LEFT JOIN` banyak-ke-satu di Python sebelum menyimpan Parquet dan memuat fakta. ELT menyalin CSV dan JSON ke raw PostgreSQL, lalu SQL membentuk staging, menyelaraskan cuaca, dan menulis mart. Fakta kedua jalur mempunyai kolom `transit_hour_utc`, `temperature_2m_c`, `weather_code`, `precipitation_mm`, `rain_mm`, dan `snowfall_cm` dari join.

Unduhan cuaca mencakup 1 Januari hingga 1 Maret UTC secara inklusif agar jam awal dan akhir yang dibutuhkan tersedia. Periode ridership yang dipilih tidak melintasi pergantian DST.

## Hasil validasi

Snapshot dibekukan pada 11 Desember 2026. Rincian waktu pengambilan, jumlah baris dan ukuran tiap berkas, fingerprint harian SODA, serta SHA-256 tercatat di [manifest snapshot](mta-weather-2026-01_02.manifest.json).

| Pemeriksaan | Hasil |
| --- | ---: |
| Ridership mentah | 3.517.710 baris × 12 kolom |
| Hari / jam ridership lokal | 59 / 1.416 |
| Jam cuaca UTC pada arsip | 1.440 |
| Jam cuaca yang dipakai sebagai kunci join | 1.416 |
| Baris ridership yang cocok dengan cuaca | 3.517.710 (100%) |
| Baris ridership tanpa pasangan atau dengan penggandaan akibat join | 0 |
| Null pada kedua sumber / duplikat kunci ridership | 0 / 0 |

Pada sampel mentah ini tidak ditemukan null atau duplikat kunci alami. Jika diperlukan untuk menunjukkan penanganan kedua kondisi, gunakan salinan turunan untuk eksperimen kualitas data dan dokumentasikan injeksinya.

## Memakai snapshot

Gunakan folder yang sama untuk kedua pipeline. Folder berisi halaman CSV ridership harian di `mta_ridership/`, respons asli di `open_meteo/era5_hourly.json`, dan `manifest.json`. Gzip hanya mengompresi respons CSV yang sudah diunduh. Ekstraksi mempertahankan kolom dan nilai sumber.

```bash
uv sync --locked
tubes_snapshot_dir=data/raw/tubes/mta-weather-2026-01_02
cmp "$tubes_snapshot_dir/manifest.json" tubes/mta-weather-2026-01_02.manifest.json
uv run --locked python src/tubes_snapshot.py verify --snapshot-dir "$tubes_snapshot_dir"
```

`verify` memeriksa ukuran dan SHA-256 setiap berkas, memprofilkan null dan duplikat kunci, lalu menghitung kecocokan jam pada seluruh baris. Kedua notebook juga memeriksa salinan manifest terhadap versi yang ada di repo sebelum membaca berkas. Untuk memindahkan snapshot yang sudah dibekukan, salin folder beserta manifestnya atau ekstrak arsip lokal `data/raw/tubes/mta-weather-2026-01_02.tar`.

Untuk mengambil salinan baru dari API, jalankan `uv run --locked python src/tubes_snapshot.py fetch --snapshot-dir data/raw/tubes/recapture`. SODA dapat merevisi baris historis dan Open-Meteo dapat mengubah metadata respons. Untuk mengulang eksperimen dengan input persis sama, gunakan salinan folder yang sudah dibekukan.

## Menjalankan notebook snapshot

Jalankan dari root repo. Notebook ELT memakai PostgreSQL lokal Tubes melalui `TUBES_PG_CONTAINER`. Untuk koneksi `psql` langsung, gunakan variabel koneksi PostgreSQL standar dan set `TUBES_PG_DATABASE` jika nama database berbeda.

```bash
export TUBES_SNAPSHOT_DIR="$PWD/data/raw/tubes/mta-weather-2026-01_02"
export TUBES_OUTPUT_DIR="$PWD/data/raw/tubes/notebook-output"
export TUBES_PG_CONTAINER=mta-tubes-postgres

uv run --locked --with nbconvert --with ipykernel jupyter nbconvert \
  --to notebook --execute --ExecutePreprocessor.skip_cells_with_tag=mta-live \
  --TagRemovePreprocessor.enabled=True --TagRemovePreprocessor.remove_cell_tags=mta-live \
  --ExecutePreprocessor.timeout=300 --output-dir "$TUBES_OUTPUT_DIR" \
  --output ETL_Tubes_executed tugas_minggu10/ETL_Pipeline.ipynb

uv run --locked --with nbconvert --with ipykernel jupyter nbconvert \
  --to notebook --execute --ExecutePreprocessor.skip_cells_with_tag=mta-live \
  --TagRemovePreprocessor.enabled=True --TagRemovePreprocessor.remove_cell_tags=mta-live \
  --ExecutePreprocessor.timeout=300 --output-dir "$TUBES_OUTPUT_DIR" \
  --output ELT_Tubes_executed tugas_minggu11/ELT_Pipeline.ipynb
```

Notebook ETL menyimpan `etl.parquet`. Notebook ELT memublikasikan mart PostgreSQL dan menampilkan hasil verifikasi lapisan. Di Jupyter, jalankan dua sel kode di bagian awal **Snapshot Tubes** dengan variabel lingkungan tersebut tersedia di kernel. Eksekusi lewat konfigurasi klaster reguler mengaktifkan bagian batch historis dan streaming saat `TUBES_SNAPSHOT_DIR` kosong.

## Lapisan ELT di PostgreSQL

| Lapisan | Isi | Bukti pemuatan snapshot |
| --- | --- | --- |
| [Raw](sql/elt_raw.sql) · `tubes_elt_raw` | `ridership` berisi kolom sumber bertipe teks dan `weather_response` berisi JSON ERA5 utuh. `snapshot_run` mencatat checksum manifest dan waktu tiap tahap. | 3.517.710 baris ridership dan satu respons JSON berisi 1.440 jam UTC. Payload JSON sama byte demi byte dengan arsip. |
| [Staging](sql/elt_staging.sql) · `tubes_elt_staging` | `ridership` bertipe PostgreSQL, `weather_hourly` berkunci jam UTC, dan view `ridership_weather` menggabungkan keduanya | 3.517.710 baris ridership dan 1.416 jam cuaca dalam periode snapshot. |
| [Mart](sql/detail_schema.sql) · `tubes_elt_mart` | Fakta detail dan dimensi tanggal, stasiun, dan tarif | 3.517.710 baris × 19 kolom, 1 PK, 3 FK, 0 baris yatim. |

Transaksi ELT mencakup ketiga lapisan. Jika manifest sudah dimuat, pemanggilan berikutnya memeriksa data yang tersimpan. Jalur ini menerima langsung arsip CSV dan JSON serta menulis mart lewat SQL.

## Tabel fakta detail PostgreSQL

`tubes_etl.fact_ridership_detail` memuat hasil join Python. `tubes_elt_mart.fact_ridership_detail` berasal dari staging PostgreSQL. Grain keduanya adalah satu jam UTC × kompleks stasiun × metode pembayaran × kelas tarif. Delapan belas kolom dari hasil join dipertahankan dan PostgreSQL menghasilkan kolom ke-19, `service_date`, dari tanggal lokal New York. Ukuran penumpang dan transfer disimpan sebagai `bigint`. Nilai cuaca merujuk jam yang sama untuk seluruh kompleks dan kategori.

| Constraint | Kolom pada fakta | Referensi dalam masing-masing skema |
| --- | --- | --- |
| `fact_detail_pk` | `transit_hour_utc`, `station_complex_id`, `payment_method`, `fare_class_category` | Primary key gabungan |
| `fact_detail_date_fk` | `service_date` | `dim_date.service_date` |
| `fact_detail_station_fk` | `station_complex_id` | `dim_station.station_complex_id` |
| `fact_detail_fare_fk` | `payment_method`, `fare_class_category` | Primary key gabungan di `dim_fare` |

PostgreSQL lokal untuk Tubes berjalan di container `mta-tubes-postgres`, database `mta_tubes`, dengan volume persisten dan akses melalui `docker exec`. Gunakan [DDL detail](sql/detail_schema.sql) dan pemuat berikut dari root repo.

```bash
uv run --locked python src/tubes_warehouse.py load --container mta-tubes-postgres
uv run --locked python src/tubes_warehouse.py elt --container mta-tubes-postgres
uv run --locked python src/tubes_warehouse.py verify --container mta-tubes-postgres

docker exec -it mta-tubes-postgres psql -X -U postgres -d mta_tubes
```

`load` memuat fakta ETL dari `data/raw/tubes/notebook-output/etl.parquet`, menjalankan ELT dari snapshot, lalu membandingkan hasilnya. Gunakan `--etl` jika Parquet ETL berada di folder lain. `elt` menjalankan jalur ELT secara mandiri. `verify` menjalankan pemeriksaan lapisan, ambang baris dan kolom, PK/FK, baris yatim, serta [perbandingan seluruh nilai berdasarkan PK](sql/elt_parity.sql) di PostgreSQL.

| Tabel | Baris | Kolom | PK | FK tervalidasi | Baris yatim |
| --- | ---: | ---: | ---: | ---: | ---: |
| `tubes_etl.fact_ridership_detail` | 3.517.710 | 19 | 1 | 3 | 0 |
| `tubes_elt_mart.fact_ridership_detail` | 3.517.710 | 19 | 1 | 3 | 0 |

Masing-masing skema memiliki 59 tanggal, 428 kompleks stasiun, dan 12 pasangan metode pembayaran dan kelas tarif. Perbandingan kedua tabel melalui PK menemukan **3.517.710 pasangan dan 0 baris berbeda**. Total penumpang **198.535.658** dan transfer **10.560.069** cocok di kedua fakta.

## Benchmark ETL dan ELT

[Laporan benchmark](benchmark/README.md) memuat waktu, memori, storage, dan hasil uji pada skala 25%, 50%, 75%, dan 100%. Skrip benchmark membuat database PostgreSQL temporer untuk tiap pasangan dan memakai subset snapshot yang identik untuk ETL dan ELT. Jalankan dari root repo dengan image lokal `postgres:16`.

```bash
uv run --locked --with psutil python src/tubes_benchmark.py run --repeats 3
uv run --locked --with psutil --with matplotlib python src/tubes_benchmark_report.py
```

Skrip melanjutkan dari pasangan yang sudah lulus di `data/raw/tubes/benchmark`. Untuk eksperimen baru, gunakan `--directory` dengan folder lain pada kedua perintah.

## Dashboard Superset

[Panduan dashboard](superset/README.md) memuat cara menjalankan Superset dari mart ELT, ekspor dashboard, dan hasil uji filter terhadap SQL. Dasbor menyajikan snapshot Januari–Februari 2026 dalam tab **Ringkasan · Harian**, **Tren bulanan**, dan **Cuaca · ERA5**.

## Atribusi

- Ridership disediakan oleh Metropolitan Transportation Authority melalui NY Open Data. Metadata dataset tidak mencantumkan lisensi eksplisit. [Dataset MTA](https://data.ny.gov/d/5wq4-mkjj)
- Cuaca memakai data reanalisis Copernicus Climate Change Service (C3S) ERA5, disajikan oleh Open-Meteo. Respons JSON disimpan sebagaimana diterima dan Open-Meteo menyatakan API data tersedia dengan lisensi CC BY 4.0. [Lisensi Open-Meteo](https://open-meteo.com/en/licence) · [Dokumentasi ERA5 dan atribusi](https://confluence.ecmwf.int/spaces/CKB/pages/76414402/ERA5+data+documentation)
