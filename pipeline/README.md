# Pipeline operasional · Data harian, model mingguan dan Streamlit

[Panduan Tubes](../tubes/README.md) · [Alur rilis](../ci/README.md) · [Kode batch](src/mta_pipeline/__main__.py) · [Training](src/mta_pipeline/train.py) · [Aplikasi](app/streamlit_app.py)

Folder ini menjalankan pemantauan operasional MTA. Riwayat penumpang diperbarui dari NY Open Data, model dilatih berkala dan Streamlit menampilkan hasilnya bersama data kereta dari pipeline streaming. Untuk mengulang perbandingan ETL dan ELT pada snapshot tetap bersama cuaca ERA5, gunakan [panduan eksperimen](../tubes/README.md).

## Dari mana angka di layar berasal?

| Yang ingin diketahui | Sumber | Kapan berubah |
| --- | --- | --- |
| Berapa volume penumpang pada tanggal tertentu? | Tabel fakta PostgreSQL dari [MTA Subway Hourly Ridership](https://data.ny.gov/d/5wq4-mkjj) | [Batch](k8s/batch-elt.yaml) setiap hari pukul 08.00 WIB, bila sumber berubah |
| Kapan sebuah stasiun diperkirakan padat? | Model aktif di `ml_model`, `mart_ml_forecast` (30 hari ke depan), dan `mart_station_cluster` | [Training](k8s/train.yaml) setiap Senin pukul 10.00 WIB |
| Apakah kereta mengalami keterlambatan? | GTFS-RT dari [Spark ETL](../tugas_minggu10/streaming/spark_etl.py) dan [Spark ELT](../tugas_minggu11/streaming/spark_elt.py) | Saat pesan dan hasil pemrosesan baru tersedia |

Tanggal layanan di fakta mengikuti waktu New York. Jadwal di atas memakai WIB. Waktu eksekusi terakhir, tanggal data terakhir dan waktu model dilatih adalah tiga hal yang berbeda.

## Bagaimana pembaruan harian bekerja?

1. [Ingest](src/mta_pipeline/ingest.py) membandingkan jumlah baris, volume, transfer dan waktu revisi terakhir setiap hari dengan `ingest_day`. Proses mengunduh hari baru atau berubah ke `bronze/ridership/`.
2. [Transform](src/mta_pipeline/transform.py) membaca bulan yang terdampak dengan DuckDB. [Aturan kualitas](src/mta_pipeline/quality.py) memeriksa data, termasuk transfer negatif, konsistensi moda dan jam transisi musim panas. Hasil bersih masuk ke `silver/` dan ringkasan masuk ke `gold/`.
3. [Load](src/mta_pipeline/load.py) memperbarui fakta bulanan dalam transaksi, dimensi serta profil jam stasiun. [Skema PostgreSQL](src/mta_pipeline/schema.sql) juga menyimpan catatan eksekusi dan pemeriksaan kualitas.
4. [Referensi kompleks stasiun](https://data.ny.gov/d/5f5g-n3cz) menghubungkan `stop_id` GTFS dengan `station_complex_id` di `dim_gtfs_stop`. Bila pembaruan referensi gagal, periksa peringatan di log. Proses dapat mempertahankan referensi sebelumnya.
5. [Verifikasi](src/mta_pipeline/verify.py) mencocokkan total harian dengan `ingest_day` serta jumlah baris silver dengan bulan sumber.

Contoh kasus, jika MTA memperbaiki tanggal 12 Januari, proses mengambil ulang hari itu dan membangun kembali ringkasan bulan Januari. Bila seluruh sidik data masih sama, eksekusi sukses dapat mencatat `days_fetched = 0`.

## Model dan status jam padat

[Training](src/mta_pipeline/train.py) membentuk deret per kompleks stasiun dan per jam dari silver dengan optimasi tipe data (`float32`/`category`). Proses terjadwal meminta hingga 730 hari (~2 tahun siklus musim & hari libur AS) dengan batas bawah otomatis mengikuti awal data silver yang tersedia. Penilaian memakai periode terakhir sebagai holdout kronologis (maksimal 28 hari, disesuaikan untuk riwayat pendek), dengan target encoding *out-of-fold* kronologis, K-Means, ambang P80, dan rasio tren 28 hari yang seluruhnya dihitung tanpa *leakage*.

| Hasil | Cara membaca |
| --- | --- |
| Regresi `HistGradientBoostingRegressor` | Prediksi penumpang per jam (`loss="poisson"`, `max_iter=500`, `learning_rate=0.05`, `max_leaf_nodes=127`, `min_samples_leaf=80`, `l2_regularization=5.0`, `early_stopping=False`) memakai 15 fitur aman masa depan: `station_mean`, `profile_mean`, `dow_profile_mean`, `hour`, `dow`, `month_sin/cos`, `is_holiday`, `holiday_tier` (0–3), `is_bridge_day`, `is_post_holiday`, `is_post_peak_holiday`, `borough`, `cluster_id`, dan `recent_28d_ratio`. Bandingkan `MAE`, `RMSE`, `WMAPE`, dan `R²` dengan baseline profil |
| Ambang P80 | Jam ditandai padat (`is_peak`) jika prediksi mencapai persentil ke-80 volume per jam di stasiun itu. `Precision`, `Recall`, dan `Peak F1` menilai kecocokan status padat dengan data aktual |
| `PCA(2)` + K-Means (`k = 3`) | 48 proporsi jam (24 jam hari kerja + 24 jam akhir pekan, dengan safeguard imputasi stasiun tutup akhir pekan) direduksi via `PCA(2)` (~83,4% variansi) lalu dikelompokkan ke Kawasan Perkantoran, Pusat Transit, dan Kawasan Permukiman. Silhouette Score dihitung untuk `k = 2..5` |
| Champion–Challenger Gate | Model baru hanya dipromosikan menjadi `is_current = true` jika metriknya valid, mengalahkan `baseline_profile_mae`, dan tidak terdegradasi dibanding champion aktif (`MAE <= 1,15×` & drop `Peak F1 <= 0,08`). Model yang ditolak tetap dicatat untuk audit tanpa menimpa produksi |
| Batch Prediction 30 hari | Saat model lolos gate, prediksi `428 stasiun × 30 hari × 24 jam` (~308 ribu baris, `--forecast-days 30`) otomatis ditulis ke `mart_ml_forecast` dengan kolom `horizon_day` (`1..30`) untuk filter cepat 1, 3, 7, 14, dan 30 hari |

Model tersimpan di `models/ridership/` dan `ml_model` (5 versi terbaru dengan champion selalu dipertahankan). Tabel `mart_station_cluster` menyimpan kelompok & ambang P80, `mart_ml_forecast` menyimpan prediksi batch 30 hari, dan `mart_ml_metrics` menyimpan riwayat evaluasi & status gate secara terstruktur. Bila tabel klaster belum tersedia, Streamlit tetap dapat menghitung kelompok dari profil jam secara fallback.

## Menjalankan di lingkungan uji

### Uji terisolasi tanpa akun produksi

Dari **akar repositori**, gunakan Docker untuk menjalankan dua kali batch dan satu kali training dengan 35 hari data sintetis. Uji ini membutuhkan internet untuk memasang dependensi. Database dan data uji berada di dalam container sementara.

```bash
docker run --rm -v "$PWD:/repo:ro" -w /repo postgres:16.14 bash ci/test-jobs.sh
```

Cari `PASS batch` dan `PASS training`. [Skenario pengujian](../ci/test-jobs.py) memeriksa 3.360 baris masukan, 840 agregat jam, nol pengambilan ulang, model yang dapat dimuat kembali, prediksi yang valid, tiga kelompok stasiun, status Champion–Challenger Gate, `mart_ml_metrics`, serta 2.880 baris prediksi batch 30 hari di `mart_ml_forecast`. Metrik sintetis dipakai untuk menguji fungsi perangkat lunak.

### Uji lokal dengan sumber MTA

Gunakan database PostgreSQL 16 kosong khusus eksperimen dan koneksi libpq yang sudah dikonfigurasi. Pastikan akun aplikasi dapat membuat tabel pada database uji. Siapkan uv dan Python 3.13. Gunakan direktori lokal untuk menyimpan data agar pengujian tidak memerlukan MinIO.

```bash
cd pipeline
uv sync --locked --extra ml --extra app
export LAKE="$(mktemp -d)"
export DUCKDB_TEMP="$LAKE/tmp"
mkdir -p "$DUCKDB_TEMP"
uv run --locked --extra ml --extra app python -m mta_pipeline --limit-days 35
uv run --locked --extra ml --extra app python -m mta_pipeline.verify
```

`--limit-days 35` mengambil paling banyak 35 hari terbaru yang berubah. Pada database yang sudah berisi data, periode hasilnya bisa berbeda. Simpan nilai `LAKE` untuk penggunaan berikutnya. Opsi `--rebuild` memproses kembali seluruh bulan bronze setelah perubahan aturan.

Jalankan training hanya pada database uji yang datanya sudah siap. Perintah ini **mengganti model aktif pada database tujuan**. Untuk Streamlit, gunakan koneksi baca ke database uji yang sama. Paket ML dan aplikasi memakai versi pustaka yang dikunci di [konfigurasi proyek](pyproject.toml).

```bash
uv run --locked --extra ml --extra app python -m mta_pipeline.train --days 35
uv run --locked --extra ml --extra app streamlit run app/streamlit_app.py --server.address 127.0.0.1
```

Buka [Streamlit lokal](http://127.0.0.1:8501). Pilih sumber yang sesuai. Sumber Minggu 10 dan 11 memerlukan tabel masing-masing di skema `etl` dan `elt`. Tampilan GTFS membutuhkan data streaming.

## Memeriksa kesegaran data

Jalankan pada PostgreSQL operasional dengan akses baca.

```sql
SELECT status, started_at, finished_at, days_fetched, rows_fetched, months_built
FROM public.pipeline_run ORDER BY started_at DESC LIMIT 5;

SELECT max(day) AS tanggal_data_terakhir, max(fetched_at) AS pengambilan_terakhir
FROM public.ingest_day;

SELECT name, trained_at, data_start, data_end, is_current, gate_reason, mae, rmse, wmape, r2, peak_f1
FROM public.mart_ml_metrics ORDER BY trained_at DESC LIMIT 5;

SELECT min(forecast_date) AS mulai, max(forecast_date) AS selesai, count(*) AS baris_prediksi
FROM public.mart_ml_forecast;
```

| Gejala | Periksa lebih dahulu |
| --- | --- |
| Batch sukses, angka tetap | Bandingkan `ingest_day` dan tanggal terakhir `fact_ridership_daily_station`. Lihat apakah sumber sudah menambah hari |
| Prediksi belum berubah setelah deploy | Cocokkan `trained_at`, `data_end` dan waktu sukses CronJob Training |
| Tab Keterlambatan kosong | Periksa ketersediaan `gtfs_delay_minute` dan `gtfs_delay_hourly`. Pemetaan nama stasiun juga memerlukan `dim_gtfs_stop` |
| Tab Live GTFS tidak bergerak | Periksa offset pada [ETL](../tugas_minggu10/README.md) dan kedua tahap [ELT](../tugas_minggu11/README.md) |
| Data baru ada di database tetapi tampilan berbeda | Periksa sumber yang dipilih di Streamlit, rentang tanggal dan filter aktif |

Gunakan [panduan rilis](../ci/README.md) untuk memperbarui kode. Pilih `Batch` dan `Training` secara terpisah bila modul bersama berubah. Penerapan kode terjadwal tidak langsung menulis ulang fakta atau melatih model produksi.
