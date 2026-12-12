# Panduan Tubes · Tiga sumber dan dua tabel fakta per jalur

[Ringkasan proyek](../README.md) · [Manifest](mta-weather-2026-01_02.manifest.json) · [Benchmark](benchmark/README.md) · [Superset](superset/README.md)

Tujuan eksperimen ini adalah memindahkan lokasi transformasi sambil menjaga input dan hasil akhir tetap sama. ETL menggabungkan data di Python sebelum memuatnya ke PostgreSQL. ELT memuat data mentah terlebih dahulu, kemudian menjalankan SQL di PostgreSQL.

| Jika ingin… | Mulai di sini |
| --- | --- |
| Memahami contoh join MTA dengan ERA5 | [Penyelarasan waktu](#penyelarasan-waktu) |
| Menjalankan ulang dari awal | [Memakai snapshot](#memakai-snapshot) |
| Memahami output yang dinilai | [Struktur fakta dan dimensi](#struktur-fakta-dan-dimensi) |
| Membuktikan kedua hasil sama | [Verifikasi](#verifikasi) |
| Mencoba SQL tanpa arsip lengkap | [Uji kecil di README utama](../README.md#saya-ingin-memeriksa-proyek-tanpa-mengunduh-jutaan-baris) |

## Sumber dan atribusi

| Sumber | Unit satu rekaman | Data yang dipakai |
| --- | --- | --- |
| [MTA Subway Hourly Ridership](https://data.ny.gov/d/5wq4-mkjj), NY Open Data | Jam lokal × kompleks stasiun × metode bayar × kelas tarif | 3.517.710 baris, 12 kolom, CSV harian terkompresi |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), ERA5 | Satu jam UTC pada satu grid yang dipilih dari koordinat Central Park | Satu respons JSON dengan 1.440 jam suhu, kode cuaca, presipitasi, hujan dan salju |
| [Subway Data NYC](https://subwaydata.nyc/data-schema) | Estimasi kedatangan di satu peron sepanjang perjalanan | 61 jurnal CSV terkompresi, 459.450 catatan perjalanan dan 12.392.022 catatan pemberhentian sebelum penyaringan |

**Referensi operasional.** [Jadwal MTA versi 5 Desember 2025](https://mobilitydatabase.org/feeds/gtfs/mdb-516) berlaku 8 Desember 2025–16 Mei 2026. [Peta kompleks MTA](https://data.ny.gov/d/5f5g-n3cz) menghubungkan kode peron ke ID kompleks. Referensi stasiun adalah salinan pada waktu ekstraksi, sehingga perubahan pemetaan historis mungkin memengaruhi cakupan. [Manifest GTFS-RT](gtfs-history-2026-01_02.manifest.json) mencatat SHA-256 setiap arsip dan terikat pada checksum manifest dasar.

Data penumpang dan cuaca dikumpulkan oleh [`extract_etl_source1()` dan `extract_etl_source2()`](../src/tubes_snapshot.py). Snapshot `mta-weather-2026-01_02` dibekukan pada 11 Desember 2026. Manifest mencatat waktu ekstraksi, sidik data harian, ukuran berkas, SHA-256 dan hasil pemeriksaan.

- Data penumpang disediakan Metropolitan Transportation Authority. Metadata yang direkam tidak mencantumkan lisensi eksplisit. Rujuk ketentuan NY Open Data saat menggunakan data.
- Cuaca berasal dari [Copernicus Climate Change Service, ERA5](https://confluence.ecmwf.int/spaces/CKB/pages/76414402/ERA5+data+documentation) melalui [Open-Meteo](https://open-meteo.com/en/licence), dengan atribusi CC BY 4.0. Nilai satu grid mewakili konteks kota. Kondisi tiap stasiun dapat berbeda.

## Penyelarasan waktu

Misalkan MTA mencatat penumpang pada **12 Januari pukul 10.00–11.00 di New York**. Awal interval itu sama dengan 15.00 UTC.

| Langkah | Kunci contoh | Alasan |
| --- | --- | --- |
| Ubah waktu lokal ke UTC | 15.00 UTC | Satu acuan untuk dua zona waktu |
| Ambil suhu dan kode cuaca | 15.00 UTC | Variabel dibaca pada awal jam |
| Ambil presipitasi, hujan dan salju | 16.00 UTC | Akumulasi berlabel akhir jam merangkum interval 15.00–16.00 UTC |

Penggabungan memakai `LEFT JOIN` banyak-ke-satu pada `transit_hour_utc`. Banyak kategori tarif dan stasiun pada jam yang sama memperoleh satu kondisi cuaca. Gunakan satu nilai per jam untuk menghitung curah hujan. Menjumlahkan `rain_mm` di seluruh baris fakta akan menghitung jam yang sama berulang kali.

Periode lokal dimulai 1 Januari 2026 dan berakhir sebelum 1 Maret 2026. Arsip UTC mencakup 1 Maret agar jam terakhir tetap punya pasangan akumulasi. Dari 1.440 jam arsip, 1.416 jam dipakai sebagai kunci. Periode ini tidak melewati pergantian waktu musim panas.

## Dari arsip GTFS-RT ke fakta per jam

1. Baca [jurnal perjalanan Subway Data NYC](https://subwaydata.nyc/how-it-works) dari 31 Desember sampai 1 Maret. Dua tanggal tambahan menangkap perjalanan di batas periode. Hanya kedatangan Januari–Februari di New York masuk mart. Ini adalah arsip historis yang diolah secara batch. Sistem Kafka dan Spark untuk feed langsung tetap berjalan terpisah.
2. Ambil prediksi kedatangan terakhir jika selisihnya dengan waktu peron hilang dari feed maksimal 120 detik. Gabungkan duplikat perjalanan dan peron dengan waktu identik. Abaikan waktu yang saling bertentangan.
3. Terapkan kalender layanan beserta pengecualian hari libur. Cocokkan rute, arah, waktu awal terjadwal dan peron. Hanya pasangan unik yang dihitung. Kunci waktu awal jurnal menggunakan jam dinding yang dikodekan relatif ke tengah malam UTC. Untuk kedatangan, jadwal dihitung dari tengah malam New York dan mendukung jam di atas 24.00.
4. Hitung selisih kedatangan dengan jadwal dalam detik. Pertahankan selisih bertanda dalam rentang ±3 jam. Kedatangan lebih dari 300 detik setelah jadwal dihitung terlambat. Semua ini merupakan estimasi berbasis prediksi terakhir. [SQL bersama](sql/gtfs_staging.sql) dijalankan pada DuckDB melalui Python untuk ETL dan pada PostgreSQL sesudah COPY untuk ELT.
5. Ringkas penumpang pada kunci kompleks dan jam, lalu gunakan LEFT JOIN ke ringkasan kereta. [Fakta stasiun per jam](sql/service_schema.sql) menyimpan volume, cuaca, jumlah kedatangan, jumlah pasangan jadwal, jumlah terlambat dan total selisih detik. Kunci primer gabungan serta FK tanggal dan kompleks menjaga integritas.

Gunakan `fact_station_hour` untuk menghitung jumlah kedatangan. Gunakan `ridership_service_detail` untuk melihat 3.517.710 baris detail tarif dengan konteks layanan, total 23 kolom. Penjumlahan kedatangan pada view detail akan menghitung satu kereta beberapa kali. Dari 597.660 kombinasi stasiun dan jam, 6.053 tanpa kedatangan yang lolos saringan dan 26.819 lainnya tidak memiliki jadwal cocok. Keduanya tetap memiliki data penumpang. Nilai keterlambatan tetap NULL.

## Memakai snapshot

Jalankan semua perintah dari **akar repositori**, tempat `pyproject.toml` dan `uv.lock` berada. Gunakan Bash, [uv](https://docs.astral.sh/uv/), Python 3.13 dan Docker. Untuk PostgreSQL yang sudah tersedia, gunakan opsi koneksi langsung di bawah.

### Uji lengkap satu perintah

Dari clone baru dengan Docker aktif, uv dan dua arsip pada bagian berikut di satu folder, jalankan perintah ini. Siapkan ruang kosong sekitar 10 GiB untuk database sementara dan file kerja. Ganti folder unduhan sesuai tempat penyimpanan.

```bash
bash ci/replay-tubes.sh "$HOME/Downloads"
```

[Skrip uji](../ci/replay-tubes.sh) membuka dua arsip terverifikasi, menjalankan bagian snapshot kedua notebook, memuat dua jalur, menguji kesamaan, menjalankan delapan kueri dan menghitung ulang KPI tanpa filter serta kombinasi tiga filter. Container pengujian dihapus saat selesai. Notebook, hasil kueri dan log pemuatan tersimpan di `data/raw/tubes/replay-<nomor proses>/`. Simpan pengukuran waktu melalui prosedur benchmark terpisah. Gunakan langkah manual di bawah bila perlu menyimpan PostgreSQL untuk Superset.

### 1. Siapkan data asli

Unduh **MTA_ERA5_2026-01_02.zip** dan **GTFS_2026-01_02.zip** dari lampiran LMS yang menyertai proyek. Letakkan keduanya di satu folder. Snapshot ini dibagikan secara terpisah agar data mentah tetap di luar Git. Di bawah ini, ganti nilai `arsip` dengan lokasi kedua ZIP.

```bash
arsip="$HOME/Downloads"
uv sync --locked --python 3.13
uv run --locked python src/tubes_archive.py restore \
  "$arsip/MTA_ERA5_2026-01_02.zip" "$arsip/GTFS_2026-01_02.zip"
set -a
source .env.example
set +a
mkdir -p "$TUBES_OUTPUT_DIR"
uv run --locked python src/tubes_snapshot.py verify --snapshot-dir "$TUBES_SNAPSHOT_DIR"
uv run --locked python src/tubes_gtfs.py verify --directory "$TUBES_GTFS_DIR"
```

[Pemulih arsip](../src/tubes_archive.py) mencocokkan 125 berkas dengan kedua manifest sebelum mengaktifkan folder data. SHA-256 untuk ZIP pertama adalah `2fed56f56076a5ca2d7de7c7a2d2785f13004be134ba4531d91ab6ac33e539d3`, untuk ZIP kedua `67fb8e178740bd591d126534e8131bba29e0fee9a08bb5a5173a5419859fb068`. Salin [.env.example](../.env.example) ke `.env` bila perlu mengganti lokasi. Jangan memasukkan kredensial ke Git.

Hasil verifikasi dasar mencakup 3.517.710 baris dengan cuaca, 1.416 jam berbeda dan nol duplikat kunci tarif. Pada sumber GTFS, analisis [nilai kosong](evidence/missing.csv) dan [log ekstraksi](evidence/extract.csv) membedakan pengunduhan asli dari pembacaan arsip lokal. Waktu unduh awal GTFS tidak tersedia. Verifikasi berkas menggunakan [manifest dasar](mta-weather-2026-01_02.manifest.json) dan [inventaris GTFS](gtfs-history-2026-01_02.manifest.json).

Untuk **pengumpulan data baru**, gunakan `uv run --locked python src/tubes_snapshot.py fetch --snapshot-dir data/raw/tubes/new-snapshot` dan `uv run --locked python src/tubes_gtfs.py fetch --directory "$TUBES_GTFS_DIR"`. Revisi API dapat mengubah checksum. Gunakan dua ZIP untuk mereplikasi hasil yang dilaporkan dan basis data baru khusus pengujian. Jangan memakai ulang skema dari eksperimen versi lama.

### 2. Siapkan PostgreSQL 16

Contoh ini membuat database lokal khusus. Container memakai jaringan terisolasi, tanpa port host, dan menerima koneksi lokal untuk pengujian. Gunakan nama volume berikut agar skrip Superset dapat mengenalinya. Hindari menjalankan konfigurasi autentikasi uji pada jaringan terbuka.

```bash
export TUBES_PG_CONTAINER=mta-tubes-postgres
docker run --detach --name "$TUBES_PG_CONTAINER" --network none \
  --mount type=volume,src=mta-tubes-postgres-data,dst=/var/lib/postgresql/data \
  -e POSTGRES_DB=mta_tubes -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16
docker exec "$TUBES_PG_CONTAINER" pg_isready -U postgres -d mta_tubes
```

Tunggu `accepting connections`. Bila container sebelumnya sudah ada, jalankan `docker start mta-tubes-postgres` dan ulangi pemeriksaan kesiapan. Gunakan terminal yang sama untuk mempertahankan variabel lingkungan.

Untuk koneksi langsung, kosongkan `TUBES_PG_CONTAINER` dengan `unset TUBES_PG_CONTAINER`, siapkan `psql` dengan koneksi libpq ke database uji, dan hilangkan argumen `--container`. Bila nama database berbeda, gunakan `TUBES_PG_DATABASE` untuk notebook serta `--database` untuk pemuat.

## Menjalankan notebook snapshot

Pertahankan `TUBES_GTFS_DIR` dari langkah pertama agar kedua jalur membaca jurnal yang sama. Tanpa variabel tersebut, notebook hanya menjalankan eksperimen dasar penumpang dan cuaca. Keduanya memerlukan `TUBES_SNAPSHOT_DIR`.

Kedua notebook dipakai juga untuk tugas mingguan. Di Jupyter, jalankan hanya dua sel kode pertama di bagian **snapshot Tubes**. Untuk eksekusi otomatis, perintah berikut menghapus sel bertag `mta-live` dari salinan yang dijalankan. File sumber tetap utuh.

```bash
for notebook in tugas_minggu10/ETL_Pipeline.ipynb tugas_minggu11/ELT_Pipeline.ipynb; do
  uv run --locked --with nbconvert --with ipykernel jupyter nbconvert \
    --to notebook --execute --ExecutePreprocessor.skip_cells_with_tag=mta-live \
    --TagRemovePreprocessor.enabled=True --TagRemovePreprocessor.remove_cell_tags=mta-live \
    --ExecutePreprocessor.timeout=900 --output-dir "$TUBES_OUTPUT_DIR" "$notebook" || exit 1
done
```

| Jalur | Yang terjadi | Keluaran |
| --- | --- | --- |
| [ETL](../tugas_minggu10/ETL_Pipeline.ipynb) | [PyArrow](../src/tubes_notebook.py) membaca CSV, menyesuaikan jam dan menggabungkan ERA5 | `$TUBES_OUTPUT_DIR/etl.parquet` berisi 18 kolom serta `station_hour.parquet` berisi 15 kolom, `features.parquet` berisi 14 kolom dan `profile.json` memuat statistik jurnal |
| [ELT](../tugas_minggu11/ELT_Pipeline.ipynb) | [Pemuat](../src/tubes_warehouse.py) mengirim CSV dan JSON langsung ke PostgreSQL lewat `COPY` | Tiga skema ELT dan hasil verifikasi di notebook keluaran |

### Bagaimana ELT membangun mart?

1. [Raw](sql/elt_raw.sql) menyimpan kolom CSV sebagai teks di `tubes_elt_raw.ridership` dan respons utuh di `weather_response`. Tabel `snapshot_run` mencatat identitas snapshot dan waktu pemuatan.
2. [Staging](sql/elt_staging.sql) membentuk tipe data di `tubes_elt_staging.ridership`, mengubah JSON menjadi `weather_hourly` dan menyusun view `ridership_weather`.
3. [Pemuatan fakta](sql/detail_load.sql) mengisi tiga dimensi dan `tubes_elt_mart.fact_ridership_detail` dalam transaksi yang sama. ELT dapat dijalankan sendiri dengan `uv run --locked python src/tubes_warehouse.py elt --container "$TUBES_PG_CONTAINER" --gtfs-dir "$TUBES_GTFS_DIR"`.

## Tabel fakta detail PostgreSQL

Setelah notebook selesai, jalankan `load` untuk memuat ETL dan memeriksa ELT. Jika ELT belum dimuat, perintah ini juga membangunnya dari snapshot. Perintah `verify` hanya membaca dan memeriksa hasil yang tersimpan.

```bash
uv run --locked python src/tubes_warehouse.py load \
  --container "$TUBES_PG_CONTAINER" --gtfs-dir "$TUBES_GTFS_DIR" --snapshot-dir "$TUBES_SNAPSHOT_DIR" \
  --etl "$TUBES_OUTPUT_DIR/etl.parquet"
uv run --locked python src/tubes_warehouse.py verify \
  --container "$TUBES_PG_CONTAINER" --gtfs-dir "$TUBES_GTFS_DIR" --snapshot-dir "$TUBES_SNAPSHOT_DIR"
```

### Struktur fakta dan dimensi

[Kamus data](data_dictionary.csv) mendokumentasikan 60 kolom dari tiga dimensi, dua fakta dan satu tabel fitur. [Definisi tipe yang diuji](sql/expected_types.sql) harus selalu selaras. Contoh membandingkan kompleks 611 pada 2 Januari 2026 pukul 08.00 di New York. Satu kategori tarif memiliki volume 2, sementara agregat seluruh tarif memiliki volume 5.607. Empat rasio pada contoh dibulatkan ke enam desimal.

`station_features` memiliki 14 kolom termasuk kunci gabungan yang juga menjadi FK ke `fact_station_hour`. [DDL fitur](sql/features.sql) mencegah indikator cuaca ganda dan rasio tak valid. [Pengolahan dan bukti validasi](evidence/README.md) menjelaskan semua fitur. Jalankan kueri eksplorasi dari folder [SQL analitik](sql/analysis/) terhadap mart baru.

[DDL yang sama](sql/detail_schema.sql) dipakai untuk `tubes_etl` dan `tubes_elt_mart`. Kunci primer `fact_detail_pk` menggabungkan `transit_hour_utc`, `station_complex_id`, `payment_method` dan `fare_class_category`. PostgreSQL menurunkan kolom ke-19, `service_date`, dari tanggal lokal perjalanan.

```mermaid
erDiagram
    dim_date ||--o{ fact_ridership_detail : service_date
    dim_station ||--o{ fact_ridership_detail : station_complex_id
    dim_fare ||--o{ fact_ridership_detail : payment_and_fare
    dim_date ||--o{ fact_station_hour : service_date
    dim_station ||--o{ fact_station_hour : station_complex_id
    fact_station_hour ||--|| station_features : hour_and_station
```

| Kelompok | Kolom fakta | Arti dan hubungan |
| --- | --- | --- |
| Waktu | `transit_timestamp`, `transit_hour_utc`, `service_date` | Waktu lokal, jam absolut, FK ke 59 tanggal di `dim_date` |
| Lokasi | `station_complex_id`, `station_complex`, `borough`, `latitude`, `longitude`, `georeference` | ID teks sebagai FK ke 428 kompleks di `dim_station`, nama, wilayah dan koordinat |
| Layanan | `transit_mode`, `payment_method`, `fare_class_category` | Moda serta FK gabungan ke 12 pasangan pembayaran dan tarif di `dim_fare` |
| Ukuran | `ridership`, `transfers` | Volume dan transfer bertipe `bigint`, dapat dijumlahkan lintas kategori |
| Cuaca | `temperature_2m_c`, `weather_code`, `precipitation_mm`, `rain_mm`, `snowfall_cm` | Suhu pada 2 m, kode kondisi, presipitasi dan hujan dalam mm, salju dalam cm |

## Verifikasi

Buka terminal SQL dengan `docker exec -it mta-tubes-postgres psql -X -U postgres -d mta_tubes`. Jalankan dua kueri ini untuk memeriksa volume dan lebar tabel.

```sql
SELECT 'ETL' AS jalur, count(*) AS baris, sum(ridership) AS penumpang, sum(transfers) AS transfer
FROM tubes_etl.fact_ridership_detail
UNION ALL
SELECT 'ELT', count(*), sum(ridership), sum(transfers)
FROM tubes_elt_mart.fact_ridership_detail;

SELECT table_schema, count(*) AS kolom
FROM information_schema.columns
WHERE table_schema IN ('tubes_etl', 'tubes_elt_mart')
  AND table_name = 'fact_ridership_detail'
GROUP BY table_schema;
```

| Bukti | Hasil acuan per jalur |
| --- | --- |
| Dua kueri di atas | 3.517.710 baris, 19 kolom, 198.535.658 penumpang dan 10.560.069 transfer |
| [Pemeriksaan fakta](sql/detail_verify.sql) | Melewati ambang 200.000 baris dan 12 kolom, 1 PK, 3 FK, 0 baris yatim |
| [Pemeriksaan ELT](sql/elt_verify.sql) | Provenans snapshot, jumlah baris dan cakupan cuaca tiap lapisan sesuai |
| [Perbandingan berdasarkan PK](sql/elt_parity.sql) | `matched rows= 3517710` dan `differing rows= 0` untuk seluruh kolom |
| [Perbandingan fakta stasiun per jam](sql/service_parity.sql) | 597.660 baris × 15 kolom, 0 perbedaan, 198.535.658 penumpang dan 10.560.069 transfer |
| [Cakupan GTFS-RT](sql/service_verify.sql) | 591.607 stasiun × jam dengan kedatangan, 564.788 dengan jadwal cocok. 8.592.746 kedatangan dapat dibandingkan dengan jadwal |

Jika hasil berbeda, periksa manifest dan lokasi `etl.parquet` sebelum menjalankan ulang. Data yang sudah tersimpan memiliki [catatan asal ETL](sql/etl_provenance.sql) dan identitas snapshot ELT. Gunakan database uji terpisah untuk eksperimen dengan versi input lain.

Setelah keduanya cocok, lanjutkan ke [benchmark](benchmark/README.md) atau [publikasi dashboard Superset](superset/README.md). Untuk kembali ke tugas mingguan, hapus variabel mode snapshot di terminal yang sama.

```bash
unset TUBES_GTFS_DIR TUBES_SNAPSHOT_DIR TUBES_OUTPUT_DIR TUBES_PG_CONTAINER TUBES_PG_DATABASE
```
