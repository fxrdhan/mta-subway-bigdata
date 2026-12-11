# Snapshot bersama ETL dan ELT

Snapshot `mta-weather-2026-01_02` berisi data ridership MTA pada 1 Januari sampai 28 Februari 2026, waktu New York, serta cuaca ERA5 untuk seluruh jam pada rentang tersebut. Dua bulan kalender menyediakan perbandingan bulanan dan ruang untuk eksperimen pada pecahan data. Periode ini berada di musim dingin.

## Sumber dan kunci join

| Sumber | Isi | Granularitas |
| --- | --- | --- |
| [MTA Subway Hourly Ridership](https://data.ny.gov/d/5wq4-mkjj) melalui NY Open Data | 12 kolom asli, termasuk waktu, kompleks stasiun, metode pembayaran, kelas tarif, jumlah penumpang, dan transfer | Jam lokal × kompleks stasiun × metode pembayaran × kategori tarif |
| [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api), model ERA5 dari Copernicus | Suhu, presipitasi, hujan, salju, dan kode cuaca untuk satu grid di NYC yang dipilih dari koordinat Central Park | Satu rekaman per jam UTC |

Cuaca memberi konteks yang berubah tiap jam untuk analisis variasi penumpang. Satu grid kota memberi cakupan bagi seluruh kompleks di snapshot. Kondisi setempat bisa berbeda antarkawasan. Cakupan dua bulan musim dingin membatasi generalisasi ke musim lain. [MTA Subway Stations](https://data.ny.gov/Transportation/MTA-Subway-Stations/39hk-dx4f) berisi metadata stasiun pada kondisi saat ini. [NOAA GHCNh](https://www.ncei.noaa.gov/products/global-historical-climatology-network-hourly) menyediakan observasi per stasiun dengan kelengkapan variabel yang bergantung pada stasiun dan sumber pengamatan.

Konversikan timestamp ridership lokal ke UTC memakai zona `America/New_York`. Untuk baris ridership dengan awal jam **H**, ambil suhu dan kode cuaca di **H**, lalu presipitasi, hujan, dan salju berlabel **H + 1 jam** karena nilai akumulasi Open-Meteo merujuk jam sebelumnya. Contoh: ridership berlabel 10.00 New York pada Januari berpadanan dengan suhu pukul 15.00 UTC dan hujan pukul 16.00 UTC untuk interval 15.00–16.00 UTC.

Bentuk satu baris cuaca per awal jam ridership sebelum melakukan `LEFT JOIN` banyak-ke-satu. ETL dapat membaca dan meratakan array JSON di Python sebelum join. ELT dapat memuat JSON mentah ke raw PostgreSQL, kemudian meratakan array dan menyelaraskan jam lewat SQL sebelum join. Simpan tanggal, waktu, dan perhitungan join di tahap transformasi masing-masing.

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

`verify` memeriksa ukuran dan SHA-256 setiap berkas, memprofilkan null dan duplikat kunci, lalu menghitung kecocokan join pada seluruh baris. ETL dan ELT harus memakai berkas yang terdaftar di manifest tersebut agar eksperimen bisa dibandingkan. Notebook batch Minggu 10 dan 11 saat ini masih membaca API. Untuk memindahkan snapshot yang sudah dibekukan, salin folder beserta manifestnya atau ekstrak arsip lokal `data/raw/tubes/mta-weather-2026-01_02.tar`.

Untuk mengambil salinan baru dari API, jalankan `uv run --locked python src/tubes_snapshot.py fetch --snapshot-dir data/raw/tubes/recapture`. SODA dapat merevisi baris historis dan Open-Meteo dapat mengubah metadata respons. Untuk mengulang eksperimen dengan input persis sama, gunakan salinan folder yang sudah dibekukan.

## Atribusi

- Ridership disediakan oleh Metropolitan Transportation Authority melalui NY Open Data. Metadata dataset tidak mencantumkan lisensi eksplisit. [Dataset MTA](https://data.ny.gov/d/5wq4-mkjj)
- Cuaca memakai data reanalisis Copernicus Climate Change Service (C3S) ERA5, disajikan oleh Open-Meteo. Respons JSON disimpan sebagaimana diterima dan Open-Meteo menyatakan API data tersedia dengan lisensi CC BY 4.0. [Lisensi Open-Meteo](https://open-meteo.com/en/licence) · [Dokumentasi ERA5 dan atribusi](https://confluence.ecmwf.int/spaces/CKB/pages/76414402/ERA5+data+documentation)
