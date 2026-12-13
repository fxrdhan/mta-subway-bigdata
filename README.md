# Tugas Besar Big Data · Penumpang, keterlambatan kereta dan cuaca di New York

**Kelompok Smile · TK47G06 · Semester Ganjil 2026/2027**

Apakah jumlah penumpang subway berbeda saat kereta terlambat? Apakah polanya sama saat hujan dan kering? Kami memasangkan volume penumpang **MTA**, estimasi kedatangan dari arsip **GTFS-RT** dan cuaca **ERA5** di New York pada Januari–Februari 2026. ETL melakukan transformasi di Python dan ELT di PostgreSQL. Keduanya memakai arsip identik.

[**Buka dashboard Superset**](https://superset.ismilelab-telu.com/superset/dashboard/mta-nyc-ridership/) · [**Jalankan eksperimen**](tubes/README.md) · [**Baca benchmark**](tubes/benchmark/README.md) · [**Unduh ekspor Superset**](tubes/superset/mta-nyc-superset.zip)

Dashboard daring memerlukan akun yang diizinkan melalui Cloudflare Access. [Tangkapan layar dan hasil uji filter](tubes/superset/README.md#hasil-uji) bisa dibaca langsung dari repositori.

[Laporan PDF](output/pdf/TUBES_BIGDATA_101032330094_101032300131.pdf) · [Laporan Word](output/docx/TUBES_BIGDATA_101032330094_101032300131.docx) · [Bukti kualitas](tubes/evidence/README.md) · [Kamus data](tubes/data_dictionary.csv) · [Delapan kueri dan interpretasi](tubes/evidence/analysis/README.md)

## Hasil utama

| Yang diperiksa | Hasil pada snapshot 1 Januari–28 Februari 2026 |
| --- | --- |
| Cakupan | 59 hari, 1.416 jam lokal, 428 kompleks stasiun di lima wilayah New York |
| Fakta detail tarif | 3.517.710 baris × 19 kolom pada masing-masing jalur |
| Integritas | 1 primary key gabungan, 3 foreign key dan 0 baris tanpa pasangan dimensi |
| Kesetaraan ETL dan ELT | 3.517.710 baris cocok, 0 baris berbeda saat seluruh kolom dibandingkan |
| Volume | 198.535.658 penumpang dan 10.560.069 transfer |
| Fakta stasiun per jam | 597.660 baris × 15 kolom, 1 PK, 2 FK, 0 perbedaan ETL dan ELT |
| Cakupan jadwal | 564.788 stasiun × jam memiliki estimasi keterlambatan, mencakup 426 kompleks |
| Fitur dan mutu | 597.660 baris × 14 kolom, 6 dari 6 aturan akhir lulus di tiap jalur |
| Benchmark tiga sumber | 4 skala × 3 pengulangan × 2 jalur, total 24 eksekusi |

**Cara membaca angka.** Pada tabel detail tarif, satu baris mewakili kombinasi jam, kompleks stasiun, metode pembayaran dan kelas tarif. Satu baris bisa memuat banyak perjalanan. Gunakan `SUM(ridership)` untuk volume penumpang dan `COUNT(*)` untuk jumlah observasi. Transfer sudah termasuk dalam volume tersebut. Data ini tidak mengidentifikasi orang unik.

## Kereta terlambat dan jumlah penumpang

![GTFS-RT dan ERA5 di Superset](tubes/superset/evidence/dashboard-service.png)

Dari 8.592.746 kedatangan yang berhasil dipasangkan ke jadwal dan data penumpang, **1.062.377 atau 12,36%** diperkirakan terlambat lebih dari lima menit. Untuk membandingkan volume, kami mencari jam ketika setidaknya satu kereta terlambat dan jam acuan di **kompleks, jam lokal, jenis hari dan kondisi cuaca yang sama**. Sebanyak 248.158 stasiun × jam memiliki pembanding.

| Kondisi | Stasiun × jam dengan pembanding | Penumpang saat ada keterlambatan | Rata-rata acuan | Selisih |
| --- | ---: | ---: | ---: | ---: |
| Kering, Senin–Jumat | 198.192 | 429,64 | 403,15 | +6,57% |
| Hujan, Senin–Jumat | 1.952 | 397,46 | 416,57 | −4,59% |
| Kering, akhir pekan | 45.552 | 248,02 | 244,24 | +1,55% |
| Hujan, akhir pekan | 2.462 | 259,82 | 322,49 | −19,43% |

Rata-rata dalam tabel dihitung per kompleks per jam. Kelompok hujan memiliki sampel lebih sedikit. Frekuensi kereta, gangguan dan kepadatan juga bisa berkaitan dengan keterlambatan. Angka ini menggambarkan hubungan dalam sampel. [Baca cara memilih acuan dan batas interpretasi](tubes/superset/README.md#analisis-keterlambatan).

## Temuan dari dashboard

![Dashboard harian Superset dengan kartu KPI, tren penumpang, distribusi dan perbandingan wilayah](tubes/superset/evidence/dashboard-overview.png)

| Pertanyaan | Jawaban pada snapshot | Lihat buktinya |
| --- | --- | --- |
| Apakah Februari lebih sepi? | Total turun 5,2% dari Januari. Setelah memperhitungkan 28 hari di Februari dan 31 hari di Januari, rata-rata harian justru naik dari 3,29 juta ke 3,45 juta. | [Tren bulanan](tubes/superset/evidence/dashboard-monthly.png) |
| Wilayah mana yang paling ramai? | Manhattan mencatat 110.404.471 penumpang, sekitar 55,6% dari total. | [Perbandingan wilayah](tubes/superset/evidence/dashboard-overview.png) |
| Berapa banyak penumpang dalam satu observasi? | Sebanyak 84,7% baris memiliki 0–49 penumpang. Angka ini berlaku pada gabungan stasiun, jam dan jenis tarif yang dicatat. | [Distribusi](tubes/superset/README.md#cara-membaca-grafik) |
| Bagaimana saat hujan? | Pukul 08.00 pada hari kerja, rata-rata saat hujan 337.669 penumpang per jam dan saat kering 377.504. Selisihnya −10,6%. | [Cuaca dan ukuran sampel](tubes/superset/README.md#analisis-cuaca) |

Contoh cuaca hanya mencakup **2 jam hujan dan 37 jam kering**. Jam dan jenis hari sudah disamakan, tetapi faktor lain seperti libur dan gangguan layanan masih bisa berpengaruh. Dua bulan musim dingin dan satu titik cuaca kota membatasi generalisasi.

## Bagaimana data diolah?

```mermaid
flowchart TD
    M["MTA · volume per jam dalam CSV"] --> S["Snapshot bersama · manifest dan SHA-256"]
    W["ERA5 · cuaca per jam dalam JSON"] --> S
    S --> P["ETL · Python dan PyArrow menyelaraskan waktu dan menggabungkan data"]
    P --> F["Parquet ETL"] --> E["PostgreSQL · tubes_etl"]
    S --> R["ELT · PostgreSQL menyimpan CSV dan JSON mentah"]
    R --> T["SQL · staging, tipe data dan join"] --> L["PostgreSQL · tubes_elt_mart"]
    E --> V["Verifikasi PK, FK dan seluruh nilai"]
    L --> V
    G["Jurnal GTFS-RT, jadwal MTA, dan peta kompleks"] --> P
    G --> R
    E --> H["Fakta stasiun per jam ETL"]
    L --> I["Fakta stasiun per jam ELT"]
    H --> V
    I --> V
    L --> D["Tiga materialized view"] --> B["Apache Superset"]
    I --> D
```

Kedua jalur memproses **batch** yang sama. Urutan transformasi dan pemuatan membedakan keduanya. Data mentah ELT masuk langsung ke PostgreSQL. ETL menyiapkan hasil join terlebih dahulu di Python. [Panduan teknis](tubes/README.md) menjelaskan penyelarasan jam, struktur tabel, dan pemeriksaan hasil.

### Benchmark tiga sumber pada skala penuh

Kedua jalur membaca MTA, ERA5, jurnal GTFS-RT dan referensi yang sama. Waktu mencakup pembuatan dua fakta, fitur dan pemeriksaan mutu. Pembentukan subset, verifikasi silang dan refresh dashboard dilakukan terpisah.

| Rata-rata tiga pengulangan | ETL | ELT |
| --- | ---: | ---: |
| Waktu hingga mart siap | 67,50 detik | 179,70 detik |
| Memori puncak gabungan | 1.949,73 MiB | 524,23 MiB |
| Penyimpanan PostgreSQL | 1.137,75 MiB | 4.190,72 MiB |
| Parquet sementara | 34,59 MiB | 0,00 MiB |

ETL lebih cepat pada konfigurasi ini. ELT memerlukan ruang raw dan staging, dengan manfaat penelusuran berkas sumber langsung melalui SQL. Mart ELT dipakai Superset untuk memudahkan audit. Hasil [eksperimen awal dua sumber](https://github.com/fxrdhan/mta-subway-bigdata/tree/ae906a29e08cc476d2433b71e8b981b505c6b5b2/tubes/benchmark) tetap tersedia pada revisi sebelumnya.

[Lihat hasil 25%, 50%, 75% dan 100%](tubes/benchmark/README.md) · [CSV setiap eksekusi](tubes/benchmark/runs.csv) · [Grafik perbandingan](tubes/benchmark/benchmark.png)

## Mulai dari sini

### Saya ingin memeriksa proyek tanpa mengunduh jutaan baris

1. Buka [manifest MTA dan ERA5](tubes/mta-weather-2026-01_02.manifest.json) dan [manifest GTFS-RT](tubes/gtfs-history-2026-01_02.manifest.json) untuk melihat sumber, periode, jumlah baris dan checksum berkas.
2. Bandingkan [join di Python](src/tubes_notebook.py) dengan [join di SQL](tubes/sql/elt_staging.sql). Lihat [skema fakta](tubes/sql/detail_schema.sql) dan [pembanding kedua hasil](tubes/sql/elt_parity.sql).
3. Ikuti [contoh filter Superset](tubes/superset/README.md#hasil-uji) dan cocokkan angka dengan SQL pembanding.

Untuk uji kecil dengan Docker, jalankan dari akar repositori di terminal Bash. Perintah ini membuat PostgreSQL sementara, menguji observasi sintetis termasuk libur, tengah malam dan waktu kedatangan kosong, kemudian menghapus container secara otomatis.

```bash
git clone https://github.com/fxrdhan/mta-subway-bigdata.git
cd mta-subway-bigdata
docker run --rm --network none -v "$PWD:/repo:ro" -w /repo postgres:16.14 bash ci/test-mart.sh
```

Keluaran yang dicari adalah `GTFS-RT dashboard pairing checks passed`. Uji kecil memeriksa SQL ELT, agregat cuaca dan izin baca dashboard. Pengukuran kinerja menggunakan snapshot lengkap.

### Saya ingin mengulang eksperimen penuh

Untuk uji dari awal, siapkan Docker, Bash, uv dan dua arsip privat pendamping LMS. Perintah di bawah memulihkan kedua ZIP, menjalankan bagian Tubes di notebook, memverifikasi dua warehouse dan agregat dashboard, lalu menghapus database sementara. Ganti lokasi unduhan sesuai folder arsip.

```bash
bash ci/replay-tubes.sh "$HOME/Downloads"
```

Untuk menyimpan database dan mengulang pengukuran dari snapshot identik, ikuti panduan berikut.

| Langkah | Panduan | Keluaran yang diperiksa |
| --- | --- | --- |
| 1 | [Siapkan snapshot, Python dan PostgreSQL](tubes/README.md#memakai-snapshot) | Folder data yang cocok dengan manifest acuan |
| 2 | [Eksekusi bagian Tubes dari dua notebook](tubes/README.md#menjalankan-notebook-snapshot) | Parquet hasil ETL dan mart ELT di PostgreSQL |
| 3 | [Muat dan verifikasi kedua fakta](tubes/README.md#tabel-fakta-detail-postgresql) | PK, FK, jumlah baris dan selisih nilai |
| 4 | [Ulangi benchmark](tubes/benchmark/README.md#cara-mengulang-eksperimen) | CSV dan grafik dari eksekusi baru |
| 5 | [Jalankan Superset](tubes/superset/README.md#menjalankan-dashboard-lokal) | 17 chart, 3 filter dan 4 tab |

**Data mentah lengkap disimpan terpisah dari Git.** Untuk mereproduksi angka di atas, gunakan arsip snapshot yang sesuai dengan manifest. Pengambilan ulang dari API dapat menghasilkan revisi data. Dua berkas contoh di `data/sample/` digunakan untuk eksplorasi awal.

## Membaca bukti dan menyusun ulang laporan

Laporan memuat enam bab dan dua lampiran. [Versi Word](output/docx/TUBES_BIGDATA_101032330094_101032300131.docx) memakai sampul, gaya paragraf, dan penomoran dari [laporan Minggu 11](docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.docx). [Versi PDF](output/pdf/TUBES_BIGDATA_101032330094_101032300131.pdf) siap dibaca dengan tata letak tetap. Daftar isi memuat tautan ke setiap bab dan subbab utama.

Untuk membuat ulang kedua berkas dari bukti yang tersimpan di Git, siapkan LibreOffice (`soffice`), Poppler (`pdftoppm`), font Times New Roman dan Courier New, serta uv. Jalankan dari akar repositori.

```bash
uv run --locked --with python-docx==1.2.0 --with pypdf==6.21.4 --with reportlab==4.4.9 python src/tubes_report.py
```

Program menulis ke `output/docx/` dan `output/pdf/`. Untuk mempertahankan berkas yang sudah kamu edit, tambahkan `--output data/raw/tubes/pratinjau.pdf`. Salinan Word akan dibuat di samping PDF tersebut. Program menghitung nomor halaman setelah konversi dan memeriksa tujuan tautan daftar isi serta posisi tabel dan gambar.

Jika pengukuran berubah, jalankan `uv run --locked python src/tubes_evidence.py` setelah seluruh hasil benchmark tersedia di `data/raw/tubes/final-bench/`. Tinjau kembali narasi dan angka yang merujuk pada Januari dan Februari 2026 sebelum membuat ulang laporan.

[Bukti per tahap](tubes/evidence/README.md) mencakup masalah yang ditemukan, aturan cleaning, boxplot, log dan hasil verifikasi. Laporan memakai keluaran nyata pipeline. OpenAI Codex membantu implementasi, pengujian, audit dan penyusunan naskah.

## Tugas mingguan dan aplikasi pendukung

Tugas mingguan mencatat perkembangan proyek sebelum eksperimen akhir. Setiap panduan menjelaskan periode, input dan hasilnya sendiri.

| Panduan | Fokus |
| --- | --- |
| [Minggu 3 dan notebook eksplorasi](notebooks/README.md) | Pengumpulan data, pemeriksaan kualitas, eksplorasi dan pemodelan awal |
| [Minggu 9](docs/diagrams/pipeline_etl_elt/README.md) | Rancangan ETL dan ELT untuk batch serta streaming |
| [Minggu 10](tugas_minggu10/README.md) | Implementasi ETL dengan DuckDB, Kafka dan Spark |
| [Minggu 11](tugas_minggu11/README.md) | Implementasi ELT dengan penyimpanan bronze, silver dan gold di MinIO |
| [Aplikasi operasional](pipeline/README.md) | Pembaruan harian, model mingguan dan Streamlit |
| [Pemeriksaan dan rilis](ci/README.md) | Alur PR, Woodpecker CI dan deployment lewat GitHub Actions |

## Tim dan sumber

| Anggota | NIM |
| --- | --- |
| Muhammad Abil Khoiri | 101032330094 |
| Firdaus Arif Ramadhani | 101032300131 |

Jurnal perjalanan historis bersumber dari [Subway Data NYC](https://subwaydata.nyc/) berdasarkan feed GTFS-RT MTA. Data penumpang berasal dari [MTA Subway Hourly Ridership di NY Open Data](https://data.ny.gov/d/5wq4-mkjj). Cuaca menggunakan reanalisis [Copernicus ERA5](https://confluence.ecmwf.int/spaces/CKB/pages/76414402/ERA5+data+documentation) melalui [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api). Lihat [atribusi dan batas penggunaan data](tubes/README.md#sumber-dan-atribusi).

### Pustaka dan perangkat

Pengambilan data menggunakan [Requests](https://requests.readthedocs.io/). [PyArrow](https://arrow.apache.org/docs/python/) dan [DuckDB](https://duckdb.org/docs/) mengolah ETL. [PostgreSQL](https://www.postgresql.org/docs/16/) menjadi warehouse, sedangkan [Superset](https://superset.apache.org/docs/intro/) menyajikan hasilnya. Eksekusi memakai [Python](https://docs.python.org/3.13/), [uv](https://docs.astral.sh/uv/), [Jupyter nbconvert](https://nbconvert.readthedocs.io/) dan [Docker](https://docs.docker.com/). Benchmark serta laporan memakai [psutil](https://psutil.readthedocs.io/), [Matplotlib](https://matplotlib.org/stable/) [ReportLab](https://docs.reportlab.com/), [python-docx](https://python-docx.readthedocs.io/), [pypdf](https://pypdf.readthedocs.io/), dan [LibreOffice](https://www.libreoffice.org/).
