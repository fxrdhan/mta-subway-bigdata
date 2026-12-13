# Benchmark · Berapa biaya mengolah MTA, ERA5 dan GTFS-RT?

[Panduan Tubes](../README.md) · [Hasil tiap eksekusi](runs.csv) · [Statistik tiap metrik](summary.csv) · [Skrip eksperimen](../../src/tubes_benchmark.py)

**Hasil kedua jalur sama pada 12 pasangan uji.** Pada skala penuh, kedua tabel memuat 3.517.710 baris. Pemeriksaan mencakup 19 kolom fakta detail, 15 kolom fakta kompleks per jam dan 14 kolom fitur. Masing-masing eksekusi lulus enam aturan akhir dengan nol pelanggaran.

## Tiga pertanyaan untuk memilih jalur

1. **Seberapa cepat mart siap?** Rata-rata waktu dalam detik adalah 67,50 untuk ETL dan 179,70 untuk ELT. Rasio waktu ELT terhadap ETL mencapai 2,66×.
2. **Berapa memori puncaknya?** Rata-rata puncak gabungan dalam MiB adalah 1.949,73 untuk ETL dan 524,23 untuk ELT. Puncak Python dan PostgreSQL bisa terjadi pada waktu berbeda.
3. **Berapa ruang yang tetap terpakai?** Ukuran PostgreSQL dalam MiB adalah 1.137,75 untuk ETL dan 4.190,72 untuk ELT. Pada ELT, masing-masing lapisan menyimpan 2.424,41 MiB (raw), 628,95 MiB (staging) dan 1.137,35 MiB (mart).

![Waktu hingga transaksi selesai pada empat skala](../figures/13-waktu-eksekusi.png)

[Memori puncak](../figures/14-memori.png) · [Ruang per lapisan PostgreSQL](../figures/15-penyimpanan.png) · [Grafik gabungan keluaran skrip](benchmark.png)

Angka di atas memakai skala 100%. Untuk menilai ruang selama pemrosesan, perhitungkan pula Parquet sementara ETL. ELT menyimpan data mentah di PostgreSQL sehingga transformasi dapat ditelusuri dari SQL. Tim menggunakan mart ELT sebagai sumber Superset.

## Hasil pada setiap skala

Setiap angka ditulis sebagai **rata-rata ± simpangan baku sampel** dari 3 eksekusi. Satuan waktu adalah detik dan 1 MiB sama dengan 1.048.576 byte.

| Skala | Jalur | Waktu total (s) | Puncak memori (MiB) | PostgreSQL (MiB) | Parquet sementara (MiB) |
| ---: | --- | ---: | ---: | ---: | ---: |
| 25% | ETL | 18,58 ± 2,00 | 1.331,93 ± 43,03 | 285,05 ± 0,00 | 8,63 ± 0,00 |
| 25% | ELT | 57,09 ± 2,29 | 406,19 ± 20,18 | 1.180,16 ± 0,00 | 0,00 ± 0,00 |
| 50% | ETL | 34,00 ± 0,60 | 1.910,16 ± 179,26 | 570,43 ± 0,00 | 17,27 ± 0,01 |
| 50% | ELT | 96,35 ± 2,38 | 460,04 ± 0,03 | 2.198,34 ± 0,00 | 0,00 ± 0,00 |
| 75% | ETL | 49,09 ± 0,57 | 2.116,49 ± 73,22 | 853,57 ± 0,00 | 25,95 ± 0,01 |
| 75% | ELT | 152,37 ± 9,01 | 493,84 ± 16,26 | 3.207,59 ± 0,00 | 0,00 ± 0,00 |
| 100% | ETL | 67,50 ± 2,07 | 1.949,73 ± 255,87 | 1.137,75 ± 0,00 | 34,59 ± 0,00 |
| 100% | ELT | 179,70 ± 4,34 | 524,23 ± 1,63 | 4.190,72 ± 0,00 | 0,00 ± 0,00 |

### Di tahap mana waktu terpakai?

ETL baca mengukur pembacaan dan parsing CSV MTA. Transform mencakup pengolahan ERA5, pembacaan arsip GTFS, pencocokan jadwal dalam DuckDB dan fitur PyArrow. ETL muat mencakup COPY, indeks dan pemeriksaan di PostgreSQL. Pada ELT, pembacaan dan penyalinan data mentah memakai satu aliran `COPY` sehingga dicatat bersama. Pembuatan mart mencakup pemasangan dan validasi kunci. Waktu total juga mencakup biaya koordinasi antartahap.

| Skala | ETL baca | ETL transform | ETL muat | ELT baca + muat | ELT staging | ELT mart |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 25% | 0,49 ± 0,20 | 6,06 ± 0,63 | 12,03 ± 1,21 | 6,78 ± 0,56 | 39,14 ± 2,06 | 10,69 ± 0,88 |
| 50% | 0,68 ± 0,01 | 10,41 ± 0,58 | 22,91 ± 0,28 | 11,67 ± 0,78 | 62,51 ± 1,27 | 21,72 ± 2,05 |
| 75% | 1,04 ± 0,08 | 14,72 ± 0,34 | 33,32 ± 0,80 | 16,52 ± 1,94 | 101,22 ± 4,92 | 34,08 ± 2,98 |
| 100% | 1,35 ± 0,00 | 21,93 ± 2,55 | 44,22 ± 0,95 | 20,16 ± 1,49 | 117,07 ± 4,38 | 42,16 ± 3,35 |

Pada skala penuh, pemuatan ETL menyerap 65,5% dari rata-rata waktu ETL. Saat ukuran naik dari 25% ke 100%, waktu ETL menjadi 3,63× dan ELT menjadi 3,15×. Empat skala ini belum cukup untuk memprediksi kinerja pada volume yang lebih besar.

### Apakah hasilnya setara?

Setelah commit, [SQL pembanding](../sql/elt_parity.sql) memasangkan kedua fakta berdasarkan jam, kompleks stasiun, metode bayar dan kelas tarif. Selisih baris atau nilai menggagalkan pasangan uji.

| Skala | Baris cocok | Penumpang | Transfer | Baris berbeda |
| ---: | ---: | ---: | ---: | ---: |
| 25% | 879.427 | 47.592.168 | 2.558.310 | 0 |
| 50% | 1.758.855 | 96.181.951 | 5.189.884 | 0 |
| 75% | 2.638.282 | 150.641.647 | 8.049.472 | 0 |
| 100% | 3.517.710 | 198.535.658 | 10.560.069 | 0 |

### Perubahan satu fitur

Untuk menambah indikator jam komuter, [ETL](../../src/tubes_features.py) memakai satu baris ekspresi PyArrow dan [ELT](../sql/elt_features.sql) satu baris SQL. Dua berkas bersama masing-masing menyumbang satu baris pada DDL dan kontrak tipe. Total per jalur adalah tiga baris dalam tiga berkas. Hitungan ini terbatas pada kode produksi dan kontrak. Jalankan `rg -n 'is_commute|local_hour IN' src/tubes_features.py tubes/sql/{features,expected_types,elt_features}.sql`. Hasil seri untuk fitur sederhana ini tidak mengukur biaya migrasi skema atau perubahan logika jadwal.

## Cara mengulang eksperimen

Siapkan [snapshot bersama](../README.md#memakai-snapshot) `mta-weather-2026-01_02` di lokasi standar. Jalankan dari akar repositori dengan Docker dan uv. Sediakan kapasitas untuk satu container benchmark serta proses Python di luar container.

```bash
docker pull postgres:16.14
run_dir=data/raw/tubes/final-bench
uv run --locked --with psutil python src/tubes_benchmark.py run --directory "$run_dir" --repeats 3
uv run --locked --with psutil --with matplotlib python src/tubes_benchmark_report.py \
  --directory "$run_dir" --repeats 3 --output "$run_dir/report"
```

Skrip melanjutkan pasangan yang sudah lulus di `run_dir`. Pilih direktori baru untuk pengukuran baru. Periksa `pair-100-1.json` dan hasil di `report/`. Untuk memperbarui laporan yang dilacak Git, ganti tujuan menjadi `--output tubes/benchmark`. Empat berkas akan dibuat ulang, termasuk README ini.

## Cara membaca pengukuran

- **Sampel.** 4 skala × 3 pengulangan × 2 jalur menghasilkan 24 eksekusi. Setiap skala mengambil baris awal sesuai urutan CSV di manifest, dibulatkan ke bawah. Seluruh JSON ERA5, jadwal dan peta tetap dipakai. Jurnal mengikuti tanggal subset dengan tambahan sehari di kedua batas. SHA-256 input harus sama untuk setiap pasangan dan pengulangan pada skala itu. Potongan awal dapat memiliki komposisi hari dan cuaca berbeda dari snapshot penuh.
- **Lingkungan.** Kedua metode bergantian mendapat giliran pertama pada satu mesin. Setiap pasangan memakai database baru. PostgreSQL dimulai ulang di antara jalur, sementara cache sistem berkas dipertahankan. PostgreSQL 16.14 memakai wal_level=minimal, autovacuum dan JIT nonaktif selama eksperimen. Container dibatasi 4 CPU dan 3 GiB dengan `shared_buffers=128MB`, `work_mem=64MB` dan `maintenance_work_mem=256MB`. Arrow memakai empat thread komputasi.
- **Versi pembuat laporan.** Python 3.13.15 dan PyArrow 25.0.1.
- **Waktu.** Pengukuran dimulai saat membaca input lokal dan berakhir saat mart dikomit. Unduhan API, persiapan subset, startup database, verifikasi silang dan pembuatan view Superset berada di luar interval. Validasi kualitas masing-masing jalur termasuk dalam waktu.
- **Memori.** Setiap sekitar 0,2 detik, pengukur menjumlahkan RSS Python dan memori anonim serta memori bersama container PostgreSQL. Nilai terbesar dari sampel gabungan menjadi puncak setiap eksekusi.
- **Penyimpanan.** `pg_total_relation_size` menghitung tabel, indeks dan TOAST setelah commit. Skema log bersama, berkas sumber, WAL dan berkas sementara PostgreSQL tidak dihitung. Parquet ETL dilaporkan terpisah.
