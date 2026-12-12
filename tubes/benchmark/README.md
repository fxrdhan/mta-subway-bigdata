# Benchmark · Berapa biaya mengolah data MTA dan ERA5?

Pengukuran ini mencakup dua sumber dasar, penumpang dan ERA5. [Integrasi GTFS-RT](../README.md#dari-arsip-gtfs-rt-ke-fakta-per-jam) diuji terpisah untuk kesetaraan data.

[Panduan Tubes](../README.md) · [Hasil tiap eksekusi](runs.csv) · [Statistik tiap metrik](summary.csv) · [Skrip eksperimen](../../src/tubes_benchmark.py)

**Hasil kedua jalur sama pada 12 pasangan uji.** Pada skala penuh, kedua tabel memuat 3.517.710 baris. Setiap pasangan diperiksa berdasarkan kunci primer dan seluruh 19 kolom.

## Tiga pertanyaan untuk memilih jalur

1. **Seberapa cepat mart siap?** Rata-rata waktu dalam detik adalah 40,64 untuk ETL dan 51,42 untuk ELT. Rasio waktu ELT terhadap ETL mencapai 1,27×.
2. **Berapa memori puncaknya?** Rata-rata puncak gabungan dalam MiB adalah 565,14 untuk ETL dan 495,15 untuk ELT. Puncak Python dan PostgreSQL bisa terjadi pada waktu berbeda.
3. **Berapa ruang yang tetap terpakai?** Ukuran PostgreSQL dalam MiB adalah 971,98 untuk ETL dan 2.160,80 untuk ELT. Pada ELT, masing-masing lapisan menyimpan 614,64 MiB (raw), 574,18 MiB (staging) dan 971,98 MiB (mart).

![Waktu sampai commit, memori puncak dan ukuran PostgreSQL pada empat skala](benchmark.png)

Angka di atas memakai skala 100%. Untuk menilai ruang selama pemrosesan, perhitungkan pula Parquet sementara ETL. ELT menyimpan data mentah di PostgreSQL sehingga transformasi dapat ditelusuri dari SQL. Tim menggunakan mart ELT sebagai sumber Superset.

## Hasil pada setiap skala

Setiap angka ditulis sebagai **rata-rata ± simpangan baku sampel** dari 3 eksekusi. Satuan waktu adalah detik dan 1 MiB sama dengan 1.048.576 byte.

| Skala | Jalur | Waktu total (s) | Puncak memori (MiB) | PostgreSQL (MiB) | Parquet sementara (MiB) |
| ---: | --- | ---: | ---: | ---: | ---: |
| 25% | ETL | 9,53 ± 0,87 | 557,77 ± 28,47 | 243,95 ± 0,00 | 6,93 ± 0,01 |
| 25% | ELT | 18,36 ± 1,16 | 308,96 ± 15,91 | 541,52 ± 0,00 | 0,00 ± 0,00 |
| 50% | ETL | 19,01 ± 0,30 | 632,79 ± 16,63 | 487,20 ± 0,00 | 13,90 ± 0,00 |
| 50% | ELT | 29,29 ± 1,14 | 375,72 ± 10,59 | 1.081,55 ± 0,00 | 0,00 ± 0,00 |
| 75% | ETL | 28,93 ± 0,85 | 583,18 ± 46,62 | 729,97 ± 0,00 | 20,86 ± 0,01 |
| 75% | ELT | 39,26 ± 0,51 | 442,74 ± 7,20 | 1.622,07 ± 0,00 | 0,00 ± 0,00 |
| 100% | ETL | 40,64 ± 1,04 | 565,14 ± 60,08 | 971,98 ± 0,00 | 27,80 ± 0,01 |
| 100% | ELT | 51,42 ± 3,11 | 495,15 ± 18,84 | 2.160,80 ± 0,00 | 0,00 ± 0,00 |

### Di tahap mana waktu terpakai?

ETL membaca CSV terkompresi, melakukan join di Python, lalu memuat hasil Parquet ke PostgreSQL. Pada ELT, pembacaan dan penyalinan data mentah memakai satu aliran `COPY` sehingga dicatat bersama. Pembuatan mart mencakup pemasangan dan validasi kunci. Waktu total juga mencakup biaya koordinasi antartahap.

| Skala | ETL baca | ETL transform | ETL muat | ELT baca + muat | ELT staging | ELT mart |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 25% | 0,39 ± 0,03 | 0,59 ± 0,05 | 8,55 ± 0,92 | 1,61 ± 0,07 | 10,48 ± 0,55 | 6,14 ± 0,70 |
| 50% | 0,77 ± 0,10 | 1,03 ± 0,16 | 17,21 ± 0,45 | 3,34 ± 0,16 | 13,60 ± 0,92 | 12,25 ± 0,37 |
| 75% | 1,11 ± 0,14 | 1,50 ± 0,15 | 26,32 ± 0,64 | 4,99 ± 0,17 | 15,83 ± 0,35 | 18,29 ± 0,39 |
| 100% | 1,37 ± 0,09 | 1,89 ± 0,14 | 37,38 ± 1,11 | 7,73 ± 1,04 | 18,91 ± 1,00 | 24,64 ± 1,42 |

Pada skala penuh, pemuatan ETL menyerap 92,0% dari rata-rata waktu ETL. Saat ukuran naik dari 25% ke 100%, waktu ETL menjadi 4,27× dan ELT menjadi 2,80×. Empat skala ini belum cukup untuk memprediksi kinerja pada volume yang lebih besar.

### Apakah hasilnya setara?

Setelah commit, [SQL pembanding](../sql/elt_parity.sql) memasangkan kedua fakta berdasarkan jam, kompleks stasiun, metode bayar dan kelas tarif. Selisih baris atau nilai menggagalkan pasangan uji.

| Skala | Baris cocok | Penumpang | Transfer | Baris berbeda |
| ---: | ---: | ---: | ---: | ---: |
| 25% | 879.427 | 47.592.168 | 2.558.310 | 0 |
| 50% | 1.758.855 | 96.181.951 | 5.189.884 | 0 |
| 75% | 2.638.282 | 150.641.647 | 8.049.472 | 0 |
| 100% | 3.517.710 | 198.535.658 | 10.560.069 | 0 |

## Cara mengulang eksperimen

Siapkan [snapshot bersama](../README.md#memakai-snapshot) `mta-weather-2026-01_02` di lokasi standar. Jalankan dari akar repositori dengan Docker dan uv. Sediakan kapasitas untuk satu container benchmark serta proses Python di luar container.

```bash
docker pull postgres:16
run_dir=data/raw/tubes/benchmark
uv run --locked --with psutil python src/tubes_benchmark.py run --directory "$run_dir" --repeats 3
uv run --locked --with psutil --with matplotlib python src/tubes_benchmark_report.py \
  --directory "$run_dir" --repeats 3 --output "$run_dir/report"
```

Skrip melanjutkan pasangan yang sudah lulus di `run_dir`. Pilih direktori baru untuk pengukuran baru. Periksa `pair-100-1.json` dan hasil di `report/`. Untuk memperbarui laporan yang dilacak Git, ganti tujuan menjadi `--output tubes/benchmark`. Empat berkas akan dibuat ulang, termasuk README ini.

## Cara membaca pengukuran

- **Sampel.** 4 skala × 3 pengulangan × 2 jalur menghasilkan 24 eksekusi. Setiap skala mengambil baris awal sesuai urutan CSV di manifest, dibulatkan ke bawah. Seluruh JSON ERA5 tetap dipakai. SHA-256 input harus sama untuk setiap pasangan dan pengulangan pada skala itu. Potongan awal dapat memiliki komposisi hari dan cuaca berbeda dari snapshot penuh.
- **Lingkungan.** Kedua metode bergantian mendapat giliran pertama pada satu mesin. Setiap pasangan memakai database baru. PostgreSQL dimulai ulang di antara jalur, sementara cache sistem berkas dipertahankan. PostgreSQL 16 dibatasi 4 CPU dan 3 GiB dengan `shared_buffers=128MB`, `work_mem=64MB` dan `maintenance_work_mem=256MB`. Arrow memakai empat thread komputasi.
- **Versi pembuat laporan.** Python 3.13.15 dan PyArrow 25.0.1.
- **Waktu.** Pengukuran dimulai saat membaca input lokal dan berakhir saat mart dikomit. Unduhan API, persiapan subset, startup database dan verifikasi kesetaraan berada di luar interval.
- **Memori.** Setiap sekitar 0,2 detik, pengukur menjumlahkan RSS Python dan memori anonim serta memori bersama container PostgreSQL. Nilai terbesar dari sampel gabungan menjadi puncak setiap eksekusi.
- **Penyimpanan.** `pg_total_relation_size` menghitung tabel, indeks dan TOAST setelah commit. Berkas sumber bersama, WAL dan berkas sementara PostgreSQL tidak dihitung. Parquet ETL dilaporkan terpisah.
