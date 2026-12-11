# Benchmark ETL dan ELT MTA

Snapshot `mta-weather-2026-01_02` diuji pada empat skala dengan 3 pasangan per skala (24 eksekusi). Tiap pasangan lulus perbandingan seluruh 19 kolom berdasarkan primary key, dengan nol baris berbeda dan nol baris yatim.

![Grafik waktu, memori, dan penyimpanan](benchmark.png)

## Waktu, memori, dan storage

Angka dalam tabel adalah rata-rata ± simpangan baku sampel. Ukuran dalam MiB (1.048.576 byte).

| Skala | Baris ridership | Pipeline | End-to-end (s) | Memori puncak gabungan (MiB) | Storage PostgreSQL (MiB) | Parquet sementara ETL (MiB) |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 25% | 879.427 | ETL | 9,53 ± 0,87 | 557,77 ± 28,47 | 243,95 ± 0,00 | 6,93 ± 0,01 |
| 25% | 879.427 | ELT | 18,36 ± 1,16 | 308,96 ± 15,91 | 541,52 ± 0,00 | 0,00 ± 0,00 |
| 50% | 1.758.855 | ETL | 19,01 ± 0,30 | 632,79 ± 16,63 | 487,20 ± 0,00 | 13,90 ± 0,00 |
| 50% | 1.758.855 | ELT | 29,29 ± 1,14 | 375,72 ± 10,59 | 1.081,55 ± 0,00 | 0,00 ± 0,00 |
| 75% | 2.638.282 | ETL | 28,93 ± 0,85 | 583,18 ± 46,62 | 729,97 ± 0,00 | 20,86 ± 0,01 |
| 75% | 2.638.282 | ELT | 39,26 ± 0,51 | 442,74 ± 7,20 | 1.622,07 ± 0,00 | 0,00 ± 0,00 |
| 100% | 3.517.710 | ETL | 40,64 ± 1,04 | 565,14 ± 60,08 | 971,98 ± 0,00 | 27,80 ± 0,01 |
| 100% | 3.517.710 | ELT | 51,42 ± 3,11 | 495,15 ± 18,84 | 2.160,80 ± 0,00 | 0,00 ± 0,00 |

## Waktu per tahap

ETL mengukur baca/dekompresi/parse CSV, join dan penulisan Parquet di Python, lalu load hingga mart terkomit. Pada ELT, ekstraksi dan raw load memakai satu aliran COPY, sehingga waktunya diukur bersama. Transformasi ELT mencakup staging, join, dan pembuatan mart dengan constraint.

| Skala | ETL baca CSV (s) | ETL transform (s) | ETL load (s) | ELT baca + raw load (s) | ELT staging (s) | ELT mart (s) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 25% | 0,39 ± 0,03 | 0,59 ± 0,05 | 8,55 ± 0,92 | 1,61 ± 0,07 | 10,48 ± 0,55 | 6,14 ± 0,70 |
| 50% | 0,77 ± 0,10 | 1,03 ± 0,16 | 17,21 ± 0,45 | 3,34 ± 0,16 | 13,60 ± 0,92 | 12,25 ± 0,37 |
| 75% | 1,11 ± 0,14 | 1,50 ± 0,15 | 26,32 ± 0,64 | 4,99 ± 0,17 | 15,83 ± 0,35 | 18,29 ± 0,39 |
| 100% | 1,37 ± 0,09 | 1,89 ± 0,14 | 37,38 ± 1,11 | 7,73 ± 1,04 | 18,91 ± 1,00 | 24,64 ± 1,42 |

## Kesamaan hasil

| Skala | Baris yang cocok | Total penumpang | Total transfer | Baris dengan nilai berbeda |
| ---: | ---: | ---: | ---: | ---: |
| 25% | 879.427 | 47.592.168 | 2.558.310 | 0 |
| 50% | 1.758.855 | 96.181.951 | 5.189.884 | 0 |
| 75% | 2.638.282 | 150.641.647 | 8.049.472 | 0 |
| 100% | 3.517.710 | 198.535.658 | 10.560.069 | 0 |

## Pembacaan hasil

- Pada 100%, ETL rata-rata 40,64 s dan ELT 51,42 s. Rasio waktu ELT terhadap ETL adalah 1,27×.
- Dari 25% ke 100%, waktu end-to-end bertambah 4,27× untuk ETL dan 2,80× untuk ELT ketika jumlah baris meningkat sekitar 4×.
- Pada 100%, load ETL rata-rata 37,38 s. ELT memakai 7,73 s untuk baca + raw load, 18,91 s untuk staging, dan 24,64 s untuk mart dengan constraint.
- Pada 100%, memori puncak gabungan ETL rata-rata 565,14 MiB dan ELT 495,15 MiB. Rincian puncak Python, PostgreSQL, dan jumlah sampel tersedia di CSV.
- Storage PostgreSQL ELT pada 100% terdiri dari raw 614,64 MiB, staging 574,18 MiB, dan mart 971,98 MiB. ETL menyimpan mart 971,98 MiB dan membuat Parquet sementara 27,80 MiB.

## Protokol dan batas pengukuran

- Subset dibentuk dari prefiks urutan file CSV di manifest. Jumlah baris dihitung dengan membulatkan ke bawah pada 25%, 50%, dan 75%. File CSV pada batas subset dipotong pada batas record. Setiap skala memakai satu inventaris SHA-256 yang sama untuk semua pengulangan dan kedua metode. JSON ERA5 lengkap dipakai pada seluruh skala.
- Semua pasangan berjalan berurutan pada satu mesin, dengan image PostgreSQL 16 yang sama. PostgreSQL benchmark dibatasi 4 CPU dan memori 3 GiB, dengan `shared_buffers=128MB`, `work_mem=64MB`, dan `maintenance_work_mem=256MB`. Arrow memakai 4 thread komputasi. Tiap pasangan memakai database baru, urutan kedua metode diselang-seling, dan proses PostgreSQL dimulai ulang di antara kedua metode. Cache filesystem mesin dipertahankan.
- Runtime pemrosesan memakai Python 3.13.15 dan PyArrow 25.0.1.
- Kedua metode menambahkan PK dan FK secara bulk pada tabel benchmark yang baru. Pembuatan dan validasi constraint termasuk waktu end-to-end hingga commit. Waktu persiapan subset, startup PostgreSQL, dan pemeriksaan kesetaraan setelah commit dicatat di luar waktu pipeline. Pemuatan snapshot benchmark mengukur jalur pertama kali ke skema kosong.
- Memori puncak gabungan adalah maksimum jumlah RSS proses Python dan memori anon + shared memory container PostgreSQL pada sampel yang sama, sekitar tiap 0,2 detik. Puncak masing-masing komponen juga dicatat di CSV. Page cache filesystem berada di luar cakupan metrik ini.
- Storage PostgreSQL memakai `pg_total_relation_size` untuk tabel, indeks, dan TOAST tiap lapisan setelah commit. Ukuran berkas sumber yang sama, WAL, dan spill sementara PostgreSQL berada di luar angka ini.

[CSV per eksekusi](runs.csv) · [CSV ringkasan statistik](summary.csv) · [Skrip benchmark](../../src/tubes_benchmark.py)
