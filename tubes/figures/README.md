# Diagram dan grafik laporan MTA

Kelima belas visual ini menggambarkan perjalanan subway New York selama Januari dan Februari 2026. Setiap PNG merupakan ekspor satu frame Figma pada skala 2×. [Generator laporan](../../src/tubes_report.py) memakai berkas yang sama untuk Word dan PDF. Tangkapan layar Superset tetap berasal dari [pengujian dasbor](../superset/evidence/).

Warna biru menandai ETL dan jingga menandai ELT. Pada grafik kinerja, titik menunjukkan rata-rata tiga eksekusi. Garis pendek di atas dan di bawah titik menunjukkan satu simpangan baku sampel. Sebagian rentang lebih kecil dari penanda titik. Nilai presisi tersedia dalam [ringkasan benchmark](../benchmark/summary.csv).

| Bab | Buka gambar | Sumber angka dan aturan |
| --- | --- | --- |
| II | [01 · Waktu New York dan UTC](01-waktu.png) | [Penyelarasan interval ERA5](../sql/elt_staging.sql) |
| II | [02 · Jalur ETL dan ELT](02-arsitektur.png) | [Arsitektur pemrosesan](../README.md) dan [Superset](../superset/README.md) |
| III | [03 · Pencocokan jadwal](03-jadwal.png) | [Jadwal, peron dan keterlambatan](../sql/gtfs_staging.sql) |
| III | [04 · Sebaran sebelum dan sesudah penandaan](04-iqr.png) | [Kuartil, batas dan jumlah pencilan](../evidence/iqr.json) |
| III | [05 · Cakupan layanan kereta](05-cakupan.png) | [Pemeriksaan cakupan](../sql/service_verify.sql) dan [hasil](../README.md#verifikasi) |
| III | [06 · Relasi tabel pada kedua mart](06-erd.png) | [Kamus data](../data_dictionary.csv), [fakta detail](../sql/detail_schema.sql), [fakta per jam](../sql/service_schema.sql) dan [fitur](../sql/features.sql) |
| III | [07 · Jejak pemuatan](07-audit.png) | [Log sepasang eksekusi skala penuh](../evidence/loads.csv) dan [seluruh log](../evidence/loads_all.csv) |
| IV | [08 · Perubahan bulanan dan harian](08-bulanan.png) | [Total bulanan](../evidence/analysis/03_monthly.csv) dan [pertumbuhan](../evidence/analysis/05_growth.csv) |
| IV | [09 · Peringkat kompleks](09-peringkat.png) | [Sepuluh kompleks teratas](../evidence/analysis/04_top.csv) |
| IV | [10 · Perjalanan dan rata-rata bergerak](10-harian.png) | [Sepuluh tanggal terakhir](../evidence/analysis/07_moving.csv) |
| IV | [11 · Penurunan pada akhir pekan](11-wilayah.png) | [Rata-rata per wilayah](../evidence/analysis/08_cross.csv). Penurunan dihitung dari selisih rata-rata hari kerja dan akhir pekan dibagi rata-rata hari kerja. |
| IV | [12 · Jam pembanding](12-pembanding.png) | [Cuaca](../superset/dashboard_source.sql), [layanan](../superset/service_source.sql) dan [hasil pengujian](../superset/README.md) |
| V | [13 · Waktu eksekusi](13-waktu-eksekusi.png) | [Durasi sampai transaksi selesai](../benchmark/summary.csv) dalam detik |
| V | [14 · Memori puncak](14-memori.png) | [Puncak gabungan](../benchmark/summary.csv) dalam MiB |
| V | [15 · Penyimpanan per lapisan](15-penyimpanan.png) | [Ukuran raw, staging dan mart](../benchmark/summary.csv) dalam MiB |

## Memperbarui gambar

1. Cocokkan angka dan narasi dengan bukti pada tabel. Grafik Figma memakai snapshot tetap, jadi perubahan CSV perlu diterapkan juga pada desain.
2. Di file desain, pilih frame bernomor di dalam lembar yang sesuai. Ekspor sebagai PNG 2× dengan lebar 2.400 piksel dan pertahankan nama berkas pada tabel. Judul lembar berada di luar frame karena laporan menambahkan nomor dan keterangan gambar.
3. Ikuti [petunjuk pembuatan laporan](../../README.md#membaca-bukti-dan-menyusun-ulang-laporan). Pastikan label, satuan, dan keterangan terbaca pada halaman yang sama.

[Boxplot dari skrip](../evidence/iqr.png) dan [grafik benchmark dari skrip](../benchmark/benchmark.png) tetap tersedia untuk memeriksa hasil pengolahan secara terpisah.
