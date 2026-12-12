# Minggu 9 · Rancangan pipeline ETL dan ELT

[Laporan PDF](../../TugasMinggu9_BIG-DATA_TK47G06_101032330094-101032300131.pdf) · [Laporan DOCX](../../TugasMinggu9_BIG-DATA_TK47G06_101032330094-101032300131.docx) · [Diagram gabungan](03_hybrid.png)

Tugas Minggu 9 merancang dua cara mengolah riwayat penumpang dan pembaruan perjalanan kereta. Keputusan utamanya adalah **kapan data disimpan** dan **dari mana pengolahan dapat diulang** jika aturan berubah.

## Dua keputusan yang berbeda

- **Batch atau streaming** menentukan kapan data diproses. Jumlah penumpang tersedia sebagai riwayat per jam yang bisa direvisi. GTFS-RT mengirim pembaruan jadwal dan perjalanan kereta secara berkala.
- **ETL atau ELT** menentukan urutan muat dan transformasi. Kedua pendekatan dapat digunakan pada batch maupun streaming. GTFS-RT menjelaskan pergerakan kereta. Jumlah penumpang berasal dari catatan ridership terpisah.

| Jalur | ETL | ELT |
| --- | --- | --- |
| Batch | Unduh riwayat, bersihkan dan agregasikan di DuckDB, lalu muat ke PostgreSQL | Simpan riwayat di MinIO, baca ulang untuk pembersihan dan agregasi, lalu sajikan di PostgreSQL |
| Streaming | Kirim pesan ke Kafka, olah di Spark, tulis agregat dan detail ke penyimpanan tujuan | Simpan pesan Kafka di bronze, kemudian proses ulang dari penyimpanan menjadi silver dan gold |
| Jika aturan berubah | Siapkan kembali input sebelum transformasi | Baca ulang versi mentah yang masih tersedia |

## Rancangan ETL

![Sumber, transformasi dan penyimpanan pada rancangan ETL](slide/01_etl.png)

Baca diagram dari kiri ke kanan. Pada batch, periksa di mana tanggal yang berubah dipilih dan kapan kualitas data diperiksa. Pada streaming, ikuti satu pesan dari producer sampai keterlambatan terhadap jadwal bisa dihitung. [Diagram teknis ETL](01_etl.png) · [Sumber PlantUML](01_etl.puml) · [Implementasi Minggu 10](../../../tugas_minggu10/README.md)

## Rancangan ELT

![Penyimpanan awal dan tahapan pemrosesan pada rancangan ELT](slide/02_elt.png)

Mulai dari objek mentah yang disimpan. **Bronze** mempertahankan sumber, **silver** memuat baris yang siap dianalisis dan **gold** menyediakan ringkasan untuk pengguna. Periksa bagaimana tahap berikutnya dapat dijalankan kembali ketika ada revisi. [Diagram teknis ELT](02_elt.png) · [Sumber PlantUML](02_elt.puml) · [Implementasi Minggu 11](../../../tugas_minggu11/README.md)

## Bahan untuk menjelaskan rancangan

| Pertanyaan demo | Bukti yang ditunjukkan |
| --- | --- |
| Bagaimana mencegah pemuatan ganda? | Identitas tanggal dan versi sumber untuk batch, offset Kafka dan checkpoint untuk streaming |
| Bagaimana memulihkan pemrosesan setelah gangguan? | Batas pengulangan tiap tahap serta catatan eksekusi pada [laporan](../../TugasMinggu9_BIG-DATA_TK47G06_101032330094-101032300131.pdf) |
| Bagian mana yang dapat digunakan bersama? | [Rancangan gabungan](03_hybrid.png) dan [sumber diagram](03_hybrid.puml) |

Versi presentasi disusun dengan [skrip pembuat slide](slide/make_slides.py). Untuk perbandingan kinerja terukur dengan data MTA dan ERA5, gunakan [panduan Tubes](../../../tubes/README.md). Eksperimen tersebut menjalankan tahapan ELT sepenuhnya di PostgreSQL.
