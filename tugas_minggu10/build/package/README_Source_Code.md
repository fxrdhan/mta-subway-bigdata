# Minggu 10 · Memeriksa hasil ETL

**Kelompok Smile · Big Data TK47G06**

Buka `ETL_Pipeline.ipynb` untuk mengikuti perubahan data dari respons MTA sampai tabel PostgreSQL. Notebook berisi keluaran eksekusi. Seluruh bukti bisa dibaca tanpa menjalankan klaster.

## Isi paket

Ekstrak ZIP lebih dulu. Panduan ini berada di `Source_Code/README.md`. Folder `Dataset`, `Documentation` dan `Screenshots` berada satu tingkat di atasnya.

| Buka | Yang perlu diperiksa |
| --- | --- |
| `../Documentation/Dokumentasi_ETL.pdf` | Rancangan, alasan pembersihan, implementasi dan hasil uji |
| `ETL_Pipeline.ipynb`, bagian A | Urutan Extract → Transform → Load, lalu integrasi dan pengujian batch |
| `../Dataset/transformed_dataset.csv` | Hasil agregasi harian per kompleks stasiun |
| `ETL_Pipeline.ipynb`, bagian B | Perjalanan satu pesan GTFS-RT dari Kafka ke Spark, PostgreSQL dan MongoDB |
| `../Screenshots/` | Diagram 00, bukti batch 01–08, komponen dan hasil streaming 09–16 |

## Cara membaca hasil

Pada eksekusi yang dikumpulkan, data 1 Januari 2025 sampai 5 November 2026 memuat **47.760.351 baris**. DuckDB membersihkan data dan menjumlahkan penumpang menurut tanggal dan kompleks stasiun. Hasil ekspor memuat **286.986 baris**. Jumlah baris berkurang karena beberapa jam, metode bayar dan kategori tarif bergabung dalam satu baris harian.

- `day` dan `station_complex_id` menentukan satu baris. Pertahankan ID sebagai teks ketika membuka CSV.
- `station_complex` dan `borough` menjelaskan nama dan wilayah stasiun.
- `ridership` adalah total penumpang. `transfers` dan `omny_ridership` menguraikan bagian dari total itu. Hindari menjumlahkan ketiganya.
- Bandingkan jumlah baris dan total `ridership` sebelum dan sesudah pemuatan di bagian A.3. Lihat bukti 06 dan pengujian 08.

Pada jalur streaming, `streaming/producer.py` mengambil pembaruan kereta dan `streaming/spark_etl.py` menghitung keterlambatan terhadap jadwal. Periksa bukti 12–16 untuk membandingkan hasil Spark dengan penyimpanan dan log batch.

## Menjalankan kembali

Gunakan klaster uji dengan PostgreSQL, akses sumber MTA, penyimpanan persisten, serta konfigurasi koneksi yang diminta manifes. Kafka, MongoDB, producer dan Spark didefinisikan di `k8s/streaming.yaml`. Sesuaikan referensi layanan dan izin sebelum menjalankan perintah dari `Source_Code/`. Lewati pemasangan komponen yang sudah aktif.

```bash
kubectl -n mta-pipeline create configmap streaming-code \
  --from-file=streaming/producer.py --from-file=streaming/spark_etl.py
kubectl apply -f k8s/streaming.yaml
kubectl -n mta-pipeline get pods
```

Tunggu sampai proses streaming siap dan sudah menghasilkan data. Biarkan `TUBES_SNAPSHOT_DIR` kosong agar sel khusus eksperimen terpisah dilewati. Gunakan `ETL_DAY_LIMIT` pada Job jika hanya ingin memeriksa beberapa hari.

```bash
kubectl -n mta-pipeline create configmap etl-notebook --from-file=ETL_Pipeline.ipynb
kubectl apply -f k8s/etl-notebook-job.yaml
kubectl -n mta-pipeline logs -f job/etl-notebook
```

Di terminal kedua, periksa `kubectl -n mta-pipeline exec job/etl-notebook -- cat /work/done`. Setelah muncul `nbconvert exit 0`, salin `/work/ETL_Pipeline_executed.ipynb` dan `/work/output/transformed_dataset.csv` dari pod dalam dua jam. Simpan hasil baru terpisah agar bukti pengumpulan tetap utuh. Sumber MTA dapat menambah atau merevisi riwayat.
