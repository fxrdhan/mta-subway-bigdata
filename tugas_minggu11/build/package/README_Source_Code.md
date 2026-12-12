# Minggu 11 · Memeriksa hasil ELT

**Kelompok Smile · Big Data TK47G06**

Tujuan tugas ini adalah menunjukkan bahwa data MTA disimpan dahulu, kemudian dibaca kembali untuk diolah. Ekstrak ZIP dan buka `ELT_Pipeline.ipynb`. Keluaran eksekusi dan tangkapan layar dapat diperiksa tanpa koneksi ke klaster.

## Urutan pemeriksaan

Panduan ini berada di `Source_Code/README.md`. Semua jalur berikut dihitung dari folder tersebut.

| Tahap | Bukti yang dibuka | Hal yang harus terlihat |
| --- | --- | --- |
| Rancangan | `../Documentation/Dokumentasi_ELT.pdf` dan `../Screenshots/00_diagram_implementasi.png` | Pemisahan Load dan Transform |
| Extract | Bagian A.1 dan gambar 01–02 | Data per hari di area penerimaan |
| Load | Bagian A.2 dan gambar 03–04 | Objek bronze di MinIO, jumlah baris dan checksum |
| Transform | Bagian A.3 dan gambar 05–10 | Hasil bersih di silver, agregat di gold, data mentah tetap tersedia |
| Streaming | Bagian B dan gambar 11–17 | Pesan Kafka dimuat ke bronze sebelum Spark mengolahnya |
| Integrasi dan demo | Gambar 18–23 | Eksekusi ulang, pengujian dan tampilan dashboard |

## Mengapa ukuran kedua CSV berbeda?

Eksekusi yang direkam mencakup **48.456.947 baris mentah** dari 1 Januari 2025 sampai 19 November 2026. Arsip lengkap berada di penyimpanan bronze. Paket memuat dua ekspor dengan cakupan berbeda.

| Berkas | Cakupan | Baris |
| --- | --- | ---: |
| `../Dataset/raw_dataset.csv` | Sampel mentah 13–19 November 2026 dengan rincian jam, stasiun, pembayaran dan tarif | 348.222 |
| `../Dataset/transformed_dataset.csv` | Satu baris per hari dan kompleks stasiun untuk seluruh riwayat | 292.976 |

Untuk membandingkan keduanya, batasi CSV hasil ke tujuh hari yang sama. Kelompokkan data mentah per tanggal lokal dan `station_complex_id`, lalu bandingkan total `ridership`. Baca `station_complex_id` sebagai teks. Gunakan hasil validasi di notebook untuk melihat pengaruh pembersihan terhadap kolom lain.

## Menjalankan kembali

Gunakan lingkungan uji dengan PostgreSQL, MinIO, akses ke MTA, serta izin dan referensi layanan yang sesuai dengan manifes `k8s/`. Jalankan perintah dari `Source_Code/`. Kosongkan `TUBES_SNAPSHOT_DIR` untuk jalur mingguan. Bagian eksperimen snapshot di awal notebook hanya dipakai dari repositori lengkap.

Jika Kafka dan producer sudah aktif, gunakan keduanya. Hanya pada pemasangan baru, siapkan sumber streaming terlebih dahulu.

```bash
kubectl -n mta-pipeline create configmap streaming-code --from-file=streaming/producer.py
kubectl apply -f k8s/kafka-producer.yaml
```

Jalankan Spark dengan kode transformasi yang juga dipakai notebook.

```bash
kubectl -n mta-pipeline create configmap streaming-elt-code \
  --from-file=streaming/producer.py --from-file=streaming/spark_elt.py \
  --from-file=streaming/gtfs_transform.py
kubectl apply -f k8s/streaming-elt.yaml
kubectl -n mta-pipeline get pods
```

Tunggu log Load dan Transform terisi, lalu buat Job. Untuk uji singkat, atur `ELT_DAY_LIMIT` pada Job sebelum diterapkan.

```bash
kubectl -n mta-pipeline create configmap elt-notebook --from-file=ELT_Pipeline.ipynb
kubectl apply -f k8s/elt-notebook-job.yaml
kubectl -n mta-pipeline logs -f job/elt-notebook
```

Periksa `kubectl -n mta-pipeline exec job/elt-notebook -- cat /work/done`. Setelah `nbconvert exit 0`, salin `/work/ELT_Pipeline_executed.ipynb` dan kedua CSV di `/work/output/` dalam dua jam. Bandingkan tanggal cakupan sebelum mencocokkan hasil baru dengan angka dalam paket.
