# Minggu 11 · Implementasi ELT dengan MinIO dan PostgreSQL

**Kelompok Smile · Big Data TK47G06**

[Notebook beserta hasil](ELT_Pipeline.ipynb) · [Laporan PDF](../docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.pdf) · [Laporan DOCX](../docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.docx) · [Tangkapan layar](screenshots/)

Tugas ini membuktikan bahwa riwayat perjalanan dapat **dimuat terlebih dahulu dan diolah kembali dari penyimpanan**. Contohnya, jika aturan pembersihan berubah, transformasi dapat dijalankan dari salinan sumber yang sudah tersimpan di MinIO.

> Untuk tugas mingguan, buka bagian **Implementasi ELT Pipeline** di notebook. Bagian awal **snapshot Tubes** menjalankan [eksperimen tersendiri dengan ERA5 dan arsip GTFS-RT](../tubes/README.md#menjalankan-notebook-snapshot) yang memakai PostgreSQL untuk raw, staging dan mart.

## Cara memeriksa hasil dengan cepat

1. Lihat [bukti pemuatan ke bronze](screenshots/04_minio_bronze.png) dan [bukti sesudah transformasi](screenshots/09_raw_preserved.png). Pastikan sumber tetap tersedia.
2. Periksa [hasil transformasi](screenshots/06_transform.png), [validasi](screenshots/07_validation.png) dan [penyimpanan PostgreSQL](screenshots/10_postgres_elt.png).
3. Bandingkan dua log streaming pada [tahap Load](screenshots/13_stream_load.png) dan [tahap Transform](screenshots/14_stream_transform.png). Masing-masing proses memiliki catatan kemajuan sendiri.
4. Buka hasil [uji batch](screenshots/20_tests.png), [uji streaming](screenshots/21_stream_tests.png) dan [ringkasan dashboard](screenshots/22_dashboard_ringkasan.png).

![Diagram ELT dari sumber melalui bronze, silver dan gold ke PostgreSQL](diagram/implementasi_elt.png)

## A. Batch · Membuktikan data mentah tetap tersedia

| Tahap | Proses | Bukti di notebook |
| --- | --- | --- |
| Extract | Bandingkan jumlah baris, total penumpang, transfer dan waktu pembaruan harian [MTA](https://data.ny.gov/d/5wq4-mkjj) dengan katalog. Unduh hari baru atau yang direvisi ke area sementara | A.1 memuat informasi sumber dan profil awal |
| Load | Unggah Parquet harian ke MinIO. Bandingkan MD5 dengan ETag objek, catat versinya di `elt.raw_ridership_file` lalu baca ulang dari MinIO | A.2 memeriksa kesamaan berkas lokal, objek, dan katalog |
| Transform | Setelah area sementara dibersihkan, DuckDB membaca versi aktif dari bronze, memeriksa kualitas, membersihkan, mengagregasi dan menyimpan hasil | A.3 memperlihatkan pemeriksaan sebelum dan sesudah transformasi |
| Integrasi | `run_elt()` menyatukan tahapan dan memeriksa perubahan pada pemanggilan berikutnya | A.4–A.5 memuat log dan pengujian |

### Fungsi setiap lapisan penyimpanan

| Lapisan | Isi | Jika MTA merevisi satu hari |
| --- | --- | --- |
| Bronze | Objek sumber per tanggal dan waktu ekstraksi, dengan 12 kolom asli | Tulis versi baru. Katalog menunjuk satu versi aktif untuk hari itu |
| Silver | Baris yang telah dibersihkan dan diberi penanda kualitas | Olah ulang data bulan yang terdampak dari bronze |
| Gold | Dimensi dan fakta untuk analisis | Perbarui ringkasan terkait lalu periksa salinannya di PostgreSQL skema `elt` |

Periksa versi aktif di PostgreSQL. Kueri pertama seharusnya tidak menghasilkan tanggal dengan lebih dari satu versi aktif. Kueri kedua membantu mencocokkan cakupan dengan [bukti awal](screenshots/02_initial_check.png).

```sql
SELECT day, count(*) AS versi_aktif
FROM elt.raw_ridership_file
WHERE is_current
GROUP BY day
HAVING count(*) > 1;

SELECT min(day) AS awal, max(day) AS akhir, count(*) AS hari, sum(rows) AS baris
FROM elt.raw_ridership_file
WHERE is_current;
```

### Mengapa jumlah baris kedua CSV berbeda?

| Data saat pengumpulan | Periode | Baris |
| --- | --- | ---: |
| Riwayat lengkap yang dibaca dari sumber | 1 Januari 2025–19 November 2026, 688 hari | 48.456.947 |
| `raw_dataset.csv` | Tujuh hari terakhir, 13–19 November 2026 | 348.222 |
| `transformed_dataset.csv` | Agregat harian per kompleks untuk seluruh riwayat | 292.976 |

Sampel mentah mempertahankan rincian jam dan tarif. Untuk memeriksanya terhadap hasil bersih, ambil periode tujuh hari yang sama dari hasil harian, kelompokkan data mentah per hari dan kompleks stasiun, lalu bandingkan volume. Ekspor mentah dibatasi agar paket dapat diunggah.

## B. Streaming · Dua proses Spark yang bisa dipantau terpisah

[Producer](streaming/producer.py) mengirim pembaruan [GTFS-RT](https://api.mta.info/) ke Kafka. [Spark ELT](streaming/spark_elt.py) memakai dua kueri Structured Streaming.

- `gtfs-raw-load` menulis payload asli, nama feed, waktu, partisi dan offset Kafka ke bronze. Jadwal statis juga disimpan untuk pencocokan perjalanan.
- `gtfs-transform` membaca bronze, menerapkan [aturan transformasi](streaming/gtfs_transform.py), menulis rincian ke silver dan memperbarui agregat keterlambatan di PostgreSQL.

```sql
SELECT 'load' AS tahap, max(batch_id) AS batch_terakhir, max(offset_to) AS posisi
FROM elt.gtfs_raw_load_batch
UNION ALL
SELECT 'transform', max(batch_id), max(offset_to)
FROM elt.gtfs_transform_batch;
```

Ambil dua hasil pada waktu berbeda. ID batch independen sehingga nilainya bisa berbeda. Jika posisi Load terus naik dan Transform tetap, periksa [log Spark](screenshots/17_spark_logs.png), objek bronze dan checkpoint Transform. Retensi streaming terbatas. Nilai bawaan skrip adalah dua hari untuk raw dan empat belas hari untuk silver.

## Menjalankan ulang tugas

Gunakan klaster uji yang menyediakan PostgreSQL, MinIO, volume checkpoint dan akses ke MTA. Cocokkan konfigurasi dan izin layanan dengan [manifes Job](k8s/elt-notebook-job.yaml). Kode notebook juga tersedia dalam [format Jupytext](ELT_Pipeline.py).

### 1. Siapkan streaming

Mulai dari akar repositori dan jalankan `cd tugas_minggu11`. Gunakan Kafka dan producer yang sama dengan [Minggu 10](../tugas_minggu10/README.md) bila sudah tersedia. Untuk klaster baru saja, siapkan keduanya melalui [manifes Kafka](k8s/kafka-producer.yaml).

```bash
kubectl -n mta-pipeline create configmap streaming-code --from-file=streaming/producer.py
kubectl apply -f k8s/kafka-producer.yaml
```

Untuk instalasi awal [Spark ELT](k8s/streaming-elt.yaml), sediakan ConfigMap yang juga dibaca notebook. Bila deployment sudah dikelola [Woodpecker](../ci/README.md), periksa dulu ketersediaan ConfigMap notebook dan gunakan proses Spark yang aktif.

```bash
kubectl -n mta-pipeline create configmap streaming-elt-code \
  --from-file=streaming/producer.py --from-file=streaming/spark_elt.py \
  --from-file=streaming/gtfs_transform.py
kubectl apply -f k8s/streaming-elt.yaml
kubectl -n mta-pipeline get pods
```

### 2. Jalankan notebook dan ambil hasilnya

Tunggu hingga kedua log streaming terisi. Gunakan `ELT_DAY_LIMIT` pada container Job untuk uji terbatas dan biarkan `TUBES_SNAPSHOT_DIR` kosong. Pastikan tidak ada Job lama bernama sama yang masih berjalan.

```bash
kubectl -n mta-pipeline create configmap elt-notebook --from-file=ELT_Pipeline.ipynb
kubectl apply -f k8s/elt-notebook-job.yaml
kubectl -n mta-pipeline logs -f job/elt-notebook
```

Di terminal kedua, dari `tugas_minggu11/`, jalankan `kubectl -n mta-pipeline exec job/elt-notebook -- cat /work/done`. Setelah `nbconvert exit 0`, salin notebook dan kedua CSV. Pod menunggu dua jam setelah eksekusi.

```bash
mkdir -p build/out/data
pod=$(kubectl -n mta-pipeline get pods -l job-name=elt-notebook -o jsonpath='{.items[0].metadata.name}')
kubectl -n mta-pipeline cp "$pod:/work/ELT_Pipeline_executed.ipynb" build/out/ELT_Pipeline_executed.ipynb
kubectl -n mta-pipeline cp "$pod:/work/output/raw_dataset.csv" build/out/data/raw_dataset.csv
kubectl -n mta-pipeline cp "$pod:/work/output/transformed_dataset.csv" build/out/data/transformed_dataset.csv
```

## Membuat laporan dan paket pengumpulan

Gunakan notebook yang sudah ditinjau di `ELT_Pipeline.ipynb`. Pastikan tangkapan layar dan CSV berasal dari eksekusi yang sama. Mulai dari `tugas_minggu11/` dengan uv, Node.js dan LibreOffice. Skrip paket membatasi ZIP hingga kurang dari 10.000.000 byte. Tangkapan layar dan PDF dibuat ringkas sementara kedua CSV dipertahankan.

```bash
cd build
mkdir -p out/compact
uv run --no-project --with pandas --with lxml python report/extract_results.py ../ELT_Pipeline.ipynb out/results11.json
npm ci --prefix report
uv run --no-project --with pillow python package/compact.py ../screenshots out/compact/screenshots
uv run --no-project --with pypdf python report/make11.py ../.. out/results11.json out/compact/screenshots out/compact
uv run --no-project --with pypdf --with pillow python package/compact_pdf.py \
  out/compact/Dokumentasi_ELT.pdf out/compact/Dokumentasi_ELT_small.pdf
sh package/package.sh out/data out/compact/Dokumentasi_ELT_small.pdf out/compact/screenshots
unzip -tq ../dist/Tugas_Minggu11_Smile.zip
```

Periksa [panduan pembaca paket](build/package/README_Source_Code.md) yang akan disalin ke `Source_Code/README.md`. Untuk laporan resolusi penuh, gunakan `uv run --no-project --with pypdf python report/make11.py ../.. out/results11.json ../screenshots out` dari `build/`.

<details>
<summary>Memperbarui diagram dan tangkapan layar</summary>

Jalankan setelah ekstraksi hasil dan sebelum membuat paket. Perintah dari folder `build/` berikut memperbarui berkas gambar. Siapkan Chrome untuk Playwright.

```bash
uvx --from jupyter-core --with nbconvert --with jupyterlab-pygments jupyter nbconvert \
  --to html ../ELT_Pipeline.ipynb --output-dir out
uv run --no-project --with playwright --with pillow python shots/nb_shots.py out/ELT_Pipeline.html
python3 ../diagram/make_diagram.py out/diagram_numbers.json
cp ../diagram/implementasi_elt.png ../screenshots/00_diagram_implementasi.png
```

Gunakan [skrip terminal](build/shots/term_shots.py) dengan argumen `job` untuk gambar 19 selama Job aktif. Gambar 04, 10, 11, 16 dan 17 memakai [pod bantu](build/shots/elt-tools.yaml) yang dapat dihapus setelah selesai. Untuk gambar 22–23, siapkan akses lokal ke Streamlit lalu gunakan [skrip dashboard](build/shots/dashboard_shots.py).

</details>

[Bandingkan dengan ETL Minggu 10](../tugas_minggu10/README.md) · [Lihat perbandingan kinerja dengan input identik](../tubes/benchmark/README.md)
