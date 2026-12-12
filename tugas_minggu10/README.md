# Minggu 10 · Implementasi ETL penumpang dan perjalanan kereta

**Kelompok Smile · Big Data TK47G06**

[Notebook beserta hasil](ETL_Pipeline.ipynb) · [Laporan PDF](../docs/TugasMinggu10_BIG-DATA_TK47G06_101032330094-101032300131.pdf) · [Laporan DOCX](../docs/TugasMinggu10_BIG-DATA_TK47G06_101032330094-101032300131.docx) · [Tangkapan layar](screenshots/)

Bagaimana memastikan data yang sampai ke PostgreSQL sudah bersih dan totalnya sesuai dengan hasil pengolahan? Minggu 10 menerapkan rancangan **Extract → Transform → Load** dari [Minggu 9](../docs/diagrams/pipeline_etl_elt/README.md). Ada dua jalur. Batch mengolah riwayat jumlah penumpang. Streaming menghitung keterlambatan dari pembaruan perjalanan kereta.

> Untuk menilai tugas mingguan, buka bagian **Implementasi ETL Pipeline** di notebook dan mulai dari Bagian A. Blok **snapshot Tubes** di awal hanya dipakai dalam [eksperimen MTA, ERA5 dan arsip GTFS-RT](../tubes/README.md#menjalankan-notebook-snapshot).

## Hasil eksekusi yang dikumpulkan

| Pengukuran | Hasil |
| --- | --- |
| Periode batch | 1 Januari 2025–5 November 2026, 674 hari |
| Data sumber | 47.760.351 baris × 12 kolom |
| Ekspor harian per kompleks stasiun | 286.986 baris × 7 kolom |
| Tujuan batch | Tiga tabel fakta dan dua dimensi di skema `etl` |
| Tujuan streaming | Agregat di PostgreSQL dan dokumen kedatangan serta peringatan di MongoDB |

Angka tersebut berasal dari keluaran notebook yang disimpan. MTA dapat merevisi data lama. Eksekusi baru dapat menghasilkan tanggal akhir dan jumlah baris berbeda.

![Diagram implementasi ETL untuk riwayat penumpang dan pembaruan GTFS-RT](diagram/implementasi_etl.png)

## A. Batch · Dari riwayat per jam ke ringkasan stasiun

| Tahap | Apa yang dilakukan | Bukti |
| --- | --- | --- |
| Extract | Baca [MTA Subway Hourly Ridership](https://data.ny.gov/d/5wq4-mkjj) melalui SODA. Periksa perubahan harian, ambil data bulan yang terdampak, lalu simpan Parquet per hari di area kerja | [Unduh](screenshots/01_extract.png) dan [pemeriksaan awal](screenshots/02_initial_check.png) |
| Transform | DuckDB menjalankan 12 aturan kualitas, memperbaiki nilai yang salah, menambahkan penanda waktu dan menyusun agregat | [Inspeksi](screenshots/03_inspection.png) dan [sebelum–sesudah](screenshots/04_comparison.png) |
| Load | Ganti data bulan terkait dalam satu transaksi dan perbarui dimensi berdasarkan kunci | [Pemuatan](screenshots/05_load.png) dan [pembacaan ulang](screenshots/06_consistency.png) |
| Integrasi | `run_etl()` memeriksa perubahan dan menjalankan tahap yang diperlukan | [Eksekusi ulang](screenshots/07_pipeline_run.png) dan [pengujian](screenshots/08_tests.png) |

Contoh keputusan pembersihan adalah mengubah transfer negatif menjadi nol, menyesuaikan moda dengan moda dominan kompleks stasiun, dan mempertahankan baris pada transisi waktu musim panas dengan tanda `is_dst_transition`. Jumlah penumpang pada baris tersebut tetap dapat dihitung.

### Tabel yang diperiksa

| Tabel dalam skema `etl` | Satu baris mewakili |
| --- | --- |
| `fact_ridership_hourly` | Jam dan metode pembayaran |
| `fact_ridership_daily_station` | Tanggal dan kompleks stasiun |
| `fact_ridership_daily_fare_class` | Tanggal dan kelas tarif |
| `dim_station` dan `dim_date` | Identitas kompleks dan informasi kalender |

`transformed_dataset.csv` berasal dari fakta harian yang digabung dengan nama stasiun dan wilayah. Satu baris menggabungkan sejumlah jam dan kategori tarif. Karena itu, ukur konsistensi dengan membandingkan total penumpang pada cakupan yang sama. Menjumlahkan ketiga tabel fakta sekaligus akan menghitung volume yang sama beberapa kali.

```sql
SELECT day, count(*) AS kompleks, sum(ridership) AS penumpang,
       sum(transfers) AS transfer, sum(omny_ridership) AS omny
FROM etl.fact_ridership_daily_station
GROUP BY day
ORDER BY day DESC
LIMIT 7;
```

## B. Streaming · Dari pesan kereta ke keterlambatan

1. [Producer](streaming/producer.py) mengambil delapan feed [GTFS-Realtime MTA](https://api.mta.info/) setiap 30 detik dan mengirimkannya ke topik Kafka `mta-gtfs-stream`.
2. [Spark ETL](streaming/spark_etl.py) membaca sekumpulan pesan, mendekode data dan mencocokkan perjalanan dengan jadwal statis. Selisih terhadap jadwal dihitung untuk observasi yang dapat dicocokkan.
3. PostgreSQL menyimpan ringkasan `etl.gtfs_delay_minute` dan `etl.gtfs_delay_hourly`. MongoDB menyimpan detail `mta.arrivals` dan `mta.alerts`. Kunci dokumen dan catatan `batch_id` membantu mencegah penggandaan saat proses diulang.

Periksa [hasil transformasi](screenshots/12_stream_transform.png), [konsistensi](screenshots/13_stream_consistency.png), [MongoDB](screenshots/14_mongodb.png) dan [pengujian streaming](screenshots/16_stream_tests.png). Jalankan kueri berikut dua kali pada interval berbeda. Jika pesan baru masuk, `offset_to` seharusnya bertambah.

```sql
SELECT batch_id, processed_at, messages, offset_from, offset_to
FROM etl.gtfs_stream_batch
ORDER BY batch_id DESC
LIMIT 5;
```

## Menjalankan ulang tugas

Gunakan lingkungan uji. Notebook menulis ke skema `etl` dan membutuhkan koneksi layanan yang dijelaskan di [manifes Job](k8s/etl-notebook-job.yaml). Untuk membaca bukti yang sudah dikumpulkan cukup buka notebook. Versi [Python format Jupytext](ETL_Pipeline.py) memudahkan peninjauan kode dan [pegangan alur](pegangan/ALUR_PIPELINE.md) menjelaskan keputusan setiap tahap.

### 1. Siapkan sumber dan layanan

Dari akar repositori, pindah ke folder tugas. Siapkan namespace, PostgreSQL, volume, akses keluar ke MTA dan referensi konfigurasi sesuai manifes. Perintah berikut untuk pemasangan baru pada klaster uji. Bila streaming sudah dikelola [Woodpecker](../ci/README.md), gunakan layanan yang tersedia dan periksa ConfigMap yang dibaca notebook sebelum membuat Job.

```bash
cd tugas_minggu10
kubectl -n mta-pipeline create configmap streaming-code \
  --from-file=streaming/producer.py --from-file=streaming/spark_etl.py
kubectl apply -f k8s/streaming.yaml
kubectl -n mta-pipeline get pods
```

[Manifes streaming](k8s/streaming.yaml) mendefinisikan Kafka, MongoDB, producer dan Spark. Tunggu sampai data tertulis sebelum menjalankan Bagian B. Untuk pengujian terbatas, tambahkan `ETL_DAY_LIMIT` pada lingkungan container Job. Batas ini memengaruhi cakupan hasil.

### 2. Eksekusi notebook dan simpan hasil

Biarkan `TUBES_SNAPSHOT_DIR` kosong pada Job. Pastikan tidak ada Job lama bernama sama yang masih aktif.

```bash
kubectl -n mta-pipeline create configmap etl-notebook --from-file=ETL_Pipeline.ipynb
kubectl apply -f k8s/etl-notebook-job.yaml
kubectl -n mta-pipeline logs -f job/etl-notebook
```

Pod tetap hidup dua jam setelah `nbconvert` selesai agar berkas bisa disalin. Di terminal kedua, dari `tugas_minggu10/`, periksa penanda dan lanjutkan hanya bila tertulis `nbconvert exit 0`.

```bash
kubectl -n mta-pipeline exec job/etl-notebook -- cat /work/done
```

```bash
mkdir -p build/out/data
pod=$(kubectl -n mta-pipeline get pods -l job-name=etl-notebook -o jsonpath='{.items[0].metadata.name}')
kubectl -n mta-pipeline cp "$pod:/work/ETL_Pipeline_executed.ipynb" build/out/ETL_Pipeline_executed.ipynb
kubectl -n mta-pipeline cp "$pod:/work/output/transformed_dataset.csv" build/out/data/transformed_dataset.csv
```

## Menyiapkan paket pengumpulan

Dari `tugas_minggu10/`, tinjau notebook hasil sebelum memilihnya sebagai `ETL_Pipeline.ipynb` yang akan disertakan. Skrip mengambil notebook di folder tugas, PDF di `docs/`, tangkapan layar, kode, manifes, [panduan paket](build/package/README_Source_Code.md) dan CSV yang diberikan. Pastikan periodenya sama.

```bash
sh build/package/package.sh build/out/data/transformed_dataset.csv
unzip -tq dist/Tugas_Minggu10_Smile.zip
```

<details>
<summary>Membuat ulang bukti dan laporan dari notebook yang sudah dieksekusi</summary>

Jalankan dari `tugas_minggu10/`. Siapkan uv, Node.js, Chrome dan LibreOffice. Folder `build/out/` menyimpan hasil antara. Skrip tangkapan layar dapat memperbarui gambar di `screenshots/`.

```bash
cd build
mkdir -p out
uvx --from jupyter-core --with nbconvert --with jupyterlab-pygments jupyter nbconvert \
  --to html ../ETL_Pipeline.ipynb --output-dir out
uv run --no-project --with playwright --with pillow python shots/nb_shots.py out/ETL_Pipeline.html
uv run --no-project --with pandas --with lxml python report/extract_results.py ../ETL_Pipeline.ipynb out/results10.json
npm ci --prefix report
uv run --no-project --with pypdf python report/make10.py ../.. out/results10.json ../screenshots out
```

Untuk bukti 09, jalankan `python shots/term_shots.py job` dengan Playwright dan Pillow ketika Job aktif. Untuk bukti 10, 11, 14 dan 15, gunakan [pod pembaca](build/shots/etl-psql.yaml) dan [skrip terminal](build/shots/term_shots.py) tanpa argumen, lalu hapus pod bantu yang dibuat. Salin [diagram](diagram/implementasi_etl.png) ke `screenshots/00_diagram_implementasi.png` jika diperbarui. Untuk memakai PDF hasil baru, berikan `build/out/Dokumentasi_ETL.pdf` sebagai argumen kedua skrip paket dari folder tugas.

</details>

[Berikutnya · Minggu 11, memuat data mentah sebelum transformasi](../tugas_minggu11/README.md)
