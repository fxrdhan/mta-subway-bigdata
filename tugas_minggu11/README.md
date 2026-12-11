# Tugas Minggu 11 — Implementasi ELT Pipeline

Implementasi rancangan ELT Minggu 9 untuk data MTA Subway, dengan dataset, studi kasus, dan *target storage* yang sama
dengan Minggu 10. Semua komponen berjalan di klaster Kubernetes laboratorium (namespace `mta-pipeline`).

| Jalur | Extract | Load (data mentah) | Transform |
|---|---|---|---|
| Batch | SODA API → Parquet per hari di area *landing* | Diunggah apa adanya ke MinIO `s3://mta/elt/bronze/ridership/` (MD5 diperiksa), dicatat di `elt.raw_ridership_file` | DuckDB membaca bronze dari MinIO → `silver` dan `gold` di MinIO → salinan gold di PostgreSQL skema `elt` |
| Streaming | `producer.py`: 8 feed GTFS-RT tiap 30 detik → Kafka | Spark query `gtfs-raw-load`: pesan Kafka apa adanya → `s3://mta/elt/bronze/gtfs-rt/` | Spark query `gtfs-transform` membaca bronze → silver di MinIO, gold di PostgreSQL `elt.gtfs_*` |

Data mentah tidak pernah ditimpa: revisi MTA menjadi berkas bronze baru, dan Transform hanya membaca dari bronze.

## Isi folder

| Berkas | Keterangan |
|---|---|
| `ELT_Pipeline.py` | Sumber *notebook* (format jupytext *percent*) |
| `ELT_Pipeline.ipynb` | *Notebook* beserta hasil eksekusinya di klaster (dibuat dari `ELT_Pipeline.py` dengan jupytext) |
| `screenshots/` | Tangkapan hasil eksekusi, diagram implementasi, dan dashboard |
| `streaming/producer.py` | Extract jalur streaming (Deployment `mta-gtfs-producer`, sama dengan Minggu 10) |
| `streaming/spark_elt.py` | Load dan Transform jalur streaming (Deployment `mta-spark-elt`) |
| `streaming/gtfs_transform.py` | Aturan transformasi GTFS-RT; dipakai Spark dan *notebook* |
| `k8s/kafka-producer.yaml` | Kafka (KRaft) dan *producer* |
| `k8s/streaming-elt.yaml` | Aplikasi Spark ELT dan volume *checkpoint* |
| `k8s/elt-notebook-job.yaml` | Job yang mengeksekusi *notebook* dengan `jupyter nbconvert --execute` |
| `diagram/make_diagram.py` | Diagram implementasi (gaya slide Minggu 9) |
| `build/shots/` | Pembuat tangkapan layar dari *notebook*, dari keluaran perintah di klaster, dan dari dashboard |
| `build/report/` | Pembuat dokumentasi DOCX/PDF (docx-js, daftar isi dua tahap, pemeriksaan tabel terpotong) |
| `build/package/` | Penyusun paket pengumpulan `dist/Tugas_Minggu11_Smile.zip` |

## Menjalankan

Untuk memuat snapshot ridership dan ERA5 dari raw ke staging dan mart langsung di PostgreSQL, jalankan bagian **ELT snapshot Tubes** mengikuti [panduan snapshot bersama](../tubes/README.md#menjalankan-notebook-snapshot).

Secret `mta-minio` (access-key, secret-key) dan `mta-postgres` (username, password) harus sudah ada di namespace.
Kafka dan *producer* sudah berjalan sejak Minggu 10 (`k8s/kafka-producer.yaml`).

```bash
kubectl -n mta-pipeline create configmap streaming-elt-code --from-file=streaming/producer.py --from-file=streaming/spark_elt.py --from-file=streaming/gtfs_transform.py
```

```bash
kubectl apply -f k8s/streaming-elt.yaml
```

```bash
kubectl -n mta-pipeline create configmap elt-notebook --from-file=ELT_Pipeline.ipynb
```

```bash
kubectl apply -f k8s/elt-notebook-job.yaml
```

Job menulis `ELT_Pipeline_executed.ipynb` serta `output/raw_dataset.csv` dan `output/transformed_dataset.csv` di `/work`,
lalu menunggu dua jam agar berkas dapat disalin dengan `kubectl cp`. Variabel `ELT_DAY_LIMIT` membatasi jumlah hari untuk
uji cepat.

Dokumentasi lengkap: `docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.pdf`. Paket pengumpulan dibuat di
`dist/` (tidak di-commit).

## Membangun ulang tangkapan layar, dokumentasi, dan paket

Perintah dijalankan dari folder `tugas_minggu11/build`; hasil antara ditulis ke `build/out/` (tidak di-commit).
Diperlukan `uv`, Node.js, LibreOffice (`soffice`), dan Google Chrome (dipakai Playwright).

Tangkapan layar *notebook* dari `ELT_Pipeline.ipynb` yang sudah dieksekusi:

```bash
uvx --from jupyter-core --with nbconvert --with jupyterlab-pygments jupyter nbconvert --to html ../ELT_Pipeline.ipynb --output-dir out
```

```bash
uv run --no-project --with playwright --with pillow python shots/nb_shots.py out/ELT_Pipeline.html
```

Tangkapan layar klaster: 19 diambil selama Job `elt-notebook` berjalan; 04, 10, 11, 16, dan 17 memerlukan *pod* bantu
`elt-tools`.

```bash
uv run --no-project --with playwright --with pillow python shots/term_shots.py job
```

```bash
kubectl apply -f shots/elt-tools.yaml
```

```bash
uv run --no-project --with playwright --with pillow python shots/term_shots.py
```

```bash
kubectl -n mta-pipeline delete pod elt-tools
```

Dashboard (22, 23) dengan sumber data "Tugas Minggu 11 · ELT", dengan
`kubectl -n mta-pipeline port-forward svc/mta-app 8501:8501` berjalan di terminal lain:

```bash
uv run --no-project --with playwright --with pillow python shots/dashboard_shots.py
```

Diagram implementasi, dengan angka dari hasil eksekusi:

```bash
uv run --no-project --with pandas --with lxml python report/extract_results.py ../ELT_Pipeline.ipynb out/results11.json
```

```bash
python3 ../diagram/make_diagram.py out/diagram_numbers.json && cp ../diagram/implementasi_elt.png ../screenshots/00_diagram_implementasi.png
```

Dokumentasi: `make11.py` menyusun DOCX dua kali (tahap kedua mengisi nomor halaman daftar isi), mengonversinya ke PDF,
dan memeriksa bahwa tidak ada tabel yang terpotong antarhalaman.

```bash
npm ci --prefix report
```

```bash
uv run --no-project --with pypdf python report/make11.py ../.. out/results11.json ../screenshots out
```

```bash
cp out/Dokumentasi_ELT.pdf ../../docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.pdf
```

```bash
cp out/Dokumentasi_ELT.docx ../../docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.docx
```

Paket pengumpulan, dengan kedua CSV yang disalin dari Job (`kubectl cp <pod>:/work/output out/data`). Batas unggah
10 MB, jadi paket memakai tangkapan layar setengah resolusi dengan palet 256 warna dan PDF yang disusun ulang dari
tangkapan layar tersebut. CSV tetap utuh dan dikompresi dengan Zopfli. PDF di `docs/` tetap beresolusi penuh.

```bash
uv run --no-project --with pillow python package/compact.py ../screenshots out/compact/screenshots
```

```bash
uv run --no-project --with pypdf python report/make11.py ../.. out/results11.json out/compact/screenshots out/compact
```

```bash
uv run --no-project --with pypdf --with pillow python package/compact_pdf.py out/compact/Dokumentasi_ELT.pdf out/compact/Dokumentasi_ELT_small.pdf
```

```bash
sh package/package.sh out/data out/compact/Dokumentasi_ELT_small.pdf out/compact/screenshots
```
