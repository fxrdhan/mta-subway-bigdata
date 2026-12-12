# Rilis MTA melalui Woodpecker

Di GitHub, buka **Actions → Deploy MTA via Woodpecker → Run workflow**.
Pilih branch `main`, satu target, lalu mode. Jalankan workflow sekali untuk setiap target yang ingin dirilis.

| Target | Cakupan |
| --- | --- |
| `Superset` | Definisi dashboard, chart, dan filter MTA × ERA5. |
| `Streamlit` | Aplikasi, komponen grafik, dan peta borough di `pipeline/app`. |
| `Streaming` | Satu producer GTFS-RT dari Minggu 10 untuk kedua jalur, Spark ETL Minggu 10, Spark ELT dan transformasi GTFS Minggu 11. |
| `Batch` | ELT harian dari SODA ke lake dan PostgreSQL, termasuk referensi halte GTFS. |
| `Training` | Model penumpang per jam, cluster stasiun, dan ambang jam sibuk. |

| Mode | Hasil |
| --- | --- |
| `verify` (bawaan) | Menguji kode dan mart dalam PostgreSQL sementara serta merender konfigurasi tanpa mengubah produksi. |
| `deploy` | Menjalankan pemeriksaan yang sama dan mengantrekan rilis target dari commit yang diuji. |

Push dan pull request ke `main` menjalankan pemeriksaan otomatis. Rilis produksi memerlukan
**Run workflow** dengan mode `deploy`. Tunggu sampai rilis diterapkan sebelum memperbarui
`main` lagi. Jika ada commit baru, jalankan workflow lagi pada versi terbaru.

## Jalur rilis

1. [GitHub Actions](../.github/workflows/deploy.yml) memeriksa status Woodpecker untuk SHA
   terbaru di `main`. Actions mencatat SHA, identitas run, percobaan, dan checksum SHA-256
   file target pada GitHub Deployment.
2. Webhook GitHub memicu [pemeriksaan](../.woodpecker/check.yaml) dan, untuk produksi,
   [validasi rilis](../.woodpecker/deploy.yaml). Actions menunggu hasil dari Woodpecker.
3. Untuk Streamlit, Streaming, Batch, dan Training, [penerbit rilis](releases.py) memeriksa GitHub setiap
   150 detik. Hanya rilis produksi dari workflow yang berhasil pada revisi terbaru
   yang diterima. Penerbit memeriksa SHA-256 [daftar file](release-files.json), lalu
   mengganti paket secara atomik pada volume terpisah. Semua konsumen hanya dapat
   membaca volume tersebut. Untuk layanan yang terus berjalan, [pengelola proses](launch.py) memeriksa paket setiap
   10 detik dan hanya memulai ulang komponen yang kodenya berubah. Setiap proses
   Spark dihentikan sebelum penggantinya mulai. Volume checkpoint tetap terpasang.
4. Untuk Superset, [Proses sinkronisasi](../tubes/superset/k8s/sync_dashboard.py) di pod mengecek
   rilis setiap 150 detik. Proses ini memeriksa run, branch, SHA, status deployment,
   dan checksum [file dashboard](../tubes/superset/provision_dashboard.py) sebelum
   menerapkannya. Versi terakhir yang berhasil disimpan di volume Superset agar dapat
   dipakai saat pod dimulai ulang, termasuk ketika GitHub tidak tersedia.

Status hijau di Actions membuktikan validasi dan pengiriman permintaan rilis.
Untuk memastikan server sudah menerapkannya, cocokkan ID deployment dan SHA pada ringkasan
Actions dengan log `Published` pada penerbit rilis atau `Superset dashboard applied` untuk Superset. Jika ada gangguan koneksi atau
batas permintaan GitHub, proses akan mencoba lagi. GitHub tidak menerima konfirmasi balik dari pod.

## Batch dan training

Pilih **Batch** atau **Training** dengan mode **deploy** untuk mengganti kode pada
eksekusi terjadwal berikutnya. Deploy tidak menjalankan job produksi saat tombol ditekan.
Setiap target memiliki paket sendiri. Jika modul bersama atau `schema.sql` berubah,
rilis kedua target dan periksa kompatibilitas skema dengan versi yang masih aktif.

| Target | CronJob | Jadwal WIB |
| --- | --- | --- |
| Batch | `mta-batch-elt` | Setiap hari pukul 08.00 |
| Training | `mta-train` | Senin pukul 10.00 dengan riwayat 365 hari |

Saat pod mulai, [stage-release](stage.py) memeriksa checksum dan menyalin satu versi
ke direktori terpisah. Job membaca kode itu hingga selesai, termasuk ketika rilis baru
tiba. Jika paket hilang atau rusak, job berhenti sebelum menjalankan pipeline.
Hanya pengelola tepercaya yang boleh mengubah `main` dan merilis kode. Proses produksi
menggunakan hak akses database dan penyimpanan milik CronJob yang sudah ada.

Untuk kedua mode, Woodpecker menjalankan [uji integrasi](test-jobs.sh) dengan 35 hari
data sintetis, lake lokal, dan PostgreSQL sementara. Uji memeriksa hasil dua kali
pemrosesan input yang sama, training, penyimpanan, pemuatan kembali, dan prediksi.
Nilai metrik dari data uji ini tidak mengukur akurasi produksi.

Operator bisa memeriksa kedua paket terpasang secara bersamaan dengan perintah berikut.

```bash
python3 ci/verify-jobs.py --run
```

Perintah tersebut membuat satu Job sementara dengan konfigurasi staging dan instalasi
dependensi dari kedua CronJob. Job ini mengikuti aturan penempatan kedua CronJob.
Jika `nodeSelector` atau `tolerations` keduanya berbeda, pemeriksaan berhenti sebelum
Job dibuat. Pengujian memakai PostgreSQL lokal melalui soket Unix tanpa
kredensial produksi. Periksa kedua baris `Staged` untuk ID dan SHA, lalu `PASS batch`
dan `PASS training`. Kubernetes membersihkan Job setelah 15 menit. Untuk job terjadwal,
periksa log kontainer `stage-release` dan hasil kontainer utama secara terpisah.
Model aktif hanya diperbarui pada eksekusi training produksi.

## Pemeriksaan operator

Gunakan komputer yang memiliki akses Kubernetes ke namespace proyek. Salin SHA lengkap
dari run masing-masing. Verifikasi streaming juga menggunakan akun baca Streamlit untuk
memastikan batch dan offset Kafka terus bertambah pada ETL, ELT Load, dan ELT Transform.

```bash
python3 ci/verify-runtime.py streamlit "$STREAMLIT_SHA"
python3 ci/verify-runtime.py streaming "$STREAMING_SHA"
kubectl -n mta-pipeline logs deployment/mta-release-sync --tail=20
```

Jika server masih menyiapkan paket atau Spark baru mulai, tunggu hingga proses siap.
Jika sinkronisasi gagal, periksa log penerbit, status workflow, dan apakah `main` sudah
berubah. Untuk rollback, pulihkan file target melalui commit baru, lalu rilis kembali.
Perubahan dependensi, skema database, image, dan konfigurasi Kubernetes memerlukan
peninjauan terpisah. Perubahan format state Spark harus kompatibel dengan checkpoint.

### Pemasangan sekali oleh operator

`python3 ci/install-runtime.py cache` memvalidasi pemasangan dengan dry-run di cluster.
Tambahkan `--apply` untuk memasang penerbit dan volume bersama pada kelas penyimpanan
yang mendukung ReadWriteMany. Setelah kedua rilis pertama tersedia, jalankan
`python3 ci/install-runtime.py ROLE --apply` untuk masing-masing `streamlit`, `producer`,
`etl`, lalu `elt`. Periksa kesiapan setiap layanan dan kemajuan batch sebelum lanjut.
Pemasangan mengganti pod satu kali. Jika manifest lama diterapkan ulang, periksa
kembali pemasangan pengelola proses. Untuk CronJob yang sudah ada, tunggu sampai
kedua paket tersedia, lalu jalankan `python3 ci/install-runtime.py batch --apply` dan
`python3 ci/install-runtime.py training --apply`. Perintah ini hanya memperbarui cara
pod menerima kode. Pemasangan awal dapat memakai manifest di `pipeline/k8s` setelah
penerbit dan kedua rilis tersedia.

### Pemeriksaan Superset

```bash
kubectl -n mta-pipeline logs deployment/mta-superset -c superset | rg 'Superset dashboard applied|Dashboard sync will retry'
kubectl -n mta-pipeline exec deployment/mta-superset -c superset -- python -c 'import json,pathlib; r=json.loads(pathlib.Path("/state/superset/dashboard-release.json").read_text()); print(r["deployment"],r["sha"],r["sha256"])'
kubectl -n mta-pipeline get deployment mta-superset
```

Buka dashboard melalui Cloudflare Access, lalu uji filter dan chart cuaca.
Untuk mengembalikan dashboard, buat commit di `main` yang memulihkan file dashboard
ke versi yang diinginkan, tunggu pemeriksaan berhasil, lalu pilih `deploy`.

## Batas akses Superset

- Rilis ini memperbarui definisi dataset, chart, filter, dan susunan dashboard. Data mart,
  snapshot, PostgreSQL, konfigurasi server, dan Streamlit berada di luar target Superset.
- Hanya izinkan pengelola tepercaya mengubah `main` dan menjalankan rilis. File Python
  yang disetujui dijalankan dengan hak proses Superset. Tinjau juga perubahan pada workflow.
- GitHub Actions memakai token bawaan dengan izin terbatas. Woodpecker tidak memerlukan
  kubeconfig. Akses baca HTTPS dari pod ke API dan file publik GitHub diperlukan.
- Perubahan pada proses sinkronisasi atau konfigurasi server memerlukan pembaruan
  terpisah oleh operator. Gunakan `bash ci/release-superset.sh dry-run` untuk meninjau
  dan `bash ci/release-superset.sh deploy` untuk memperbarui instalasi yang sudah ada.
  Perubahan konfigurasi ini dapat memulai ulang pod. Pemasangan awal memakai
  [skrip instalasi](../tubes/superset/k8s/deploy.sh).
