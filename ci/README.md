# CI dan rilis · Dari pull request ke server

[Aturan branch](https://github.com/fxrdhan/mta-subway-bigdata/rules) · [GitHub Actions](https://github.com/fxrdhan/mta-subway-bigdata/actions/workflows/deploy.yml) · [Pemeriksaan Woodpecker](../.woodpecker/check.yaml) · [Validasi rilis](../.woodpecker/deploy.yaml)

Ada dua kegiatan terpisah. **Pull request (PR)** menguji perubahan sebelum masuk ke `main`. **Run workflow** menerbitkan satu komponen dari commit terbaru yang sudah lolos pemeriksaan. Menggabungkan dokumentasi tidak memulai deployment produksi.

## Mengirim perubahan

1. Buat branch dari `main` terbaru dan kerjakan satu perubahan yang jelas.
2. Buka PR ke `main`. Jelaskan dampaknya, cara menguji dan berkas yang berubah.
3. Tunggu status wajib `ci/woodpecker/pr/check`. Perbarui branch jika tertinggal dari `main`.
4. Minta review pemilik yang ditentukan oleh [CODEOWNERS](../.github/CODEOWNERS). Perubahan baru setelah approval dapat membatalkan persetujuan sebelumnya.
5. Setelah merge, periksa `ci/woodpecker/push/check` pada commit baru. Jika perlu merilis aplikasi, lanjutkan ke GitHub Actions.

Aturan `main` mengharuskan PR dan CI lulus. Pemilik dapat menggabungkan PR sendiri melalui pengecualian khusus review. Kewajiban CI tetap berlaku. Push langsung dan force push ke `main` diblokir.

### Pemeriksaan mana yang berjalan?

| Perubahan atau pemicu | Pemeriksaan Woodpecker |
| --- | --- |
| PR atau push ke `main` hanya berisi `README.md` atau `README_Source_Code.md` di folder pengumpulan | `check-readmes` saja setelah checkout |
| Ada berkas lain, termasuk satu perubahan kode di antara banyak README | Cek README, kompilasi Python, unit test, pemeriksaan paket dan shell, PostgreSQL sementara serta render konfigurasi Superset |
| Daftar perubahan kosong, eksekusi manual atau event deployment | Pemeriksaan lengkap |
| Deployment Batch atau Training dalam mode `verify` maupun `deploy` | Tambahan [uji integrasi kedua job](test-jobs.sh) |
| Deployment produksi dengan mode `deploy` | Setelah pemeriksaan lulus, [validasi target, commit dan berkas](check-release.sh) |

[Validator dokumentasi](check_readmes.py) memeriksa satu judul utama, penutup blok kode, tautan lokal, tujuan subjudul Markdown dan sintaks blok `bash` serta `sh`. Ia tidak menjalankan isi contoh dan tidak menghubungi situs eksternal. Perubahan panduan benchmark beserta generator Python otomatis memakai jalur lengkap.

### Uji dari komputer pengembang

Jalankan dari akar repositori dengan Python 3.13. Perintah pertama cukup untuk perubahan README. Dua perintah berikutnya memeriksa kode dan SQL menggunakan database sementara dalam Docker.

```bash
python3 -B ci/check_readmes.py
python3 -B -m unittest ci.test_dashboard_release ci.test_releases ci.test_scheduled
docker run --rm --network none -v "$PWD:/repo:ro" -w /repo postgres:16.14 bash ci/test-mart.sh
```

Cari `0 problems`, `OK` dan `MTA and ERA5 mart checks passed`. Uji SQL memakai input sintetis. Untuk membandingkan jutaan baris asli, ikuti [verifikasi Tubes](../tubes/README.md#verifikasi).

## Merilis satu komponen

Buka [Deploy MTA via Woodpecker](https://github.com/fxrdhan/mta-subway-bigdata/actions/workflows/deploy.yml), pilih **Run workflow**, gunakan branch **main**, lalu pilih target dan mode.

| Target | Cakupan perubahan | Kapan terlihat |
| --- | --- | --- |
| `Superset` | [Dataset, grafik, filter dan tata letak](../tubes/superset/provision_dashboard.py) | Setelah Superset menyinkronkan definisi dan lolos pemeriksaan kesehatan |
| `Streamlit` | [Aplikasi, komponen grafik dan peta](../pipeline/app/) | Setelah proses aplikasi membaca paket baru |
| `Streaming` | [Producer](../tugas_minggu10/streaming/producer.py), [Spark ETL](../tugas_minggu10/streaming/spark_etl.py) serta [Spark ELT](../tugas_minggu11/streaming/spark_elt.py) beserta aturan transformasi | Proses yang kodenya berubah dimulai ulang secara terkendali |
| `Batch` | [Pengambilan dan pengolahan data harian](../pipeline/src/mta_pipeline/__main__.py) | Eksekusi `mta-batch-elt` berikutnya, setiap hari pukul 08.00 WIB |
| `Training` | [Model penumpang, klaster dan ambang kepadatan](../pipeline/src/mta_pipeline/train.py) | Eksekusi `mta-train` berikutnya, Senin pukul 10.00 WIB |

- **verify** adalah pilihan awal. Gunakan untuk menguji target tanpa memperbarui kode produksi.
- **deploy** menjalankan pemeriksaan dan mengantrekan rilis ke server. Jalankan satu kali per target. Jika modul bersama atau `schema.sql` berubah, periksa [daftar berkas per target](release-files.json) dan kompatibilitas versi sebelum merilis Batch serta Training.

[Workflow Actions](../.github/workflows/deploy.yml) memeriksa SHA terbaru, mencatat checksum paket pada GitHub Deployment dan menunggu hasil Woodpecker. Server memeriksa rilis secara berkala setiap 150 detik. Tunggu penerapan sebelum menambahkan commit baru ke `main` karena server memeriksa ulang SHA terbaru.

## Memastikan hasil rilis

Status sukses Actions mengonfirmasi permintaan rilis sudah lolos pemeriksaan. Konfirmasi penerapan dilakukan terpisah. Cocokkan **ID deployment** dan **SHA commit** dari run dengan bukti di bawah. Gunakan komputer dengan akses Kubernetes ke namespace proyek.

### Streamlit dan Streaming

[Penerbit](releases.py) memverifikasi SHA-256 dan menyimpan paket pada volume bersama. [Pengelola proses](launch.py) memeriksa versi tiap 10 detik dan mempertahankan proses yang berkasnya identik. Saat kode Spark berubah, proses sebelumnya berhenti sebelum penggantinya mulai. Checkpoint tetap dipakai.

Isi `STREAMLIT_SHA` dan `STREAMING_SHA` dengan SHA lengkap dari masing-masing rilis. Jalankan pemeriksaan untuk target yang relevan.

```bash
kubectl -n mta-pipeline logs deployment/mta-release-sync --tail=20
python3 ci/verify-runtime.py streamlit "$STREAMLIT_SHA"
python3 ci/verify-runtime.py streaming "$STREAMING_SHA"
```

Cari `Published` pada log penerbit. [Pemeriksa runtime](verify-runtime.py) membandingkan berkas proses dengan paket yang disetujui. Untuk Streamlit, periksa kesehatan aplikasi. Untuk Streaming, tunggu batch dan offset Kafka maju pada ETL, ELT Load dan ELT Transform.

### Batch dan Training

[Persiapan Job](stage.py) memverifikasi paket dan menyalin satu versi ke direktori kerja. Rilis baru saat Job berjalan berlaku untuk eksekusi berikutnya. Jika paket rusak atau hilang, proses berhenti sebelum mengolah data.

```bash
python3 ci/verify-jobs.py
python3 ci/verify-jobs.py --run
```

Tanpa `--run`, perintah memvalidasi manifest dengan dry-run. Dengan `--run`, [pemeriksa](verify-jobs.py) memakai aturan penempatan dua CronJob terpasang. Jika `nodeSelector` atau `tolerations` berbeda, proses berhenti sebelum membuat Job. Uji memakai 35 hari data sintetis, lake lokal dan PostgreSQL sementara melalui soket Unix. Cari dua baris `Staged`, `PASS batch` dan `PASS training`. Job dijadwalkan dibersihkan 15 menit setelah selesai.

Untuk eksekusi produksi, periksa log `stage-release` dan status container utama, lalu [periksa tanggal data dan model aktif](../pipeline/README.md#memeriksa-kesegaran-data). Merilis kode tidak memulai training produksi saat itu juga.

### Superset

[Sinkronisasi Superset](../tubes/superset/k8s/sync_dashboard.py) memeriksa run, status deployment dan checksum sebelum memublikasikan definisi dashboard. Versi terakhir yang berhasil disimpan agar dapat dipulihkan saat proses dimulai ulang.

```bash
kubectl -n mta-pipeline get deployment mta-superset
kubectl -n mta-pipeline logs deployment/mta-superset -c superset --tail=100 \
  | rg 'Superset dashboard applied|Dashboard sync will retry'
```

Cocokkan ID dan SHA, lalu [uji ketiga filter](../tubes/superset/README.md#hasil-uji). Pemutakhiran mart, koneksi dan konfigurasi server dilakukan oleh operator secara terpisah.

## Jika hasil belum terlihat

| Gejala | Langkah berikutnya |
| --- | --- |
| PR belum bisa di-merge | Periksa status wajib, approval pemilik dan apakah branch sudah mengikuti `main` |
| Actions mengatakan ada commit lebih baru | Periksa commit terbaru dan jalankan ulang pada `main` |
| Actions sukses, log penerbit belum berubah | Tunggu siklus berikutnya dan periksa akses GitHub. Pembatasan permintaan API dapat menunda sinkronisasi |
| Rilis aktif, dashboard menampilkan data lama | Periksa tanggal mart, penyegaran view, sumber dan jadwal [pipeline](../pipeline/README.md) |
| Perlu mengembalikan versi | Pulihkan berkas target lewat PR baru, jalankan pemeriksaan dan rilis ulang. Pastikan format checkpoint dan skema kompatibel |

<details>
<summary>Pemasangan awal dan perubahan konfigurasi oleh operator</summary>

Gunakan konteks Kubernetes yang sudah diverifikasi. Woodpecker menguji rilis tanpa akses langsung ke klaster. Server perlu akses HTTPS ke API dan berkas publik GitHub. Tinjau seluruh kode rilis karena proses produksi memakai hak layanan yang sudah ada.

1. Jalankan `python3 ci/install-runtime.py cache` untuk validasi. Gunakan `--apply` setelah memastikan kelas penyimpanan mendukung ReadWriteMany.
2. Terbitkan paket pertama dan tunggu `Published`. Gunakan `python3 ci/install-runtime.py ROLE` untuk memeriksa rencana setiap peran. Tambahkan `--apply` untuk menerapkan.
3. Untuk layanan aktif, pasang `streamlit`, `producer`, `etl` dan `elt` satu per satu. Periksa kesiapan dan pergerakan offset setiap selesai satu langkah. Pemasangan dapat mengganti pod.
4. Untuk CronJob, tunggu kedua paket tersedia dan Job aktif selesai. Pasang `batch` dan `training` lalu jalankan uji terisolasi di atas.
5. Untuk Superset, ikuti [pemasangan server](../tubes/superset/README.md#pengoperasian-server). Perubahan komponen sinkronisasi dapat ditinjau dengan `bash ci/release-superset.sh dry-run` dan diterapkan menggunakan `bash ci/release-superset.sh deploy`. Pod dapat dimulai ulang.

Perubahan dependensi, image, migrasi database dan manifes memerlukan peninjauan operator. Periksa pemasangan pengelola proses jika manifes lama pernah diterapkan kembali.

</details>
