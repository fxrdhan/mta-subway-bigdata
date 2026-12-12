# Rilis dashboard Superset

Di GitHub, buka **Actions → Deploy Superset via Woodpecker → Run workflow**.
Pilih branch `main`, lalu pilih mode.

| Mode | Hasil |
| --- | --- |
| `verify` (bawaan) | Menguji kode dan mart dalam PostgreSQL sementara serta merender konfigurasi tanpa mengubah produksi. |
| `deploy` | Menjalankan pemeriksaan yang sama dan mengantrekan rilis dashboard dari commit yang diuji. |

Push dan pull request ke `main` menjalankan pemeriksaan otomatis. Rilis produksi memerlukan
**Run workflow** dengan mode `deploy`. Tunggu sampai rilis diterapkan sebelum memperbarui
`main` lagi. Jika ada commit baru, jalankan workflow lagi pada versi terbaru.

## Jalur rilis

1. [GitHub Actions](../.github/workflows/deploy.yml) memeriksa status Woodpecker untuk SHA
   terbaru di `main`. Actions mencatat SHA, identitas run, percobaan, dan checksum SHA-256
   file dashboard pada GitHub Deployment.
2. Webhook GitHub memicu [pemeriksaan](../.woodpecker/check.yaml) dan, untuk produksi,
   [validasi rilis](../.woodpecker/deploy.yaml). Actions menunggu hasil dari Woodpecker.
3. [Proses sinkronisasi](../tubes/superset/k8s/sync_dashboard.py) di pod Superset mengecek
   rilis setiap 150 detik. Proses ini memeriksa run, branch, SHA, status deployment,
   dan checksum [file dashboard](../tubes/superset/provision_dashboard.py) sebelum
   menerapkannya. Versi terakhir yang berhasil disimpan di volume Superset agar dapat
   dipakai saat pod dimulai ulang, termasuk ketika GitHub tidak tersedia.

Status hijau di Actions membuktikan validasi dan pengiriman permintaan rilis.
Untuk memastikan server sudah menerapkannya, cocokkan ID deployment dan SHA pada ringkasan
Actions dengan log `Superset dashboard applied` di pod. Jika ada gangguan koneksi atau
batas permintaan GitHub, proses akan mencoba lagi. GitHub tidak menerima konfirmasi balik dari pod.

## Pemeriksaan operator

Jalankan dari komputer yang sudah memiliki akses Kubernetes ke namespace proyek.

```bash
kubectl -n mta-pipeline logs deployment/mta-superset -c superset | rg 'Superset dashboard applied|Dashboard sync will retry'
kubectl -n mta-pipeline exec deployment/mta-superset -c superset -- python -c 'import json,pathlib; r=json.loads(pathlib.Path("/state/superset/dashboard-release.json").read_text()); print(r["deployment"],r["sha"],r["sha256"])'
kubectl -n mta-pipeline get deployment mta-superset
```

Buka dashboard melalui Cloudflare Access, lalu uji filter dan chart cuaca.
Untuk mengembalikan dashboard, buat commit di `main` yang memulihkan file dashboard
ke versi yang diinginkan, tunggu pemeriksaan berhasil, lalu pilih `deploy`.

## Batas akses

- Rilis ini memperbarui definisi dataset, chart, filter, dan susunan dashboard. Data mart,
  snapshot, PostgreSQL, konfigurasi server, dan Streamlit berada di luar rilis rutin.
- Hanya izinkan pengelola tepercaya mengubah `main` dan menjalankan rilis. File Python
  yang disetujui dijalankan dengan hak proses Superset. Tinjau juga perubahan pada workflow.
- GitHub Actions memakai token bawaan dengan izin terbatas. Woodpecker tidak memerlukan
  kubeconfig. Akses baca HTTPS dari pod ke API dan file publik GitHub diperlukan.
- Perubahan pada proses sinkronisasi atau konfigurasi server memerlukan pembaruan
  terpisah oleh operator. Gunakan `bash ci/release-superset.sh dry-run` untuk meninjau
  dan `bash ci/release-superset.sh deploy` untuk memperbarui instalasi yang sudah ada.
  Perubahan konfigurasi ini dapat memulai ulang pod. Pemasangan awal memakai
  [skrip instalasi](../tubes/superset/k8s/deploy.sh).
