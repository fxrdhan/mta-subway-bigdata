# Superset · Membaca volume penumpang dan cuaca di New York

[Dashboard daring](https://superset.ismilelab-telu.com/superset/dashboard/mta-nyc-ridership/) · [Ekspor proyek](mta-nyc-superset.zip) · [Bukti visual](evidence/) · [Pipeline Tubes](../README.md)

Dashboard ini membaca **mart ELT PostgreSQL** untuk 1 Januari sampai 28 Februari 2026. Tiga tab menjawab pertanyaan tentang volume harian, perubahan antarbulan, dan perbedaan volume saat hujan. Angka mengacu pada waktu New York. Streaming GTFS-RT ditampilkan terpisah di [Streamlit](../../pipeline/README.md).

## Demo singkat

1. Masuk melalui Cloudflare Access. Di **Ringkasan · Harian**, hapus seluruh filter dan pastikan totalnya 198.535.658 penumpang.
2. Buka **Tren bulanan**. Januari mencatat 101.897.556 penumpang dan Februari 96.638.102. Bagikan tiap total dengan jumlah hari untuk membandingkan rata-rata harian.
3. Atur **Periode** dari 1 Februari 2026 hingga sebelum 1 Maret 2026. Tambahkan **Borough** Manhattan dan **Metode bayar** OMNY. Pilih **Apply filters**. Total kini 52.730.522.
4. Buka **Cuaca · ERA5**. Bandingkan dua batang pada jam yang sama dan lihat jumlah jam sampel di tabel. Hapus filter agar kembali ke seluruh snapshot.

[Ringkasan harian](evidence/dashboard-overview.png) · [Tren bulanan](evidence/dashboard-monthly.png) · [Tiga filter aktif](evidence/dashboard-filters.png) · [Cuaca setelah filter](evidence/dashboard-weather-filters.png)

## Cara membaca grafik

| Visual | Cara menghitung | Hal yang perlu diperhatikan |
| --- | --- | --- |
| Total penumpang | Jumlah `ridership` | Orang yang melakukan beberapa perjalanan dapat terhitung berulang |
| Total transfer | Jumlah `transfers` | Sudah termasuk dalam volume penumpang |
| Pangsa OMNY | Volume OMNY dibagi volume terpilih | Memilih satu metode bayar mengubah penyebut |
| Februari vs Januari | Total Februari dibagi total Januari, dikurangi satu | Perlu kedua bulan agar bisa dibandingkan |
| Tren | Volume per tanggal atau bulan layanan dari `dim_date` | Pilih tab untuk beralih antara harian dan bulanan |
| Histogram | Banyaknya baris fakta dalam kelompok volume | Interval 0–49 mencakup 2.980.163 dari 3.517.710 baris. Interval terakhir menampung 1.000 ke atas |
| Perbandingan wilayah | Volume per borough | Manhattan menyumbang 55,6% dari seluruh snapshot |
| Cuaca | Rata-rata per jam menurut kondisi dan jenis hari | Baca jumlah jam hujan dan kering sebelum menarik kesimpulan |

Judul yang menyebut temuan merujuk pada snapshot penuh. Nilai chart dihitung ulang saat filter diterapkan. Periode mencakup batas awal dan mengecualikan batas akhir.

## Analisis cuaca

![Perbandingan penumpang per jam saat hujan dan kering, dipisahkan menurut jenis hari](evidence/dashboard-weather.png)

Definisi kondisi berasal dari [SQL sumber dashboard](dashboard_source.sql). Dari 1.416 jam di snapshot, 76 jam memenuhi `rain_mm > 0`, termasuk hujan bercampur salju. Sebanyak 1.239 jam dikategorikan kering karena presipitasi dan salju sama-sama nol. Sisa 101 jam berada di luar perbandingan.

Untuk setiap jam lokal, pisahkan hari kerja (Senin–Jumat) dan akhir pekan (Sabtu–Minggu). Jumlahkan penumpang segmen terpilih lalu bagi dengan **jumlah jam unik** dalam kondisi yang sama. Jika sebuah kombinasi wilayah dan metode bayar tidak mencatat perjalanan pada jam yang diamati, kontribusinya nol. Cara ini menjaga jumlah jam sampel saat filter berubah.

| Contoh pukul 08.00 pada hari kerja | Hujan | Kering |
| --- | ---: | ---: |
| Jam yang diamati | 2 | 37 |
| Rata-rata penumpang per jam | 337.669 | 377.504 |

Selisih relatif adalah `(rata-rata hujan / rata-rata kering − 1) × 100%`, sekitar **−10,6%**. Sampel hujan terbatas dan satu titik ERA5 mewakili seluruh kota. Hasil ini menunjukkan hubungan pada periode pengamatan. Pengaruh sebab akibat memerlukan pengujian tambahan.

Kedua kondisi harus memiliki sampel agar muncul sebagai pasangan. Satu pasangan berarti satu kombinasi jam dan jenis hari dengan dua rata-rata yang dapat dibandingkan.

| Filter | Hari kerja | Akhir pekan | Total pasangan |
| --- | ---: | ---: | ---: |
| Semua | 19 | 23 | 42 |
| Februari + Manhattan + OMNY | 16 | 11 | 27 |
| Staten Island + MetroCard | 19 | 23 | 42 |

## Hasil uji

Angka acuan ini berasal dari pengujian filter di browser terhadap agregasi SQL pada fakta ELT. Terapkan filter berurutan dan periksa perubahan semua visual terkait.

| Filter kumulatif | Penumpang | Transfer | Titik harian | Wilayah |
| --- | ---: | ---: | ---: | ---: |
| Tanpa filter | 198.535.658 | 10.560.069 | 59 | 5 |
| Februari 2026 | 96.638.102 | 5.133.125 | 28 | 5 |
| Tambah Manhattan | 53.591.493 | 1.431.366 | 28 | 1 |
| Tambah OMNY | 52.730.522 | 1.424.054 | 28 | 1 |

Kueri untuk baris terakhir menghasilkan **358.472 observasi**. Jumlah ini juga harus sama dengan penjumlahan frekuensi semua batang histogram.

```sql
SELECT sum(ridership) AS penumpang, sum(transfers) AS transfer, count(*) AS observasi
FROM tubes_elt_mart.fact_ridership_detail
WHERE service_date >= DATE '2026-02-01' AND service_date < DATE '2026-03-01'
  AND borough = 'Manhattan' AND payment_method = 'omny';
```

Pada pengujian server 12 Desember 2026, sebelas chart berhasil diperiksa. Pembandingan cuaca dengan SQL independen mencakup 255 kelompok kondisi. Pengujian juga mencakup penghapusan filter, respons saat satu kondisi tidak memiliki sampel, dan koneksi baca ke PostgreSQL. [Bukti konfigurasi koneksi](evidence/dashboard-connection.png)

## Dari fakta ke dashboard

Superset 6.1 menjalankan kueri melalui akun baca pada dua *materialized view*, yaitu hasil kueri yang disimpan PostgreSQL. Kedua view memakai `tubes_elt_mart.fact_ridership_detail` dan `dim_date`.

| View dalam `tubes_elt_mart` | Kegunaan |
| --- | --- |
| `dashboard_ridership_daily` | Meringkas fakta menjadi 5.811 baris untuk KPI, tren, distribusi dan perbandingan |
| `dashboard_ridership_weather_hourly` | Menyimpan volume per jam, wilayah dan metode bayar beserta kondisi cuaca dan jenis hari |

[Definisi dashboard](provision_dashboard.py) mengatur dua dataset, sebelas chart dan tiga filter. ZIP ekspor membawa konfigurasi Superset. Instance tujuan tetap membutuhkan database yang berisi kedua view.

## Menjalankan dashboard lokal

Siapkan Docker dan [muat mart ELT](../README.md#tabel-fakta-detail-postgresql) terlebih dahulu. Jalankan dari akar repositori. Skrip lokal mengharapkan container `mta-tubes-postgres` dengan volume `mta-tubes-postgres-data`. Pada pemakaian awal, skrip memindahkan container terisolasi ke jaringan Docker khusus, memakai kembali volume, lalu menjalankan SQL view.

```bash
sh tubes/superset/start_local.sh
curl -fsS http://127.0.0.1:8088/health
```

Tunggu `OK`. Jika masih memulai layanan, ulangi pemeriksaan kesehatan. Setelah siap, publikasikan dashboard.

```bash
docker exec -e SUPERSET_CONFIG_PATH=/opt/tubes-superset/superset_config.py \
  mta-tubes-superset /app/.venv/bin/python /opt/tubes-superset/provision_dashboard.py
```

[Buka dashboard lokal](http://127.0.0.1:8088/superset/dashboard/mta-nyc-ridership/) dan ikuti demo di atas. Untuk ekspor baru, tambahkan `--export /tmp/tubes_mta_dashboard.zip` pada perintah publikasi, lalu salin dengan `docker cp mta-tubes-superset:/tmp/tubes_mta_dashboard.zip ./tubes_mta_dashboard.zip`.

Jika fakta diperbarui, segarkan kedua view sebelum membandingkan angka.

```bash
docker exec mta-tubes-postgres psql -X -U postgres -d mta_tubes -v ON_ERROR_STOP=1 \
  -c 'REFRESH MATERIALIZED VIEW tubes_elt_mart.dashboard_ridership_daily' \
  -c 'REFRESH MATERIALIZED VIEW tubes_elt_mart.dashboard_ridership_weather_hourly'
```

## Pengoperasian server

Gunakan [target Superset di GitHub Actions](../../ci/README.md) untuk merilis definisi chart dan filter. Rilis ini memakai mart yang sudah tersedia. Penggantian snapshot dilakukan terpisah.

<details>
<summary>Pemasangan awal oleh operator dan pemeriksaan kesamaan mart</summary>

Periksa konteks Kubernetes, `STORAGE_CLASS` dan `TUNNEL_NAMESPACE` pada [manifes](k8s/). Sediakan penyimpanan persisten dengan izin POSIX yang sesuai serta akses keluar untuk pemasangan driver. PostgreSQL menyimpan mart dan metadata Superset pada database terpisah. Layanan database hanya tersedia di dalam pod.

```bash
bash tubes/superset/k8s/deploy.sh
kubectl -n mta-pipeline get pods -l app=mta-superset
```

Saat PostgreSQL siap, muat arsip mart yang sudah lulus verifikasi dan sudah memiliki kedua view. Skrip memeriksa SHA-256, memulihkan dalam satu transaksi dan berhenti jika skema sudah ada.

```bash
work=$(mktemp -d)
docker exec mta-tubes-postgres pg_dump -U postgres -d mta_tubes \
  --schema=tubes_elt_mart --format=custom --compress=6 --no-owner --no-privileges > "$work/mart.dump"
bash tubes/superset/k8s/load_mart.sh "$work/mart.dump"
kubectl -n mta-pipeline rollout status deployment/mta-superset --timeout=10m
```

Pada versi PostgreSQL yang sama, periksa definisi tabel, agregat dan sidik data. Hasil `diff` yang kosong berarti pemeriksaan lokal dan server cocok.

```bash
docker exec -i mta-tubes-postgres psql -XqAt -v ON_ERROR_STOP=1 -U postgres -d mta_tubes \
  < tubes/superset/k8s/check_mart.sql > "$work/source.txt"
kubectl -n mta-pipeline exec -i deploy/mta-superset -c postgres -- \
  psql -XqAt -v ON_ERROR_STOP=1 -U postgres -d mta_tubes \
  < tubes/superset/k8s/check_mart.sql > "$work/server.txt"
diff -u "$work/source.txt" "$work/server.txt"
```

Sebelum membuka rute HTTPS, lindungi seluruh hostname dengan Cloudflare Access dan batasi akses ke service pada tunnel yang diizinkan. Pastikan pengunjung tanpa sesi dialihkan ke login. Setelah login, ulangi uji tiga filter di atas.

</details>
