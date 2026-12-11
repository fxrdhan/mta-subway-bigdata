# Dashboard penumpang MTA New York

Dashboard Apache Superset 6.1 membaca dua materialized view PostgreSQL dari fakta ELT dan `dim_date`. `dashboard_ridership_daily` mengelompokkan 3.517.710 baris fakta menjadi 5.811 baris untuk ringkasan dan tren. `dashboard_ridership_weather_hourly` menyimpan penumpang per jam dan kategori cuaca ERA5 untuk analisis hujan dan kering. Filter memakai tanggal layanan setempat di New York. Superset membaca kedua view dengan akses baca khusus. [SQL sumber dashboard](dashboard_source.sql)

## Deployment server

Server menjalankan Superset dan PostgreSQL dalam satu pod dengan satu replika. Database `mta_tubes` memuat snapshot mart ELT beserta PK, FK dan kedua materialized view. Database `superset_meta` menyimpan konfigurasi Superset. Setiap container hanya memasang direktori miliknya pada volume persisten. PostgreSQL hanya mendengarkan koneksi lokal di dalam pod. Akun pembaca dashboard hanya mendapat akses baca ke kedua view.

Gunakan [manifes dan skrip deployment](k8s/) dari root repo. Pastikan konteks Kubernetes sesuai, atur `STORAGE_CLASS` dan `TUNNEL_NAMESPACE` untuk cluster tujuan, lalu jalankan langkah berikut. Storage perlu mendukung direktori POSIX milik UID masing-masing container. Pod memerlukan akses keluar untuk mengunduh driver PostgreSQL saat inisialisasi pertama.

```sh
bash tubes/superset/k8s/deploy.sh
kubectl -n mta-pipeline get pods -l app=mta-superset
```

Untuk **pemuatan pertama**, tunggu sampai container PostgreSQL siap. Superset menunggu data cuaca sebelum menjalankan migrasi dan memublikasikan dashboard. Ekspor hanya skema mart dari snapshot yang sudah diuji. Skrip memeriksa SHA-256 arsip dan memulihkannya dalam satu transaksi. Jika skema sudah ada, skrip berhenti agar data di server tetap utuh.

```sh
work=$(mktemp -d)
docker exec mta-tubes-postgres pg_dump -U postgres -d mta_tubes \
  --schema=tubes_elt_mart --format=custom --compress=6 --no-owner --no-privileges > "$work/mart.dump"
bash tubes/superset/k8s/load_mart.sh "$work/mart.dump"
kubectl -n mta-pipeline rollout status deployment/mta-superset --timeout=10m
```

Untuk memeriksa kesamaan data pada PostgreSQL versi yang sama, bandingkan jumlah baris, definisi relasi, agregat, dan jumlah hash seluruh baris di setiap tabel dan view. Hasil `diff` seharusnya kosong.

```sh
docker exec -i mta-tubes-postgres psql -XqAt -v ON_ERROR_STOP=1 -U postgres -d mta_tubes \
  < tubes/superset/k8s/check_mart.sql > "$work/source.txt"
kubectl -n mta-pipeline exec -i deploy/mta-superset -c postgres -- \
  psql -XqAt -v ON_ERROR_STOP=1 -U postgres -d mta_tubes \
  < tubes/superset/k8s/check_mart.sql > "$work/server.txt"
diff -u "$work/source.txt" "$work/server.txt"
```

Cloudflare Access menangani login. Pasang kebijakan pengguna yang sama dengan Streamlit pada seluruh hostname sebelum menambahkan rute tunnel ke service `mta-superset` port 8088. Peran Public di Superset dipakai untuk melihat dashboard setelah login Access. NetworkPolicy mengizinkan koneksi ke service hanya dari pod berlabel `app=cloudflared` pada namespace tunnel. Uji bahwa akses tanpa sesi dialihkan ke login, lalu cek KPI dan tiga filter setelah login.

Untuk pembaruan kode, jalankan kembali `deploy.sh`. Superset menerapkan ulang definisi dashboard dari repo saat startup dan menggunakan kembali data persisten. Snapshot ini tidak mengikuti pembaruan pipeline streaming Streamlit secara otomatis.

### Hasil uji server pada 12 Desember 2026

- Hasil `check_mart.sql` di lokal dan server identik untuk tabel fakta, tiga dimensi, dan dua materialized view. PostgreSQL memvalidasi satu primary key dan tiga foreign key. Role dashboard berjalan dalam mode baca dan tidak punya izin membaca tabel fakta.
- Tanpa sesi, halaman utama, tautan dashboard, API daftar chart, dan endpoint kesehatan mengembalikan HTTP 302 ke login Cloudflare Access. Dengan sesi yang diizinkan, ketiga tab bisa dibuka lewat HTTPS. Pengujian filter bertahap menghasilkan KPI yang sama seperti [tabel hasil uji](#hasil-uji). Menghapus filter mengembalikan total awal.
- Pengujian Playwright melalui koneksi lokal sementara ke service server memeriksa respons 11 chart. Grafik cuaca dan tabel sampel cocok dengan agregasi fakta untuk 42 pasangan jam dan jenis hari pada seluruh snapshot, 27 pasangan pada filter Februari + Manhattan + OMNY, dan 42 pasangan pada filter Staten Island + MetroCard.

## Menjalankan dashboard lokal

Gunakan Docker dan [muat mart ELT](../README.md#tabel-fakta-detail-postgresql) terlebih dahulu. Dari root repo, jalankan Superset, lalu cek bahwa endpoint kesehatan sudah merespons.

```sh
sh tubes/superset/start_local.sh
curl -fsS http://127.0.0.1:8088/health
```

Setelah `/health` merespons `OK`, publikasikan chart dan dashboard.

```sh
docker exec -e SUPERSET_CONFIG_PATH=/opt/tubes-superset/superset_config.py \
  mta-tubes-superset /app/.venv/bin/python /opt/tubes-superset/provision_dashboard.py
```

Dashboard dapat dibuka lewat browser pada mesin yang menjalankan Docker. [Buka dashboard lokal](http://127.0.0.1:8088/superset/dashboard/mta-nyc-ridership/)

File proyek berisi satu dashboard, sebelas chart, dua dataset PostgreSQL, dan tiga filter. Untuk membuat ulang ekspor, tambahkan `--export /tmp/tubes_mta_dashboard.zip` pada perintah publikasi, lalu salin keluar dari container. Instance Superset lain memerlukan koneksi ke database dengan sumber mart yang sama. [Ekspor Superset](mta-nyc-superset.zip)

```sh
docker cp mta-tubes-superset:/tmp/tubes_mta_dashboard.zip tubes/superset/mta-nyc-superset.zip
```

Jika fakta mart diperbarui, jalankan pembaruan materialized view sebelum membaca angka terbaru.

```sh
docker exec mta-tubes-postgres psql -X -U postgres -d mta_tubes -v ON_ERROR_STOP=1 \
  -c 'REFRESH MATERIALIZED VIEW tubes_elt_mart.dashboard_ridership_daily' \
  -c 'REFRESH MATERIALIZED VIEW tubes_elt_mart.dashboard_ridership_weather_hourly'
```

## Visual dan filter

| Visual | Definisi |
| --- | --- |
| Total penumpang | Penjumlahan volume penumpang MTA pada pilihan filter. |
| Total transfer | Penjumlahan transfer yang tercakup dalam volume penumpang terpilih. |
| Pangsa OMNY | Penumpang dengan metode OMNY dibagi total penumpang terpilih. |
| Februari vs Januari | Total Februari dibagi total Januari, dikurangi satu. Kedua bulan perlu terwakili pada pilihan filter agar rasio tersedia. |
| Tren harian dan bulanan | Total penumpang per hari atau per bulan berdasarkan `dim_date`. Ganti tab untuk memilih granularitas. |
| Histogram | Frekuensi baris fakta menurut jumlah penumpang. Interval pertama memuat 0–49, interval kedua 50–99, dan interval terakhir menggabungkan nilai ≥1.000. |
| Perbandingan borough | Total penumpang per borough pada pilihan filter. |
| Cuaca · ERA5 | Rata-rata penumpang per jam saat hujan dan kering, dengan grafik terpisah untuk hari kerja dan akhir pekan serta tabel jumlah jam sampel dan selisih persentase. |

Filter **Periode**, **Borough**, dan **Metode bayar** berlaku di ketiga tab. Pilih nilai lalu gunakan **Apply filters**. Periode memakai batas awal inklusif dan akhir eksklusif. Judul temuan merujuk ke seluruh snapshot Januari–Februari 2026, sementara angka dan grafik dihitung ulang dari pilihan filter.

## Analisis cuaca

- **Hujan** berarti `rain_mm > 0`, termasuk jam ketika hujan bercampur salju. **Kering** berarti presipitasi dan salju sama-sama nol. Jam dengan salju atau presipitasi lain tanpa hujan berada di luar kedua kelompok.
- Perbandingan dibuat untuk setiap jam lokal New York. Hari kerja adalah Senin–Jumat dan akhir pekan adalah Sabtu–Minggu, mengikuti `dim_date`.
- Rata-rata setiap kondisi dihitung dari total penumpang terpilih dibagi jumlah jam unik dengan kondisi itu. Jika suatu segmen borough dan metode bayar tidak punya baris pada jam yang tercakup, jumlah perjalanannya dihitung sebagai nol. Ini menjaga penyebut tetap konsisten saat filter berubah.
- Kedua batang dan persentase selisih tersedia ketika hujan dan kering sama-sama punya sampel. Tabel menampilkan ukuran sampel, dengan jumlah jam hujan terbanyak di bagian atas. Selisih dihitung sebagai rata-rata hujan dibagi rata-rata kering, dikurangi satu.

Pada snapshot penuh terdapat 76 jam hujan, 1.239 jam kering, dan 101 jam di luar kedua kelompok. Uji membandingkan jumlah jam dan volume per kondisi dengan SQL independen pada fakta ELT. Seluruh **255 kelompok kondisi yang diuji** cocok. Respons ketiga chart juga diuji melalui browser, termasuk nilai kosong pada kelompok tanpa pasangan.

| Filter yang diuji | Pasangan hari kerja | Pasangan akhir pekan | Total pasangan |
| --- | ---: | ---: | ---: |
| Semua data | 19 | 23 | 42 |
| Februari 2026 + Manhattan + OMNY | 16 | 11 | 27 |
| Staten Island + MetroCard | 19 | 23 | 42 |

Pada pukul 08.00 hari kerja, rata-rata adalah **337.669 penumpang saat hujan** dari 2 jam sampel dan **377.504 saat kering** dari 37 jam sampel, dengan selisih **−10,6%**. Angka ini mendeskripsikan kelompok pada snapshot musim dingin tersebut.

[Analisis cuaca tanpa filter](evidence/dashboard-weather.png) · [Analisis cuaca dengan tiga filter](evidence/dashboard-weather-filters.png)

## Hasil uji

Pengujian browser mengubah filter dari tampilan Superset dan membandingkan respons chart dengan agregasi langsung dari `fact_ridership_detail`. Pengujian koneksi memeriksa driver PostgreSQL, mode transaksi baca, dan izin baca pada materialized view.

| Filter | Penumpang | Transfer | Titik harian | Borough pada grafik |
| --- | ---: | ---: | ---: | ---: |
| Semua data | 198.535.658 | 10.560.069 | 59 | 5 |
| Februari 2026 | 96.638.102 | 5.133.125 | 28 | 5 |
| Februari 2026 + Manhattan | 53.591.493 | 1.431.366 | 28 | 1 |
| Februari 2026 + Manhattan + OMNY | 52.730.522 | 1.424.054 | 28 | 1 |

Tanpa filter, chart bulanan menampilkan 101.897.556 penumpang untuk Januari dan 96.638.102 untuk Februari. Saat ketiga filter aktif, chart bulanan menampilkan satu titik Februari sebesar 52.730.522. Frekuensi histogram berjumlah 3.517.710 baris fakta untuk seluruh data dan 358.472 baris untuk kombinasi ketiga filter. Arsip ZIP lulus pemeriksaan integritas.

Tombol **Test connection** di Superset mengembalikan HTTP 200. Tangkapan layar pengaturan diambil dari instance verifikasi lokal dengan definisi koneksi yang sama. Nilai role dan host disamarkan. [Pengaturan koneksi](evidence/dashboard-connection.png)

[Ringkasan harian](evidence/dashboard-overview.png) · [Tren bulanan](evidence/dashboard-monthly.png) · [Ketiga filter aktif](evidence/dashboard-filters.png)

Contoh SQL pembanding untuk kombinasi ketiga filter.

```sql
SELECT sum(ridership) AS penumpang, sum(transfers) AS transfer, count(*) AS observasi
FROM tubes_elt_mart.fact_ridership_detail
WHERE service_date >= DATE '2026-02-01' AND service_date < DATE '2026-03-01'
  AND borough = 'Manhattan' AND payment_method = 'omny';
```

## Temuan dari dashboard

| Pertanyaan | Temuan |
| --- | --- |
| Bagaimana perubahan volume penumpang antarbulan? | Total Februari turun 5,2% dibanding Januari. Rata-rata per hari naik dari 3,29 juta menjadi 3,45 juta penumpang karena Februari memiliki 28 hari dan Januari 31 hari. |
| Borough mana yang paling banyak menyumbang volume penumpang? | Manhattan menyumbang 110.404.471 penumpang, atau 55,6% dari total snapshot. |
| Berapa jumlah penumpang yang paling umum dalam satu observasi? | Interval 0–49 penumpang mencakup 2.980.163 observasi, atau 84,7% dari seluruh baris fakta. Satu observasi mewakili kombinasi jam, kompleks stasiun, metode pembayaran, dan kelas tarif. |
