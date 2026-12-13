# Kualitas data, fitur, dan bukti eksekusi

Lihat [langkah menjalankan pipeline](../README.md), [kamus data](../data_dictionary.csv) dan [kontrak tipe PostgreSQL](../sql/expected_types.sql). Satu baris detail mewakili jam × kompleks × metode bayar × kategori tarif. Satu baris layanan menggabungkan seluruh tarif pada jam dan kompleks yang sama.

## Dari arsip ke mart

| Langkah | Masuk | Keluar | Keputusan |
| --- | ---: | ---: | --- |
| Periksa kunci MTA | 3.517.710 | 3.517.710 | Empat kolom kunci unik, tanpa nilai kosong. Perubahan manifest menghentikan pembacaan |
| Selaraskan ERA5 | 1.440 | 1.439 lalu 1.416 | Ambil akumulasi yang berakhir satu jam berikutnya, lalu pilih periode New York. ETL memilih jam melalui join dan ELT memotong rentang di staging |
| LEFT JOIN MTA dan ERA5 | 3.517.710 | 3.517.710 | Jam UTC cocok seluruhnya. Pertambahan baris atau cuaca kosong menggagalkan validasi |
| Kunci awal perjalanan | 459.450 | 459.389 | Satu kombinasi UID, waktu mulai, rute, arah. Salinan identik pada kunci tidak perlu dipilih berdasarkan urutan berkas |
| Waktu observasi lengkap | 12.392.022 | 12.035.326 | Abaikan 356.696 baris tanpa waktu tiba atau waktu peron hilang. Imputasi berisiko mengubah estimasi terlambat |
| Observasi mutakhir | 12.035.326 | 11.348.695 | Selisih absolut kedua waktu maksimal 120 detik |
| Satukan perjalanan dan peron | 11.348.695 | 11.348.688 | Satu waktu tiba bila seluruh estimasi sama. Keluarkan kelompok yang waktunya bertentangan |
| Peta, jadwal dan kalender | 11.348.688 | 620.824 | Kelompokkan menjadi jam × kompleks. Perlu waktu awal unik, jadwal peron unik dan selisih maksimal tiga jam untuk perbandingan |
| Agregasi seluruh tarif | 3.517.710 | 597.660 | Jumlah volume dan transfer tetap. Perubahan unit menghindari penggandaan perjalanan kereta |
| LEFT JOIN layanan | 597.660 | 597.660 | 591.607 pasangan, 6.053 tanpa pengamatan, 29.217 jam layanan tanpa baris penumpang. Hanya sisi penumpang dipertahankan |
| Hitung fitur | 597.660 | 597.660 | 564.788 memiliki jadwal cocok. Pada 32.872 jam lain, rasio keterlambatan tetap kosong |

[Profil per kolom](missing.csv) menghitung persentase sebagai 100 × jumlah kosong / ukuran kelompok pada tahap itu. Untuk jurnal pemberhentian, kolom retained menunjukkan baris setelah filter 120 detik, sebelum penggabungan per kunci. Untuk referensi lain retained menunjukkan bidang yang tersedia ketika dibaca, sebelum proyeksi dan deduplikasi. Kolom opsional seperti jalur dan waktu berangkat tidak dipakai dalam perhitungan keterlambatan. Dua kolom waktu utama kehilangan 216.200 dan 140.619 nilai, termasuk 123 kasus yang bertumpang tindih.

## Aturan yang diuji

[Profil jurnal](../sql/journal_profile.sql) dijalankan dalam DuckDB untuk ETL dan PostgreSQL untuk ELT. [Pemeriksaan mart](../sql/quality.sql) menghasilkan 12 baris pada masing-masing jalur. Setiap baris melaporkan pelanggaran dan status. Proses batal bila ada kegagalan akhir. Pemeriksaan awal merupakan diagnosis untuk tahap terkait. Unit pengukuran dapat berubah saat penggabungan, sehingga selisih angka antarunit tidak menyatakan banyaknya baris yang dihapus.

| Aturan | Sebelum | Sesudah |
| --- | --- | --- |
| Unik | 61 kunci perjalanan berlebih | Tidak ada kelompok PK jam dan kompleks berulang. PK detail juga wajib valid |
| Wajib terisi | 356.696 baris jurnal tanpa salah satu waktu | Jam, kompleks, volume, transfer dan hasil normalisasi tersedia |
| Rentang | 686.631 estimasi lebih dari 120 detik dari observasi akhir | Tanggal, jam, volume, presipitasi, rasio dan indikator layanan sesuai batas |
| Tipe | Waktu mulai dapat dikonversi ke bigint. Konversi gagal membatalkan proses | Seluruh 60 nama dan tipe dari enam tabel cocok dua arah |
| Referensi | 86.219 observasi merujuk kode peron di luar peta. Ini dapat beririsan dengan filter waktu | FK tanggal dan kompleks valid, tiga FK detail dan nol orphan diverifikasi terpisah |
| Distribusi | Jumlah baris dan total volume serta transfer pada detail dibanding sidik sumber | Dua total pada fakta agregat dan jumlah detail sama persis. Dengan penyebut tetap, mean detail dan proporsi transfer tidak boleh bergeser |

## Mengapa fitur ini dihitung?

[PyArrow](../../src/tubes_features.py) membentuk tabel fitur sebelum load. [SQL PostgreSQL](../sql/elt_features.sql) menghitungnya dari fakta setelah load. Rentang skala adalah seluruh subset yang diuji. Fitur deskriptif ini tidak ditujukan sebagai fitur prediksi masa depan.

| Kolom | Rumus | Kegunaan |
| --- | --- | --- |
| `ridership_norm` | (volume − min) / maks(1, rentang) | Membandingkan intensitas relatif dengan skala 0–1 |
| `transfers_norm` | Rumus yang sama untuk transfer | Memeriksa aktivitas perpindahan yang skalanya lebih kecil |
| `is_outlier` | Volume di luar Q1 − 1,5 IQR dan Q3 + 1,5 IQR | Menandai jam sangat ramai untuk ditinjau |
| `is_weekend` | Hari ISO ≥ 6 | Memisahkan ritme akhir pekan |
| `is_commute` | Awal jam 07–09 atau 16–18 inklusif | Membandingkan jam komuter dengan jam lainnya |
| `weather_rain` | Hujan > 0 | Menandai paparan hujan, termasuk hujan bersama salju |
| `weather_snow_only` | Salju > 0 dan hujan = 0 | Mencegah percampuran salju dengan kondisi kering |
| `weather_other` | Salju = hujan = 0 | Kategori sisa. Untuk analisis hujan di dashboard syarat kering lebih ketat, termasuk presipitasi nol |
| `transfer_share` | Transfer / volume | Menilai ketergantungan pada perpindahan |
| `late_share` | Kedatangan terlambat / pasangan jadwal | Mengukur frekuensi estimasi terlambat |
| `has_arrival` | Ada kedatangan teramati | Menjelaskan kekosongan layanan |
| `has_schedule` | Jumlah pasangan > 0 | Membedakan keterlambatan nol dan tidak terukur |

Tiga indikator cuaca membentuk one-hot karena kategorinya sedikit dan tidak berurutan. Penyebut nol atau kosong menghasilkan NULL. Hari dan jam mengikuti America/New_York, sedangkan pencocokan lintas sumber memakai UTC. Volume asli dan nilai normalisasi disimpan berdampingan melalui kunci yang sama.

![Dua boxplot volume stasiun sebelum dan sesudah penandaan](../figures/04-iqr.png)

[Boxplot keluaran skrip](iqr.png) · [Statistik IQR](iqr.json) · [Frekuensi volume yang dipakai Matplotlib](ridership_frequency.csv)

[Statistik IQR](iqr.json) menghasilkan Q1 35, median 125, Q3 345 dan batas atas 810. Ada 56.619 jam di atas pagar dari 597.660 jam. Karena kepadatan tinggi dapat terjadi secara wajar di pusat transit, indikator dipertahankan bersama nilai asli. Dua boxplot identik merupakan hasil yang diharapkan.

## Mengulang pemeriksaan

Jalankan setelah notebook ETL selesai di akar repository. Gunakan direktori hasil baru ketika membandingkan dengan bukti yang disimpan.

```bash
uv run --locked --with matplotlib python src/tubes_profile.py
PYTHONPATH=src uv run --locked python -m unittest ci.test_features
docker run --rm --network none -v "$PWD:/repo:ro" -w /repo postgres:16.14 bash ci/test-mart.sh
```

[Log sumber](extract.csv) memisahkan durasi pengambilan API yang tersimpan di manifest dari durasi baca dan parsing tiap anggota arsip GTFS lokal. Di PostgreSQL, [meta.load_log](../sql/metadata.sql) mencatat pemuatan berhasil dalam transaksi. Jika gagal, perubahan di-rollback dan pesan kegagalan tersedia di log proses. Ukuran sumber merujuk berkas MTA terkompresi, JSON utuh, atau anggota CSV dari arsip GTFS. Untuk dimensi, fakta dan fitur, ukuran yang direkam adalah relasi PostgreSQL saat pencatatan. Dua kolom audit pada raw menyimpan sumber dan waktu perintah COPY.

## Bukti hasil penuh

- [Delapan kueri SQL beserta cuplikan dan interpretasi](analysis/README.md) menjawab pertanyaan integritas, volume, pertumbuhan, peringkat dan perbandingan.
- Pengulangan pertama skala penuh menghasilkan [199 log pemuatan](loads.csv), [profil jurnal ETL dan ELT](profile.csv) dan [validasi sebelum serta sesudah](quality.csv).
- Semua pengulangan yang lulus tersedia dalam [1.614 catatan pemuatan](loads_all.csv), [profil 24 eksekusi](profile_all.csv), [288 hasil pemeriksaan](quality_all.csv) dan [waktu, memori, penyimpanan serta kesetaraan](../benchmark/runs.csv).
- Satu percobaan skala 75% terhenti saat Docker lokal berhenti. Setelah pemulihan, kedua jalur pada pasangan itu dijalankan lagi dari awal. Tidak ada pengukuran parsial dalam rata-rata dan simpangan baku.

Untuk menghitung ulang ringkasan log tanpa mengubah bukti versi acuan, gunakan perintah berikut sesudah seluruh pengulangan selesai.

```bash
uv run --locked python src/tubes_evidence.py --directory data/raw/tubes/final-bench --output data/raw/tubes/audit
```
