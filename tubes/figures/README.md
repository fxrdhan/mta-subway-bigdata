# Diagram dan grafik laporan MTA

Laporan menggabungkan **tujuh diagram teknis** di Figma dan **delapan grafik** yang dihitung ulang oleh [Python dan Matplotlib](../../src/tubes_plots.py). Enam tangkapan layar [pengujian Superset](../superset/evidence/) tetap terpisah. Nomor file mengikuti urutan visual di laporan.

Diagram dan grafik disiapkan untuk cetak hitam putih. Garis penuh dengan lingkaran menunjukkan ETL. Garis putus-putus dengan kotak menunjukkan ELT. Pada grafik waktu dan memori, setiap titik menunjukkan rata-rata tiga pengulangan. Garis vertikal menunjukkan satu simpangan baku sampel di kedua sisi rata-rata.

| Bab | Buka gambar | Sumber angka dan aturan |
| --- | --- | --- |
| II | [01 · Waktu New York dan UTC](01-waktu.png) · [SVG](diagrams/01-waktu.svg) | [Penyelarasan interval ERA5](../sql/elt_staging.sql) |
| II | [02 · Jalur ETL dan ELT](02-arsitektur.png) · [SVG](diagrams/02-arsitektur.svg) | [Arsitektur pemrosesan](../README.md) dan [Superset](../superset/README.md) |
| III | [03 · Pencocokan jadwal](03-jadwal.png) · [SVG](diagrams/03-jadwal.svg) | [Jadwal, peron dan keterlambatan](../sql/gtfs_staging.sql) |
| III | [04 · Sebaran sebelum dan sesudah penandaan](04-iqr.png) · Python | [Frekuensi volume](../evidence/ridership_frequency.csv) dan [statistik IQR](../evidence/iqr.json) |
| III | [05 · Cakupan layanan kereta](05-cakupan.png) · [SVG](diagrams/05-cakupan.svg) | [Pemeriksaan cakupan](../sql/service_verify.sql) dan [hasil](../README.md#verifikasi) |
| III | [06 · Relasi tabel pada kedua mart](06-erd.png) · [SVG](diagrams/06-erd.svg) | [Kamus data](../data_dictionary.csv), [fakta detail](../sql/detail_schema.sql), [fakta per jam](../sql/service_schema.sql) dan [fitur](../sql/features.sql) |
| III | [07 · Jejak pemuatan](07-audit.png) · [SVG](diagrams/07-audit.svg) | [Log sepasang eksekusi skala penuh](../evidence/loads.csv) dan [seluruh log](../evidence/loads_all.csv) |
| IV | [08 · Perubahan bulanan dan harian](08-bulanan.png) · Python | [Total bulanan](../evidence/analysis/03_monthly.csv) dan [pertumbuhan](../evidence/analysis/05_growth.csv) |
| IV | [09 · Peringkat kompleks](09-peringkat.png) · Python | [Sepuluh kompleks teratas](../evidence/analysis/04_top.csv) |
| IV | [10 · Perjalanan dan rata-rata bergerak](10-harian.png) · Python | [Sepuluh tanggal terakhir](../evidence/analysis/07_moving.csv) |
| IV | [11 · Penurunan pada akhir pekan](11-wilayah.png) · Python | [Rata-rata per wilayah](../evidence/analysis/08_cross.csv). Penurunan dihitung dari selisih rata-rata hari kerja dan akhir pekan dibagi rata-rata hari kerja. |
| IV | [12 · Jam pembanding](12-pembanding.png) · [SVG](diagrams/12-pembanding.svg) | [Cuaca](../superset/dashboard_source.sql), [layanan](../superset/service_source.sql) dan [hasil pengujian](../superset/README.md) |
| V | [13 · Waktu eksekusi](13-waktu-eksekusi.png) · Python | [Durasi sampai transaksi selesai](../benchmark/summary.csv) dalam detik |
| V | [14 · Memori puncak](14-memori.png) · Python | [Puncak gabungan](../benchmark/summary.csv) dalam MiB |
| V | [15 · Penyimpanan per lapisan](15-penyimpanan.png) · Python | [Ukuran raw, staging dan mart](../benchmark/summary.csv) dalam MiB |

## Membuat ulang grafik

Dari akar repositori, jalankan perintah berikut untuk memperbarui delapan PNG. Opsi kedua menghasilkan PNG dan SVG di folder terpisah.

```bash
uv run --locked --with matplotlib==3.11.2 python src/tubes_plots.py
uv run --locked --with matplotlib==3.11.2 python src/tubes_plots.py --output data/raw/tubes/grafik --svg
```

- Boxplot memakai distribusi frekuensi lengkap dari [profil ETL](../../src/tubes_profile.py). Setiap nilai volume diulang sesuai jumlah kompleks dan jam yang mencatatnya. Kedua boxplot identik karena penandaan pencilan mempertahankan observasi aslinya.
- Grafik perjalanan membaca hasil kueri 03, 04, 05, 07 dan 08. Perubahan bulanan diperiksa terhadap hasil kueri 05. Untuk tren harian, nilai rata-rata bergerak sudah dihitung dengan jendela tujuh hari sebelum kueri membatasi hasil pada sepuluh tanggal terakhir.
- Grafik kinerja memakai [24 eksekusi](../benchmark/runs.csv). Skrip memeriksa tiga pengulangan untuk setiap jalur dan skala, menghitung rata-rata dan simpangan baku sampel, lalu mencocokkannya dengan [ringkasan](../benchmark/summary.csv). Ukuran setiap lapisan harus berjumlah sama dengan ukuran total PostgreSQL.
- [Boxplot pemeriksaan awal](../evidence/iqr.png) dan [grafik gabungan benchmark](../benchmark/benchmark.png) tetap tersedia sebagai bukti terpisah.

## Menyunting diagram

Sumber vektor berada di [folder diagrams](diagrams/). Gunakan SVG terkait saat memperbarui frame pada halaman *IEEE · Diagram teknis MTA* di Figma. Simpan perubahan pada SVG beserta PNG untuk laporan. Ukuran sumber adalah 1.200 piksel dengan salinan cetak 3×. Judul dan nomor gambar ditambahkan oleh generator laporan.

Untuk membuat PNG dari SVG dengan librsvg dan font Times New Roman, jalankan dari akar repositori.

```bash
for source in tubes/figures/diagrams/*.svg; do
    name=$(basename "$source" .svg)
    rsvg-convert -z 3 -o "tubes/figures/$name.png" "$source"
done
```

Ikuti [petunjuk pembuatan laporan](../../README.md#membaca-bukti-dan-menyusun-ulang-laporan) untuk memperbarui Word dan PDF. Periksa kembali interpretasi dalam naskah setiap kali data sumber berubah.
