# Minggu 3 · Pengumpulan data penumpang MTA

[Notebook pengumpulan](minggu3_gathering_data.ipynb) · [Laporan PDF](../docs/TugasMinggu3_BIG-DATA_TK47G06_101032330094-101032300131.pdf) · [Laporan DOCX](../docs/TugasMinggu3_BIG-DATA_TK47G06_101032330094-101032300131.docx) · [Bukti eksekusi](../docs/screenshots/)

Tugas Minggu 3 menjawab pertanyaan dasar sebelum analisis. Bagaimana kita mengunduh puluhan juta baris dari [MTA Subway Hourly Ridership](https://data.ny.gov/d/5wq4-mkjj) dan memastikan setiap bagian sudah terkumpul tepat satu kali?

## Ikuti proses pengumpulan

![Urutan pengumpulan data MTA dari perencanaan hingga verifikasi](../docs/diagrams/gathering_2025-01_2026-09/00_overview.png)

1. **Kenali sumber.** Baca [metadata](../docs/metadata_raw.json), periksa respons API dan kenali 12 kolom. Untuk melihat bentuk datanya, tersedia [sampel 10.000 baris](../data/sample/sample_10k.parquet).
2. **Tentukan batas pengambilan.** Catat jumlah baris per tanggal dan waktu paling akhir. Versi Minggu 3 berhenti pada 16 September 2026 pukul 23.00 di New York. Lihat [bukti penetapan batas](../docs/screenshots/07_fiksasi_cutoff.jpg).
3. **Unduh per hari.** [Pengunduh](../src/download_snapshot.py) memakai [klien SODA](../src/soda.py). Pembagian per hari memudahkan percobaan ulang jika satu permintaan gagal.
4. **Gabungkan.** Satukan bagian harian ke berkas bulanan, kemudian susun hasil akhir. Periksa [penggabungan bulanan](../docs/screenshots/12_penggabungan_bulanan.jpg).
5. **Buktikan kelengkapan.** Bandingkan [hitungan dengan server](../docs/screenshots/14_banding_server.jpg) dan periksa [duplikat serta urutan waktu](../docs/screenshots/15_duplikat_urutan.jpg). Hasilnya **45.244.036 baris** untuk 624 hari sejak 1 Januari 2025.

Contoh berikut dapat dijalankan dari akar repositori untuk memeriksa struktur berkas kecil secara lokal.

```bash
uv run --locked python - <<'PY'
import pyarrow.parquet as pq

sample = pq.read_table("data/sample/sample_10k.parquet")
print(sample.shape)
print(sample.column_names)
print(sample.slice(0, 2).to_pylist())
PY
```

## Pemeriksaan kualitas setelah pengumpulan

[Notebook pengolahan awal](MTA_Subway_Hourly_Ridership.ipynb) dan [diagram pengolahan](../docs/diagrams/data_wrangling_flowchart.svg) menjelaskan pemeriksaan lanjutan. Pada versi September, 3.672 baris mendapat tanda dari 12 aturan kualitas.

| Temuan | Baris | Keputusan |
| --- | ---: | --- |
| Transfer negatif | 226 | Koreksi menjadi nol dan pertahankan jumlah penumpang |
| Moda berbeda dari moda dominan kompleks stasiun | 2 | Sesuaikan moda pada dua baris tersebut |
| Jam transisi waktu musim panas | 3.444 | Tandai waktu yang ambigu dan pertahankan penumpangnya |

Setelah pemeriksaan ulang, pelanggaran yang perlu dikoreksi menjadi nol. Total 2.238.989.512 penumpang dan jumlah baris tetap sama. Tanda transisi jam tetap disimpan untuk analisis deret waktu.

## Notebook lanjutan

Tiga notebook berikut memakai batas baru **8 Oktober 2026**, dengan 46.363.790 baris. Gunakan versi data yang sesuai ketika membandingkan keluaran.

| Urutan | Notebook | Yang dipelajari |
| --- | --- | --- |
| 1 | [Pengumpulan dan pembersihan versi Oktober](MTA_Subway_Hourly_Ridership_2025-01_2026-10.ipynb) | Pembaruan riwayat dan [rencana pengambilan](../docs/diagrams/gathering_2025-01_2026-10/) |
| 2 | [Eksplorasi pola penumpang](MTA_Subway_Hourly_Ridership_EDA_2025-01_2026-10.ipynb) | Rata-rata 4,05 juta per hari kerja dan 2,46 juta per hari akhir pekan. Dua puncak hari kerja terlihat sekitar 08.00 dan 17.00 |
| 3 | [Pemodelan](MTA_Subway_Hourly_Ridership_Modeling_2025-01_2026-10.ipynb) | Regresi volume, klasifikasi jam padat, dan K-Means untuk 428 kompleks stasiun |

Model dilatih sampai 30 Juni 2026 dan diuji selama 100 hari berikutnya. Skenario dengan riwayat satu jam menghasilkan WAPE 9,64%. Skenario yang menghormati keterlambatan publikasi dengan riwayat minimal 14 hari menghasilkan WAPE 13,25%. Sebagai pembanding, profil stasiun menghasilkan 14,40%. Periksa juga RMSE di notebook karena kesalahan pada puncak sore masih besar.

Lanjut ke [rancangan Minggu 9](../docs/diagrams/pipeline_etl_elt/README.md) atau [eksperimen Tubes](../tubes/README.md). Tubes memakai periode Januari–Februari 2026 yang dikunci bersama data cuaca ERA5.
