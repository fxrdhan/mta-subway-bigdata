---
version: 2.0
name: Clearday Transit
product: MTA Subway NYC Big Data Portal (Apache Superset + Streamlit)
mode: light-only
description: >
  Clean Operational Light design system tailored for the MTA Subway NYC Big Data
  analytics, 30-day ML ridership forecasting, and real-time GTFS-RT monitoring
  portal. Combines Clearday's bright, hairline-bordered calm surfaces with
  UI/UX Pro Max Data-Dense Dashboard rules: high contrast (>= 4.5:1), semantic
  transit colors, tabular numerals, and zero marketing clutter.
colors:
  # Primary & Brand (Transit Cobalt)
  primary: "#1257E3"
  primary-hover: "#0E46BD"
  primary-pressed: "#0B3A9E"
  on-primary: "#FFFFFF"
  tint: "#E8F0FE"

  # Surfaces & Neutrals (Light Mode Only)
  surface: "#F8FAFC"
  surface-card: "#FFFFFF"
  surface-tray: "#EEF2F8"
  on-surface: "#0F172A"
  on-surface-variant: "#475569"
  on-surface-muted: "#64748B"

  # Hairlines & Borders
  hairline: "#E2E8F0"
  hairline-strong: "#CBD5E1"
  outline: "#94A3B8"
  ring: "#1257E3"

  # Semantic Transit & ML Status Colors (never decorative)
  teal: "#0D9488"
  teal-container: "#CCFBF1"
  amber: "#D97706"
  amber-container: "#FEF3C7"
  coral: "#E11D48"
  coral-container: "#FFE4E6"
  success: "#176B39"
  success-container: "#DFF5E4"
  error: "#C5221F"
  error-container: "#FDE7E5"

  # Chart Series Mapping (Consistent across Superset & Streamlit)
  series-actual: "#1257E3"
  series-etl: "#1257E3"
  series-elt: "#0D9488"
  series-ml-forecast: "#1257E3"
  series-baseline: "#64748B"
  series-threshold-p80: "#E11D48"
  cluster-commercial: "#1257E3"
  cluster-transit: "#D97706"
  cluster-residential: "#0D9488"

typography:
  heading-font: '"Figtree", "Inter", system-ui, -apple-system, "Segoe UI", sans-serif'
  body-font: '"Inter", system-ui, -apple-system, "Segoe UI", Roboto, sans-serif'
  numeric-feature: "tabular-nums lining-nums"
  page-title: { fontSize: 22px, fontWeight: 600, lineHeight: 1.25, letterSpacing: -0.02em }
  section-title: { fontSize: 16px, fontWeight: 600, lineHeight: 1.3, letterSpacing: -0.01em }
  chart-title: { fontSize: 14px, fontWeight: 600, lineHeight: 1.35, letterSpacing: -0.005em }
  kpi-figure: { fontSize: 32px, fontWeight: 700, lineHeight: 1.15, letterSpacing: -0.025em }
  kpi-caption: { fontSize: 12px, fontWeight: 400, lineHeight: 1.35 }
  body: { fontSize: 14px, fontWeight: 400, lineHeight: 1.5 }
  label: { fontSize: 13px, fontWeight: 500, lineHeight: 1.3 }
  caption: { fontSize: 12px, fontWeight: 400, lineHeight: 1.4 }

rounded:
  xs: 6px
  sm: 8px
  md: 12px
  lg: 14px
  pill: 999px

spacing:
  density: high
  xs: 4px
  sm: 8px
  md: 12px
  base: 16px
  lg: 20px
  xl: 24px
  gutter: 16px
  card-padding: 16px
---

# Clearday Transit — Design System Portal MTA Subway NYC

## 1. Tujuan & Prinsip Desain

Portal ini menyajikan data operasional, hasil pemodelan Machine Learning (prediksi 30 hari & segmentasi klaster), serta pemantauan keterlambatan kereta real-time (GTFS-RT) untuk **MTA Subway New York City** di dua permukaan yang selaras:

1. **Apache Superset 6.1 (Portal BI Utama):** 4 dashboard tertaut (`mta-nyc-elt`, `mta-nyc-etl`, `mta-nyc-live-gtfs`, dan `mta-nyc-ridership`).
2. **Streamlit (`pipeline/app/streamlit_app.py`):** Web app eksplorasi interaktif dan uji inferensi model ML langsung.

### Prinsip Utama (Light Mode Menyeluruh)
- **Light Mode konsisten di semua halaman** (termasuk `Live GTFS-RT`): memaksimalkan keterbacaan angka padat, selaras dengan Streamlit, dan tetap tajam saat diproyeksikan di layar presentasi.
- **Flat & Hairline:** pisahkan kartu dari kanvas `#F8FAFC` menggunakan latar `#FFFFFF` dan garis tepi `1px solid #E2E8F0` — tanpa bayangan berat, tanpa dekorasi marketing, tanpa blur berlebihan.
- **Angka selalu terbaca instan:** semua KPI, tabel, dan label sumbu wajib memakai `font-variant-numeric: tabular-nums lining-nums`.
- **Warna bermakna, bukan hiasan:** setiap warna melambangkan peran data yang sama di seluruh grafik dan dashboard.
- **Aksesibilitas (WCAG AA):** kontras teks minimal `4.5:1` (`#0F172A` / `#475569` di atas `#FFFFFF`), dan setiap status (Padat/Normal, Lolos/Ditolak, ETL/ELT) wajib memiliki teks label selain warna.
- **Tanpa emoji sebagai ikon:** gunakan teks bersih, pill badge, atau ikon SVG tipis (`1.5px` stroke).

---

## 2. Sistem Warna Semantik

| Peran | Token | Hex | Pemakaian Wajib |
| --- | --- | --- | --- |
| Kanvas halaman | `surface` | `#F8FAFC` | Latar belakang kanvas dashboard |
| Permukaan kartu | `surface-card` | `#FFFFFF` | Kartu KPI, kartu grafik, tabel, panel filter |
| Permukaan sekunder | `surface-tray` | `#EEF2F8` | Header tabel, chip netral, nav pill tidak aktif |
| Garis batas | `hairline` | `#E2E8F0` | Border kartu `1px`, pemisah baris tabel |
| Teks utama | `on-surface` | `#0F172A` | Judul dashboard, angka KPI, judul grafik |
| Teks sekunder | `on-surface-variant` | `#475569` | Subjudul KPI, catatan konteks, label sumbu |
| Utama / Data Aktual / ETL | `primary` | `#1257E3` | Seri utama penumpang, jalur **ETL**, Prediksi ML, klaster **Perkantoran**, link aktif |
| Jalur ELT / Normal / Permukiman | `teal` | `#0D9488` | Jalur **ELT**, status Normal, klaster **Permukiman**, indikator Live |
| Sorotan / Pusat Transit | `amber` | `#D97706` | Klaster **Pusat Transit**, akhir pekan, sorotan peringatan ringan |
| Jam Padat (P80) / Telat >5 mnt | `coral` | `#E11D48` | Ambang sibuk **P80**, kereta terlambat **>5 menit**, status ditolak |

### Aturan Warna Grafik (Superset `label_colors` & Streamlit)
- **Perbandingan jalur (`ETL` vs `ELT`):** `ETL = #1257E3` (Biru Cobalt), `ELT = #0D9488` (Teal).
- **Prediksi ML 24 Jam:** `Prediksi ML = #1257E3` (solid), `Baseline Profil = #64748B` (abu netral), `Ambang P80 = #E11D48` (merah coral).
- **Klaster K-Means (`PCA(2)`):** `Kawasan Perkantoran = #1257E3`, `Pusat Transit = #D97706`, `Kawasan Permukiman = #0D9488`.
- **Jenis Hari & Bayar:** `Hari kerja = #1257E3`, `Akhir pekan = #D97706`; `omny = #1257E3`, `metrocard = #94A3B8`.

---

## 3. Tipografi & Format Angka

- **Judul halaman & tab:** `Figtree` (`600`), rapat (`-0.02em`), tanpa ALL CAPS.
- **Isi, label filter, tabel, dan seluruh angka:** `Inter` (`400/500/600/700`) dengan `font-variant-numeric: tabular-nums`.
- **Judul grafik bersih:** tidak mengulang awalan `[ETL]` / `[ELT]` / `[LIVE]` pada setiap kartu grafik; identitas jalur ditampilkan sekali di bar navigasi portal pada bagian atas.
- **Format angka Indonesia/standar:** pemisah ribuan konsisten (`,.0f`), persentase 1 desimal (`.1%`), metrik evaluasi ML 2–4 desimal (`MAE/RMSE: ,.2f`, `R²/Peak F1/Silhouette: .4f`, `WMAPE: .2%`), keterlambatan dalam menit bertanda (`+.2f`).

---

## 4. Arsitektur Portal & Tata Letak 4 Dashboard Superset

Seluruh dashboard berbagi **Bar Navigasi Portal** yang konsisten di bagian atas agar pengguna bisa berpindah 1 klik tanpa kebingungan jalur aktif:

| Dashboard | Slug | Refresh | Tab / Fokus Utama |
| --- | --- | ---: | --- |
| **Dashboard ELT (Utama)** | `mta-nyc-elt` | `0` (harian) | 1) Ringkasan & Tren · 2) Pola Jam & Tarif · 3) Prediksi ML 30 Hari · 4) Keterlambatan GTFS-RT |
| **Dashboard ETL** | `mta-nyc-etl` | `0` (harian) | Struktur identik membaca skema `etl` + Tab Prediksi ML 30 Hari (pembuktian parity 100%) |
| **Live GTFS-RT** | `mta-nyc-live-gtfs` | `30` dtk | Monitoring keterlambatan per menit `ETL vs ELT`, kereta telat `>5 mnt`, top 12 rute, latensi micro-batch |
| **Snapshot ERA5** | `mta-nyc-ridership` | `0` (tetap) | Benchmark historis Jan–Feb 2026 + cuaca ERA5 + pasangan keterlambatan arsip GTFS-RT |

### Aturan Grid & Kartu Superset v2
1. **Struktur `position_json` wajib valid:**
   - Dashboard bertab (`mta-nyc-elt`, `mta-nyc-etl`, `mta-nyc-ridership`): `ROOT_ID` hanya berisi `TABS-*`; bar navigasi diletakkan di baris paling atas tab.
   - Dashboard tunggal tanpa tab (`mta-nyc-live-gtfs`): `ROOT_ID` hanya berisi `GRID_ID`; seluruh `ROW-*` berada di dalam `GRID_ID`.
2. **Kartu KPI anti-scrollbar & anti-teks berlebih:**
   - Baris KPI memakai 4 kartu sejajar (`width: 3` × 4) atau 3 kartu (`width: 4` × 3), tinggi `16` unit.
   - Judul KPI maksimal **2–3 kata** (≤22 karakter) agar selalu 1 baris, sejajar horizontal, dan tidak pernah terpotong `...`.
   - Tidak memakai subjudul filler yang mengulang judul; subjudul hanya dipakai bila memberi satuan atau konteks penting (`menit`, `detik`, `holdout 28 hari`).
   - Ukuran `header_font_size: 0.34` dan `subheader_font_size: 0.14` + CSS `overflow: hidden`.
3. **Hierarki visual Cockpit (ala Streamlit, sidebar filter default tertutup `expand_filters: False`):**
   - Baris 1: Bar Navigasi Portal **1 baris** (`height: 5`), tanpa paragraf penjelasan teknis di bawahnya.
   - Baris 2: Strip 3–4 KPI utama (`height: 15`).
   - Baris 3 (**Cockpit Utama**):
     - Tab `Ringkasan`: **Peta Stasiun NYC 428 titik (`deck_scatter`, OSM)** (`width: 7`, warna = klaster K-Means, ukuran = volume harian) + **Top 12 Stasiun Tersibuk** (`width: 5`), diikuti baris **Tren Harian + Rata-rata Harian per Bulan + Donut Porsi Borough**.
     - Tab `Pola Jam & Tarif`: **Heatmap Kepadatan Jam × Hari (`heatmap_v2`)** (`width: 7`) + **Profil 24 Jam Smooth Spline** (`width: 5`), diikuti **Donut Metode Bayar (`pie`)** + **Kategori Tarif**.
     - Tab `Prediksi ML · 30 Hari`: **Peta Klaster & Ambang P80 NYC (`deck_scatter`)** (`width: 5`) + **Kurva Prediksi 24 Jam vs Baseline & P80** (`width: 7`), diikuti **Prediksi 30 Hari + Donut Klaster + Gauge Jam Padat (`gauge_chart`)**, lalu **Tabel Jadwal Jam Padat + Evaluasi Model & Gate**.
     - Dashboard `Live GTFS-RT`: 4 KPI → **Tren Keterlambatan + Kereta Telat + Gauge Tingkat Tepat Waktu** → **Top 12 Rute Terlambat + Tabel Latensi Micro-Batch**.

---

## 5. Pola Filter & Interaksi UX

1. **Cascading Filter `Borough → Stasiun`:**
   - Filter `Stasiun` wajib memiliki `cascadeParentIds` menunjuk ke filter `Borough`. Memilih `Brooklyn` otomatis menyaring dropdown `Stasiun` hanya untuk stasiun di Brooklyn — mencegah kombinasi mustahil (`No data`).
2. **Isolasi Scope Waktu Historis vs Prediksi ML (Maks 6 filter aktif per tab):**
   - `Periode Historis` hanya berlaku pada tab historis (`Ringkasan & Tren`, `Pola Jam & Tarif`, `Keterlambatan GTFS-RT`).
   - Tab `Prediksi ML · 30 Hari` memakai 4 filter khusus (`Rentang Hari 1/3/7/14/30`, `Tanggal Prediksi`, `Jam 00–23`, `Tipe Kawasan`) + 2 filter bersama (`Borough`, `Stasiun`) sehingga sidebar tetap bersih tanpa scrollbar.
3. **Default Tahan Jeda di Live GTFS-RT:**
   - Rentang default `24 hours ago : now` dengan auto-refresh **30 detik** agar responsif namun tidak langsung kosong bila stream sempat jeda beberapa jam.

---

## 6. Checklist Kualitas Sebelum Rilis

- [ ] Seluruh dashboard menggunakan **Light Mode** (`#F8FAFC` canvas, `#FFFFFF` card, `1px solid #E2E8F0` border).
- [ ] Tidak ada awalan `[ETL]` / `[ELT]` / `[LIVE]` yang berulang di judul grafik.
- [ ] Tidak ada scrollbar vertikal/horizontal di kartu KPI (`big_number_total`).
- [ ] Filter `Stasiun` tersambung (*cascading*) ke filter `Borough`.
- [ ] Warna grafik konsisten lewat `label_colors` (`ETL` biru, `ELT` teal, `Ambang P80` coral, `Baseline` abu).
- [ ] Tidak ada emoji sebagai ikon; status selalu menyertakan teks label.
- [ ] Seluruh grafik lolos uji kueri live Superset (`POST /api/v1/chart/data`) dan unit test `ci.test_dashboard_release`.
