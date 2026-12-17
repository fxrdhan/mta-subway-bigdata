---
version: 3.0
name: NYC Transit Signage
product: MTA Subway NYC Big Data Portal (Apache Superset + Streamlit)
mode: light-only
inspiration: "Massimo Vignelli MTA Subway Signage (1970) × Linear / Vercel Analytics"
description: >
  Authentic NYC Subway transit-inspired light design system for the MTA Subway
  NYC Big Data portal. Built on crisp subway-tile off-white (#F4F5F7), pure
  white cards with 1px Vignelli hairlines, deep Helvetica-style ink (#0A0D14),
  and purposeful official MTA subway line colors (IND Blue #0039A6, Lexington
  Green #00933C, IND Orange #FF6319, IRT Red #EE352E, BMT Gold #FCCC0A).
  Zero generic BI templates, zero Excel-style tables, zero world-map clutter.
colors:
  # Official MTA Subway Line Accents (Functional Semantics)
  mta-blue: "#0039A6"       # A/C/E — Primary data, ETL, Kawasan Perkantoran, Active Nav
  mta-green: "#00933C"      # 4/5/6 — ELT, Normal/On-time, Champion Active, Permukiman
  mta-orange: "#FF6319"     # B/D/F/M — Pusat Transit, Akhir Pekan, Transfer
  mta-red: "#EE352E"        # 1/2/3 — Jam Padat (>=P80), Kereta Telat (>5 mnt), Alert
  mta-gold: "#FCCC0A"       # N/Q/R/W — Highlight / Akurasi ML (paired with #0A0D14 ink)

  # Surfaces & Hairlines (Subway Tile Light Mode Only)
  surface: "#F4F5F7"
  surface-card: "#FFFFFF"
  surface-tray: "#EEF1F6"
  hairline: "#E2E5EC"
  hairline-strong: "#CBD2E0"
  on-surface: "#0A0D14"
  on-surface-variant: "#4B5563"
  on-surface-muted: "#6B7280"

  # Soft Semantic Tints (for Pills & Soft-Bars)
  tint-blue: "rgba(0, 57, 166, 0.10)"
  tint-green: "rgba(0, 147, 60, 0.11)"
  tint-orange: "rgba(255, 99, 25, 0.11)"
  tint-red: "rgba(238, 53, 46, 0.11)"
  tint-gold: "rgba(252, 204, 10, 0.18)"

typography:
  font-family: '"Inter", "Helvetica Neue", Helvetica, system-ui, -apple-system, sans-serif'
  numeric-feature: "tabular-nums lining-nums"
  kpi-kicker: { fontSize: 11px, fontWeight: 700, letterSpacing: 0.06em, textTransform: uppercase }
  kpi-value: { fontSize: 28px, fontWeight: 700, lineHeight: 1.12, letterSpacing: -0.03em }
  chart-title: { fontSize: 13.5px, fontWeight: 600, letterSpacing: -0.01em }
  body: { fontSize: 13px, fontWeight: 400, lineHeight: 1.45 }
  pill: { fontSize: 11px, fontWeight: 600, lineHeight: 1.2 }

rounded:
  sm: 8px
  md: 12px
  lg: 14px
  pill: 999px
---

# NYC Transit Signage — Design System Portal MTA Subway NYC

## 1. Identitas Visual (Anti-Template)

Mengikuti prinsip `/design-taste-frontend` (*terasa dibuat khusus untuk klien, bukan template BI polosan*):
- **DNA MTA Subway NYC:** setiap kartu KPI memiliki **garis aksen 3,5px warna jalur resmi MTA** di tepi atas dan **bullet bulat khas papan stasiun NYC** (`A` biru, `F` oranye, `6` hijau, `1` merah, `N` kuning) — langsung dikenali dalam 1 detik tanpa dekorasi norak.
- **Light Mode Menyeluruh:** kanvas keramik subway terang `#F4F5F7`, kartu putih `#FFFFFF`, garis batas `1px #E2E5EC`, teks hitam pekat `#0A0D14` (kontras > 12:1).
- **Tanpa Tampilan Excel:** semua daftar jadwal jam padat, evaluasi model ML, rincian stasiun terlambat, dan status streaming dirender menggunakan **Handlebars custom card & Vercel Soft-Bar** — tidak ada grid tabel Excel, tidak ada *"Show 8 entries per page"*, tidak ada pagination angka panjang.
- **Tanpa Peta Jalan Tol 1 Dunia:** peta stasiun menggunakan basemap polos tanpa teks luar kota (`Esri World Light Gray Base`, tanpa API key & tanpa watermark) yang di-zoom ketat ke 5 borough NYC (`40.715, -73.935`, `zoom: 10.15`) sehingga yang tampil murni siluet daratan/sungai NYC dan 428 titik stasiun.
- **Tanpa Grafik Membingungkan Awam:** tidak menggunakan heatmap matriks rumit; pola waktu disajikan lewat **Penumpang per Hari (Senin–Minggu)** dan **Porsi Zona Waktu (Pagi, Siang, Sore, Malam, Dini Hari)** yang langsung terbaca dalam 2 detik.

---

## 2. Pemetaan Warna Resmi MTA Subway

| Jalur MTA | Hex | Peran Semantik di Portal |
| --- | --- | --- |
| **IND Blue (A·C·E)** | `#0039A6` | Data utama, jalur **ETL**, Prediksi ML, klaster **Perkantoran**, link aktif |
| **Lexington Green (4·5·6)** | `#00933C` | Jalur **ELT**, status **Normal / Tepat Waktu / Champion Aktif**, klaster **Permukiman**, OMNY |
| **IND Orange (B·D·F·M)** | `#FF6319` | Transfer, akhir pekan, klaster **Pusat Transit** |
| **IRT Red (1·2·3)** | `#EE352E` | **Jam Padat (≥P80)**, **Kereta Terlambat (>5 mnt)**, ambang batas sibuk |
| **BMT Gold (N·Q·R·W)** | `#FCCC0A` | Aksen akurasi model `R²` & sorotan khusus (teks wajib `#0A0D14`) |

---

## 3. Arsitektur 4 Dashboard & UX Ramah Pengguna

1. **Dashboard ELT (`mta-nyc-elt`) & Dashboard ETL (`mta-nyc-etl`) — Refresh `0` (batch harian):**
   - **Tab 1 · Ringkasan (Cockpit):** Bar navigasi 1 baris → 4 **MTA Signage KPI Card** → **Peta NYC Bersih (428 Stasiun)** (`width: 7`) + **Top 12 Stasiun Tersibuk** (`width: 5`) → **Tren Harian** + **Rata-rata Harian per Bulan** + **Donut Porsi Borough**.
   - **Tab 2 · Pola Waktu & Tarif:** **Penumpang per Hari (Senin–Minggu)** + **Porsi Zona Waktu (Pagi/Siang/Sore/Malam/Dini Hari)** + **Profil 24 Jam (Kerja vs Akhir Pekan)** + **Donut Metode Bayar** + **Kategori Tarif**.
   - **Tab 3 · Prediksi ML (30 Hari):**
     - **Filter UX 1-Klik (tanpa popup `Edit time range`):** `Rentang Hari` (`1 Hari`, `2–3 Hari`, `4–7 Hari`, `8–14 Hari`, `15–30 Hari`), `Pilih Tanggal` (`03 Dec (Thu)`, dst. dropdown biasa), `Borough → Stasiun` (*cascading*), `Jam (00–23)`, `Tipe Kawasan`.
     - **Visual:** 4 MTA KPI Card → **Peta Klaster NYC Bersih** + **Kurva Prediksi 24 Jam vs Baseline & P80** → **Prediksi 30 Hari** + **Donut Klaster K-Means** + **Gauge Jam Padat (%)** → **Kartu Soft-Bar Jadwal Jam Padat** + **Kartu Evaluasi Model & Champion–Challenger Gate** (bukan tabel Excel).
   - **Tab 4 · Keterlambatan GTFS-RT:** Link 1 baris ke Live 30 dtk → 3 MTA KPI Card → **Tren Keterlambatan per Jam** + **Top 12 Rute Terlambat** → **Daftar Stasiun Terlambat dengan Bullet Rute MTA**.
2. **Live GTFS-RT (`mta-nyc-live-gtfs`) — Auto-Refresh `30` detik:**
   - 4 MTA KPI Card → **Keterlambatan · ETL vs ELT** + **Kereta Telat >5 Mnt** + **Gauge Tepat Waktu (%)** → **Top 12 Rute Terlambat** + **Kartu Kesehatan & Latensi Micro-Batch ETL vs ELT**.
3. **Snapshot ERA5 (`mta-nyc-ridership`):** Dipertahankan utuh untuk perbandingan cuaca ERA5 Jan–Feb 2026.

---

## 4. Checklist Sebelum Rilis

- [ ] Seluruh dashboard Light Mode `#F4F5F7` + kartu `#FFFFFF` + garis warna MTA Subway.
- [ ] Peta memakai basemap polos tanpa label kota luar (`Esri World Light Gray Base`) dan di-zoom pas ke NYC.
- [ ] Tidak ada heatmap matriks membingungkan dan tidak ada popup `Edit time range` di Tab Prediksi ML.
- [ ] Tidak ada tabel bergaya Excel di dashboard operasional (semua daftar memakai Handlebars Soft-Bar / status cards).
- [ ] Seluruh KPI card memakai template MTA Signage dengan bullet jalur, angka `tabular-nums`, dan pill konteks.
- [ ] Lolos `ci.test_dashboard_release` + inspeksi visual langsung di browser `1440×900`.
