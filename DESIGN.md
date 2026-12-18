---
version: 4.0
name: Monochromatic MTA Cobalt (Modern Sans Executive)
product: MTA Subway NYC Big Data Portal (Apache Superset + Streamlit)
mode: light-only
inspiration: "Monochromatic Editorial BI × MTA NYC Subway Identity × Emil Kowalski Design Engineering"
description: >
  Cohesive single-family monochromatic MTA Cobalt (#0039A6) executive dashboard
  on a soft Cobalt-tinted light canvas (#EDF2FA) with floating pure-white cards
  (#FFFFFF), zero decorative top/left strips, zero filler ALL-CAPS pills, bold
  left-side custom SVG vector icons (CSS data:image/svg+xml), Plus Jakarta Sans
  typography, Bos-friendly Indonesian copy (zero infrastructure jargon), an
  auto-updating Ringkasan Eksekutif narrative card, and zero-stutter GPU
  micro-interactions.
colors:
  # Monochromatic Cobalt Surfaces & Hairlines (Flat Solid Colors — Zero Gradients)
  surface: "#EDF2FA"
  surface-card: "#FFFFFF"
  surface-sub: "#F4F7FC"
  surface-tint: "#EDF3FC"
  hairline: "rgba(0, 57, 166, 0.11)"
  on-surface: "#0F172A"
  on-surface-variant: "#334155"
  on-surface-muted: "#64748B"

  # 1 Signature Monochromatic Ramp (MTA Cobalt)
  accent-deep: "#002266"      # Deep Cobalt — Top rank / Borough #1
  accent-primary: "#0039A6"   # MTA Cobalt — Primary KPI, icons, active button, ETL, Manhattan
  accent-step-2: "#2563EB"    # Medium Cobalt — Brooklyn, Pusat Transit
  accent-step-3: "#60A5FA"    # Sky Cobalt — Queens, Kawasan Permukiman, Akhir Pekan
  accent-step-4: "#93C5FD"    # Soft Cobalt — Bronx, Kering
  accent-step-5: "#CBD5E1"    # Mist — Staten Island, Lainnya
  accent-compare: "#0F766E"   # Calm Slate-Teal — ELT when compared side-by-side with ETL

  # Semantic Status (Used ONLY for Real Alerts or Live Pulse)
  status-alert: "#C81E1E"     # Signal Red — ONLY Tingkat Kepadatan / Telat >5 Menit / Padat
  status-live: "#16A34A"      # Emerald — ONLY tiny LIVE 30s pulse dot & Normal status

typography:
  font-family-ui: '"Plus Jakarta Sans", "Segoe UI Variable Display", "Segoe UI", -apple-system, sans-serif'
  font-family-mono: '"IBM Plex Mono", ui-monospace, SFMono-Regular, Menlo, monospace'
  numeric-feature: "tabular-nums lining-nums"
  kpi-title: { fontSize: 12.5px, fontWeight: 700, letterSpacing: -0.015em }
  kpi-value: { fontSize: "clamp(20px, 1.65vw, 26px)", fontWeight: 800, lineHeight: 1.1, letterSpacing: -0.035em, color: "#0039A6" }
  chart-title: { fontSize: 13.5px, fontWeight: 700, letterSpacing: -0.02em }
  body: { fontSize: 13px, fontWeight: 500, lineHeight: 1.55 }

motion:
  ease-out: "cubic-bezier(0.23, 1, 0.32, 1)"
  press-active: "scale(0.97) · 120ms var(--ease-out)"
  entrance: "mtaFadeOnly opacity · 120ms ease-out (zero translateY/clip-path stutter over WebGL & ECharts)"
  tab-underline: "scaleX(0 -> 1) · 180ms var(--ease-out) interruptible GPU underline"
  icon-hover: "background-color #EDF3FC -> #DCE8FB · 140ms ease"
  live-pulse: "mtaLivePulse scale(1 -> 2.3) · 2.2s infinite (ONLY on Live Kereta dot)"
  reduced-motion: "mandatory @media (prefers-reduced-motion: reduce) disables all motion"

rounded:
  sm: 9px
  md: 12px
  lg: 15px
  pill: 999px
---

# Monochromatic MTA Cobalt — Design System Portal MTA Subway NYC

## 1. Prinsip Desain (Versi B — Modern Sans Monokromatik, Nol Strip, Nol Gradasi)

- **Satu Dunia Warna Monokromatik Biru Cobalt MTA (`#0039A6`):** Kanvas biru pucat lembut (`#EDF2FA`), kartu putih bersih (`#FFFFFF`) dengan border halus bernuansa Cobalt, serta turunan biru tua-ke-muda (`#002266` → `#0039A6` → `#2563EB` → `#60A5FA` → `#93C5FD`) untuk seluruh ikon, angka KPI, bar proporsi, peta klaster, dan grafik. Merah `#C81E1E` hanya muncul untuk peringatan nyata (`Tingkat Kepadatan`, `Telat >5 Menit`, `Padat`), dan hijau `#16A34A` hanya untuk indikator aktif `Live Kereta`.
- **Nol Strip, Nol Pill Hiasan, Nol Jargon Teknis (Bahasa Bos):**
  - Semua garis strip atas/kiri kartu (`border-top`, `border-left`), divider garis dalam KPI, dan pill ALL-CAPS dekoratif (`JALUR ELT`, `TRANSIT`, `TAP-TO-PAY`, `CHAMPION`, `DEV. JADWAL`) dihapus total.
  - Setiap kartu KPI memakai **ikon vektor tegas di kiri** (`data:image/svg+xml` via CSS agar 100% aman dari `HTML_SANITIZATION` & CSP `img-src: data:`) dipadu judul sentence-case tegas, angka Cobalt besar (`800`), dan **1 baris konteks hidup dari SQL** (`428 stasiun dalam 701 hari`, `5.2% dari seluruh perjalanan`, `Nirsentuh (MetroCard 10.0%)`, `8,320 penumpang / stasiun`, `-4.1% dibanding hari biasa`).
  - Istilah infrastruktur (`DuckDB`, `MinIO`, `Skema public`, `holdout kronologis`, `telemetri`, `PostgreSQL`) dilarang muncul di kartu manajemen (dijaga unit test `ci/test_dashboard_release.py`).
- **Identitas MTA NYC & Navigasi Terang Menyatu:**
  - Header putih menampilkan **segel bulat `MTA`** Cobalt `#0039A6` di kiri judul bold `Plus Jakarta Sans` (`800`), menyembunyikan metadata bawaan Superset yang berisik.
  - **Level 1 (Portal Switcher Terang `#FFFFFF`):** tombol solid Cobalt `#0039A6` untuk halaman aktif dan tombol terang `#F4F7FC` berikon `↗` untuk pindah antar-URL dashboard (`Analisis Harian (ELT)`, `Batch (ETL)`, `Live Kereta`, `Arsip Cuaca`).
  - **Level 2 (Sub-Tabs):** garis bawah Cobalt `2.5px` dengan animasi `scaleX(0 → 1)` 180ms yang interruptible.
  - **Kartu `Ringkasan Eksekutif` Dinamis:** merangkum angka utama dalam 1 paragraf bahasa eksekutif polos yang ikut ter-update otomatis mengikuti filter Borough, Stasiun, dan Periode.
- **Zero-Stutter Motion (`/emil-design-eng`):** mempertahankan seluruh micro-interaction berbasis GPU ringan (`:active scale(0.97)`, sliding tab underline `180ms`, rotasi chevron dropdown `180deg`, pergeseran `↗` hover, rotasi tombol reload `45deg`, icon box tint shift `140ms`, sonar pulse khusus `Live Kereta`, dan `mtaFadeOnly 120ms`), tanpa animasi `box-shadow`/`translateY`/`clip-path` yang memicu stutter di atas WebGL & ECharts.
- **Peta Polos Fokus NYC:** `Esri World Light Gray Base` (`lat: 40.715`, `lon: -73.935`, `zoom: 10.15`, `autozoom: False`), tanpa label jalan/kota luar, tanpa watermark, tanpa API key.

---

## 2. Fungsi Masing-Masing dari 4 Dashboard Portal

| Dashboard | Slug | Refresh | Fungsi Utama |
| --- | --- | --- | --- |
| **Analisis Harian (ELT)** | `mta-nyc-elt` | Batch harian (`0`) | Dashboard operasional jalur **ELT** (`public`, pembaruan harian otomatis) — data penuh **701+ hari** (428 stasiun), Ringkasan Eksekutif dinamis, Pola Waktu & Tarif, **Prediksi 30 Hari** (filter simpel `Stasiun + Tanggal + Jam`), dan Keterlambatan. |
| **Batch (ETL)** | `mta-nyc-etl` | Batch (`0`) | Dashboard jalur **ETL** (`etl`, pembaruan berkala terpisah) — menampilkan metrik ridership, Ringkasan Eksekutif, Keterlambatan `etl.*`, dan **Prediksi 30 Hari** bersama. |
| **Live Kereta** | `mta-nyc-live-gtfs` | Auto-refresh **30 detik** | Perbandingan langsung **ETL vs ELT** real-time: KPI ikon kiri berdampingan ETL vs ELT, keterlambatan per menit (`row_limit: 5000`), kereta telat >5 menit, tingkat tepat waktu, dan ringkasan kecepatan jalur data. |
| **Arsip Cuaca** | `mta-nyc-ridership` | Arsip (`0`) | Dashboard arsip khusus periode **Jan–Feb 2026** untuk analisis dampak **cuaca hujan (ERA5)** dan arsip keterlambatan awal. |
