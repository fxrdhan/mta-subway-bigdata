---
version: 3.3
name: NYC Transit Editorial (One System)
product: MTA Subway NYC Big Data Portal (Apache Superset + Streamlit)
mode: light-only
inspiration: "Massimo Vignelli NYC Subway Precision × Figma / Linear / Vercel Editorial Discipline"
description: >
  Disciplined single-accent light design system for the MTA Subway NYC Big Data
  portal. Built on 90% cool-stone neutrals (#F5F6F8 canvas, #FFFFFF cards,
  #E5E7EB hairlines, #0F172A obsidian ink), ONE primary Cobalt accent (#0039A6)
  with tonal Cobalt/Slate steps for multi-category data, calm Slate-Teal
  (#0F766E) strictly for ETL-vs-ELT comparison, Signal Red (#DC2626) strictly
  for real congestion/delay alerts, and a tiny Emerald (#16A34A) dot strictly
  for live/champion status. Zero rainbow soup, zero violet/yellow/orange noise,
  zero overlapping donut numbers, zero stock-Superset header clutter.
colors:
  # 90% Neutral Surfaces & Hairlines (Light Mode Only, Flat Solid Surfaces — Zero Gradients)
  surface: "#F2F4F8"
  surface-card: "#FFFFFF"
  surface-tray: "#E9EDF3"
  surface-sub: "#F8FAFC"
  hairline: "#E5E7EB"
  hairline-strong: "#CBD5E1"
  on-surface: "#0F172A"
  on-surface-variant: "#475569"
  on-surface-muted: "#64748B"

  # 1 Signature Accent + Tonal Ramp (No Rainbow Palette)
  accent-primary: "#0039A6"   # MTA Cobalt — Primary data, ETL, Manhattan, Perkantoran
  accent-step-2: "#2563EB"    # Medium Cobalt — Brooklyn, Pusat Transit
  accent-compare: "#0F766E"   # Calm Slate-Teal — ELT when compared side-by-side with ETL
  accent-step-3: "#64748B"    # Cool Slate — Queens, Permukiman, Akhir Pekan
  accent-step-4: "#94A3B8"    # Silver Slate — Bronx, Baseline
  accent-step-5: "#CBD5E1"    # Mist Slate — Staten Island, MetroCard

  # Semantic Status (Used ONLY for Real Alerts or Active Status)
  status-alert: "#DC2626"     # Signal Red — ONLY Jam Padat (>=P80) & Kereta Telat (>5 mnt)
  status-live: "#16A34A"      # Emerald — ONLY tiny LIVE 30s dot & CHAMPION AKTIF badge

typography:
  font-family-ui: '"Inter", -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif'
  font-family-mono: '"IBM Plex Mono", ui-monospace, SFMono-Regular, Menlo, monospace'
  numeric-feature: "tabular-nums lining-nums"
  kpi-kicker: { fontSize: 10.5px, fontWeight: 700, letterSpacing: 0.04em, textTransform: uppercase }
  kpi-value: { fontSize: "clamp(20px, 1.65vw, 26px)", fontWeight: 700, lineHeight: 1.1, letterSpacing: -0.035em }
  chart-title: { fontSize: 13.5px, fontWeight: 600, letterSpacing: -0.02em }
  body: { fontSize: 12.5px, fontWeight: 500, lineHeight: 1.4 }

motion:
  ease-out: "cubic-bezier(0.23, 1, 0.32, 1)"
  press-active: "scale(0.97) · 120ms var(--ease-out)"
  entrance: "mtaEnter translateY(6px) + opacity · 240ms var(--ease-out) non-uniform stagger"
  bar-reveal: "mtaBarReveal clip-path inset(0 100% 0 0) -> inset(0 0 0 0) · 300ms var(--ease-out)"
  live-pulse: "mtaLivePulse scale(1 -> 2.3) · 2.2s infinite (ONLY on LIVE 30s dot)"
  reduced-motion: "mandatory @media (prefers-reduced-motion: reduce) fallback to 150ms opacity fade"

rounded:
  sm: 7px
  md: 11px
  lg: 14px
  pill: 999px
---

# NYC Transit Editorial — Design System Portal MTA Subway NYC

## 1. Prinsip Desain (`/design-taste-frontend` — One System)

- **Disiplin Warna (Bukan Warna-Warni Pelangi):** 90% layar adalah netral terang (`#F5F6F8` + `#FFFFFF` + tinta `#0F172A`), dengan **1 aksen utama Cobalt `#0039A6`** dan gradasi Cobalt→Slate untuk kategori jamak. Merah `#DC2626` **hanya** muncul pada peringatan nyata (`Jam Padat ≥P80`, `Telat >5 mnt`), dan hijau `#16A34A` **hanya** pada indikator kecil `LIVE · 30 DTK` / `CHAMPION AKTIF`. Tidak ada kuning, oranye, ungu, atau warna pelangi bawaan Superset.
- **Identitas Unik (Bukan Template Superset Bawaan):**
  - Chrome bawaan Superset yang berisik (`Published`, `Not available`, `3 minutes ago`, bintang) disembunyikan.
  - **Hierarki Navigasi 2 Tingkat yang Tegas:**
    - **Level 1 (Atas — Portal Switcher Obsidian `#0F172A`):** diletakkan di baris paling atas (`GRID_ID[0]`, satu kali per dashboard, persis di atas sub-tab) dengan label `MTA · PORTAL`, pill aktif putih bersih, ikon **`↗`** pada 3 link dashboard lain (penanda pindah URL dashboard), dan 1 titik hijau kecil khusus `Live GTFS-RT`.
    - **Level 2 (Bawah — Editorial Underline Sub-Tabs):** tab sub-halaman instan dalam 1 dashboard memakai garis bawah Cobalt `2.5px` (`#0039A6`) tanpa pill abu-abu, sehingga langsung terbedakan secara visual dari bar portal di atasnya.
  - **Executive Header & Surface Elevation (Arah A — Stripe / Linear, Zero Gradients):**
    - Judul dashboard tebal `700` dengan batang aksen vertikal Cobalt `#0039A6` di kiri di atas header putih ber-elevasi halus.
    - Semua permukaan memakai warna solid bersih (tanpa `linear-gradient`/`radial-gradient`), kartu `#FFFFFF` mengangkat di atas canvas `#F2F4F8` lewat *layered shadow* 2 lapis + *micro-lift* `translateY(-1px)` saat hover di pointer presisi.
  - **Panel Filter Kiri — Executive Control Rail (`#FFFFFF`):** tetap di sisi kiri (vertical sidebar) dengan padding konsisten `16px` sejajar header, *right elevation shadow*, tanpa garis divider melayang, label uppercase `10.5px`, input recessed `#F8FAFC` → `#FFFFFF` ber-focus halo Cobalt, serta tombol `Apply filters` Cobalt solid dengan top hairline highlight & `:active scale(0.97)`.
  - Kartu KPI editorial seragam dengan **micro-progress rail** pada metrik rasio/akurasi (`OMNY`, `Jam Padat`, `R²`, `Telat >5 mnt`) serta proteksi `white-space: nowrap` + ellipsis agar tidak pernah wrap/terpotong saat sidebar filter 260px dibuka.
- **Zero Angka Keluar Jalur / Terpotong:**
  - `Porsi per Borough` & `Klaster K-Means` memakai **Handlebars Proportional Share Cards** (bar proporsional Cobalt/Slate + angka & `%` rata kanan), menggantikan donut sempit yang angkanya keluar jalur.
  - `Pangsa Metode Bayar` (hanya 2 irisan: OMNY vs MetroCard) memakai donut berlabel `%` di luar ring dengan garis penunjuk rapi.
  - Nama stasiun terpanjang (`Times Sq-42 St`) diringkas bersih tanpa `...`.
- **Tipografi & Motion (`/emil-design-eng`):** Pairing bawaan Superset `Inter` (UI & display KPI `700`) + `IBM Plex Mono` (kode model, badge, angka metrik teknis, jam), custom `--ease-out: cubic-bezier(0.23, 1, 0.32, 1)`, press feedback `:active scale(0.97)`, GPU-only staggered entrance + `clip-path` bar reveal, sonar pulse khusus titik `LIVE · 30 DTK`, hover digate `@media (hover: hover) and (pointer: fine)`, dan fallback `@media (prefers-reduced-motion: reduce)`.
- **Performa & Kejelasan Grafik:** `FileSystemCache` (`300s` untuk batch/ML, `15s` khusus Live GTFS-RT) + Gunicorn `--threads 4`; `Rata-rata Harian per Minggu` (`P1W`) menggantikan zig-zag harian di kolom sempit; label rute diperjelas menjadi `Jalur 3`, `Jalur A`, dst.
- **Peta Polos Fokus NYC:** `Esri World Light Gray Base` (`lat: 40.715`, `lon: -73.935`, `zoom: 10.15`, `autozoom: False`), tanpa label jalan/kota luar, tanpa watermark, tanpa API key.

---

## 2. Fungsi Masing-Masing dari 4 Dashboard Portal

| Dashboard | Slug | Refresh | Fungsi Utama |
| --- | --- | --- | --- |
| **ELT · Harian** | `mta-nyc-elt` | Batch harian (`0`) | Dashboard operasional jalur **ELT** (`public`, batch harian otomatis **CronJob DuckDB + MinIO Parquet**) — data penuh **701+ hari** (428 stasiun), Pola Waktu, Distribusi & Tarif, **Prediksi ML 30 hari** (1 model bersama layer silver, filter simpel `Stasiun + Tanggal + Jam`), dan keterlambatan GTFS-RT. |
| **ETL · Batch** | `mta-nyc-etl` | Batch (`0`) | Dashboard jalur **ETL** (`etl`, batch jalur ETL dengan jadwal pembaruan terpisah dari CronJob harian) — menampilkan metrik ridership, distribusi, keterlambatan GTFS-RT `etl.*`, dan **Prediksi ML 30 hari** bersama. |
| **Live GTFS-RT · 30 dtk** | `mta-nyc-live-gtfs` | Auto-refresh **30 detik** | Perbandingan streaming **Spark ETL vs Spark ELT** real-time: KPI berdampingan ETL vs ELT (tanpa penjumlahan ganda), keterlambatan per menit (`row_limit: 5000`), kereta telat >5 menit, tingkat tepat waktu, dan latensi micro-batch. |
| **Arsip Cuaca ERA5** | `mta-nyc-ridership` | Arsip (`0`) | Dashboard arsip khusus periode **Jan–Feb 2026** untuk analisis dampak **cuaca hujan (ERA5)** dan arsip keterlambatan GTFS-RT awal (judul temuan & konteks laporan dipertahankan utuh, dilengkapi nav bar portal). |
