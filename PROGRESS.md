# Progress & Catatan Arsitektur — MTA Subway Big Data (Kelompok 5 · TK47G06)

Dokumen hidup (*single source of truth*) yang merangkum seluruh progress pengerjaan, proses optimasi model ML, keputusan arsitektur/infrastruktur, dan bahan laporan/presentasi Tubes.

> **Terakhir diperbarui:** 18 Desember 2026  
> **Branch aktif:** `fix/superset-csp-and-executive-ui` (PR #15 OPEN — berbasis `origin/main` commit `d3acfac`, setelah PR #13 & PR #14 di-merge)  
> **URL Produksi:** `https://superset.ismilelab-telu.com/superset/dashboard/mta-nyc-elt/` · `https://mta.ismilelab-telu.com/`  
> **Preview Lokal:** `http://127.0.0.1:8088/superset/dashboard/mta-nyc-elt/` (container Docker `mta-superset-preview`)

---

## 1. Status Progress Keseluruhan

### Selesai
- [x] **Fase 1 — Batch ELT Pipeline (`96a3c76`, Firdaus Arif R):**
  - Jalur `NY Open Data SODA API → MinIO (Bronze → Silver → Gold, Parquet) → PostgreSQL` dengan DuckDB.
  - Mekanisme *incremental fingerprint check* harian (`ingest_day`) & 12 aturan kualitas data (`Pass 1` cek *blocking*, `Pass 2` tulis Silver & Gold).
  - CronJob Kubernetes harian `mta-batch-elt` (`01:00 UTC`).
- [x] **Fase 2 — Dashboard Awal & Training Mingguan (`b3a9001`, `a92b633`, Firdaus Arif R):**
  - Aplikasi Streamlit terhubung ke PostgreSQL (akun read-only `mta_grafana`) dengan dukungan pilih sumber (`public`, `etl`, `elt`).
  - CronJob Kubernetes mingguan `mta-train` (`Senin 03:00 UTC`).
- [x] **Fase 3 — Ekspansi Fitur Analitik & Redesign Dashboard (`c8b8e5a`, `005eba6`, PR #6, Bil):**
  - Jembatan GTFS `public.dim_gtfs_stop` (496 `stop_id` dari NY Open Data `5f5g-n3cz`), klastering K-Means, ambang P80, dan redesign total UI Streamlit (tema putih bersih, peta siluet 5 borough NYC, Vercel Soft-Bar, Popover, kartu kawasan hybrid, grafik SVG spline interaktif, dan scatter skala log).
- [x] **Infrastruktur CI/CD, Superset Awal & Laporan Tubes (`PR #7–#12`, Firdaus Arif R):**
  - Woodpecker CI (`ci/`), `.github/CODEOWNERS` (`* @fxrdhan @MonyetttRindam`), `ci/release-files.json`, rilis terverifikasi via GitHub Actions → Woodpecker, Superset awal (`tubes/superset/`), dan laporan Tubes 30 halaman (`src/tubes_report.py`).
- [x] **Fase 4 — Optimasi ML Pipeline, PCA+K-Means, Champion–Challenger Gate & Batch Prediction 30 Hari (`8d40c17`, PR #13 MERGED, Bil):**
  - Sinkronisasi data penuh **701 hari** (`46.881.412` baris silver, `428` stasiun, `2025-01-01` s.d. `2026-12-02`) dari MinIO server lab untuk eksperimen & validasi lokal yang identik dengan produksi.
  - Penghilangan *in-sample target leakage* lewat *blocked out-of-fold (leave-one-block-out, 5 blok kronologis)* target encoding di dalam `train_df`, pematian random `early_stopping`, dan downcast memori (`float32`/`category`, DataFrame 7,2 juta baris hanya ~108 MB).
  - Investigasi tuntas 6 stasiun anomali K-Means + eksperimen 11 representasi fitur → mengunci **`PCA(2)` dari 48D (83,39% variansi) + K-Means (`k=3`)** (Silhouette naik **`0,3330 → 0,4561`**, 6/6 landmark NYC 100% akurat).
  - Hyperparameter tuning sistematis pakai split kronologis terpisah **`Train → Val → Test`** (8 kandidat) + penambahan fitur **`holiday_tier`** (0–3) & **`is_post_peak_holiday`** + benchmark pembanding lintas keluarga model (`PoissonRegressor` GLM, `Ridge`, `MLPRegressor` vs `HistGradientBoosting`).
  - Penambahan **Champion–Challenger Gate** di `train.py` + tabel Gold baru `mart_ml_forecast` (**Batch Prediction 30 hari = 308.160 baris**) dan `mart_ml_metrics`.
  - Sinkronisasi inferensi v2 (15 fitur, *backward-compatible* v1), penambahan Silhouette `k=2..5` & metrik lengkap di expander teknis, serta tabel **Riwayat Model ML (5 Training Terakhir)** di Tab `Status Sistem` Streamlit.
  - Update `pipeline/k8s/train.yaml` (`--days 730`), `ci/verify-jobs.py` (kompatibel `--days 365` & `--days 730`), dan `ci/test-jobs.py`.
- [x] **Fase 5A — Pemisahan 4 Dashboard Portal Superset & Logika Prediksi Eksekutif (`d3acfac`, PR #14 MERGED, Bil):**
  - Memisahkan portal Superset menjadi **4 dashboard tertaut** di satu portal (`tubes/superset/provision_dashboard.py`): `mta-nyc-elt` (Analisis Harian ELT, 701+ hari), `mta-nyc-etl` (Batch ETL, 701+ hari), `mta-nyc-live-gtfs` (Live Kereta ETL vs ELT, auto-refresh 30 detik), dan `mta-nyc-ridership` (Arsip Cuaca ERA5 Jan–Feb 2026).
  - Menyederhanakan alur filter Tab Prediksi 30 Hari ala Streamlit (**Stasiun + Pilih Tanggal + Jam 00–23**, tanpa konflik `horizon_bucket`) dengan rumus agregasi *network-aware* (`SUM / COUNT(DISTINCT ...)`), sehingga total 428 stasiun maupun 1 stasiun spesifik 100% sinkron dengan kurva 24 jam.
  - Memperbaiki *Top 6 Stasiun Tersibuk* (6 stasiun unik per jam, bukan duplikat Times Sq), kartu *Riwayat Performa Model*, peta polos fokus NYC (`Esri World Light Gray Base`), dan panel filter kiri vertikal.
- [x] **Fase 5B — Hotfix CSP Produksi, Zero-Stutter Motion & Redesign Monochromatic MTA Cobalt (`PR #15 OPEN`, branch `fix/superset-csp-and-executive-ui`, Bil):**
  - **Hotfix CSP Produksi (`tubes/superset/k8s/superset_config.py`):** menambahkan `'unsafe-eval'` pada `script-src` agar seluruh chart `handlebars` Superset berjalan mulus di `superset.ismilelab-telu.com` (sebelumnya diblokir CSP).
  - **Redesign UI Eksekutif — Versi B (`Monochromatic MTA Cobalt`, `DESIGN.md` v4.0):**
    - Font **Plus Jakarta Sans** di atas kanvas biru pucat lembut (`#EDF2FA`) + kartu putih bersih (`#FFFFFF`), **nol gradasi**, **nol strip** atas/kiri, **nol pill hiasan ALL-CAPS**, dan **nol jargon infrastruktur** (`DuckDB`, `MinIO`, `Skema public`, `holdout kronologis`, `telemetri`, `CHAMPION`, `PostgreSQL` dijaga unit test).
    - Header putih dengan segel bulat `MTA` Cobalt + Portal Switcher terang (tombol solid Cobalt aktif vs tombol terang berikon `↗`).
    - Seluruh kartu KPI memakai **ikon vektor SVG kiri** (`data:image/svg+xml` via CSS, aman dari `HTML_SANITIZATION=True` & CSP `img-src: data:`) + **konteks dinamis langsung dari SQL** (`428 stasiun dalam 701 hari`, `5.2% dari seluruh perjalanan`, `Nirsentuh (MetroCard 10.0%)`, `8,321 penumpang / stasiun`, `-4.5% dibanding hari biasa`, `97.1%` / `Teruji 28 hari (R² 0.9706)`, `93.4% tetap tepat waktu`).
    - Penambahan kartu **`Ringkasan Eksekutif`** dinamis di Tab Ringkasan yang ikut berubah otomatis sesuai filter Borough, Stasiun, dan Periode.
    - Pembersihan stutter animasi di atas WebGL/ECharts (menghapus animasi `box-shadow`/`translateY`/`clip-path` & konflik `rc-motion`), sambil mempertahankan micro-interaction GPU mulus (`:active scale(0.97)`, garis bawah tab bergeser `180ms`, rotasi chevron `180deg`, hover ikon `↗`, hover tint kotak ikon `140ms`, `mtaFadeOnly 120ms`, sonar pulse `Live Kereta`, serta `prefers-reduced-motion`).
  - Terverifikasi penuh di lokal (`7/7` unit test, `ci/releases.py check`, `151 KB / 256 KB`, seluruh query live Handlebars `QueryContext` OK).

### Pending (Sesi Berikutnya — Siap New Session)
- [ ] **Merge & Verifikasi Produksi PR #15 (`fix/superset-csp-and-executive-ui`):**
  - Review & merge PR #15 ke `origin/main` bersama `@fxrdhan`, lalu pastikan deploy Superset (`provision_dashboard.py`) **dan** rollout `tubes/superset/k8s/superset_config.py` (`'unsafe-eval'`) aktif di klaster K8s.
  - Verifikasi langsung di `https://superset.ismilelab-telu.com/` bahwa ke-4 dashboard (`mta-nyc-elt`, `mta-nyc-etl`, `mta-nyc-live-gtfs`, `mta-nyc-ridership`) terbuka mulus untuk role `Public` tanpa redirect login, seluruh kartu Handlebars + ikon SVG tampil bersih, dan data harian terbaru masuk sesuai jadwal server.
  - Pastikan juga deploy Fase 4 (`Streamlit` + `Training` + patch `--days 730` di `cronjob/mta-train`) sudah aktif sinkron di server lab jika belum dijalankan.
- [ ] **Fase 6 — Update & Lengkapi Laporan Tubes (`src/tubes_report.py`):**
  - Sinkronkan bagian Superset di laporan agar mencerminkan **4 dashboard portal** (`Analisis Harian ELT`, `Batch ETL`, `Live Kereta`, `Arsip Cuaca ERA5`) beserta tangkapan layar tampilan baru *Monochromatic MTA Cobalt*.
  - Tambahkan Bab/Sub-bab Machine Learning lengkap (proses optimasi iteratif `V0 → Final Locked`, tabel benchmark lintas model, bukti `PCA(2)+K-Means`, Batch Prediction 30 hari, Champion–Challenger Gate), serta perbandingan parity & latensi streaming ETL vs ELT.

> **Catatan Alur Kerja Sesi Berikutnya:**
> - Untuk setiap iterasi tampilan Superset, **selalu uji & re-provision di Docker lokal (`http://127.0.0.1:8088`) terlebih dahulu** sebelum commit/push ke GitHub.
> - Jangan commit file catatan lokal `pipeline/EXECUTION_PLAN_ML_SUPERSET.md` dan `pipeline/ML_UPGRADE_CONTEXT.md`.

---

## 2. Proses Optimasi Model Machine Learning (Step-by-Step, Bahan Laporan Tubes)

Seluruh evaluasi akhir menggunakan **data produksi penuh 701 hari** (`2025-01-01` s.d. `2026-12-02`, `7.200.672` baris *station × hour*, `428` stasiun) dengan **Final Test Holdout kronologis 28 hari (`2026-11-05` s.d. `2026-12-02`)** yang mencakup skenario berat dunia nyata: **Veterans Day (11 Nov)**, **Thanksgiving (26 Nov)**, dan **Black Friday (27 Nov)**.

### Langkah 1 — Audit Model Lama (`V0`) & Penghilangan *Target Leakage*
- **Masalah yang ditemukan di `V0` (`--days 365`, 6 fitur):**
  1. `station_mean` & `profile_mean` dihitung dari seluruh set `train` lalu langsung dipakai melatih `train` yang sama (*in-sample target leakage*), sehingga model terlalu bergantung pada `profile_mean` dan gagal menggeneralisasi.
  2. `early_stopping="auto"` memotong validasi secara acak (*random split* pada deret waktu).
  3. Jendela 365 hari (`2025-12-03` s.d. `2026-12-02`) tidak pernah memuat bulan November tahun sebelumnya, sehingga Thanksgiving & Veterans Day asing bagi model.
  4. Tidak membedakan hari spesifik (di NYC era *hybrid work*, Senin & Jumat jauh lebih sepi daripada Selasa–Kamis).
- **Bukti empiris:** Di holdout 28 hari (window latih 365 hari), `V0` hanya mendapat `MAE = 69,61` (hampir sama dengan tebakan polos `profile_mean = 69,88` dan kalah dari `dow_profile_mean = 63,12`; sebagai perbandingan, pada window latih penuh 701 hari di tabel Langkah 4 di bawah, baseline `profile_mean` bernilai `71,41` dan `dow_profile_mean` bernilai `64,95` karena cakupan musim & pola tren 2 tahun).
- **Solusi:**
  - Terapkan *blocked out-of-fold (leave-one-block-out, 5 blok kronologis)* target encoding (`oof_lookups`) di dalam `train_df` untuk `station_mean`, `profile_mean`, dan `dow_profile_mean` (holdout `test_df` 28 hari tetap 100% terpisah), plus `recent_28d_ratio` yang strictly *past-only* (`rolling().shift(1)`).
  - Matikan `early_stopping=False` untuk pelatihan deterministik bebas *leakage*.
  - Perluas jendela latih ke **701 hari (`--days 730`, dibatasi `greatest(min(ts), ...)` agar nol hari kosong buatan)** dengan downcast `float32`/`category` (~108 MB DataFrame).

### Langkah 2 — Investigasi K-Means & Optimasi Representasi Fitur (`PCA(2)` dari 48D)
- **Temuan anomali 6 stasiun:** Anomali 6 stasiun pada uji preview 5 hari ternyata hanya artefak *maintenance* akhir pekan pada tanggal 28 Nov–2 Des. Pada data penuh 701 hari, seluruh 428 stasiun aktif `695–701` hari dan terbagi seimbang. Safeguard imputasi rata-rata akhir pekan tetap dipasang untuk melindungi run jendela pendek.
- **Eksperimen 11 representasi fitur (`k = 3`, 428 stasiun, 701 hari):**

| Representasi Fitur | Sil `k=2` | **Sil `k=3` (↑)** | Sil `k=4` | **DBI `k=3` (↓)** | **CH `k=3` (↑)** | Sebaran Klaster (`k=3`) | Validasi Landmark NYC |
|---|---:|---:|---:|---:|---:|---|---|
| Raw 48D *(awal)* | 0,4692 | 0,3330 | 0,2506 | 1,090 | 406,4 | `110 · 132 · 186` | Tepat |
| L2-Norm 48D (Spherical) | 0,4745 | 0,3412 | 0,2592 | 1,076 | 421,5 | `113 · 129 · 186` | Tepat |
| Raw 24D Weekday only | 0,4889 | 0,3730 | 0,2847 | 0,963 | 467,7 | `84 · 127 · 217` | Geser |
| **`PCA(2)` dari 48D (83,39% var)** *(dipilih)* | **0,5552** | **0,4561** | **0,3930** | **0,793** | **780,8** | **`110 · 131 · 187`** | **6/6 Tepat (100%)** |
| `PCA(3)` dari 48D (88,83% var) | 0,5230 | 0,4066 | 0,3330 | 0,897 | 598,6 | `110 · 131 · 187` | 6/6 Tepat |
| Domain 5D Scaled | 0,3924 | 0,3136 | 0,2776 | 1,166 | 207,1 | `68 · 139 · 221` | Kurang |
| Domain 3D (Morn/Eve/WE) | 0,5058 | 0,4967 | 0,3789 | 0,906 | 406,9 | `75 · 77 · 276` | **Salah** (Times Sq & Penn bukan C0) |
| Domain 2D (Morn/Eve) | 0,6268 | 0,5299 | 0,4778 | 0,595 | 1180,2 | `91 · 129 · 208` | **Salah** (Times Sq, Penn, Jackson Hts meleset) |

- **Keputusan:** Memilih **`PCA(2)` dari 48D + K-Means (`k = 3`)**. Hanya 2 komponen utama sudah menjaga **83,39% variansi** seluruh 48 jam sambil membuang *noise* jam dini hari, mengangkat Silhouette `+0,1231` (`0,3330 → 0,4561`), memangkas DBI (`1,090 → 0,793`), menggandakan Calinski-Harabasz (`406,4 → 780,8`), dan menjaga 6/6 landmark NYC 100% akurat (`Times Sq`, `Grand Central`, `Penn Station`, `Union Sq` = Kawasan Perkantoran; `Flushing-Main St`, `Jackson Hts-Roosevelt Av` = Pusat Transit).
- **Profil 3 klaster final (701 hari):**
  - `C0` **Kawasan Perkantoran (`110` stasiun):** pagi `16,0%`, sore `38,3%`, rasio akhir pekan `66,5%`, rata-rata hari kerja `19.260`/hari.
  - `C1` **Pusat Transit (`131` stasiun):** pagi `33,6%`, sore `24,6%`, rasio akhir pekan `60,6%`, rata-rata hari kerja `7.946`/hari.
  - `C2` **Kawasan Permukiman (`187` stasiun):** pagi `42,6%`, sore `16,8%`, rasio akhir pekan `51,2%`, rata-rata hari kerja `4.525`/hari.

### Langkah 3 — Hyperparameter Tuning Kronologis (`Train → Val → Test`)
Pembagian 3-tahap bebas *test leakage*:
- **Train:** `2025-01-01` s.d. `2026-10-07` (`6.625.440` baris)
- **Validation (pemilihan hyperparameter):** `2026-10-08` s.d. `2026-11-04` (`287.616` baris, 28 hari)
- **Final Test Holdout (disentuh sekali di akhir):** `2026-11-05` s.d. `2026-12-02` (`287.616` baris, 28 hari)

| Kandidat Tuning | Parameter Utama | Val MAE (↓) | Val RMSE (↓) | Val WMAPE (↓) | Val R² (↑) | Val F1 (↑) |
|---|---|---:|---:|---:|---:|---:|
| `C1_current_v2` | `poisson, iter=300, lr=0.08, leaf=63, min=50, l2=2` | 45,47 | 160,51 | 11,83% | 0,9610 | 0,8743 |
| `C2_slow500_63` | `poisson, iter=500, lr=0.05, leaf=63, min=50, l2=2` | 45,03 | 157,78 | 11,72% | 0,9623 | 0,8753 |
| **`C3_slow500_127` (#1)** | **`poisson, iter=500, lr=0.05, leaf=127, min=80, l2=5`** | **44,74** | **154,51** | **11,64%** | **0,9639** | **0,8749** |
| `C4_compact_31` | `poisson, iter=400, lr=0.08, leaf=31, min=100, l2=5, d=8` | 46,50 | 160,09 | 12,10% | 0,9612 | 0,8731 |
| `C5_reg_d10_63` | `poisson, iter=400, lr=0.06, leaf=63, min=100, l2=5, d=10` | 45,52 | 155,60 | 11,84% | 0,9634 | 0,8747 |
| `C6_highL2_500` | `poisson, iter=500, lr=0.05, leaf=63, min=100, l2=10` | 45,37 | 160,66 | 11,81% | 0,9609 | 0,8750 |
| `C7_abs_err` | `absolute_error, iter=300, lr=0.08, leaf=63, min=50` | 45,90 | 159,03 | 11,94% | 0,9617 | 0,8722 |
| `C8_sq_err` | `squared_error, iter=400, lr=0.06, leaf=63, min=80, l2=5` | 46,63 | 154,89 | 12,13% | 0,9637 | 0,8707 |

`C3_slow500_127` menang #1 di Validation, sekaligus mengonfirmasi keunggulan `loss="poisson"` atas `absolute_error` (`C7`) maupun `squared_error` (`C8`). Di Final Test Holdout, `C3` langsung memangkas RMSE dari `156,20` menjadi `138,73`.

### Langkah 4 — Feature Engineering Lanjutan (`holiday_tier` & `is_post_peak_holiday`) & Benchmark Lintas Keluarga Model
- **Temuan:** Fitur biner `is_holiday` sebelumnya menyamaratakan libur kecil seperti **Veterans Day / Columbus Day** (drop ~15–20%) dengan libur besar penutupan kota seperti **Thanksgiving / Natal** (drop ~65–70%).
- **Solusi (100% aman untuk prediksi 30 hari ke depan):** Tambah **`holiday_tier`** (`0` = normal, `1` = libur kecil federal, `2` = Tahun Baru/Memorial/4 Juli/Labor Day, `3` = Thanksgiving/Natal) dan **`is_post_peak_holiday`** (Black Friday & 26 Desember), total **15 fitur**.

#### Tabel Perbandingan Final pada Holdout 28 Hari (`2026-11-05` s.d. `2026-12-02`)
| Model / Tahap Optimasi | MAE (↓) | RMSE (↓) | WMAPE (↓) | R² (↑) | Peak Prec | Peak Rec | Peak F1 (↑) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `PoissonRegressor` (GLM Linear, exp-link) | 256,08 | 854,32 | 72,20% | -0,2301 | 0,2643 | 0,4194 | 0,3243 |
| Baseline `profile_mean` (weekday/weekend) | 71,41 | 223,12 | 20,13% | 0,9161 | 0,8348 | 0,7435 | 0,7865 |
| **Model Lama `V0` (`HGB`, 365d, 6 fitur)** | **69,61** | **216,43** | **19,63%** | **0,9210** | 0,7925 | 0,8073 | **0,7998** |
| Baseline `dow_profile_mean` (per hari) | 64,95 | 206,62 | 18,31% | 0,9280 | 0,8363 | 0,7557 | 0,7940 |
| `Ridge` Linear (15 fitur) | 64,55 | 194,42 | 18,20% | 0,9363 | 0,7742 | 0,8380 | 0,8049 |
| `MLPRegressor` Neural Net (64-32, 1M) | 54,89 | 154,52 | 15,47% | 0,9598 | 0,7917 | 0,8612 | 0,8250 |
| Upgrade v2 awal (`C1`, 701d, 13 fitur, leak-free) | 47,93 | 157,82 | 13,51% | 0,9580 | 0,8621 | 0,8513 | 0,8567 |
| Tuned `C3` (701d, 13 fitur) | 46,23 | 138,73 | 13,03% | 0,9676 | 0,8651 | 0,8569 | 0,8610 |
| **Final Locked (`C3 + holiday_tier`, 701d, 15 fitur)** | **43,82** | **132,08** | **12,36%** | **0,9706** | **0,8594** | **0,8759** | **0,8676** |

**Ringkasan lompatan total (`V0` → `Final Locked`):**
- **MAE:** `69,61` → **`43,82`** (**-37,0%**)
- **RMSE:** `216,43` → **`132,08`** (**-39,0%**)
- **WMAPE:** `19,63%` → **`12,36%`** (**-7,27 poin%**)
- **R²:** `0,9210` → **`0,9706`** (**+0,0496**)
- **Peak F1 (P80):** `0,7998` → **`0,8676`** (**+0,0678**)
- **Runtime & Resource:** total E2E 701 hari (holdout + final fit + 308.160 baris batch forecast 30 hari) = **`5 menit 9 detik`**, artefak `.joblib` = **`4,13 MB`**, peak traced memory ~`2,3 GiB` (nyaman di bawah batas pod K8s `6 GiB` / `90 menit`).
- **Sanity check Batch Prediction 30 hari (`mart_ml_forecast`):** Rabu normal (`9 Des 2026`) = **`4.622.263`** penumpang vs Hari Natal (`25 Des 2026`) = **`1.596.125`** penumpang (drop ~65%, sesuai realita NYC) vs `26 Des 2026` = **`1.946.360`** penumpang.

---

## 3. Arsitektur Sistem & Infrastruktur (Bahan PPT)

### Dua Jalur Data (Lambda-style)
1. **Jalur Batch ELT (Ridership Historis — MTA SODA API, ~701 hari / Jan 2025 – Des 2026):**
   - **Extract (`ingest.py`):** tiap pagi `01:00 UTC` (08:00 WIB) cek sidik jari harian (`ingest_day`); hanya mengunduh hari baru/revisi ke **Bronze**.
   - **Transform (`transform.py`, DuckDB):** 2-pass quality gate (12 aturan kualitas) → **Silver** & **Gold**.
   - **Load (`load.py`):** muat atomik ke PostgreSQL + refresh jembatan `dim_gtfs_stop`.
   - **ML Training & Batch Forecast (`train.py`):** tiap Senin `03:00 UTC` (10:00 WIB) melatih `PCA(2) + K-Means` & `HistGradientBoosting` (15 fitur), mengecek **Champion–Challenger Gate**, lalu mengisi `ml_model`, `mart_station_cluster`, `mart_ml_metrics`, dan `mart_ml_forecast` (30 hari ke depan).
2. **Jalur Streaming (Keterlambatan Kereta — GTFS-Realtime):**
   - Mengalir real-time per menit melalui **Kafka + Spark ETL (`etl.*`) & Spark ELT (`elt.*`)**, digabungkan dengan ridership via `public.dim_gtfs_stop`.

### Pembagian Workload Kubernetes di Klaster Lab i-SMILE
| Workload | File Manifest | Jadwal | Limit Resource | Fungsi |
|---|---|---|---|---|
| **Web Dashboard (`mta-app`)** | `pipeline/k8s/app.yaml` | Deployment (aktif) | 1 CPU · **1 GiB RAM** | Streamlit (read-only PostgreSQL), Cloudflare Tunnel + Access |
| **Portal BI (`mta-superset`)** | `tubes/superset/k8s/server.yaml` | Deployment (aktif) | 2 CPU · sidecar PG | Apache Superset Tubes (4 dashboard: ELT, ETL, Live Kereta, Arsip Cuaca) |
| **Batch ELT (`mta-batch-elt`)** | `pipeline/k8s/batch-elt.yaml` | Harian `01:00 UTC` | 2 CPU · **2,5 GiB RAM** | Ingest inkremental + transformasi DuckDB + load PostgreSQL |
| **ML Training (`mta-train`)** | `pipeline/k8s/train.yaml` | Mingguan `Senin 03:00 UTC` | 4 CPU · **6 GiB RAM** | Training 730d (`PCA(2)+K-Means` + `HGB C3`) + Batch Forecast 30d + MLOps Gate |

---

## 4. Antisipasi Pertanyaan Dosen (Q&A Cepat)

- **Kenapa model ML belum memasukkan fitur cuaca ERA5?**  
  Dataset ERA5 di eksperimen Tubes hanya mencakup snapshot 2 bulan (Jan–Feb 2026), sedangkan ML dilatih di 701 hari dan dipakai memprediksi hingga **30 hari ke depan** (di mana prakiraan hujan per jam akurat tidak tersedia di atas 3–7 hari). Fitur cuaca dicatat sebagai *future work* untuk horizon jangka pendek 1–3 hari.
- **Kenapa RMSE (`132,08`) terlihat jauh lebih besar dari MAE (`43,82`)?**  
  Volume antar 428 stasiun sangat timpang (stasiun kecil 10–50/jam vs Times Square 10.000–25.000/jam). RMSE menguadratkan selisih di stasiun raksasa; simpangan baku data aslinya ~770/jam sehingga RMSE `132` (`R² = 0,9706`) sudah turun 39% dari model awal.
- **Kenapa ada Precision, Recall, dan Peak F1 padahal model cuma 2 (Regresi + K-Means)?**  
  Bukan model ke-3, melainkan evaluasi keputusan biner (*downstream threshold evaluation*) dari hasil Regresi yang dipotong ambang **P80** per stasiun untuk label **Jam Padat vs Normal** (`is_peak`) di dashboard.
- **Kenapa memilih `PCA(2)` dari 48D (`Silhouette 0,456`) ketimbang Domain 2D (`0,530`)?**  
  Silhouette hanya mengukur kerapatan di ruang fitur yang diberikan. Domain 2D membuang 46 jam (seluruh akhir pekan, siang, dan malam) sehingga salah mengklasifikasikan Times Square, Penn Station, dan Jackson Heights; sedangkan `PCA(2)` menjaga 83,39% informasi seluruh 48 jam sekaligus 6/6 landmark NYC 100% akurat.
- **Kenapa tetap `HistGradientBoosting` (bukan LightGBM/XGBoost) dan `KMeans` standar (bukan *e-means* Meta FAIR 2026)?**  
  `HistGradientBoosting` secara arsitektur setara LightGBM (histogram GBDT + `loss="poisson"`) namun *native* di `scikit-learn` tanpa menambah risiko dependency/rebuild di pod training & Streamlit K8s, serta mengalahkan telak `Ridge`, `PoissonRegressor` GLM, dan `MLPRegressor`. Untuk clustering, *e-means* (`arXiv:2611.09501`) dirancang untuk jutaan vektor & ribuan klaster, sedangkan pada `N = 428, k = 3`, `KMeans(n_init=30)` sudah mencapai konvergensi optimal dalam 0,05 detik.
- **Apa pengaman kalau hasil retraining hari Senin lebih buruk dari minggu lalu?**  
  **Champion–Challenger Gate** otomatis menolak promosi (`is_current = false`) jika `MAE >= baseline_profile_mae`, `MAE > 1,15× champion`, atau `Peak F1` turun >`0,08`, menjaga model produksi dan tabel `mart_ml_forecast` tetap aman, sambil mencatat seluruh riwayat di `mart_ml_metrics` & Tab `Status Sistem`.

---

## 5. Ringkasan 6 Tab Dashboard Streamlit (Bahan Demo Presentasi)

1. **Ringkasan:** Cockpit 3 kolom — KPI utama & Donut Tap OMNY, Peta Siluet khusus 5 borough NYC (toggle Kepadatan / Tipe Kawasan + filter borough pill), kurva spline harian, dan daftar **12 Stasiun Tersibuk (Vercel Soft-Bar)** dengan sorot stasiun di peta.
2. **Kawasan & Stasiun:** 3 kartu hybrid (**Mini Sparkline + 24h Equalizer**), kurva perbandingan ritme hari kerja 3 kawasan, dan inspektor 1 stasiun (*Hari Kerja vs Akhir Pekan* + *Tren Harian Stasiun*).
3. **Pola Jam:** 2 kartu split (*Jam Tersibuk* vs *Jam Terlengang*), kurva *Hari Kerja vs Akhir Pekan*, *Porsi 4 Zona Waktu*, *Beda Hari Kerja vs Akhir Pekan*, dan matriks Hari × Jam.
4. **Keterlambatan:** Filter pill rentang waktu & jalur, Ring *Tepat Waktu*, kurva tren arah Utara vs Selatan (satuan menit + batas 5 mnt), ranking jalur & 10 stasiun paling terlambat, serta **Scatter Skala Log** (*Apakah Stasiun Ramai Lebih Sering Telat?*).
5. **Prediksi:** Popover cari stasiun & tanggal + slider jam → **Speedometer Gauge** (*Jam Padat* vs *Normal*), ringkasan rentang jam padat hari itu, dan kurva perkiraan 24 jam dengan *Zona Padat* terarsir.
6. **Status Sistem:** Status run terakhir, waktu update, kualitas data, riwayat `pipeline_run`, temuan `quality_month`, serta tabel **Riwayat Model ML (5 Training Terakhir)** dari `mart_ml_metrics`.

---

## 6. Catatan Awal Pembangunan Infrastruktur & ETL/ELT *(Diisi oleh Arif)*

Bagian ini disiapkan untuk merangkum riwayat pembangunan infrastruktur awal (Minggu 9–11) sebagai bahan presentasi PPT dan dokumentasi tim:

- **Setup Klaster & Jaringan i-SMILE:** *(node, namespace `db`/`s3`/`mta-pipeline`, Cloudflare Tunnel & Access, alasan pemilihan arsitektur)*
- **Setup Storage & Warehouse:** *(MinIO bucket `mta`, PostgreSQL + skema `public`/`etl`/`elt`, role `mta` & `mta_grafana`)*
- **Perjalanan ETL Minggu 10 → ELT Minggu 11 → Batch Harian:** *(kendala awal, alasan pindah ke DuckDB & incremental fingerprint, serta setup Kafka + Spark Streaming GTFS-RT)*
- **Monitoring & Operasi Server:** *(setup Prometheus/Grafana, cara cek log/job, dan rencana akses tim / CI-CD)*
