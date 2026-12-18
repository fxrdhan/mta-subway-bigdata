"""Publikasikan dashboard MTA NYC (Tubes Snapshot, ETL, ELT, dan Live GTFS-RT) ke Superset.

Gaya visual: Monochromatic MTA Cobalt Modern Sans (Plus Jakarta Sans, nol strip, nol gradasi), lihat DESIGN.md.
"""

import argparse
import json
import os
from urllib.parse import quote_plus
from zipfile import ZIP_DEFLATED, ZipFile

# --- Dashboard slugs & judul ---
SLUG = "mta-nyc-ridership"
TITLE = "Arsip Cuaca MTA Subway NYC (Jan–Feb 2026)"

ETL_SLUG = "mta-nyc-etl"
ETL_TITLE = "Analisis Penumpang MTA Subway NYC (Batch ETL)"

ELT_SLUG = "mta-nyc-elt"
ELT_TITLE = "Analisis Penumpang MTA Subway NYC (Harian ELT)"

LIVE_SLUG = "mta-nyc-live-gtfs"
LIVE_TITLE = "Live Kereta MTA Subway NYC (ETL vs ELT)"

DASHBOARD_SLUGS = (SLUG, ETL_SLUG, ELT_SLUG, LIVE_SLUG)
LIVE_REFRESH_SECONDS = 30
LIVE_TIME_RANGE = "24 hours ago : now"

# --- Database 1: Sidecar Mart Tubes (Jan–Feb 2026 + ERA5 + arsip GTFS-RT) ---
SCHEMA = "tubes_elt_mart"
TABLE = "dashboard_ridership_daily"
SERVICE_TABLE = "dashboard_ridership_service"
WEATHER_TABLE = "dashboard_ridership_weather_hourly"
DATABASE = "MTA Tubes · PostgreSQL"
MART_HOST = os.environ.get("TUBES_MART_HOST", "mart")
DB_URI = f"postgresql+psycopg2://mta_dashboard@{MART_HOST}:5432/mta_tubes"

# --- Database 2: PostgreSQL Operasional (701+ hari, ML 30 hari, Live GTFS-RT) ---
OP_DATABASE = "MTA Operasional · PostgreSQL"
ETL_RIDERSHIP_SCHEMA = os.environ.get("ETL_RIDERSHIP_SCHEMA", "etl")
ELT_RIDERSHIP_SCHEMA = os.environ.get("ELT_RIDERSHIP_SCHEMA", "public")

# --- Design Tokens: NYC Transit Signage (MTA Vignelli, Light Mode Only) ---
KPI_FONT = {"header_font_size": 0.34, "subheader_font_size": 0.14}
NYC_MAP_STYLE = (
    "tile://https://server.arcgisonline.com/ArcGIS/rest/services/"
    "Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}"
)
NYC_VIEWPORT = {
    "longitude": -73.935,
    "latitude": 40.715,
    "zoom": 10.15,
    "bearing": 0,
    "pitch": 0,
}

COLOR_DOMAIN = ["#0039A6", "#2563EB", "#60A5FA", "#0F766E", "#93C5FD", "#CBD5E1"]

LABEL_COLORS = {
    "ETL": "#0039A6",
    "ELT": "#0F766E",
    "Hari kerja": "#0039A6",
    "Akhir pekan": "#60A5FA",
    "omny": "#0039A6",
    "metrocard": "#BFDBFE",
    "Manhattan": "#0039A6",
    "Brooklyn": "#2563EB",
    "Queens": "#60A5FA",
    "Bronx": "#93C5FD",
    "Staten Island": "#CBD5E1",
    "Kawasan Perkantoran": "#0039A6",
    "Pusat Transit": "#2563EB",
    "Kawasan Permukiman": "#60A5FA",
    "Lainnya": "#CBD5E1",
    "Hujan": "#0039A6",
    "Kering": "#93C5FD",
    "total_rides": "#0039A6",
    "Penumpang": "#0039A6",
    "avg_daily_rides": "#0039A6",
    "Rata-rata / Hari": "#0039A6",
    "avg_hourly_rides": "#0039A6",
    "Rata-rata / Jam": "#0039A6",
    "total_predicted": "#0039A6",
    "Total Prediksi": "#0039A6",
    "avg_predicted": "#0039A6",
    "net_predicted": "#0039A6",
    "Prediksi": "#0039A6",
    "avg_baseline": "#94A3B8",
    "net_baseline": "#94A3B8",
    "Baseline": "#94A3B8",
    "avg_peak_threshold": "#C81E1E",
    "net_peak_threshold": "#C81E1E",
    "Batas P80": "#C81E1E",
    "avg_delay_min": "#0039A6",
    "Telat (mnt)": "#0039A6",
    "total_late": "#C81E1E",
    "Telat >5 mnt": "#C81E1E",
    "station_count": "#0039A6",
    "Stasiun": "#0039A6",
    "fact_observations": "#0039A6",
}

DASHBOARD_CSS = """
@import url("https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@500;600;700;800&display=swap");

:root {
    --mta-sans: "Plus Jakarta Sans", "Segoe UI Variable Display", "Segoe UI", -apple-system, BlinkMacSystemFont, sans-serif;
    --mta-mono: "IBM Plex Mono", ui-monospace, SFMono-Regular, Menlo, monospace;
    --mta-cobalt: #0039A6;
    --mta-cobalt-deep: #002266;
    --mta-cobalt-soft: #EDF3FC;
    --mta-alert: #C81E1E;
    --ease-out: cubic-bezier(0.23, 1, 0.32, 1);
}
.dashboard,
.dashboard-content,
.grid-container {
    background-color: #EDF2FA !important;
    font-family: var(--mta-sans);
    -webkit-font-smoothing: antialiased;
    -moz-osx-font-smoothing: grayscale;
    font-variant-numeric: tabular-nums lining-nums;
}
/* Executive Header: putih bersih, segel bulat MTA Cobalt, tanpa strip vertikal atau gradasi */
.dashboard-header-container,
[data-test="dashboard-header-container"] {
    background: #FFFFFF !important;
    border-bottom: 1px solid rgba(0, 57, 166, 0.10) !important;
    box-shadow: 0 2px 12px -6px rgba(0, 57, 166, 0.10) !important;
}
/* Bersihkan elemen bawaan Superset yang berisik di header (Published, Not available, bintang) */
.header-with-actions [data-test="fave-unfave-icon"],
.header-with-actions .favstar,
.header-with-actions .ant-tag,
.header-with-actions [data-test="metadata-bar"],
.header-with-actions .metadata-bar,
.header-with-actions .published-status-tag,
.dashboard-header-container .header-title-container .ant-tag,
.dashboard-header-container [data-test="metadata-bar"] {
    display: none !important;
}
.header-with-actions .header-title,
.dashboard-header-container .editable-title,
.dashboard-header-container .editable-title > span,
.dashboard-header-container .editable-title input,
.dashboard-header-container [data-test="editable-title"],
.dashboard-header-container [data-test="editable-title-input"] {
    font-family: var(--mta-sans) !important;
    color: #0F172A !important;
    font-weight: 800 !important;
    font-size: 18.5px !important;
    letter-spacing: -0.03em !important;
    line-height: 1.25 !important;
}
.dashboard-header-container .editable-title {
    display: inline-flex !important;
    align-items: center !important;
    gap: 10px !important;
}
.dashboard-header-container .editable-title::before {
    content: "MTA";
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 30px;
    height: 30px;
    border-radius: 999px;
    background: #0039A6;
    color: #FFFFFF;
    font-size: 9.5px;
    font-weight: 800;
    letter-spacing: 0.03em;
    flex-shrink: 0;
}
.dashboard-component-chart-holder {
    background: #FFFFFF !important;
    border: 1px solid rgba(0, 57, 166, 0.11) !important;
    border-radius: 15px !important;
    box-shadow:
        0 1px 2px rgba(15, 23, 42, 0.03),
        0 4px 16px -6px rgba(0, 57, 166, 0.10) !important;
    transition: border-color 140ms ease;
    overflow: hidden !important;
}
.dashboard-component-chart-holder [data-test="slice-header"] .header-title,
.dashboard-component-chart-holder .chart-header .header-title {
    font-family: var(--mta-sans) !important;
    color: #0F172A !important;
    font-weight: 700 !important;
    font-size: 13.5px !important;
    letter-spacing: -0.02em;
}
.dashboard-component-chart-holder .header-controls {
    opacity: 0.28;
    transition: opacity 140ms var(--ease-out);
}
@media (hover: none) {
    .dashboard-component-chart-holder .header-controls {
        opacity: 0.85;
    }
}
.dashboard-header-container .anticon-sync,
.dashboard-header-container [aria-label="reload"] {
    transition: transform 180ms var(--ease-out);
}
.dashboard-header-container .anticon-sync:active,
.dashboard-header-container [aria-label="reload"]:active {
    transform: scale(0.93);
}
/* Monochromatic MTA Cobalt KPI Cards: Ikon vektor kiri tegas, nol strip, nol pill hiasan */
.dashboard-component-chart-holder:has(.mta-kpi) {
    padding: 0 !important;
    border-radius: 15px !important;
    display: flex !important;
    flex-direction: column !important;
}
.dashboard-component-chart-holder:has(.mta-kpi) [data-test="slice-header"],
.dashboard-component-chart-holder:has(.mta-kpi) .chart-header {
    display: none !important;
}
.dashboard-component-chart-holder:has(.mta-kpi) .dashboard-chart,
.dashboard-component-chart-holder:has(.mta-kpi) .chart-container,
.dashboard-component-chart-holder:has(.mta-kpi) .chart-slice,
.dashboard-component-chart-holder:has(.mta-kpi) .slice_container,
.dashboard-component-chart-holder:has(.mta-kpi) .handlebars,
.dashboard-component-chart-holder:has(.mta-kpi) .handlebars > div,
.dashboard-component-chart-holder:has(.mta-kpi) .handlebars > div > div:not(.mta-kpi) {
    flex: 1 1 auto !important;
    height: 100% !important;
    min-height: 100% !important;
    max-height: none !important;
    width: 100% !important;
    padding: 0 !important;
    margin: 0 !important;
    overflow: hidden !important;
    display: flex !important;
    flex-direction: column !important;
    box-sizing: border-box !important;
}
.dashboard-component-chart-holder:has(.mta-list) .handlebars > div,
.dashboard-component-chart-holder:has(.mta-card-grid) .handlebars > div,
.dashboard-component-chart-holder:has(.mta-share-list) .handlebars > div,
.dashboard-component-chart-holder:has(.mta-exec-box) .handlebars > div {
    padding: 4px 16px 14px 16px !important;
    box-sizing: border-box !important;
    overflow-x: hidden !important;
    scrollbar-width: thin;
    scrollbar-color: #CBD5E1 transparent;
}
.mta-kpi {
    flex: 1 1 auto !important;
    height: 100% !important;
    width: 100% !important;
    padding: 14px 16px !important;
    margin: 0 !important;
    display: flex !important;
    flex-direction: row !important;
    align-items: center !important;
    gap: 14px !important;
    background: #FFFFFF;
    font-family: var(--mta-sans);
    font-variant-numeric: tabular-nums lining-nums;
    box-sizing: border-box !important;
    overflow: hidden !important;
    animation: mtaFadeOnly 120ms ease-out both;
}
.mta-kpi-compare {
    gap: 12px !important;
    padding: 13px 14px !important;
}
/* Ikon vektor tajam via data:image/svg+xml (100% lolos HTML_SANITIZATION & CSP img-src data:) */
.mta-ico {
    width: 48px;
    height: 48px;
    border-radius: 13px;
    background-color: #EDF3FC;
    background-position: center;
    background-repeat: no-repeat;
    background-size: 26px 26px;
    flex-shrink: 0;
    transition: background-color 140ms ease;
}
.mta-kpi-compare .mta-ico {
    width: 42px;
    height: 42px;
    border-radius: 11px;
    background-size: 22px 22px;
}
.mta-ico-alert {
    background-color: #FEF2F2;
}
.mta-ico-train {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Crect x='4' y='3' width='16' height='14' rx='3'/%3E%3Cpath d='M4 11h16'/%3E%3Cpath d='M12 3v8'/%3E%3Ccircle cx='8' cy='14.5' r='1' fill='%230039A6'/%3E%3Ccircle cx='16' cy='14.5' r='1' fill='%230039A6'/%3E%3Cpath d='m8 17-2 4'/%3E%3Cpath d='m16 17 2 4'/%3E%3Cpath d='M7 20h10'/%3E%3C/svg%3E");
}
.mta-ico-transfer {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='m17 2 4 4-4 4'/%3E%3Cpath d='M3 11v-1a4 4 0 0 1 4-4h14'/%3E%3Cpath d='m7 22-4-4 4-4'/%3E%3Cpath d='M21 13v1a4 4 0 0 1-4 4H3'/%3E%3C/svg%3E");
}
.mta-ico-card {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Crect x='2' y='5' width='20' height='14' rx='2.5'/%3E%3Cpath d='M2 10h20'/%3E%3Cpath d='M15.5 14.5a2 2 0 0 0 0-2.8'/%3E%3Cpath d='M18 16a4 4 0 0 0 0-5.8'/%3E%3Cpath d='M6 15h4'/%3E%3C/svg%3E");
}
.mta-ico-calendar {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Crect x='3' y='4' width='18' height='17' rx='2.5'/%3E%3Cpath d='M16 2v4'/%3E%3Cpath d='M8 2v4'/%3E%3Cpath d='M3 10h18'/%3E%3Cpath d='M8 15h3'/%3E%3Cpath d='M14 15h2'/%3E%3C/svg%3E");
}
.mta-ico-trend {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M3 3v18h18'/%3E%3Cpath d='m19 9-5 5-4-4-3 3'/%3E%3C/svg%3E");
}
.mta-ico-clock {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Ccircle cx='12' cy='12' r='9'/%3E%3Cpolyline points='12 7 12 12 15.5 14'/%3E%3C/svg%3E");
}
.mta-ico-clock-alert {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%23C81E1E' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Ccircle cx='12' cy='12' r='9'/%3E%3Cpolyline points='12 7 12 12 15.5 14'/%3E%3C/svg%3E");
}
.mta-ico-crowd {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%23C81E1E' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M16 21v-2a4 4 0 0 0-4-4H6a4 4 0 0 0-4 4v2'/%3E%3Ccircle cx='9' cy='7' r='4'/%3E%3Cpath d='M22 21v-2a4 4 0 0 0-3-3.87'/%3E%3Cpath d='M16 3.13a4 4 0 0 1 0 7.75'/%3E%3C/svg%3E");
}
.mta-ico-target {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Ccircle cx='12' cy='12' r='9'/%3E%3Ccircle cx='12' cy='12' r='5'/%3E%3Ccircle cx='12' cy='12' r='1.5' fill='%230039A6'/%3E%3C/svg%3E");
}
.mta-ico-signal {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M4.9 19.1C1 15.2 1 8.8 4.9 4.9'/%3E%3Cpath d='M7.8 16.2c-2.3-2.3-2.3-6.1 0-8.5'/%3E%3Ccircle cx='12' cy='12' r='2' fill='%230039A6'/%3E%3Cpath d='M16.2 7.8c2.3 2.3 2.3 6.1 0 8.5'/%3E%3Cpath d='M19.1 4.9C23 8.8 23 15.1 19.1 19'/%3E%3C/svg%3E");
}
.mta-ico-warning {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%23C81E1E' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='m21.73 18-8-14a2 2 0 0 0-3.48 0l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.73-3Z'/%3E%3Cpath d='M12 9v4'/%3E%3Cpath d='M12 17h.01'/%3E%3C/svg%3E");
}
.mta-ico-bolt {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Cpath d='M13 2 3 14h9l-1 8 10-12h-9l1-8z'/%3E%3C/svg%3E");
}
.mta-ico-route {
    background-image: url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' stroke='%230039A6' stroke-width='2' stroke-linecap='round' stroke-linejoin='round'%3E%3Ccircle cx='6' cy='19' r='3'/%3E%3Cpath d='M9 19h8.5a3.5 3.5 0 0 0 0-7h-11a3.5 3.5 0 0 1 0-7H15'/%3E%3Ccircle cx='18' cy='5' r='3'/%3E%3C/svg%3E");
}
.mta-kpi-body {
    flex: 1 1 auto;
    min-width: 0;
    display: flex;
    flex-direction: column;
    justify-content: center;
    gap: 3px;
}
.mta-kpi-title {
    font-size: 12.5px;
    font-weight: 700;
    color: #1E293B;
    letter-spacing: -0.015em;
    line-height: 1.25;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}
.mta-kpi-val {
    font-size: clamp(20px, 1.65vw, 26px);
    font-weight: 800;
    color: #0039A6;
    letter-spacing: -0.035em;
    line-height: 1.1;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}
.mta-kpi-val-alert {
    color: #C81E1E;
}
.mta-kpi-sub {
    font-size: 11.5px;
    font-weight: 500;
    color: #64748B;
    line-height: 1.25;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}
.mta-kpi-pair {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 8px;
    margin: 1px 0;
}
.mta-kpi-side {
    display: flex;
    flex-direction: column;
    gap: 1px;
    min-width: 0;
}
.mta-kpi-side-lbl {
    font-size: 10px;
    font-weight: 700;
    letter-spacing: 0.03em;
    color: #64748B;
}
.mta-kpi-side-val {
    font-size: clamp(14.5px, 1.18vw, 18px);
    font-weight: 800;
    color: #0039A6;
    letter-spacing: -0.025em;
    line-height: 1.15;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}
.mta-side-elt-val { color: #0F766E; }
.mta-side-alert-val { color: #C81E1E; }

.mta-context {
    background: #FFFFFF;
    border: 1px solid rgba(0, 57, 166, 0.12);
    border-radius: 12px;
    padding: 10px 16px;
    font-size: 12.5px;
    line-height: 1.5;
    color: #334155;
}
.mta-context strong {
    color: #0039A6;
    font-weight: 700;
}

/* Ringkasan Eksekutif Dinamis (Bahasa Bos) */
.mta-exec-box {
    display: flex;
    flex-direction: column;
    justify-content: center;
    height: 100%;
    padding: 6px 4px;
    gap: 12px;
    font-family: var(--mta-sans);
    animation: mtaFadeOnly 120ms ease-out both;
}
.mta-exec-text {
    font-size: 13.5px;
    line-height: 1.65;
    color: #334155;
    margin: 0;
}
.mta-exec-text strong {
    color: #0039A6;
    font-weight: 700;
}
.mta-exec-highlights {
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 10px;
}
.mta-exec-stat {
    background: #F4F7FC;
    border-radius: 11px;
    padding: 10px 12px;
}
.mta-exec-stat-lbl {
    display: block;
    font-size: 11px;
    font-weight: 600;
    color: #64748B;
    margin-bottom: 2px;
}
.mta-exec-stat-val {
    display: block;
    font-size: 15px;
    font-weight: 800;
    color: #0039A6;
    letter-spacing: -0.02em;
}

/* Bullet Bulat Autentik Jalur NYC Subway */
.mta-bullet {
    font-family: var(--mta-sans);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 26px;
    height: 26px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 800;
    color: #FFFFFF;
    background: #0039A6;
    flex-shrink: 0;
}
.mta-b-primary { background: #0039A6; }
.mta-b-navy    { background: #002266; }
.mta-b-red     { background: #C81E1E; }
.mta-b-slate   { background: #475569; }

.mta-dot-live {
    position: relative;
    width: 6px;
    height: 6px;
    border-radius: 999px;
    background: #16A34A;
    display: inline-block;
    flex-shrink: 0;
}
.mta-dot-live::after {
    content: "";
    position: absolute;
    inset: 0;
    border-radius: 999px;
    background: #16A34A;
    animation: mtaLivePulse 2.2s var(--ease-out) infinite;
}

/* Proportional Share Breakdown — Monokromatik Biru Cobalt (pengganti donut sempit) */
.mta-share-list {
    display: flex;
    flex-direction: column;
    gap: 12px;
    padding-top: 6px;
    font-family: var(--mta-sans);
    font-variant-numeric: tabular-nums lining-nums;
}
.mta-share-item {
    display: flex;
    flex-direction: column;
    gap: 5px;
    animation: mtaFadeOnly 120ms ease-out both;
}
.mta-share-head {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 8px;
}
.mta-share-name {
    font-size: 12.5px;
    font-weight: 600;
    color: #0F172A;
}
.mta-share-nums {
    display: flex;
    align-items: baseline;
    gap: 8px;
    flex-shrink: 0;
}
.mta-share-vol {
    font-size: 11.5px;
    font-weight: 500;
    color: #64748B;
}
.mta-share-pct {
    font-size: 12.5px;
    font-weight: 800;
    color: #0039A6;
    min-width: 44px;
    text-align: right;
}
.mta-share-track {
    width: 100%;
    height: 8px;
    border-radius: 999px;
    background: #EDF3FC;
    overflow: hidden;
}
.mta-share-bar {
    height: 100%;
    border-radius: 999px;
    background: #0039A6;
}
.mta-share-item:nth-child(1) .mta-share-bar { background: #002266; }
.mta-share-item:nth-child(2) .mta-share-bar { background: #0039A6; }
.mta-share-item:nth-child(3) .mta-share-bar { background: #3B82F6; }
.mta-share-item:nth-child(4) .mta-share-bar { background: #93C5FD; }
.mta-share-item:nth-child(5) .mta-share-bar { background: #BFDBFE; }

/* Clean Editorial Lists (Top 6 Stasiun & Stasiun Terlambat — nol kotak-dalam-kotak, nol strip) */
.mta-list {
    display: flex;
    flex-direction: column;
    gap: 4px;
    padding: 2px 0;
    font-family: var(--mta-sans);
    font-variant-numeric: tabular-nums lining-nums;
}
.mta-row {
    border-radius: 10px;
    padding: 9px 12px;
    background: #FFFFFF;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    transition: background-color 140ms ease;
    animation: mtaFadeOnly 120ms ease-out both;
}
.mta-row:nth-child(odd) {
    background: #F4F7FC;
}
.mta-row-main {
    display: flex;
    align-items: center;
    gap: 11px;
    min-width: 0;
}
.mta-rank {
    width: 24px;
    height: 24px;
    border-radius: 999px;
    background: #EDF3FC;
    color: #0039A6;
    font-size: 11px;
    font-weight: 800;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
}
.mta-row:nth-child(1) .mta-rank { background: #0039A6; color: #FFFFFF; }
.mta-row:nth-child(2) .mta-rank { background: #2563EB; color: #FFFFFF; }
.mta-row:nth-child(3) .mta-rank { background: #60A5FA; color: #FFFFFF; }
.mta-row-title {
    font-size: 12.5px;
    font-weight: 700;
    color: #0F172A;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}
.mta-row-sub {
    font-size: 11.5px;
    color: #64748B;
}
.mta-row-right {
    text-align: right;
    flex-shrink: 0;
}
.mta-row-num {
    font-size: 13px;
    font-weight: 800;
    color: #0039A6;
}
.mta-row-num-red {
    color: #C81E1E;
}
.mta-row-status {
    font-size: 11px;
    font-weight: 700;
}
.mta-status-red   { color: #C81E1E; }
.mta-status-green { color: #15803D; }

/* Flat Soft-Surface Model & Pipeline Summary Cards (nol left-strip, nol 5 kotak kecil) */
.mta-card-grid {
    display: flex;
    flex-direction: column;
    gap: 8px;
    padding: 2px 0;
    font-family: var(--mta-sans);
    font-variant-numeric: tabular-nums lining-nums;
}
.mta-mcard {
    border-radius: 12px;
    padding: 12px 14px;
    background: #F4F7FC;
    transition: background-color 140ms ease;
    animation: mtaFadeOnly 120ms ease-out both;
}
.mta-mcard-active {
    background: #EDF3FC;
}
.mta-mcard-rejected {
    background: #FEF2F2;
}
.mta-mcard-head {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 10px;
}
.mta-mcard-title-col {
    display: flex;
    flex-direction: column;
    gap: 2px;
    min-width: 0;
}
.mta-mcard-status {
    font-size: 12.5px;
    font-weight: 700;
    color: #0039A6;
}
.mta-mcard-rejected .mta-mcard-status { color: #C81E1E; }
.mta-mcard:not(.mta-mcard-active):not(.mta-mcard-rejected) .mta-mcard-status { color: #475569; }
.mta-mcard-etl .mta-mcard-status { color: #0039A6; }
.mta-mcard-elt .mta-mcard-status { color: #0F766E; }
.mta-mcard-code {
    font-family: var(--mta-mono);
    font-size: 11px;
    font-weight: 500;
    color: #64748B;
    margin-left: 6px;
}
.mta-mcard-date {
    font-size: 11px;
    color: #64748B;
}
.mta-mcard-hero {
    font-size: 16px;
    font-weight: 800;
    color: #0039A6;
    letter-spacing: -0.025em;
    flex-shrink: 0;
    white-space: nowrap;
}
.mta-mcard:not(.mta-mcard-active) .mta-mcard-hero {
    font-size: 14px;
    color: #475569;
}
.mta-mcard-live-tag {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    font-size: 11.5px;
    font-weight: 700;
    color: #15803D;
    flex-shrink: 0;
}
.mta-metrics-grid {
    display: grid;
    grid-template-columns: repeat(5, minmax(0, 1fr));
    gap: 8px;
    margin-top: 10px;
}
.mta-metrics-grid-4 {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 8px;
    margin-top: 10px;
}
.mta-mstat {
    min-width: 0;
}
.mta-mstat-lbl {
    display: block;
    font-size: 10.5px;
    font-weight: 600;
    color: #64748B;
    margin-bottom: 2px;
    white-space: nowrap;
}
.mta-mstat-val {
    display: block;
    font-size: 12.5px;
    font-weight: 700;
    color: #0F172A;
    white-space: nowrap;
}

/* Navigasi Portal Terang Bernuansa MTA Cobalt — Level 1 (menyatu, bukan bar hitam pekat) */
.dashboard-markdown,
.dashboard-markdown > div,
.dashboard-markdown > div > div,
.dashboard-component-markdown,
.dashboard-component-markdown > div {
    background: transparent !important;
    border: none !important;
    box-shadow: none !important;
    padding: 0 !important;
    margin: 0 !important;
}
.dashboard-markdown p {
    margin: 0 !important;
}
[data-test="grid-content"] > div:has(.mta-nav) {
    margin-bottom: 6px !important;
}
.mta-nav {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: nowrap;
    gap: 8px 12px;
    min-height: 46px;
    background: #FFFFFF !important;
    border: 1px solid rgba(0, 57, 166, 0.12);
    border-radius: 13px;
    padding: 7px 12px;
    color: #475569 !important;
    font-family: var(--mta-sans);
    font-size: 12.5px !important;
    line-height: 1.35 !important;
    box-shadow: 0 2px 10px -4px rgba(0, 57, 166, 0.10);
    overflow: hidden;
}
.mta-nav-left {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
    min-width: 0;
}
.mta-nav-links {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
    min-width: 0;
}
.mta-nav-active {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    color: #FFFFFF !important;
    background: #0039A6 !important;
    padding: 6px 13px;
    border-radius: 9px;
    font-weight: 700 !important;
    font-size: 12px !important;
    white-space: nowrap;
    box-shadow: 0 4px 12px -4px rgba(0, 57, 166, 0.42);
}
.mta-nav a {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    color: #1E3A5F !important;
    font-weight: 600 !important;
    font-size: 12px !important;
    text-decoration: none !important;
    padding: 6px 12px;
    border-radius: 9px;
    background: #F4F7FC !important;
    border: 1px solid rgba(0, 57, 166, 0.12);
    white-space: nowrap;
    transition: background-color 140ms var(--ease-out), color 140ms var(--ease-out), border-color 140ms var(--ease-out), transform 120ms var(--ease-out);
}
.mta-nav a:active {
    transform: scale(0.97);
}
.mta-nav-ext {
    font-size: 10.5px;
    line-height: 1;
    opacity: 0.55;
    display: inline-block;
    transition: transform 140ms var(--ease-out), opacity 140ms var(--ease-out);
}
.mta-nav-hint {
    font-size: 11.5px;
    font-weight: 500;
    color: #64748B !important;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    flex-shrink: 1;
}
@media (max-width: 1280px) {
    .mta-nav-hint {
        display: none !important;
    }
}

/* Sub-Tabs Level 2 — Bersih & Interruptible Sliding Underline */
.dashboard-component-tabs,
.grid-container .dashboard-component-tabs {
    background: transparent !important;
    box-shadow: none !important;
    padding: 0 !important;
    margin: 0 !important;
}
.dashboard-component-tabs .dashboard-component-tabs-content {
    background: transparent !important;
    padding: 14px 0 0 0 !important;
}
.dashboard-component-tabs .ant-tabs-nav,
.dashboard-component-tabs .ant-tabs-card > .ant-tabs-nav {
    background: transparent !important;
    border-bottom: 1px solid rgba(0, 57, 166, 0.12) !important;
    padding: 0 !important;
    margin: 0 !important;
}
.dashboard-component-tabs .ant-tabs-nav::before {
    border-bottom: 1px solid rgba(0, 57, 166, 0.12) !important;
}
.dashboard-component-tabs .ant-tabs-nav-list {
    background: transparent !important;
    padding: 0 !important;
    border-radius: 0 !important;
    gap: 22px !important;
}
.dashboard-component-tabs .ant-tabs-tab,
.dashboard-component-tabs .ant-tabs-card > .ant-tabs-nav .ant-tabs-tab {
    position: relative;
    background: transparent !important;
    border: none !important;
    border-bottom: none !important;
    border-radius: 0 !important;
    box-shadow: none !important;
    padding: 9px 2px 11px 2px !important;
    margin: 0 !important;
    transition: color 150ms var(--ease-out), transform 120ms var(--ease-out);
}
.dashboard-component-tabs .ant-tabs-tab::after,
.dashboard-component-tabs .ant-tabs-card > .ant-tabs-nav .ant-tabs-tab::after {
    content: "";
    position: absolute;
    left: 0;
    right: 0;
    bottom: 0;
    height: 2.5px;
    border-radius: 999px;
    background: #0039A6;
    transform: scaleX(0);
    transform-origin: center;
    opacity: 0;
    transition: transform 180ms var(--ease-out), opacity 160ms var(--ease-out), background-color 160ms var(--ease-out);
}
.dashboard-component-tabs .ant-tabs-tab:active {
    transform: scale(0.98);
}
.dashboard-component-tabs .ant-tabs-tab .ant-tabs-tab-btn {
    font-family: var(--mta-sans) !important;
    color: #526784 !important;
    font-weight: 600 !important;
    font-size: 13px !important;
    letter-spacing: -0.01em;
    transition: color 150ms var(--ease-out);
}
.dashboard-component-tabs .ant-tabs-tab-active,
.dashboard-component-tabs .ant-tabs-card > .ant-tabs-nav .ant-tabs-tab-active {
    background: transparent !important;
    box-shadow: none !important;
}
.dashboard-component-tabs .ant-tabs-tab-active::after,
.dashboard-component-tabs .ant-tabs-card > .ant-tabs-nav .ant-tabs-tab-active::after {
    transform: scaleX(1);
    opacity: 1;
}
.dashboard-component-tabs .ant-tabs-tab-active .ant-tabs-tab-btn {
    color: #0039A6 !important;
    font-weight: 700 !important;
}
.dashboard-component-tabs .ant-tabs-ink-bar {
    display: none !important;
}

/* Panel Filter Kiri — Monochromatic Cobalt Control Rail */
[data-test="dashboard-filters-panel"] {
    background: #FFFFFF !important;
    border-right: 1px solid rgba(0, 57, 166, 0.10) !important;
    box-shadow: 2px 0 16px -8px rgba(0, 57, 166, 0.10) !important;
    font-family: var(--mta-sans);
}
[data-test="dashboard-filters-panel"] [data-test="filter-bar"] > div.open:not([data-test="filter-bar__collapsable"]) {
    background: #FFFFFF !important;
    border-right: 1px solid rgba(0, 57, 166, 0.10) !important;
    border-bottom: none !important;
}
[data-test="filter-bar__collapsable"] {
    background: #FFFFFF !important;
    border-right: 1px solid rgba(0, 57, 166, 0.10) !important;
    transition: background-color 150ms var(--ease-out);
}
[data-test="filter-bar__expand-button"],
[data-test="filter-bar__expand-button"] svg {
    color: #0039A6 !important;
}
[data-test="filter-bar__filter-icon"],
[data-test="filter-bar__filter-icon"] svg {
    color: #526784 !important;
}
[data-test="filter-bar"] > div.open:not([data-test="filter-bar__collapsable"]) > div:first-child {
    padding: 12px 16px 10px 16px !important;
    border-bottom: 1px solid #EDF3FC;
    margin-bottom: 10px;
}
[data-test="filter-bar"] > div.open:not([data-test="filter-bar__collapsable"]) > div:nth-child(2) {
    padding-left: 16px !important;
    padding-right: 16px !important;
    box-sizing: border-box !important;
}
[data-test="filter-bar"] > div.open:not([data-test="filter-bar__collapsable"]) > div:nth-child(2) > div {
    padding-left: 0 !important;
    padding-right: 0 !important;
}
[data-test="filter-bar"] > div.open:not([data-test="filter-bar__collapsable"]) > div:first-child span {
    font-size: 13px !important;
    font-weight: 700 !important;
    color: #0F172A !important;
    letter-spacing: -0.015em;
}
[data-test="filter-bar"] .ant-divider {
    display: none !important;
}
[data-test="filter-bar"] [data-test="filterbar-orientation-icon"],
[data-test="filter-bar__collapse-button"] {
    color: #526784 !important;
    border-radius: 7px !important;
    transition: color 140ms var(--ease-out), background-color 140ms var(--ease-out), transform 120ms var(--ease-out);
}
[data-test="filter-bar__collapse-button"]:active {
    transform: scale(0.95);
}
[data-test="filter-bar"] .ant-form-item {
    margin-bottom: 10px !important;
}
[data-test="filter-bar"] .ant-form-item-label {
    padding-bottom: 4px !important;
}
[data-test="filter-bar"] .ant-form-item-label > label,
[data-test="filter-bar"] h4 {
    font-size: 11px !important;
    font-weight: 700 !important;
    letter-spacing: 0.01em !important;
    text-transform: none !important;
    color: #334155 !important;
}
[data-test="filter-bar"] .ant-select-selector,
[data-test="filter-bar"] .ant-picker,
[data-test="filter-bar"] .ant-input,
[data-test="filter-bar"] [data-test="time-range-trigger"] {
    background: #F4F7FC !important;
    border: 1px solid rgba(0, 57, 166, 0.14) !important;
    border-radius: 9px !important;
    min-height: 36px !important;
    box-shadow: none !important;
    transition: background-color 140ms var(--ease-out), border-color 140ms var(--ease-out), box-shadow 140ms var(--ease-out) !important;
}
[data-test="filter-bar"] .ant-select-open .ant-select-selector,
[data-test="filter-bar"] .ant-picker-focused,
[data-test="filter-bar"] .ant-input:focus-visible {
    background: #FFFFFF !important;
    border-color: #0039A6 !important;
    box-shadow: 0 0 0 3px rgba(0, 57, 166, 0.12) !important;
}
[data-test="filter-bar"] .ant-select-selection-placeholder {
    color: #94A3B8 !important;
    font-size: 12.5px !important;
}
[data-test="filter-bar"] .ant-select-selection-item {
    background: #EDF3FC !important;
    color: #0039A6 !important;
    border: 1px solid rgba(0, 57, 166, 0.18) !important;
    border-radius: 6px !important;
    font-weight: 600 !important;
    font-size: 12px !important;
}
[data-test="filter-bar"] .ant-select-single .ant-select-selection-item {
    background: transparent !important;
    border: none !important;
    color: #0F172A !important;
}
[data-test="filter-bar"] .ant-select-arrow {
    transition: transform 160ms var(--ease-out);
}
[data-test="filter-bar"] .ant-select-open .ant-select-arrow {
    transform: rotate(180deg);
}
[data-test="filter-bar"] .ant-collapse-expand-icon svg {
    transition: transform 160ms var(--ease-out);
}
/* Styling dropdown filter tanpa menimpa lifecycle rc-motion bawaan AntD */
.ant-select-dropdown {
    border: 1px solid rgba(0, 57, 166, 0.14) !important;
    border-radius: 11px !important;
    box-shadow: 0 10px 28px -8px rgba(0, 57, 166, 0.18) !important;
}
[data-test="filter-bar"] .ant-collapse {
    background: #F4F7FC !important;
    border: 1px solid rgba(0, 57, 166, 0.12) !important;
    border-radius: 10px !important;
    margin-top: 10px !important;
    overflow: hidden;
}
[data-test="filter-bar"] .ant-collapse > .ant-collapse-item {
    border-bottom: none !important;
}
[data-test="filter-bar"] .ant-collapse-header {
    padding: 8px 11px !important;
    font-size: 11.5px !important;
    font-weight: 600 !important;
    color: #526784 !important;
}
[data-test="filter-bar"] .ant-collapse-content-box {
    padding: 6px 11px 10px 11px !important;
    background: #FFFFFF !important;
}
[data-test="filterbar-action-buttons"] {
    background: #FFFFFF !important;
    border-top: 1px solid #EDF3FC !important;
    padding: 12px 16px 14px 16px !important;
    gap: 6px !important;
}
[data-test="filter-bar__apply-button"] {
    width: 100% !important;
    height: 36px !important;
    border-radius: 9px !important;
    font-weight: 700 !important;
    font-size: 13px !important;
    margin-bottom: 2px !important;
    background: #0039A6 !important;
    border-color: #0039A6 !important;
    color: #FFFFFF !important;
    box-shadow: 0 4px 12px -4px rgba(0, 57, 166, 0.40) !important;
    transition: background-color 140ms var(--ease-out), border-color 140ms var(--ease-out), transform 120ms var(--ease-out) !important;
}
[data-test="filter-bar__apply-button"]:active:not([disabled]) {
    transform: scale(0.97);
}
[data-test="filter-bar__apply-button"][disabled] {
    background: #E2E8F0 !important;
    border-color: #E2E8F0 !important;
    color: #94A3B8 !important;
    box-shadow: none !important;
}
[data-test="filter-bar__clear-button"] {
    font-size: 12px !important;
    font-weight: 600 !important;
    color: #526784 !important;
    transition: color 140ms var(--ease-out), transform 120ms var(--ease-out) !important;
}
[data-test="filter-bar__clear-button"]:active:not([disabled]) {
    transform: scale(0.97);
}

/* Perceived performance: spinner lebih sigap */
.ant-spin-dot,
.loading img {
    animation-duration: 0.75s !important;
}

/* Hover gated untuk perangkat pointer presisi (mencegah hover nyangkut di layar sentuh) */
@media (hover: hover) and (pointer: fine) {
    .dashboard-component-chart-holder:hover {
        border-color: rgba(0, 57, 166, 0.28) !important;
    }
    .dashboard-component-chart-holder:hover .mta-ico {
        background-color: #DCE8FB;
    }
    .dashboard-component-chart-holder:hover .mta-ico-alert {
        background-color: #FEE2E2;
    }
    .dashboard-component-chart-holder:hover .header-controls,
    .dashboard-component-chart-holder:focus-within .header-controls {
        opacity: 1;
    }
    .dashboard-header-container .anticon-sync:hover,
    .dashboard-header-container [aria-label="reload"]:hover {
        transform: rotate(45deg);
    }
    .mta-nav a:hover {
        color: #0039A6 !important;
        background: #EDF3FC !important;
        border-color: rgba(0, 57, 166, 0.30);
    }
    .mta-nav a:hover .mta-nav-ext {
        opacity: 1;
        transform: translate(1.5px, -1.5px);
    }
    .dashboard-component-tabs .ant-tabs-tab:not(.ant-tabs-tab-active):hover::after {
        background: #93C5FD;
        transform: scaleX(0.5);
        opacity: 1;
    }
    .dashboard-component-tabs .ant-tabs-tab:not(.ant-tabs-tab-active):hover .ant-tabs-tab-btn {
        color: #0039A6 !important;
    }
    [data-test="filter-bar__collapsable"]:hover {
        background: #F4F7FC !important;
    }
    [data-test="filter-bar"] [data-test="filterbar-orientation-icon"]:hover,
    [data-test="filter-bar__collapse-button"]:hover {
        color: #0039A6 !important;
        background: #EDF3FC !important;
    }
    [data-test="filter-bar"] .ant-select-selector:hover,
    [data-test="filter-bar"] .ant-picker:hover,
    [data-test="filter-bar"] .ant-input:hover,
    [data-test="filter-bar"] [data-test="time-range-trigger"]:hover {
        background: #FFFFFF !important;
        border-color: rgba(0, 57, 166, 0.35) !important;
    }
    [data-test="filter-bar__apply-button"]:hover:not([disabled]) {
        background: #002266 !important;
        border-color: #002266 !important;
    }
    [data-test="filter-bar__clear-button"]:hover:not([disabled]) {
        color: #0039A6 !important;
    }
    .mta-row:hover {
        background: #EDF3FC;
    }
    .mta-mcard:hover {
        background: #E5EFFD;
    }
    .mta-mcard-rejected:hover {
        background: #FEE2E2;
    }
}

/* GPU-only Keyframes ringan (nol stutter di atas WebGL/Canvas) */
@keyframes mtaFadeOnly {
    from { opacity: 0; }
    to   { opacity: 1; }
}
@keyframes mtaLivePulse {
    0%   { transform: scale(1); opacity: 0.65; }
    100% { transform: scale(2.3); opacity: 0; }
}

/* Aksesibilitas wajib: matikan animasi gerak saat prefers-reduced-motion aktif */
@media (prefers-reduced-motion: reduce) {
    .mta-kpi, .mta-share-item, .mta-row, .mta-mcard, .mta-exec-box {
        animation: none !important;
    }
    .mta-dot-live::after {
        animation: none !important;
    }
    .dashboard-header-container .anticon-sync:hover,
    .dashboard-header-container .anticon-sync:active,
    .dashboard-header-container [aria-label="reload"]:hover,
    .dashboard-header-container [aria-label="reload"]:active,
    .mta-nav a:active,
    .mta-nav a:hover .mta-nav-ext,
    .dashboard-component-tabs .ant-tabs-tab:active,
    [data-test="filter-bar__apply-button"]:active,
    [data-test="filter-bar__clear-button"]:active,
    [data-test="filter-bar__collapse-button"]:active {
        transform: none !important;
    }
}
""".strip()


def portal_nav_markdown(active_slug):
    """Bar navigasi portal terang MTA Cobalt Level 1 di atas sub-tab (tanda ↗ untuk pindah URL dashboard)."""
    items = [
        (ELT_SLUG, "Analisis Harian (ELT)", False),
        (ETL_SLUG, "Batch (ETL)", False),
        (LIVE_SLUG, "Live Kereta", True),
        (SLUG, "Arsip Cuaca", False),
    ]
    hints = {
        ELT_SLUG: "Pembaruan otomatis harian",
        ETL_SLUG: "Pembaruan berkala jalur ETL",
        LIVE_SLUG: "Diperbarui tiap 30 detik",
        SLUG: "Data cuaca Januari–Februari 2026",
    }
    links = []
    for slug, label, is_live in items:
        dot = '<span class="mta-dot-live"></span>' if is_live else ""
        if slug == active_slug:
            links.append(f'<span class="mta-nav-active">{dot}{label}</span>')
        else:
            links.append(
                f'<a href="/superset/dashboard/{slug}/" title="Buka {label}">'
                f'{dot}<span>{label}</span><span class="mta-nav-ext" aria-hidden="true">↗</span></a>'
            )
    return (
        '<div class="mta-nav">'
        '  <div class="mta-nav-left">'
        f'   <div class="mta-nav-links">{"".join(links)}</div>'
        '  </div>'
        f'  <span class="mta-nav-hint">{hints.get(active_slug, "")}</span>'
        '</div>'
    )


def mta_compare_kpi_template(icon_cls, title, etl_key, elt_key, sub_html, *, is_alert=False):
    """Kartu KPI perbandingan ETL vs ELT dengan ikon vektor kiri (nol strip, nol pill)."""
    ico_extra = " mta-ico-alert" if is_alert else ""
    etl_val_cls = "mta-kpi-side-val mta-side-alert-val" if is_alert else "mta-kpi-side-val"
    elt_val_cls = "mta-kpi-side-val mta-side-alert-val" if is_alert else "mta-kpi-side-val mta-side-elt-val"
    return (
        "{{#each data}}"
        '<div class="mta-kpi mta-kpi-compare">'
        f'  <span class="mta-ico {icon_cls}{ico_extra}" aria-hidden="true"></span>'
        '  <div class="mta-kpi-body">'
        f'    <div class="mta-kpi-title">{title}</div>'
        '    <div class="mta-kpi-pair">'
        f'      <div class="mta-kpi-side"><span class="mta-kpi-side-lbl">ETL</span><span class="{etl_val_cls}">{{{{{etl_key}}}}}</span></div>'
        f'      <div class="mta-kpi-side"><span class="mta-kpi-side-lbl">ELT</span><span class="{elt_val_cls}">{{{{{elt_key}}}}}</span></div>'
        '    </div>'
        f'    <div class="mta-kpi-sub">{sub_html}</div>'
        '  </div>'
        '</div>'
        "{{/each}}"
    )


def mta_kpi_template(icon_cls, title, value_key, sub_html, *, is_alert=False):
    """Kartu KPI Monochromatic MTA Cobalt dengan ikon vektor kiri (nol strip, nol pill)."""
    ico_extra = " mta-ico-alert" if is_alert else ""
    val_cls = "mta-kpi-val mta-kpi-val-alert" if is_alert else "mta-kpi-val"
    return (
        "{{#each data}}"
        '<div class="mta-kpi">'
        f'  <span class="mta-ico {icon_cls}{ico_extra}" aria-hidden="true"></span>'
        '  <div class="mta-kpi-body">'
        f'    <div class="mta-kpi-title">{title}</div>'
        f'    <div class="{val_cls}">{{{{{value_key}}}}}</div>'
        f'    <div class="mta-kpi-sub">{sub_html}</div>'
        '  </div>'
        '</div>'
        "{{/each}}"
    )


def operational_db_uri(env=None):
    """Bangun SQLAlchemy URI untuk database operasional `mta` tanpa membocorkan kredensial."""
    env = os.environ if env is None else env
    explicit = env.get("MTA_OP_DB_URI", "").strip()
    if explicit:
        return explicit
    host = env.get("MTA_OP_PGHOST", "postgres.db.svc.cluster.local").strip() or "postgres.db.svc.cluster.local"
    port = env.get("MTA_OP_PGPORT", "5432").strip() or "5432"
    dbname = env.get("MTA_OP_PGDATABASE", "mta").strip() or "mta"
    user = env.get("MTA_OP_PGUSER", "mta_grafana").strip() or "mta_grafana"
    password = env.get("MTA_OP_PGPASSWORD", "")
    auth = f"{quote_plus(user)}:{quote_plus(password)}" if password else quote_plus(user)
    return f"postgresql+psycopg2://{auth}@{host}:{port}/{dbname}"


def operational_sql_definitions(etl_schema=ETL_RIDERSHIP_SCHEMA, elt_schema=ELT_RIDERSHIP_SCHEMA):
    """Kumpulan query SQL virtual dataset pada database operasional `mta` (tanpa titik koma akhir)."""
    queries = {}
    for pipe, r_schema, g_schema in (
        ("etl", etl_schema, "etl"),
        ("elt", elt_schema, "elt"),
    ):
        queries[f"superset_{pipe}_ridership_daily"] = f"""
SELECT
    f.day::timestamp AS service_day,
    d.year,
    d.month,
    CASE WHEN d.is_weekend THEN 'Akhir pekan' ELSE 'Hari kerja' END AS day_type,
    s.station_complex_id,
    s.station_complex,
    CASE
        WHEN s.station_complex ILIKE 'Times Sq-42 St%' THEN 'Times Sq-42 St'
        WHEN length(trim(regexp_replace(s.station_complex, '\\s*\\([^)]*\\)', '', 'g'))) > 24
        THEN left(trim(regexp_replace(s.station_complex, '\\s*\\([^)]*\\)', '', 'g')), 23) || '…'
        ELSE trim(regexp_replace(s.station_complex, '\\s*\\([^)]*\\)', '', 'g'))
    END AS station_short,
    s.borough,
    s.latitude,
    s.longitude,
    CASE c.cluster_name
        WHEN 'Commercial core' THEN 'Kawasan Perkantoran'
        WHEN 'Mixed and transfer hubs' THEN 'Pusat Transit'
        WHEN 'Residential' THEN 'Kawasan Permukiman'
        ELSE 'Lainnya'
    END AS cluster_label,
    f.ridership::bigint AS rides,
    LEAST((FLOOR(GREATEST(f.ridership, 0) / 2000.0)::int * 2000), 30000)::int AS rides_bin,
    f.transfers::bigint AS transfer_rides,
    f.omny_ridership::bigint AS omny_rides,
    GREATEST(f.ridership - f.omny_ridership, 0)::bigint AS non_omny_rides
FROM {r_schema}.fact_ridership_daily_station AS f
JOIN {r_schema}.dim_station AS s USING (station_complex_id)
JOIN {r_schema}.dim_date AS d ON d.date = f.day
LEFT JOIN public.mart_station_cluster AS c USING (station_complex_id)
""".strip()

        queries[f"superset_{pipe}_ridership_hourly"] = f"""
SELECT
    h.hour AS service_hour,
    date_trunc('day', h.hour) AS service_day,
    extract(hour FROM h.hour)::smallint AS hour_of_day,
    lpad(extract(hour FROM h.hour)::int::text, 2, '0') AS hour_label,
    CASE extract(isodow FROM h.hour)::int
        WHEN 1 THEN '1 · Sen' WHEN 2 THEN '2 · Sel' WHEN 3 THEN '3 · Rab'
        WHEN 4 THEN '4 · Kam' WHEN 5 THEN '5 · Jum' WHEN 6 THEN '6 · Sab'
        ELSE '7 · Min'
    END AS day_name,
    CASE
        WHEN extract(hour FROM h.hour) BETWEEN 6 AND 9 THEN '1 · Pagi (06–09)'
        WHEN extract(hour FROM h.hour) BETWEEN 10 AND 15 THEN '2 · Siang (10–15)'
        WHEN extract(hour FROM h.hour) BETWEEN 16 AND 19 THEN '3 · Sore (16–19)'
        WHEN extract(hour FROM h.hour) BETWEEN 20 AND 23 THEN '4 · Malam (20–23)'
        ELSE '5 · Dini Hari (00–05)'
    END AS time_zone_label,
    CASE WHEN extract(isodow FROM h.hour) >= 6 THEN 'Akhir pekan' ELSE 'Hari kerja' END AS day_type,
    h.payment_method,
    h.ridership::bigint AS rides,
    h.transfers::bigint AS transfer_rides
FROM {r_schema}.fact_ridership_hourly AS h
""".strip()

        queries[f"superset_{pipe}_fare_class"] = f"""
SELECT
    day::timestamp AS service_day,
    fare_class_category,
    ridership::bigint AS rides
FROM {r_schema}.fact_ridership_daily_fare_class
""".strip()

        queries[f"superset_{pipe}_gtfs_hourly"] = f"""
SELECT
    g.hour AS delay_hour,
    g.route_id,
    'Jalur ' || g.route_id AS route_label,
    g.stop_id,
    coalesce(gs.display_name, g.stop_id) AS station_complex,
    CASE
        WHEN length(trim(regexp_replace(coalesce(gs.display_name, g.stop_id), '\\s*\\([^)]*\\)', '', 'g'))) > 26
        THEN left(trim(regexp_replace(coalesce(gs.display_name, g.stop_id), '\\s*\\([^)]*\\)', '', 'g')), 25) || '…'
        ELSE trim(regexp_replace(coalesce(gs.display_name, g.stop_id), '\\s*\\([^)]*\\)', '', 'g'))
    END AS station_short,
    coalesce(s.borough, 'Tidak diketahui') AS borough,
    CASE
        WHEN g.route_id IN ('A','C','E') THEN 'primary'
        WHEN g.route_id IN ('1','2','3') THEN 'red'
        WHEN g.route_id IN ('4','5','6','N','Q','R','W') THEN 'navy'
        ELSE 'slate'
    END AS route_color,
    g.observations,
    g.delay_observations,
    g.sum_delay_s
FROM {g_schema}.gtfs_delay_hourly AS g
LEFT JOIN public.dim_gtfs_stop AS gs ON gs.stop_id = g.stop_id
LEFT JOIN {r_schema}.dim_station AS s ON s.station_complex_id = gs.station_complex_id
""".strip()

    queries["superset_ml_forecast"] = """
SELECT
    f.forecast_date::timestamp AS forecast_day,
    to_char(f.forecast_date, 'YYYY-MM-DD') || ' (' ||
        CASE f.day_of_week
            WHEN 1 THEN 'Sen' WHEN 2 THEN 'Sel' WHEN 3 THEN 'Rab'
            WHEN 4 THEN 'Kam' WHEN 5 THEN 'Jum' WHEN 6 THEN 'Sab'
            ELSE 'Min'
        END || CASE WHEN f.is_holiday THEN ' · Libur' ELSE '' END || ')' AS forecast_label,
    f.horizon_day,
    f.hour_of_day,
    lpad(f.hour_of_day::text, 2, '0') || ':00' AS hour_label,
    CASE f.day_of_week
        WHEN 1 THEN 'Senin' WHEN 2 THEN 'Selasa' WHEN 3 THEN 'Rabu'
        WHEN 4 THEN 'Kamis' WHEN 5 THEN 'Jumat' WHEN 6 THEN 'Sabtu'
        ELSE 'Minggu'
    END AS day_name,
    f.station_complex_id,
    f.station_complex,
    CASE
        WHEN f.station_complex ILIKE 'Times Sq-42 St%' THEN 'Times Sq-42 St'
        WHEN length(trim(regexp_replace(f.station_complex, '\\s*\\([^)]*\\)', '', 'g'))) > 26
        THEN left(trim(regexp_replace(f.station_complex, '\\s*\\([^)]*\\)', '', 'g')), 25) || '…'
        ELSE trim(regexp_replace(f.station_complex, '\\s*\\([^)]*\\)', '', 'g'))
    END AS station_short,
    f.borough,
    f.cluster_id,
    CASE f.cluster_label
        WHEN 'Commercial core' THEN 'Kawasan Perkantoran'
        WHEN 'Mixed and transfer hubs' THEN 'Pusat Transit'
        WHEN 'Residential' THEN 'Kawasan Permukiman'
        ELSE f.cluster_label
    END AS cluster_label,
    CASE WHEN f.is_peak THEN 'PADAT' ELSE 'NORMAL' END AS peak_status,
    CASE WHEN f.is_peak THEN 'red' ELSE 'green' END AS peak_tone,
    CASE WHEN f.is_holiday THEN 'Libur AS' ELSE 'Biasa' END AS holiday_status,
    f.is_peak,
    f.is_holiday,
    f.is_bridge_day,
    f.predicted_ridership,
    f.baseline_ridership,
    f.peak_threshold,
    f.trained_at
FROM public.mart_ml_forecast AS f
""".strip()

    queries["superset_ml_clusters"] = """
SELECT
    c.station_complex_id,
    s.station_complex,
    s.borough,
    s.latitude,
    s.longitude,
    c.cluster_id,
    CASE c.cluster_name
        WHEN 'Commercial core' THEN 'Kawasan Perkantoran'
        WHEN 'Mixed and transfer hubs' THEN 'Pusat Transit'
        WHEN 'Residential' THEN 'Kawasan Permukiman'
        ELSE c.cluster_name
    END AS cluster_label,
    c.morning_share,
    c.evening_share,
    c.weekend_ratio,
    c.peak_threshold,
    c.updated_at
FROM public.mart_station_cluster AS c
JOIN public.dim_station AS s USING (station_complex_id)
WHERE s.latitude IS NOT NULL AND s.longitude IS NOT NULL
""".strip()

    queries["superset_ml_metrics"] = """
SELECT
    name,
    trained_at,
    to_char(trained_at AT TIME ZONE 'Asia/Jakarta', 'DD Mon YYYY HH24:MI') || ' WIB' AS trained_label,
    data_start,
    data_end,
    CASE
        WHEN is_current THEN 'Model Aktif'
        WHEN NOT gate_passed THEN 'Tidak Dipakai'
        ELSE 'Arsip'
    END AS model_status,
    CASE
        WHEN is_current THEN 'mta-mcard-active'
        WHEN NOT gate_passed THEN 'mta-mcard-rejected'
        ELSE ''
    END AS card_cls,
    CASE
        WHEN is_current THEN 'mta-pill-green'
        WHEN NOT gate_passed THEN 'mta-pill-red'
        ELSE 'mta-pill-muted'
    END AS badge_cls,
    is_current,
    gate_passed,
    gate_reason,
    holdout_days,
    train_rows,
    test_rows,
    mae,
    rmse,
    wmape,
    r2,
    baseline_profile_mae,
    baseline_dow_mae,
    peak_precision,
    peak_recall,
    peak_f1,
    silhouette_k2,
    silhouette_k3,
    silhouette_k4,
    silhouette_k5
FROM public.mart_ml_metrics
""".strip()

    queries["superset_live_gtfs_minute"] = """
SELECT
    'ETL'::text AS pipeline,
    minute AS observed_minute,
    route_id,
    'Jalur ' || route_id AS route_label,
    CASE direction WHEN 'N' THEN 'Utara' ELSE 'Selatan' END AS direction_label,
    observations,
    delay_observations,
    late_observations,
    sum_delay_s,
    max_delay_s,
    stopped_at
FROM etl.gtfs_delay_minute
UNION ALL
SELECT
    'ELT'::text AS pipeline,
    minute AS observed_minute,
    route_id,
    'Jalur ' || route_id AS route_label,
    CASE direction WHEN 'N' THEN 'Utara' ELSE 'Selatan' END AS direction_label,
    observations,
    delay_observations,
    late_observations,
    sum_delay_s,
    max_delay_s,
    stopped_at
FROM elt.gtfs_delay_minute
""".strip()

    queries["superset_live_stream_batches"] = """
SELECT
    'ETL'::text AS pipeline,
    'mta-mcard-etl'::text AS card_cls,
    'mta-pill-blue'::text AS badge_cls,
    batch_id,
    processed_at,
    messages,
    skipped_snapshots,
    minute_rows,
    hour_rows,
    seconds AS duration_s,
    EXTRACT(EPOCH FROM (processed_at - feed_time_to)) AS e2e_latency_s
FROM etl.gtfs_stream_batch
UNION ALL
SELECT
    'ELT'::text AS pipeline,
    'mta-mcard-elt'::text AS card_cls,
    'mta-pill-green'::text AS badge_cls,
    batch_id,
    processed_at,
    messages,
    skipped_snapshots,
    minute_rows,
    hour_rows,
    seconds AS duration_s,
    EXTRACT(EPOCH FROM (processed_at - feed_time_to)) AS e2e_latency_s
FROM elt.gtfs_transform_batch
""".strip()

    return queries


# =============================================================================
# Helper koneksi, dataset, dan chart Superset
# =============================================================================

def _database_connection(name, uri, *, preserve_if_no_password=False):
    database = db.session.query(Database).filter_by(database_name=name).one_or_none()
    is_new = database is None
    if is_new:
        database = Database(database_name=name, expose_in_sqllab=False)
        db.session.add(database)
    if is_new or not preserve_if_no_password:
        database.set_sqlalchemy_uri(uri)
    db.session.flush()
    return database


def database_connection():
    return _database_connection(DATABASE, DB_URI)


def operational_database_connection(env=None):
    env = os.environ if env is None else env
    has_creds = bool(env.get("MTA_OP_DB_URI", "").strip() or env.get("MTA_OP_PGPASSWORD", ""))
    return _database_connection(OP_DATABASE, operational_db_uri(env), preserve_if_no_password=not has_creds)


def dataset(
    database,
    table,
    description,
    columns,
    dimensions,
    metrics,
    *,
    schema=SCHEMA,
    main_dttm_col="service_day",
    dttm_cols=None,
    sql=None,
    cache_timeout=None,
):
    dttm_set = set(dttm_cols) if dttm_cols is not None else ({main_dttm_col} if main_dttm_col else set())
    source = db.session.query(SqlaTable).filter_by(
        database_id=database.id, schema=schema, table_name=table
    ).one_or_none()
    if source is None:
        source = SqlaTable(
            schema=schema, table_name=table, database=database, main_dttm_col=main_dttm_col
        )
        db.session.add(source)
        db.session.flush()
    source.description = description
    source.main_dttm_col = main_dttm_col
    source.sql = sql
    source.cache_timeout = cache_timeout

    existing_columns = {col.column_name: col for col in source.columns}
    for name, label, dtype in columns:
        column = existing_columns.get(name)
        if column is None:
            column = TableColumn(column_name=name, table=source)
            db.session.add(column)
        column.verbose_name = label
        column.type = dtype
        column.is_dttm = name in dttm_set
        column.groupby = name in dimensions
        column.filterable = column.groupby
    source.filter_select_enabled = True

    existing_metrics = {metric.metric_name: metric for metric in source.metrics}
    for name, label, expression, fmt in metrics:
        metric = existing_metrics.get(name)
        if metric is None:
            metric = SqlMetric(metric_name=name, table=source)
            db.session.add(metric)
        metric.verbose_name = label
        metric.expression = expression
        metric.d3format = fmt
    db.session.flush()

    public = security_manager.find_role("Public")
    permission = security_manager.add_permission_view_menu("datasource_access", source.get_perm())
    security_manager.add_permission_role(public, permission)
    return source


def save_charts(source, definitions, previous_titles=None, *, granularity="service_day", time_range="No filter"):
    previous_titles = previous_titles or {}
    result = {}
    for key, name, viz_type, extra in definitions:
        candidates = {name}
        prev = previous_titles.get(key)
        if isinstance(prev, str):
            candidates.add(prev)
        elif prev:
            candidates.update(prev)
        chart = db.session.query(Slice).filter(
            Slice.datasource_id == source.id,
            Slice.slice_name.in_(candidates),
        ).one_or_none()
        if chart is None:
            chart = Slice(
                slice_name=name,
                datasource_id=source.id,
                datasource_type="table",
                datasource_name=source.table_name,
            )
            db.session.add(chart)
        chart.slice_name = name
        if key == "histogram":
            chart.description = (
                "Sumbu X menunjukkan batas bawah interval 50 penumpang. "
                "Sumbu Y menghitung baris fakta. Interval terakhir memuat nilai ≥1.000."
            )
        chart.viz_type = viz_type
        base_params = {
            "datasource": f"{source.id}__table",
            "viz_type": viz_type,
            "time_range": time_range,
            "adhoc_filters": [],
        }
        if granularity:
            base_params["granularity_sqla"] = granularity
        if viz_type == "big_number_total":
            base_params.update(KPI_FONT)
        chart.params = json.dumps(base_params | extra)
        db.session.flush()
        chart.params = json.dumps(json.loads(chart.params) | {"slice_id": chart.id})
        result[key] = chart
    return result


def nyc_map_params(metric_name, *, dimension="cluster_label", multiplier=0.015, min_radius=4, max_radius=18):
    """Peta fokus NYC murni tanpa label jalan/kota luar (Esri World Light Gray Base)."""
    return {
        "mapbox_style": NYC_MAP_STYLE,
        "spatial": {"latCol": "latitude", "lonCol": "longitude", "type": "latlong"},
        "point_radius_fixed": {"type": "metric", "value": metric_name},
        "point_unit": "radius_m",
        "multiplier": multiplier,
        "min_radius": min_radius,
        "max_radius": max_radius,
        "dimension": dimension,
        "color_scheme": "supersetColors",
        "color_picker": {"r": 0, "g": 57, "b": 166, "a": 0.88},
        "filled": True,
        "stroked": True,
        "autozoom": False,
        "viewport": NYC_VIEWPORT,
        "row_limit": 500,
        "legend_position": None,
        "legend_format": "SMART_NUMBER",
        "tooltip_contents": ["station_complex", "borough", dimension],
    }


def donut_params(groupby_col, metric_name, *, show_legend=True):
    """Donut Chart dengan label persentase di luar ring sehingga angka tidak pernah keluar jalur."""
    return {
        "groupby": [groupby_col],
        "metric": metric_name,
        "donut": True,
        "innerRadius": 48,
        "outerRadius": 70,
        "show_labels": True,
        "labels_outside": True,
        "label_line": True,
        "label_type": "percent",
        "number_format": "SMART_NUMBER",
        "show_legend": show_legend,
        "legendType": "plain",
        "legendOrientation": "bottom",
        "color_scheme": "supersetColors",
        "row_limit": 10,
        "sort_by_metric": True,
    }


def gauge_params(metric_name, *, max_val=100, suffix="%"):
    """Gauge Chart rapi tanpa tabrakan tick maupun angka tengah."""
    return {
        "metric": metric_name,
        "groupby": [],
        "min_val": 0,
        "max_val": max_val,
        "start_angle": 200,
        "end_angle": -20,
        "split_number": 4,
        "font_size": 14,
        "number_format": ".1f",
        "value_formatter": f"{{value}}{suffix}",
        "show_pointer": False,
        "show_progress": True,
        "show_axis_tick": False,
        "show_split_line": False,
        "hide_overlap": True,
        "overlap": True,
        "round_cap": True,
        "color_scheme": "supersetColors",
    }


def make_layout_builder(title):
    layout = {"DASHBOARD_VERSION_KEY": "v2"}

    def add(node_id, kind, parents=(), **meta):
        node = {"id": node_id, "type": kind, "children": [], "meta": meta}
        if parents:
            node["parents"] = list(parents)
            layout[parents[-1]]["children"].append(node_id)
        layout[node_id] = node
        return (*parents, node_id)

    def row(key, parents, chart_map, entries, height):
        path = add(f"ROW-{key}", "ROW", parents, background="BACKGROUND_TRANSPARENT")
        for name, width in entries:
            item = chart_map[name]
            add(
                f"CHART-{name}", "CHART", path,
                chartId=item.id, sliceName=item.slice_name,
                uuid=str(item.uuid), width=width, height=height,
            )
        return path

    def markdown(key, parents, code, height=5):
        path = add(f"ROW-{key}", "ROW", parents, background="BACKGROUND_TRANSPARENT")
        add(f"MARKDOWN-{key}", "MARKDOWN", path, code=code, width=12, height=height)
        return path

    root = add("ROOT_ID", "ROOT")
    layout["GRID_ID"] = {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]}
    layout["HEADER_ID"] = {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": title}}
    return layout, root, add, row, markdown


def native_filter(
    identifier,
    label,
    kind,
    targets,
    charts_in_scope,
    tabs_in_scope,
    *,
    root_path=None,
    excluded_charts=None,
    cascade_parent_ids=None,
    multi_select=True,
    default_time_range=None,
    default_values=None,
    enable_empty_filter=False,
):
    default_mask = {"extraFormData": {}, "filterState": {}, "ownState": {}}
    if default_time_range:
        default_mask["extraFormData"] = {"time_range": default_time_range}
        default_mask["filterState"] = {"value": default_time_range}
    elif default_values and targets and targets[0].get("column"):
        col_name = targets[0]["column"]["name"]
        vals = list(default_values)
        default_mask["extraFormData"] = {"filters": [{"col": col_name, "op": "IN", "val": vals}]}
        default_mask["filterState"] = {"value": vals, "label": ", ".join(str(v) for v in vals)}
    control_values = {"enableEmptyFilter": enable_empty_filter}
    if kind == "filter_select":
        control_values.update({"defaultToFirstItem": False, "multiSelect": multi_select})
    return {
        "id": f"NATIVE_FILTER-{identifier}",
        "name": label,
        "filterType": kind,
        "type": "NATIVE_FILTER",
        "targets": targets,
        "scope": {
            "rootPath": root_path or ["ROOT_ID"],
            "excluded": [item.id for item in (excluded_charts or [])],
        },
        "chartsInScope": [item.id for item in charts_in_scope],
        "tabsInScope": list(tabs_in_scope),
        "cascadeParentIds": list(cascade_parent_ids or []),
        "defaultDataMask": default_mask,
        "controlValues": control_values,
    }


def upsert_dashboard(slug, title, charts_list, layout, native_filters, *, refresh_frequency=0, expand_filters=False):
    dashboard = db.session.query(Dashboard).filter_by(slug=slug).one_or_none()
    if dashboard is None:
        dashboard = Dashboard(slug=slug, dashboard_title=title)
        db.session.add(dashboard)
    dashboard.dashboard_title = title
    dashboard.published = True
    dashboard.slices = list(charts_list)
    dashboard.position_json = json.dumps(layout)
    dashboard.css = DASHBOARD_CSS
    dashboard.json_metadata = json.dumps({
        "native_filter_configuration": native_filters,
        "cross_filters_enabled": False,
        "chart_configuration": {},
        "default_filters": "{}",
        "timed_refresh_immune_slices": [],
        "color_scheme": "supersetColors",
        "color_scheme_domain": COLOR_DOMAIN,
        "label_colors": LABEL_COLORS,
        "shared_label_colors": LABEL_COLORS,
        "map_label_colors": LABEL_COLORS,
        "expand_filters": expand_filters,
        "refresh_frequency": refresh_frequency,
        "css": DASHBOARD_CSS,
    })
    db.session.flush()
    return dashboard


# =============================================================================
# Dashboard 0 (Legacy): Snapshot Tubes ERA5 & Arsip GTFS-RT (Jan–Feb 2026)
# =============================================================================

def daily_dataset(database):
    columns = [
        ("service_day", "Tanggal New York", "TIMESTAMP"),
        ("borough", "Borough", "TEXT"),
        ("payment_method", "Metode bayar", "TEXT"),
        ("rides_bin", "Batas bawah interval penumpang", "SMALLINT"),
        ("rides", "Penumpang", "BIGINT"),
        ("transfer_rides", "Penumpang transfer", "BIGINT"),
        ("omny_rides", "Penumpang OMNY", "BIGINT"),
        ("observations", "Observasi fakta", "BIGINT"),
    ]
    metrics = [
        ("total_rides", "Penumpang", "SUM(rides)", ",.0f"),
        ("total_transfers", "Transfer", "SUM(transfer_rides)", ",.0f"),
        ("omny_share", "Pangsa OMNY", "COALESCE(SUM(omny_rides), 0)::numeric / NULLIF(SUM(rides), 0)", ".1%"),
        (
            "month_delta", "Perubahan Februari terhadap Januari",
            "SUM(rides) FILTER (WHERE service_day >= DATE '2026-02-01' AND service_day < DATE '2026-03-01')::numeric "
            "/ NULLIF(SUM(rides) FILTER (WHERE service_day >= DATE '2026-01-01' AND service_day < DATE '2026-02-01'), 0) - 1",
            "+.1%",
        ),
        ("fact_observations", "Observasi", "SUM(observations)", ",.0f"),
    ]
    return dataset(
        database, TABLE,
        "Pengelompokan fakta mart ELT per tanggal New York, borough, metode bayar, dan interval penumpang.",
        columns, ("service_day", "borough", "payment_method", "rides_bin"), metrics,
    )


def weather_dataset(database):
    columns = [
        ("transit_hour_utc", "Jam observasi UTC", "TIMESTAMPTZ"),
        ("service_day", "Tanggal New York", "TIMESTAMP"),
        ("local_hour", "Jam New York", "SMALLINT"),
        ("day_type", "Jenis hari", "TEXT"),
        ("weather_condition", "Kondisi ERA5", "TEXT"),
        ("borough", "Borough", "TEXT"),
        ("payment_method", "Metode bayar", "TEXT"),
        ("rides", "Penumpang", "BIGINT"),
    ]
    rainy = "FILTER (WHERE weather_condition = 'Hujan')"
    dry = "FILTER (WHERE weather_condition = 'Kering')"
    hour_count = "COUNT(DISTINCT transit_hour_utc)"
    rain_hours = f"{hour_count} {rainy}"
    dry_hours = f"{hour_count} {dry}"
    rain_average = f"(SUM(rides) {rainy})::numeric / NULLIF({rain_hours}, 0)"
    dry_average = f"(SUM(rides) {dry})::numeric / NULLIF({dry_hours}, 0)"
    comparable = f"{rain_hours} > 0 AND {dry_hours} > 0"
    metrics = [
        ("avg_rain", "Hujan", f"CASE WHEN {comparable} THEN {rain_average} END", ",.0f"),
        ("avg_dry", "Kering", f"CASE WHEN {comparable} THEN {dry_average} END", ",.0f"),
        ("hours_rain", "Sampel jam hujan", rain_hours, ",.0f"),
        ("hours_dry", "Sampel jam kering", dry_hours, ",.0f"),
        (
            "rain_delta", "Selisih vs kering",
            f"CASE WHEN {comparable} THEN ({rain_average}) / NULLIF(({dry_average}), 0) - 1 END", "+.1%",
        ),
    ]
    return dataset(
        database, WEATHER_TABLE, "Penumpang dan kondisi ERA5 per jam, jenis hari, borough, dan metode bayar.",
        columns, ("service_day", "local_hour", "day_type", "weather_condition", "borough", "payment_method"), metrics,
    )


def service_dataset(database):
    columns = [
        ("service_day", "Tanggal New York", "TIMESTAMP"),
        ("local_hour", "Jam", "SMALLINT"),
        ("day_type", "Jenis hari", "TEXT"),
        ("weather_condition", "Cuaca", "TEXT"),
        ("borough", "Borough", "TEXT"),
        ("payment_method", "Metode bayar", "TEXT"),
        ("rides", "Penumpang", "BIGINT"),
        ("ref_rides", "Penumpang acuan", "NUMERIC"),
        ("samples", "Stasiun × jam", "BIGINT"),
    ]
    count = "(SUM(samples)::numeric / NULLIF(COUNT(DISTINCT payment_method), 0))"
    metrics = [
        ("paired_hours", "Stasiun × jam", count, ",.0f"),
        ("delayed_rides", "Ada keterlambatan", f"SUM(rides) / NULLIF({count}, 0)", ",.1f"),
        ("reference_rides", "Acuan", f"SUM(ref_rides) / NULLIF({count}, 0)", ",.1f"),
        ("service_delta", "Selisih", "SUM(rides) / NULLIF(SUM(ref_rides), 0) - 1", "+.1%"),
    ]
    return dataset(
        database, SERVICE_TABLE, "Jurnal GTFS-RT Subway Data NYC, jadwal MTA dan ERA5. "
        "Rata-rata acuan per stasiun, jam, jenis hari dan cuaca selama Januari–Februari 2026.",
        columns, tuple(c[0] for c in columns[:6]), metrics,
    )


def charts(source):
    cards = [
        ("rides", "Total penumpang", "total_rides", ",.0f", "Perjalanan masuk jaringan"),
        ("transfers", "Total transfer", "total_transfers", ",.0f", "Tercakup dalam total penumpang"),
        ("omny", "Pangsa OMNY", "omny_share", ".1%", "OMNY ÷ total penumpang"),
        ("monthly_delta", "Februari vs Januari", "month_delta", "+.1%", "Perubahan total pada filter aktif"),
    ]
    definitions = [
        (key, title, "big_number_total", {"metric": metric, "y_axis_format": fmt, "subheader": caption})
        for key, title, metric, fmt, caption in cards
    ]
    common = {
        "metrics": ["total_rides"], "groupby": [], "row_limit": 1000, "show_legend": False,
        "y_axis_format": ".2s", "color_scheme": "supersetColors", "rich_tooltip": True,
    }
    for key, title, grain, date_format in (
        ("daily", "Rata-rata penumpang harian lebih tinggi di Februari", "P1D", "%d %b"),
        ("monthly", "Total penumpang bulanan lebih tinggi di Januari", "P1M", "%b %Y"),
    ):
        definitions.append((key, title, "echarts_timeseries_line", common | {
            "x_axis": "service_day", "time_grain_sqla": grain, "x_axis_time_format": date_format,
            "markerEnabled": grain == "P1M",
        }))
    definitions.extend([
        ("histogram", "84,7% observasi berisi 0–49 penumpang", "echarts_timeseries_bar", common | {
            "x_axis": "rides_bin", "metrics": ["fact_observations"], "row_limit": 50,
            "x_axis_sort": "rides_bin", "x_axis_sort_asc": True, "order_desc": False,
            "x_axis_number_format": ",d", "orientation": "vertical",
        }),
        ("borough", "Manhattan mencatat 55,6% penumpang", "echarts_timeseries_bar", common | {
            "x_axis": "borough", "row_limit": 10, "orientation": "horizontal", "show_value": True,
            "x_axis_sort": "total_rides", "x_axis_sort_asc": False,
        }),
    ])
    previous_titles = {
        "daily": ("Pergerakan penumpang harian", "Penumpang Harian (Jan–Feb 2026)"),
        "monthly": ("Volume penumpang per bulan", "Penumpang Bulanan (Jan–Feb 2026)"),
        "histogram": ("Distribusi penumpang per observasi", "Distribusi Penumpang per Observasi"),
        "borough": ("Perbandingan penumpang per borough", "Penumpang per Borough"),
    }
    return save_charts(source, definitions, previous_titles)


def weather_charts(source):
    averages = ["avg_rain", "avg_dry"]
    comparison = {
        "x_axis": "local_hour", "metrics": averages, "groupby": [], "row_limit": 50,
        "x_axis_sort": "local_hour", "x_axis_sort_asc": True, "order_desc": False,
        "x_axis_number_format": "02d", "y_axis_format": ".2s",
        "color_scheme": "supersetColors", "show_legend": True, "rich_tooltip": True,
        "orientation": "vertical",
    }
    definitions = [
        (key, f"{day_type} · Rata-rata penumpang per jam", "echarts_timeseries_bar", comparison | {
            "adhoc_filters": [{
                "clause": "WHERE", "expressionType": "SIMPLE",
                "subject": "day_type", "operator": "==", "comparator": day_type,
            }],
        })
        for key, day_type in (("weather_weekday", "Hari kerja"), ("weather_weekend", "Akhir pekan"))
    ]
    definitions.append((
        "weather_samples", "Jumlah jam sampel dan selisih rata-rata", "table", {
            "query_mode": "aggregate", "groupby": ["day_type", "local_hour"],
            "metrics": [*averages, "hours_rain", "hours_dry", "rain_delta"],
            "timeseries_limit_metric": "hours_rain", "order_desc": True,
            "row_limit": 100, "page_length": 10, "show_cell_bars": False,
            "column_config": {
                "local_hour": {"d3NumberFormat": "02d"},
                "avg_rain": {"d3NumberFormat": ",.0f"},
                "avg_dry": {"d3NumberFormat": ",.0f"},
                "rain_delta": {"d3NumberFormat": "+.1%"},
            },
        },
    ))
    return save_charts(source, definitions, {
        "weather_weekday": "Hari kerja · Rata-rata per Jam",
        "weather_weekend": "Akhir pekan · Rata-rata per Jam",
        "weather_samples": "Sampel Jam & Selisih Rata-rata",
    })


def service_charts(source):
    metrics = ["delayed_rides", "reference_rides"]
    definitions = [
        ("service_pairs", "Stasiun × jam dengan pembanding", "big_number_total",
         {"metric": "paired_hours", "y_axis_format": ",d"}),
        ("service_actual", "Rata-rata saat ada keterlambatan", "big_number_total",
         {"metric": "delayed_rides", "y_axis_format": ",.1f"}),
        ("service_reference", "Rata-rata pada jam acuan", "big_number_total",
         {"metric": "reference_rides", "y_axis_format": ",.1f"}),
    ]
    for key, condition in (("service_rain", "Hujan"), ("service_dry", "Kering")):
        definitions.append((key, f"{condition} · Penumpang per stasiun per jam", "echarts_timeseries_bar", {
            "x_axis": "local_hour", "metrics": metrics, "groupby": [], "row_limit": 48,
            "x_axis_sort": "local_hour", "x_axis_sort_asc": True, "order_desc": False,
            "x_axis_number_format": "02d", "y_axis_format": ",.0f", "show_legend": True,
            "color_scheme": "supersetColors", "rich_tooltip": True, "orientation": "vertical",
            "adhoc_filters": [{"clause": "WHERE", "expressionType": "SIMPLE", "operator": "==",
                               "subject": "weather_condition", "comparator": condition}],
        }))
    definitions.append(("service_groups", "Perbandingan menurut cuaca dan jenis hari", "table", {
        "query_mode": "aggregate", "groupby": ["weather_condition", "day_type"],
        "metrics": ["paired_hours", *metrics, "service_delta"], "row_limit": 10,
        "timeseries_limit_metric": "paired_hours", "order_desc": True, "show_cell_bars": False,
        "column_config": {"service_delta": {"d3NumberFormat": "+.1%"}},
    }))
    return save_charts(source, definitions, {
        "service_pairs": "Stasiun × Jam",
        "service_actual": ("Penumpang saat ada keterlambatan", "Saat Terlambat"),
        "service_reference": ("Penumpang pada jam acuan", "Jam Acuan"),
        "service_rain": "Hujan · Penumpang per Jam",
        "service_dry": "Kering · Penumpang per Jam",
        "service_groups": "Perbandingan Cuaca & Jenis Hari",
    })


def position(chart):
    layout, root, add, row, markdown = make_layout_builder(TITLE)
    grid = add("GRID_ID", "GRID", root)
    markdown("nav-legacy", grid, portal_nav_markdown(SLUG), height=6)
    tabs = add("TABS-trend", "TABS", grid)
    daily = add("TAB-daily", "TAB", tabs, text="Ringkasan Harian")
    monthly = add("TAB-monthly", "TAB", tabs, text="Tren Bulanan")
    weather = add("TAB-weather", "TAB", tabs, text="Cuaca ERA5")
    service = add("TAB-service", "TAB", tabs, text="Keterlambatan")
    row("kpis", daily, chart, [("rides", 3), ("transfers", 3), ("omny", 3), ("monthly_delta", 3)], 23)
    markdown(
        "context-daily", daily,
        '<div class="mta-context">Judul temuan merujuk ke seluruh snapshot. Angka dan grafik mengikuti filter aktif. '
        'Histogram memakai interval 50 penumpang dan menggabungkan nilai ≥1.000.</div>',
        height=6,
    )
    row("daily", daily, chart, [("daily", 12)], 39)
    row("details", daily, chart, [("histogram", 7), ("borough", 5)], 40)

    markdown(
        "context-monthly", monthly,
        '<div class="mta-context">Judul temuan merujuk ke seluruh snapshot. Angka dan grafik mengikuti filter aktif.</div>',
        height=6,
    )
    row("monthly", monthly, chart, [("monthly", 12)], 48)

    markdown(
        "context-weather", weather,
        '<div class="mta-context"><strong>Bandingkan penumpang pada jam New York dan jenis hari yang sama.</strong> '
        'Hujan berarti ERA5 mencatat curah hujan di atas 0 mm. Kering berarti tanpa presipitasi. '
        'Grafik menampilkan pasangan dengan sampel di kedua kondisi. Lihat jumlah jam sampel di tabel.</div>',
        height=9,
    )
    row("weather-charts", weather, chart, [("weather_weekday", 6), ("weather_weekend", 6)], 48)
    row("weather-samples", weather, chart, [("weather_samples", 12)], 54)

    markdown(
        "context-service", service,
        '<div class="mta-context"><strong>Satu sampel berarti satu stasiun dalam satu jam dengan minimal satu '
        'kedatangan lebih dari 5 menit di atas jadwal.</strong> Acuan memakai jam tanpa keterlambatan sebesar itu '
        'di stasiun, jam lokal, jenis hari dan cuaca yang sama selama Januari–Februari. Filter periode memilih '
        'sampel, acuan tetap. Waktu tiba merupakan estimasi GTFS-RT dari Subway Data NYC. Selisih bersifat '
        'deskriptif.</div>',
        height=11,
    )
    row("service-kpis", service, chart, [("service_pairs", 4), ("service_actual", 4), ("service_reference", 4)], 20)
    row("service-groups", service, chart, [("service_groups", 12)], 32)
    row("service-weather", service, chart, [("service_rain", 6), ("service_dry", 6)], 47)
    return layout


def filters(sources, chart):
    tab_ids = ["TAB-daily", "TAB-monthly", "TAB-weather", "TAB-service"]
    labels = [
        ("periode", "Periode", "filter_time", None),
        ("borough", "Borough", "filter_select", "borough"),
        ("bayar", "Metode bayar", "filter_select", "payment_method"),
    ]
    return [
        native_filter(
            identifier, label, kind,
            [{"datasetId": src.id, "column": {"name": col}} for src in sources] if col else [{}],
            chart.values(), tab_ids,
        )
        for identifier, label, kind, col in labels
    ]


def publish_legacy_snapshot():
    database = database_connection()
    source = daily_dataset(database)
    weather = weather_dataset(database)
    service = service_dataset(database)
    chart = charts(source) | weather_charts(weather) | service_charts(service)
    dashboard = upsert_dashboard(
        SLUG, TITLE, chart.values(), position(chart), filters((source, weather, service), chart),
        refresh_frequency=0, expand_filters=False,
    )
    return dashboard, {
        "dashboard_id": dashboard.id,
        "slug": dashboard.slug,
        "dataset_id": source.id,
        "weather_dataset_id": weather.id,
        "service_dataset_id": service.id,
        "chart_ids": {key: value.id for key, value in chart.items()},
    }


# =============================================================================
# Datasets & Charts ML Bersama (NYC Transit Signage · Soft-Bars & Model Cards)
# =============================================================================

def ml_datasets(op_db, queries):
    forecast = dataset(
        op_db,
        "superset_ml_forecast",
        "Prediksi batch penumpang per jam 30 hari ke depan (428 stasiun × 30 hari × 24 jam) dari train.py.",
        [
            ("forecast_day", "Tanggal", "TIMESTAMP"),
            ("forecast_label", "Pilih Tanggal", "TEXT"),
            ("horizon_day", "Horizon", "SMALLINT"),
            ("hour_of_day", "Jam (0–23)", "SMALLINT"),
            ("hour_label", "Jam", "TEXT"),
            ("day_name", "Hari", "TEXT"),
            ("station_complex_id", "ID Stasiun", "TEXT"),
            ("station_complex", "Stasiun", "TEXT"),
            ("station_short", "Stasiun", "TEXT"),
            ("borough", "Borough", "TEXT"),
            ("cluster_id", "ID Klaster", "SMALLINT"),
            ("cluster_label", "Tipe Kawasan", "TEXT"),
            ("peak_status", "Status", "TEXT"),
            ("peak_tone", "Tone", "TEXT"),
            ("holiday_status", "Hari Libur", "TEXT"),
            ("is_peak", "Jam Padat", "BOOLEAN"),
            ("is_holiday", "Hari Libur", "BOOLEAN"),
            ("is_bridge_day", "Hari Kejepit", "BOOLEAN"),
            ("predicted_ridership", "Prediksi", "DOUBLE PRECISION"),
            ("baseline_ridership", "Baseline", "DOUBLE PRECISION"),
            ("peak_threshold", "Batas P80", "DOUBLE PRECISION"),
            ("trained_at", "Dilatih", "TIMESTAMPTZ"),
        ],
        (
            "forecast_day", "forecast_label", "horizon_day", "hour_of_day", "hour_label",
            "day_name", "station_complex_id", "station_complex", "station_short", "borough", "cluster_label",
            "peak_status", "peak_tone", "holiday_status",
        ),
        [
            ("total_predicted", "Total Prediksi", "SUM(predicted_ridership)", ",.0f"),
            ("net_predicted", "Prediksi",
             "SUM(predicted_ridership) / NULLIF(COUNT(DISTINCT forecast_day), 0)", ",.0f"),
            ("net_baseline", "Baseline",
             "SUM(baseline_ridership) / NULLIF(COUNT(DISTINCT forecast_day), 0)", ",.0f"),
            ("net_peak_threshold", "Batas P80",
             "SUM(peak_threshold) / NULLIF(COUNT(DISTINCT forecast_day), 0)", ",.0f"),
            ("avg_predicted", "Prediksi", "AVG(predicted_ridership)", ",.0f"),
            ("max_predicted", "Puncak / Jam", "MAX(predicted_ridership)", ",.0f"),
            ("avg_baseline", "Baseline", "AVG(baseline_ridership)", ",.0f"),
            ("avg_peak_threshold", "Batas P80", "AVG(peak_threshold)", ",.0f"),
            ("peak_hours_count", "Jam Padat", "SUM(CASE WHEN is_peak THEN 1 ELSE 0 END)", ",.0f"),
            ("peak_share", "Jam Padat", "AVG(CASE WHEN is_peak THEN 1.0 ELSE 0.0 END)", ".1%"),
            ("peak_pct", "Jam Padat (%)", "100.0 * AVG(CASE WHEN is_peak THEN 1.0 ELSE 0.0 END)", ".1f"),
            ("daily_pred_fmt", "Perkiraan Harian Teks",
             "CASE WHEN SUM(predicted_ridership) / NULLIF(COUNT(DISTINCT forecast_day), 0) >= 1e6 "
             "THEN to_char(SUM(predicted_ridership) / NULLIF(COUNT(DISTINCT forecast_day), 0) / 1e6, 'FM999,990.00') || ' Jt' "
             "ELSE to_char(COALESCE(SUM(predicted_ridership) / NULLIF(COUNT(DISTINCT forecast_day), 0), 0), 'FM999,999,990') END", ""),
            ("hourly_pred_fmt", "Perkiraan Jam Teks",
             "CASE WHEN SUM(predicted_ridership) / NULLIF(COUNT(DISTINCT (forecast_day::text || '-' || hour_of_day::text)), 0) >= 1e6 "
             "THEN to_char(SUM(predicted_ridership) / NULLIF(COUNT(DISTINCT (forecast_day::text || '-' || hour_of_day::text)), 0) / 1e6, 'FM999,990.00') || ' Jt' "
             "ELSE to_char(COALESCE(SUM(predicted_ridership) / NULLIF(COUNT(DISTINCT (forecast_day::text || '-' || hour_of_day::text)), 0), 0), 'FM999,999,990') END", ""),
            ("total_pred_fmt", "Total Prediksi Teks",
             "CASE WHEN SUM(predicted_ridership) >= 1e6 THEN to_char(SUM(predicted_ridership)/1e6, 'FM999,990.0') || ' Jt' "
             "ELSE to_char(COALESCE(SUM(predicted_ridership), 0), 'FM999,999,990') END", ""),
            ("max_pred_fmt", "Puncak Teks", "to_char(COALESCE(MAX(predicted_ridership), 0), 'FM999,999,990')", ""),
            ("peak_share_fmt", "Jam Padat Teks",
             "to_char(100.0 * COALESCE(AVG(CASE WHEN is_peak THEN 1.0 ELSE 0.0 END), 0), 'FM990.0') || '%'", ""),
            ("avg_pred_fmt", "Prediksi Teks", "to_char(COALESCE(AVG(predicted_ridership), 0), 'FM999,999,990')", ""),
            ("avg_p80_fmt", "Batas P80 Teks", "to_char(COALESCE(AVG(peak_threshold), 0), 'FM999,999,990')", ""),
            ("station_status", "Status Stasiun",
             "CASE WHEN AVG(predicted_ridership) >= AVG(peak_threshold) THEN 'Padat' ELSE 'Normal' END", ""),
            ("station_tone", "Tone Stasiun",
             "CASE WHEN AVG(predicted_ridership) >= AVG(peak_threshold) THEN 'red' ELSE 'green' END", ""),
            ("rank_num", "Peringkat", "ROW_NUMBER() OVER (ORDER BY AVG(predicted_ridership) DESC)", ",.0f"),
            ("rank_pad", "Peringkat Teks",
             "lpad((ROW_NUMBER() OVER (ORDER BY AVG(predicted_ridership) DESC))::text, 2, '0')", ""),
            ("daily_delta_fmt", "Selisih Harian",
             "to_char(COALESCE(100.0 * (SUM(predicted_ridership) - SUM(baseline_ridership)) / NULLIF(SUM(baseline_ridership), 0), 0), 'FMSG999,990.0') || '% dibanding hari biasa'", ""),
            ("hourly_delta_fmt", "Selisih Jam",
             "to_char(COALESCE(100.0 * (SUM(predicted_ridership) - SUM(baseline_ridership)) / NULLIF(SUM(baseline_ridership), 0), 0), 'FMSG999,990.0') || '% dibanding jam biasa'", ""),
            ("peak_ctx_fmt", "Konteks Padat",
             "CASE WHEN COALESCE(AVG(CASE WHEN is_peak THEN 1.0 ELSE 0.0 END), 0) = 0 "
             "THEN 'Lengang, seluruh stasiun normal' "
             "WHEN COUNT(DISTINCT hour_of_day) = 1 AND COUNT(DISTINCT forecast_day) = 1 "
             "THEN to_char(COUNT(DISTINCT station_complex_id) FILTER (WHERE is_peak), 'FM990') || ' dari ' || to_char(COUNT(DISTINCT station_complex_id), 'FM990') || ' stasiun padat' "
             "ELSE 'Proporsi jam melewati batas ramai' END", ""),
            ("rel_bar_pct", "Porsi Bar Relatif",
             "LEAST(100, GREATEST(12, ROUND(100.0 * AVG(predicted_ridership) / NULLIF(MAX(AVG(predicted_ridership)) OVER (), 0))::int))", ",.0f"),
            ("bar_pct", "Porsi Bar",
             "LEAST(100, GREATEST(16, ROUND(100.0 * AVG(predicted_ridership) / 22000.0)))", ",.0f"),
            ("peak_rail_pct", "Rail Padat",
             "LEAST(100, GREATEST(4, ROUND(100.0 * COALESCE(AVG(CASE WHEN is_peak THEN 1.0 ELSE 0.0 END), 0))))", ",.0f"),
        ],
        schema="public",
        main_dttm_col="forecast_day",
        dttm_cols=("forecast_day", "trained_at"),
        sql=queries["superset_ml_forecast"],
    )

    clusters = dataset(
        op_db,
        "superset_ml_clusters",
        "Segmentasi 428 stasiun berbasis PCA(2) + K-Means (k=3) beserta koordinat & ambang P80.",
        [
            ("station_complex_id", "ID Stasiun", "TEXT"),
            ("station_complex", "Stasiun", "TEXT"),
            ("borough", "Borough", "TEXT"),
            ("latitude", "Latitude", "DOUBLE PRECISION"),
            ("longitude", "Longitude", "DOUBLE PRECISION"),
            ("cluster_id", "ID Klaster", "SMALLINT"),
            ("cluster_label", "Tipe Kawasan", "TEXT"),
            ("morning_share", "Pagi (%)", "DOUBLE PRECISION"),
            ("evening_share", "Sore (%)", "DOUBLE PRECISION"),
            ("weekend_ratio", "Akhir Pekan (%)", "DOUBLE PRECISION"),
            ("peak_threshold", "Batas P80", "DOUBLE PRECISION"),
            ("updated_at", "Diperbarui", "TIMESTAMPTZ"),
        ],
        ("station_complex_id", "station_complex", "borough", "cluster_label", "latitude", "longitude"),
        [
            ("station_count", "Stasiun", "COUNT(DISTINCT station_complex_id)", ",.0f"),
            ("avg_morning", "Pagi (%)", "AVG(morning_share)", ".1f"),
            ("avg_evening", "Sore (%)", "AVG(evening_share)", ".1f"),
            ("avg_weekend_ratio", "Akhir Pekan (%)", "AVG(weekend_ratio)", ".1f"),
            ("avg_threshold", "Batas P80", "AVG(peak_threshold)", ",.0f"),
            ("cluster_cnt_fmt", "Jumlah Stasiun Teks", "to_char(COUNT(DISTINCT station_complex_id), 'FM999,990') || ' stasiun'", ""),
            ("cluster_share_fmt", "Porsi Klaster Teks",
             "to_char(100.0 * COUNT(DISTINCT station_complex_id)::numeric / NULLIF(SUM(COUNT(DISTINCT station_complex_id)) OVER (), 0), 'FM990.0') || '%'", ""),
            ("cluster_bar_pct", "Bar Klaster",
             "LEAST(100, GREATEST(8, ROUND(100.0 * COUNT(DISTINCT station_complex_id)::numeric / NULLIF(SUM(COUNT(DISTINCT station_complex_id)) OVER (), 0))))", ",.0f"),
        ],
        schema="public",
        main_dttm_col="updated_at",
        dttm_cols=("updated_at",),
        sql=queries["superset_ml_clusters"],
    )

    metrics = dataset(
        op_db,
        "superset_ml_metrics",
        "Riwayat evaluasi model ML (MAE, RMSE, WMAPE, R², Peak F1, Silhouette) dan Champion–Challenger Gate.",
        [
            ("name", "Model", "TEXT"),
            ("trained_at", "Training", "TIMESTAMPTZ"),
            ("trained_label", "Waktu Training", "TEXT"),
            ("data_start", "Awal Data", "TIMESTAMP"),
            ("data_end", "Akhir Data", "TIMESTAMP"),
            ("model_status", "Status", "TEXT"),
            ("card_cls", "Kelas Kartu", "TEXT"),
            ("badge_cls", "Kelas Badge", "TEXT"),
            ("is_current", "Aktif", "BOOLEAN"),
            ("gate_passed", "Gate", "BOOLEAN"),
            ("gate_reason", "Alasan Gate", "TEXT"),
            ("holdout_days", "Holdout", "SMALLINT"),
            ("train_rows", "Train", "BIGINT"),
            ("test_rows", "Test", "BIGINT"),
            ("mae", "MAE", "DOUBLE PRECISION"),
            ("rmse", "RMSE", "DOUBLE PRECISION"),
            ("wmape", "WMAPE", "DOUBLE PRECISION"),
            ("r2", "R²", "DOUBLE PRECISION"),
            ("baseline_profile_mae", "Base MAE", "DOUBLE PRECISION"),
            ("baseline_dow_mae", "DoW MAE", "DOUBLE PRECISION"),
            ("peak_precision", "Precision", "DOUBLE PRECISION"),
            ("peak_recall", "Recall", "DOUBLE PRECISION"),
            ("peak_f1", "Peak F1", "DOUBLE PRECISION"),
            ("silhouette_k2", "Sil k=2", "DOUBLE PRECISION"),
            ("silhouette_k3", "Sil k=3", "DOUBLE PRECISION"),
            ("silhouette_k4", "Sil k=4", "DOUBLE PRECISION"),
            ("silhouette_k5", "Sil k=5", "DOUBLE PRECISION"),
        ],
        ("name", "trained_at", "trained_label", "model_status", "card_cls", "badge_cls", "is_current", "gate_passed", "gate_reason"),
        [
            ("active_r2", "R²", "MAX(r2) FILTER (WHERE is_current)", ".4f"),
            ("active_r2_fmt", "R² Teks", "to_char(COALESCE(MAX(r2) FILTER (WHERE is_current), 0), 'FM0.0000')", ""),
            ("active_r2_pct_fmt", "Akurasi Persen",
             "to_char(100.0 * COALESCE(MAX(r2) FILTER (WHERE is_current), 0), 'FM990.0') || '%'", ""),
            ("active_r2_ctx_fmt", "Konteks Kecocokan",
             "'Variansi terjelaskan · uji 28 hari (R² ' || to_char(COALESCE(MAX(r2) FILTER (WHERE is_current), 0), 'FM0.0000') || ')'", ""),
            ("avg_mae", "MAE", "AVG(mae)", ",.2f"),
            ("avg_r2", "R²", "AVG(r2)", ".4f"),
            ("trained_epoch", "Urutan Waktu", "MAX(EXTRACT(EPOCH FROM trained_at))", ",.0f"),
            ("mae_fmt", "MAE Teks", "to_char(AVG(mae), 'FM999,990.00')", ""),
            ("rmse_fmt", "RMSE Teks", "to_char(AVG(rmse), 'FM999,990.00')", ""),
            ("wmape_fmt", "WMAPE Teks", "to_char(AVG(wmape), 'FM9990.00') || '%'", ""),
            ("r2_fmt", "R² Kartu", "to_char(AVG(r2), 'FM0.0000')", ""),
            ("r2_pct_fmt", "Akurasi Kartu", "to_char(100.0 * COALESCE(AVG(r2), 0), 'FM990.0') || '%'", ""),
            ("f1_fmt", "Peak F1 Teks", "to_char(AVG(peak_f1), 'FM0.0000')", ""),
            ("sil_fmt", "Sil k=3 Teks", "to_char(AVG(silhouette_k3), 'FM0.0000')", ""),
            ("active_r2_pct", "Rail R² Aktif",
             "LEAST(100, GREATEST(0, ROUND(100.0 * COALESCE(MAX(r2) FILTER (WHERE is_current), 0))))", ",.0f"),
            ("r2_bar_pct", "Bar R²",
             "LEAST(100, GREATEST(0, ROUND(100.0 * COALESCE(AVG(r2), 0))))", ",.0f"),
        ],
        schema="public",
        main_dttm_col="trained_at",
        dttm_cols=("trained_at", "data_start", "data_end"),
        sql=queries["superset_ml_metrics"],
    )
    return forecast, clusters, metrics


def shared_ml_charts(forecast_ds, clusters_ds, metrics_ds):
    """Visualisasi Tab Prediksi 30 Hari (Monochromatic MTA Cobalt, Ikon Vektor, Nol Strip)."""
    peak_list_tpl = """
<div class="mta-list">
{{#each data}}
  <div class="mta-row">
    <div class="mta-row-main">
      <span class="mta-rank">{{rank_pad}}</span>
      <div style="min-width:0;">
        <div class="mta-row-title">{{station_short}}</div>
        <div class="mta-row-sub">{{borough}}, batas ramai {{avg_p80_fmt}}</div>
      </div>
    </div>
    <div class="mta-row-right">
      <div class="mta-row-num">{{avg_pred_fmt}}</div>
      <div class="mta-row-status mta-status-{{station_tone}}">{{station_status}}</div>
    </div>
  </div>
{{/each}}
</div>
""".strip()

    model_cards_tpl = """
<div class="mta-card-grid">
{{#each data}}
  <div class="mta-mcard {{card_cls}}">
    <div class="mta-mcard-head">
      <div class="mta-mcard-title-col">
        <div>
          <span class="mta-mcard-status">{{model_status}}</span>
          <span class="mta-mcard-code">{{name}}</span>
        </div>
        <span class="mta-mcard-date">Diperbarui {{trained_label}}</span>
      </div>
      <div class="mta-mcard-hero">{{r2_pct_fmt}}</div>
    </div>
    <div class="mta-metrics-grid">
      <div class="mta-mstat"><span class="mta-mstat-lbl">R²</span><span class="mta-mstat-val">{{r2_fmt}}</span></div>
      <div class="mta-mstat"><span class="mta-mstat-lbl">MAE</span><span class="mta-mstat-val">{{mae_fmt}}</span></div>
      <div class="mta-mstat"><span class="mta-mstat-lbl">RMSE</span><span class="mta-mstat-val">{{rmse_fmt}}</span></div>
      <div class="mta-mstat"><span class="mta-mstat-lbl">WMAPE</span><span class="mta-mstat-val">{{wmape_fmt}}</span></div>
      <div class="mta-mstat"><span class="mta-mstat-lbl">Peak F1</span><span class="mta-mstat-val">{{f1_fmt}}</span></div>
    </div>
  </div>
{{/each}}
</div>
""".strip()

    cluster_share_tpl = """
<div class="mta-share-list">
{{#each data}}
  <div class="mta-share-item">
    <div class="mta-share-head">
      <span class="mta-share-name">{{cluster_label}}</span>
      <span class="mta-share-nums">
        <span class="mta-share-vol">{{cluster_cnt_fmt}}</span>
        <span class="mta-share-pct">{{cluster_share_fmt}}</span>
      </span>
    </div>
    <div class="mta-share-track"><div class="mta-share-bar" style="width: {{cluster_bar_pct}}%;"></div></div>
  </div>
{{/each}}
</div>
""".strip()

    fc_defs = [
        ("ml_total", "Perkiraan / Hari", "handlebars", {
            "query_mode": "aggregate", "groupby": [], "metrics": ["daily_pred_fmt", "daily_delta_fmt"], "row_limit": 1,
            "handlebarsTemplate": mta_kpi_template(
                "mta-ico-trend", "Perkiraan Harian", "daily_pred_fmt", "{{daily_delta_fmt}}",
            ),
        }),
        ("ml_peak", "Perkiraan / Jam", "handlebars", {
            "query_mode": "aggregate", "groupby": [], "metrics": ["hourly_pred_fmt", "hourly_delta_fmt"], "row_limit": 1,
            "handlebarsTemplate": mta_kpi_template(
                "mta-ico-clock", "Perkiraan per Jam", "hourly_pred_fmt", "{{hourly_delta_fmt}}",
            ),
        }),
        ("ml_peak_share", "Jam Padat (≥P80)", "handlebars", {
            "query_mode": "aggregate", "groupby": [], "metrics": ["peak_share_fmt", "peak_ctx_fmt"], "row_limit": 1,
            "handlebarsTemplate": mta_kpi_template(
                "mta-ico-crowd", "Tingkat Kepadatan", "peak_share_fmt", "{{peak_ctx_fmt}}", is_alert=True,
            ),
        }),
        ("ml_curve_24h", "Prediksi 24 Jam vs Baseline & P80", "echarts_timeseries_smooth", {
            "x_axis": "hour_of_day",
            "metrics": ["net_predicted", "net_baseline", "net_peak_threshold"],
            "groupby": [], "row_limit": 24,
            "x_axis_sort": "hour_of_day", "x_axis_sort_asc": True, "order_desc": False,
            "x_axis_number_format": "02d", "y_axis_format": "SMART_NUMBER",
            "color_scheme": "supersetColors", "show_legend": True, "legendType": "plain",
            "rich_tooltip": True, "showTooltipTotal": False, "markerEnabled": False,
        }),
        ("ml_daily_30d", "Prediksi Harian (30 Hari)", "echarts_timeseries_smooth", {
            "x_axis": "forecast_day", "time_grain_sqla": "P1D", "x_axis_time_format": "%d/%m",
            "metrics": ["total_predicted"], "groupby": [], "row_limit": 60,
            "y_axis_format": "SMART_NUMBER", "color_scheme": "supersetColors", "show_legend": False,
            "rich_tooltip": True, "showTooltipTotal": False, "markerEnabled": False, "area": True, "opacity": 0.14,
        }),
        ("ml_peak_table", "Top 6 Stasiun Tersibuk (Prediksi / Jam)", "handlebars", {
            "query_mode": "aggregate",
            "groupby": ["station_short", "borough"],
            "metrics": ["avg_predicted", "avg_pred_fmt", "avg_p80_fmt", "station_status", "station_tone", "rank_pad"],
            "timeseries_limit_metric": "avg_predicted", "order_desc": True,
            "row_limit": 6,
            "handlebarsTemplate": peak_list_tpl,
        }),
    ]
    cl_defs = [
        ("ml_map", "Peta Klaster & Ambang Ramai NYC", "deck_scatter", nyc_map_params(
            "avg_threshold", dimension="cluster_label", multiplier=0.22, min_radius=4, max_radius=17,
        )),
        ("ml_clusters", "Sebaran Tipe Kawasan Stasiun", "handlebars", {
            "query_mode": "aggregate",
            "groupby": ["cluster_label"],
            "metrics": ["station_count", "cluster_cnt_fmt", "cluster_share_fmt", "cluster_bar_pct"],
            "timeseries_limit_metric": "station_count", "order_desc": True,
            "row_limit": 5,
            "handlebarsTemplate": cluster_share_tpl,
        }),
    ]
    met_defs = [
        ("ml_r2", "Akurasi (R²)", "handlebars", {
            "query_mode": "aggregate", "groupby": [], "metrics": ["active_r2_pct_fmt", "active_r2_ctx_fmt"], "row_limit": 1,
            "handlebarsTemplate": mta_kpi_template(
                "mta-ico-target", "Kecocokan Model (R²)", "active_r2_pct_fmt", "{{active_r2_ctx_fmt}}",
            ),
        }),
        ("ml_metrics_table", "Riwayat Performa Model Prediksi", "handlebars", {
            "query_mode": "aggregate",
            "groupby": ["name", "trained_at", "trained_label", "model_status", "card_cls"],
            "metrics": ["trained_epoch", "mae_fmt", "rmse_fmt", "wmape_fmt", "r2_fmt", "r2_pct_fmt", "f1_fmt"],
            "timeseries_limit_metric": "trained_epoch", "order_desc": True,
            "row_limit": 5,
            "handlebarsTemplate": model_cards_tpl,
        }),
    ]
    return (
        save_charts(forecast_ds, fc_defs, {
            "ml_total": ("Total Prediksi Penumpang", "Total Prediksi"),
            "ml_peak": ("Puncak Prediksi per Jam", "Puncak / Jam"),
            "ml_peak_share": "Proporsi Jam Padat (≥P80)",
            "ml_curve_24h": "Kurva Prediksi 24 Jam vs Baseline & Ambang P80",
            "ml_daily_30d": "Tren Prediksi Harian (H+1 s.d. H+30)",
            "ml_peak_table": (
                "Jadwal Jam Padat (P80) & Detail Prediksi Stasiun",
                "Jadwal Jam Padat & Prediksi Stasiun",
                "Jadwal Jam Padat & Prediksi",
                "Jadwal Jam Padat Teratas",
            ),
        }, granularity="forecast_day")
        | save_charts(clusters_ds, cl_defs, {
            "ml_map": "Peta Klaster & Ambang P80 NYC",
            "ml_clusters": ("Sebaran Stasiun per Tipe Kawasan (PCA-2 + K-Means)", "Klaster Stasiun (K-Means)", "Proporsi Klaster K-Means", "Klaster K-Means"),
        }, granularity="updated_at")
        | save_charts(metrics_ds, met_defs, {
            "ml_r2": "Akurasi Model Aktif (R²)",
            "ml_metrics_table": (
                "Ringkasan Metrik & Riwayat Champion–Challenger Gate",
                "Evaluasi Model & Gate",
                "Evaluasi Model & Champion–Challenger Gate",
            ),
        }, granularity="trained_at")
    )


# =============================================================================
# Dashboard 1 & 2: Dashboard ETL (mta-nyc-etl) & Dashboard ELT (mta-nyc-elt)
# =============================================================================

def pipeline_datasets(op_db, pipe, queries):
    tag = pipe.upper()
    daily = dataset(
        op_db,
        f"superset_{pipe}_ridership_daily",
        f"Volume penumpang harian penuh (701+ hari) dari jalur {tag} per tanggal, stasiun, koordinat, dan klaster.",
        [
            ("service_day", "Tanggal", "TIMESTAMP"),
            ("year", "Tahun", "SMALLINT"),
            ("month", "Bulan", "SMALLINT"),
            ("day_type", "Jenis Hari", "TEXT"),
            ("station_complex_id", "ID Stasiun", "TEXT"),
            ("station_complex", "Stasiun", "TEXT"),
            ("station_short", "Stasiun", "TEXT"),
            ("borough", "Borough", "TEXT"),
            ("latitude", "Latitude", "DOUBLE PRECISION"),
            ("longitude", "Longitude", "DOUBLE PRECISION"),
            ("cluster_label", "Tipe Kawasan", "TEXT"),
            ("rides", "Penumpang", "BIGINT"),
            ("rides_bin", "Interval Penumpang Harian", "INTEGER"),
            ("transfer_rides", "Transfer", "BIGINT"),
            ("omny_rides", "OMNY", "BIGINT"),
            ("non_omny_rides", "Non-OMNY", "BIGINT"),
        ],
        (
            "service_day", "year", "month", "day_type", "station_complex_id", "station_complex",
            "station_short", "borough", "cluster_label", "latitude", "longitude", "rides_bin",
        ),
        [
            ("total_rides", "Penumpang", "SUM(rides)", ",.0f"),
            ("station_day_obs", "Stasiun × Hari", "COUNT(*)", ",.0f"),
            ("total_transfers", "Transfer", "SUM(transfer_rides)", ",.0f"),
            ("omny_share", "Pangsa OMNY", "COALESCE(SUM(omny_rides), 0)::numeric / NULLIF(SUM(rides), 0)", ".1%"),
            ("avg_daily_rides", "Rata-rata / Hari", "SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_day), 0)", ",.0f"),
            ("active_days", "Hari", "COUNT(DISTINCT service_day)", ",.0f"),
            ("rides_fmt", "Penumpang Teks",
             "CASE WHEN SUM(rides) >= 1e9 THEN to_char(SUM(rides)/1e9, 'FM990.00') || ' Miliar' "
             "WHEN SUM(rides) >= 1e6 THEN to_char(SUM(rides)/1e6, 'FM999,990.0') || ' Jt' "
             "ELSE to_char(COALESCE(SUM(rides), 0), 'FM999,999,990') END", ""),
            ("transfers_fmt", "Transfer Teks",
             "CASE WHEN SUM(transfer_rides) >= 1e6 THEN to_char(SUM(transfer_rides)/1e6, 'FM999,990.0') || ' Jt' "
             "ELSE to_char(COALESCE(SUM(transfer_rides), 0), 'FM999,999,990') END", ""),
            ("omny_fmt", "OMNY Teks",
             "to_char(100.0 * COALESCE(SUM(omny_rides), 0)::numeric / NULLIF(SUM(rides), 0), 'FM990.0') || '%'", ""),
            ("avg_day_fmt", "Rata Harian Teks",
             "CASE WHEN SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_day), 0) >= 1e6 "
             "THEN to_char(SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_day), 0) / 1e6, 'FM990.00') || ' Jt' "
             "ELSE to_char(COALESCE(SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_day), 0), 0), 'FM999,999,990') END", ""),
            ("omny_rail_pct", "Rail OMNY",
             "LEAST(100, GREATEST(0, ROUND(100.0 * COALESCE(SUM(omny_rides), 0)::numeric / NULLIF(SUM(rides), 0))))", ",.0f"),
            ("rides_ctx_fmt", "Konteks Penumpang",
             "to_char(COUNT(DISTINCT station_complex_id), 'FM999,990') || ' stasiun dalam ' || to_char(COUNT(DISTINCT service_day), 'FM999,990') || ' hari'", ""),
            ("transfer_ctx_fmt", "Konteks Transfer",
             "to_char(COALESCE(100.0 * COALESCE(SUM(transfer_rides), 0)::numeric / NULLIF(SUM(rides), 0), 0), 'FM990.0') || '% dari seluruh perjalanan'", ""),
            ("omny_ctx_fmt", "Konteks OMNY",
             "'Nirsentuh (MetroCard ' || to_char(GREATEST(0, 100.0 - COALESCE(100.0 * COALESCE(SUM(omny_rides), 0)::numeric / NULLIF(SUM(rides), 0), 0)), 'FM990.0') || '%)'", ""),
            ("avg_day_ctx_fmt", "Konteks Harian",
             "CASE WHEN COUNT(DISTINCT station_complex_id) > 1 "
             "THEN to_char(COALESCE(SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_day) * COUNT(DISTINCT station_complex_id), 0), 0), 'FM999,990') || ' penumpang / stasiun' "
             "ELSE 'Rata-rata harian stasiun terpilih' END", ""),
            ("exec_days_fmt", "Hari Aktif Teks", "to_char(COUNT(DISTINCT service_day), 'FM999,990') || ' hari'", ""),
            ("exec_stations_fmt", "Stasiun Aktif Teks", "to_char(COUNT(DISTINCT station_complex_id), 'FM999,990') || ' stasiun'", ""),
            ("transfer_pct_fmt", "Porsi Transfer Teks",
             "to_char(COALESCE(100.0 * COALESCE(SUM(transfer_rides), 0)::numeric / NULLIF(SUM(rides), 0), 0), 'FM990.0') || '%'", ""),
            ("borough_share_fmt", "Porsi Borough Teks",
             "to_char(100.0 * SUM(rides)::numeric / NULLIF(SUM(SUM(rides)) OVER (), 0), 'FM990.0') || '%'", ""),
            ("borough_bar_pct", "Bar Borough",
             "LEAST(100, GREATEST(4, ROUND(100.0 * SUM(rides)::numeric / NULLIF(SUM(SUM(rides)) OVER (), 0))))", ",.0f"),
        ],
        schema="public",
        main_dttm_col="service_day",
        sql=queries[f"superset_{pipe}_ridership_daily"],
    )

    hourly = dataset(
        op_db,
        f"superset_{pipe}_ridership_hourly",
        f"Agregat penumpang per jam, hari, zona waktu, dan metode pembayaran dari jalur {tag}.",
        [
            ("service_hour", "Jam Layanan", "TIMESTAMP"),
            ("service_day", "Tanggal", "TIMESTAMP"),
            ("hour_of_day", "Jam (0–23)", "SMALLINT"),
            ("hour_label", "Jam", "TEXT"),
            ("day_name", "Hari", "TEXT"),
            ("time_zone_label", "Zona Waktu", "TEXT"),
            ("day_type", "Jenis Hari", "TEXT"),
            ("payment_method", "Metode Bayar", "TEXT"),
            ("rides", "Penumpang", "BIGINT"),
            ("transfer_rides", "Transfer", "BIGINT"),
        ],
        (
            "service_hour", "service_day", "hour_of_day", "hour_label",
            "day_name", "time_zone_label", "day_type", "payment_method",
        ),
        [
            ("total_rides", "Penumpang", "SUM(rides)", ",.0f"),
            ("avg_hourly_rides", "Rata-rata / Jam", "SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_hour), 0)", ",.0f"),
            ("avg_day_rides", "Rata-rata / Hari", "SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_day), 0)", ",.0f"),
        ],
        schema="public",
        main_dttm_col="service_day",
        dttm_cols=("service_day", "service_hour"),
        sql=queries[f"superset_{pipe}_ridership_hourly"],
    )

    fare = dataset(
        op_db,
        f"superset_{pipe}_fare_class",
        f"Distribusi kategori tarif penumpang harian dari jalur {tag}.",
        [
            ("service_day", "Tanggal", "TIMESTAMP"),
            ("fare_class_category", "Kategori Tarif", "TEXT"),
            ("rides", "Penumpang", "BIGINT"),
        ],
        ("service_day", "fare_class_category"),
        [("total_rides", "Penumpang", "SUM(rides)", ",.0f")],
        schema="public",
        main_dttm_col="service_day",
        sql=queries[f"superset_{pipe}_fare_class"],
    )

    gtfs = dataset(
        op_db,
        f"superset_{pipe}_gtfs_hourly",
        f"Ringkasan keterlambatan kereta GTFS-RT per jam, rute, dan stasiun dari jalur {tag}.",
        [
            ("delay_hour", "Jam (UTC)", "TIMESTAMPTZ"),
            ("route_id", "Kode Rute", "TEXT"),
            ("route_label", "Jalur Subway", "TEXT"),
            ("stop_id", "Kode Stop", "TEXT"),
            ("station_complex", "Stasiun", "TEXT"),
            ("station_short", "Stasiun", "TEXT"),
            ("borough", "Borough", "TEXT"),
            ("route_color", "Warna Rute", "TEXT"),
            ("observations", "Observasi", "INTEGER"),
            ("delay_observations", "Terukur", "INTEGER"),
            ("sum_delay_s", "Total Telat (dtk)", "DOUBLE PRECISION"),
        ],
        ("delay_hour", "route_id", "route_label", "stop_id", "station_complex", "station_short", "borough", "route_color"),
        [
            ("total_obs", "Observasi", "SUM(observations)", ",.0f"),
            ("avg_delay_min", "Telat (mnt)", "SUM(sum_delay_s) / NULLIF(SUM(delay_observations), 0) / 60.0", "+.2f"),
            ("route_count", "Rute", "COUNT(DISTINCT route_id)", ",.0f"),
            ("obs_fmt", "Observasi Teks", "to_char(COALESCE(SUM(observations), 0), 'FM999,999,990')", ""),
            ("delay_fmt", "Telat Teks",
             "to_char(COALESCE(SUM(sum_delay_s) / NULLIF(SUM(delay_observations), 0) / 60.0, 0), 'FMSG990.00') || ' mnt'", ""),
            ("routes_fmt", "Rute Teks", "to_char(COUNT(DISTINCT route_id), 'FM990') || ' Rute'", ""),
            ("delay_bar_pct", "Porsi Bar Telat",
             "LEAST(100, GREATEST(12, ROUND(15.0 * GREATEST(0, COALESCE(SUM(sum_delay_s) / NULLIF(SUM(delay_observations), 0) / 60.0, 0)))))", ",.0f"),
        ],
        schema="public",
        main_dttm_col="delay_hour",
        dttm_cols=("delay_hour",),
        sql=queries[f"superset_{pipe}_gtfs_hourly"],
    )
    return daily, hourly, fare, gtfs


def publish_pipeline_dashboard(op_db, pipe, slug, title, queries, ml_ds_tuple, ml_map):
    tag = pipe.upper()
    daily_ds, hourly_ds, fare_ds, gtfs_ds = pipeline_datasets(op_db, pipe, queries)
    forecast_ds, clusters_ds, _ = ml_ds_tuple

    common_line = {
        "metrics": ["total_rides"], "groupby": [], "row_limit": 2000, "show_legend": False,
        "y_axis_format": "SMART_NUMBER", "color_scheme": "supersetColors", "rich_tooltip": True,
    }
    borough_share_tpl = """
<div class="mta-share-list">
{{#each data}}
  <div class="mta-share-item">
    <div class="mta-share-head">
      <span class="mta-share-name">{{borough}}</span>
      <span class="mta-share-nums">
        <span class="mta-share-vol">{{rides_fmt}}</span>
        <span class="mta-share-pct">{{borough_share_fmt}}</span>
      </span>
    </div>
    <div class="mta-share-track"><div class="mta-share-bar" style="width: {{borough_bar_pct}}%;"></div></div>
  </div>
{{/each}}
</div>
""".strip()

    exec_summary_tpl = """
<div class="mta-exec-box">
{{#each data}}
  <p class="mta-exec-text">
    Sepanjang <strong>{{exec_days_fmt}} operasional</strong> pada cakupan filter aktif, jaringan MTA Subway melayani
    <strong>{{rides_fmt}} penumpang</strong> di <strong>{{exec_stations_fmt}}</strong> dengan rata-rata
    <strong>{{avg_day_fmt}} perjalanan per hari</strong>. Pembayaran nirsentuh <strong>OMNY mencapai {{omny_fmt}}</strong>
    dari seluruh transaksi, dengan perpindahan antar jalur dan bus sebesar <strong>{{transfer_pct_fmt}}</strong>.
  </p>
  <div class="mta-exec-highlights">
    <div class="mta-exec-stat"><span class="mta-exec-stat-lbl">Cakupan Stasiun</span><span class="mta-exec-stat-val">{{exec_stations_fmt}}</span></div>
    <div class="mta-exec-stat"><span class="mta-exec-stat-lbl">Periode Tercatat</span><span class="mta-exec-stat-val">{{exec_days_fmt}}</span></div>
    <div class="mta-exec-stat"><span class="mta-exec-stat-lbl">Porsi Transfer</span><span class="mta-exec-stat-val">{{transfer_pct_fmt}}</span></div>
  </div>
{{/each}}
</div>
""".strip()

    daily_charts = save_charts(
        daily_ds,
        [
            (f"{pipe}_rides", "Total Penumpang", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["rides_fmt", "rides_ctx_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_kpi_template(
                    "mta-ico-train", "Total Penumpang", "rides_fmt", "{{rides_ctx_fmt}}",
                ),
            }),
            (f"{pipe}_transfers", "Total Transfer", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["transfers_fmt", "transfer_ctx_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_kpi_template(
                    "mta-ico-transfer", "Total Transfer", "transfers_fmt", "{{transfer_ctx_fmt}}",
                ),
            }),
            (f"{pipe}_omny", "Pangsa OMNY", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["omny_fmt", "omny_ctx_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_kpi_template(
                    "mta-ico-card", "Adopsi OMNY", "omny_fmt", "{{omny_ctx_fmt}}",
                ),
            }),
            (f"{pipe}_avg_day", "Rata-rata / Hari", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["avg_day_fmt", "avg_day_ctx_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_kpi_template(
                    "mta-ico-calendar", "Rata-rata Harian", "avg_day_fmt", "{{avg_day_ctx_fmt}}",
                ),
            }),
            (f"{pipe}_exec_summary", "Ringkasan Eksekutif", "handlebars", {
                "query_mode": "aggregate", "groupby": [],
                "metrics": ["rides_fmt", "avg_day_fmt", "omny_fmt", "exec_days_fmt", "exec_stations_fmt", "transfer_pct_fmt"],
                "row_limit": 1,
                "handlebarsTemplate": exec_summary_tpl,
            }),
            (f"{pipe}_map", "Peta Stasiun NYC (428 Stasiun)", "deck_scatter", nyc_map_params(
                "avg_daily_rides", dimension="cluster_label", multiplier=0.012, min_radius=4, max_radius=19,
            )),
            (f"{pipe}_top_stations", "Top 12 Stasiun Tersibuk", "echarts_timeseries_bar", common_line | {
                "x_axis": "station_short", "row_limit": 12, "orientation": "horizontal", "show_value": True,
                "timeseries_limit_metric": "total_rides", "order_desc": True,
                "x_axis_sort": "total_rides", "x_axis_sort_asc": True, "x_axis_label_interval": 0,
            }),
            (f"{pipe}_trend_daily", "Rata-rata Harian per Minggu", "echarts_timeseries_smooth", common_line | {
                "metrics": ["avg_daily_rides"],
                "x_axis": "service_day", "time_grain_sqla": "P1W", "x_axis_time_format": "%b '%y",
                "markerEnabled": False, "area": True, "opacity": 0.14,
            }),
            (f"{pipe}_trend_monthly", "Rata-rata Harian per Bulan", "echarts_timeseries_smooth", common_line | {
                "metrics": ["avg_daily_rides"],
                "x_axis": "service_day", "time_grain_sqla": "P1M", "x_axis_time_format": "%b '%y",
                "markerEnabled": True, "area": True, "opacity": 0.12,
            }),
            (f"{pipe}_borough", "Porsi per Borough", "handlebars", {
                "query_mode": "aggregate",
                "groupby": ["borough"],
                "metrics": ["total_rides", "rides_fmt", "borough_share_fmt", "borough_bar_pct"],
                "timeseries_limit_metric": "total_rides", "order_desc": True,
                "row_limit": 6,
                "handlebarsTemplate": borough_share_tpl,
            }),
            (f"{pipe}_ridership_hist", "Distribusi Penumpang Harian per Stasiun", "echarts_timeseries_bar", common_line | {
                "x_axis": "rides_bin", "metrics": ["station_day_obs"], "row_limit": 40,
                "x_axis_sort": "rides_bin", "x_axis_sort_asc": True, "order_desc": False,
                "x_axis_number_format": "SMART_NUMBER", "orientation": "vertical",
            }),
        ],
        previous_titles={
            f"{pipe}_rides": f"[{tag}] Total Penumpang",
            f"{pipe}_transfers": f"[{tag}] Total Transfer",
            f"{pipe}_omny": f"[{tag}] Pangsa OMNY",
            f"{pipe}_avg_day": (f"[{tag}] Rata-rata Penumpang / Hari", "Rata-rata Penumpang / Hari"),
            f"{pipe}_trend_daily": (
                f"[{tag}] Tren Penumpang Harian (Seluruh Periode)",
                "Tren Penumpang Harian (Seluruh Periode)",
                "Tren Penumpang Harian",
            ),
            f"{pipe}_trend_monthly": (f"[{tag}] Tren Penumpang Bulanan", "Tren Penumpang Bulanan"),
            f"{pipe}_borough": (f"[{tag}] Sebaran Penumpang per Borough", "Sebaran Penumpang per Borough", "Penumpang per Borough"),
            f"{pipe}_top_stations": (f"[{tag}] Top 15 Stasiun Terpadat", "Top 15 Stasiun Terpadat"),
        },
    )

    hourly_charts = save_charts(
        hourly_ds,
        [
            (f"{pipe}_weekday_bar", "Rata-rata Penumpang per Hari (Sen–Min)", "echarts_timeseries_bar", {
                "x_axis": "day_name", "metrics": ["avg_day_rides"], "groupby": [], "row_limit": 7,
                "orientation": "vertical", "show_value": True, "y_axis_format": "SMART_NUMBER",
                "x_axis_sort": "day_name", "x_axis_sort_asc": True, "order_desc": False,
                "x_axis_label_interval": 0, "color_scheme": "supersetColors", "show_legend": False, "rich_tooltip": True,
            }),
            (f"{pipe}_timezone_bar", "Porsi Penumpang per Zona Waktu", "echarts_timeseries_bar", {
                "x_axis": "time_zone_label", "metrics": ["total_rides"], "groupby": [], "row_limit": 5,
                "orientation": "horizontal", "show_value": True, "y_axis_format": "SMART_NUMBER",
                "x_axis_sort": "time_zone_label", "x_axis_sort_asc": False, "order_desc": False,
                "x_axis_label_interval": 0, "color_scheme": "supersetColors", "show_legend": False, "rich_tooltip": True,
            }),
            (f"{pipe}_hourly_profile", "Profil 24 Jam (Kerja vs Akhir Pekan)", "echarts_timeseries_smooth", {
                "x_axis": "hour_of_day", "metrics": ["avg_hourly_rides"], "groupby": ["day_type"],
                "row_limit": 48, "x_axis_sort": "hour_of_day", "x_axis_sort_asc": True, "order_desc": False,
                "x_axis_number_format": "02d", "y_axis_format": "SMART_NUMBER",
                "color_scheme": "supersetColors", "show_legend": True, "legendType": "plain",
                "rich_tooltip": True, "showTooltipTotal": False, "markerEnabled": False, "area": True, "opacity": 0.12,
            }),
            (f"{pipe}_payment", "Pangsa Metode Bayar", "pie", donut_params("payment_method", "total_rides")),
        ],
        previous_titles={
            f"{pipe}_weekday_bar": "Heatmap Kepadatan (Jam × Hari)",
            f"{pipe}_hourly_profile": (
                f"[{tag}] Profil Penumpang 24 Jam (Hari Kerja vs Akhir Pekan)",
                "Profil Penumpang 24 Jam (Hari Kerja vs Akhir Pekan)",
                "Profil 24 Jam (Hari Kerja vs Akhir Pekan)",
            ),
            f"{pipe}_payment": (
                f"[{tag}] Perbandingan Metode Bayar (OMNY vs MetroCard)",
                "Perbandingan Metode Bayar (OMNY vs MetroCard)",
                "Metode Pembayaran",
            ),
        },
    )

    fare_charts = save_charts(
        fare_ds,
        [
            (f"{pipe}_fare_class", "Kategori Tarif", "echarts_timeseries_bar", {
                "x_axis": "fare_class_category", "metrics": ["total_rides"], "groupby": [], "row_limit": 8,
                "orientation": "horizontal", "show_value": True, "y_axis_format": "SMART_NUMBER",
                "timeseries_limit_metric": "total_rides", "order_desc": True,
                "x_axis_sort": "total_rides", "x_axis_sort_asc": True, "x_axis_label_interval": 0,
                "color_scheme": "supersetColors", "show_legend": False, "rich_tooltip": True,
            }),
        ],
        previous_titles={f"{pipe}_fare_class": (f"[{tag}] Distribusi Kategori Tarif", "Distribusi Kategori Tarif")},
    )

    delay_list_tpl = """
<div class="mta-list">
{{#each data}}
  <div class="mta-row">
    <div class="mta-row-main">
      <span class="mta-bullet mta-b-{{route_color}}">{{route_id}}</span>
      <div style="min-width:0;">
        <div class="mta-row-title">{{station_short}}</div>
        <div class="mta-row-sub">{{borough}}, {{obs_fmt}} perjalanan</div>
      </div>
    </div>
    <div class="mta-row-right">
      <div class="mta-row-num mta-row-num-red">{{delay_fmt}}</div>
    </div>
  </div>
{{/each}}
</div>
""".strip()

    gtfs_charts = save_charts(
        gtfs_ds,
        [
            (f"{pipe}_gtfs_obs", "Observasi Kereta", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["obs_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_kpi_template(
                    "mta-ico-signal", "Perjalanan Terpantau", "obs_fmt", "Catatan perjalanan kereta tervalidasi",
                ),
            }),
            (f"{pipe}_gtfs_delay", "Telat (Mnt)", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["delay_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_kpi_template(
                    "mta-ico-clock-alert", "Rata-rata Keterlambatan", "delay_fmt", "Selisih terhadap jadwal resmi MTA",
                    is_alert=True,
                ),
            }),
            (f"{pipe}_gtfs_routes", "Rute Terpantau", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["routes_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_kpi_template(
                    "mta-ico-route", "Jalur Beroperasi", "routes_fmt", "Jalur subway NYC yang terpantau",
                ),
            }),
            (f"{pipe}_gtfs_trend", "Keterlambatan per Jam (Menit)", "echarts_timeseries_smooth", {
                "x_axis": "delay_hour", "time_grain_sqla": "PT1H", "x_axis_time_format": "%d %b %H:%M",
                "metrics": ["avg_delay_min"], "groupby": [], "row_limit": 1000,
                "y_axis_format": "+.1f", "color_scheme": "supersetColors", "show_legend": False,
                "rich_tooltip": True, "area": True, "opacity": 0.14,
            }),
            (f"{pipe}_gtfs_top_routes", "Top 12 Jalur Subway Terlambat (Menit)", "echarts_timeseries_bar", {
                "x_axis": "route_label", "metrics": ["avg_delay_min"], "groupby": [], "row_limit": 12,
                "orientation": "horizontal", "show_value": True, "y_axis_format": "+.2f",
                "timeseries_limit_metric": "avg_delay_min", "order_desc": True,
                "x_axis_sort": "avg_delay_min", "x_axis_sort_asc": True, "x_axis_label_interval": 0,
                "color_scheme": "supersetColors", "show_legend": False, "rich_tooltip": True,
                "adhoc_filters": [{
                    "clause": "WHERE", "expressionType": "SIMPLE",
                    "subject": "delay_observations", "operator": ">", "comparator": 0,
                }],
            }),
            (f"{pipe}_gtfs_table", "Stasiun Paling Terlambat", "handlebars", {
                "query_mode": "aggregate",
                "groupby": ["route_id", "route_color", "station_short", "borough"],
                "metrics": ["avg_delay_min", "obs_fmt", "delay_fmt"],
                "timeseries_limit_metric": "avg_delay_min", "order_desc": True,
                "row_limit": 8,
                "adhoc_filters": [{
                    "clause": "WHERE", "expressionType": "SIMPLE",
                    "subject": "delay_observations", "operator": ">", "comparator": 0,
                }],
                "handlebarsTemplate": delay_list_tpl,
            }),
        ],
        previous_titles={
            f"{pipe}_gtfs_obs": (f"[{tag}] Total Observasi GTFS-RT", "Total Observasi GTFS-RT"),
            f"{pipe}_gtfs_delay": (f"[{tag}] Rata-rata Keterlambatan", "Rata-rata Keterlambatan", "Rata-rata Telat"),
            f"{pipe}_gtfs_routes": (f"[{tag}] Jumlah Rute Terpantau", "Jumlah Rute Terpantau"),
            f"{pipe}_gtfs_trend": (f"[{tag}] Tren Keterlambatan Rata-rata per Jam (Menit)", "Tren Keterlambatan Rata-rata per Jam (Menit)"),
            f"{pipe}_gtfs_top_routes": (
                f"[{tag}] Top 15 Rute dengan Keterlambatan Tertinggi (Menit)",
                "Top 15 Rute dengan Keterlambatan Tertinggi (Menit)",
                "Top 15 Rute Terlambat (Menit)",
                "Top 12 Rute Terlambat (Menit)",
            ),
            f"{pipe}_gtfs_table": (
                f"[{tag}] Rincian Keterlambatan per Stasiun & Rute",
                "Rincian Keterlambatan per Stasiun & Rute",
                "Rincian Keterlambatan Stasiun & Rute",
            ),
        },
        granularity="delay_hour",
    )

    all_charts = daily_charts | hourly_charts | fare_charts | gtfs_charts | ml_map

    # --- Layout Monochromatic MTA Cobalt (Portal Bar Level 1 di atas Sub-Tabs Level 2) ---
    layout, root, add, row, markdown = make_layout_builder(title)
    grid = add("GRID_ID", "GRID", root)
    markdown(f"nav-{pipe}", grid, portal_nav_markdown(slug), height=6)
    tabs = add(f"TABS-{pipe}", "TABS", grid)
    t_over = add("TAB-overview", "TAB", tabs, text="Ringkasan")
    t_hour = add("TAB-hourly", "TAB", tabs, text="Pola Waktu & Tarif")
    t_ml = add("TAB-ml", "TAB", tabs, text="Prediksi 30 Hari")
    t_gtfs = add("TAB-delay", "TAB", tabs, text="Keterlambatan")

    # Tab 1: Ringkasan Eksekutif
    row(f"{pipe}-kpis", t_over, all_charts, [
        (f"{pipe}_rides", 3), (f"{pipe}_transfers", 3), (f"{pipe}_omny", 3), (f"{pipe}_avg_day", 3),
    ], 15)
    row(f"{pipe}-cockpit", t_over, all_charts, [
        (f"{pipe}_map", 7), (f"{pipe}_top_stations", 5),
    ], 48)
    row(f"{pipe}-trends", t_over, all_charts, [
        (f"{pipe}_trend_daily", 6), (f"{pipe}_trend_monthly", 6),
    ], 36)
    row(f"{pipe}-summary", t_over, all_charts, [
        (f"{pipe}_borough", 6), (f"{pipe}_exec_summary", 6),
    ], 34)

    # Tab 2: Pola Waktu, Distribusi & Tarif (mudah dipahami orang awam, tanpa heatmap)
    row(f"{pipe}-day-zone", t_hour, all_charts, [
        (f"{pipe}_weekday_bar", 6), (f"{pipe}_timezone_bar", 6),
    ], 40)
    row(f"{pipe}-hour-pay", t_hour, all_charts, [
        (f"{pipe}_hourly_profile", 7), (f"{pipe}_payment", 5),
    ], 40)
    row(f"{pipe}-fare-row", t_hour, all_charts, [
        (f"{pipe}_ridership_hist", 6), (f"{pipe}_fare_class", 6),
    ], 38)

    # Tab 3: Prediksi 30 Hari (CEO-ready: total jaringan atau 1 stasiun, nol strip)
    row(f"{pipe}-ml-kpis", t_ml, all_charts, [
        ("ml_total", 3), ("ml_peak", 3), ("ml_peak_share", 3), ("ml_r2", 3),
    ], 15)
    row(f"{pipe}-ml-hero", t_ml, all_charts, [
        ("ml_map", 5), ("ml_curve_24h", 7),
    ], 44)
    row(f"{pipe}-ml-mid", t_ml, all_charts, [
        ("ml_daily_30d", 7), ("ml_clusters", 5),
    ], 34)
    row(f"{pipe}-ml-cards", t_ml, all_charts, [
        ("ml_peak_table", 6), ("ml_metrics_table", 6),
    ], 58)

    # Tab 4: Keterlambatan Kereta
    row(f"{pipe}-gtfs-kpis", t_gtfs, all_charts, [
        (f"{pipe}_gtfs_obs", 4), (f"{pipe}_gtfs_delay", 4), (f"{pipe}_gtfs_routes", 4),
    ], 15)
    row(f"{pipe}-gtfs-charts", t_gtfs, all_charts, [
        (f"{pipe}_gtfs_trend", 7), (f"{pipe}_gtfs_top_routes", 5),
    ], 40)
    row(f"{pipe}-gtfs-list", t_gtfs, all_charts, [(f"{pipe}_gtfs_table", 12)], 52)

    # --- Native Filters (Alur CEO ala Streamlit: Stasiun + Pilih Tanggal + Jam tanpa bentrok) ---
    hist_charts = list(daily_charts.values()) + list(hourly_charts.values()) + list(fare_charts.values()) + list(gtfs_charts.values())
    ml_fc_charts = [ml_map[k] for k in ("ml_total", "ml_peak", "ml_peak_share", "ml_curve_24h", "ml_daily_30d", "ml_peak_table")]
    ml_date_charts = [ml_map[k] for k in ("ml_total", "ml_peak", "ml_peak_share", "ml_curve_24h", "ml_peak_table")]
    ml_date_excluded = [ml_map[k] for k in ("ml_daily_30d", "ml_map", "ml_clusters", "ml_metrics_table", "ml_r2")]
    ml_hour_charts = [ml_map[k] for k in ("ml_peak", "ml_peak_share", "ml_peak_table")]
    ml_hour_excluded = [ml_map[k] for k in ("ml_total", "ml_curve_24h", "ml_daily_30d", "ml_map", "ml_clusters", "ml_metrics_table", "ml_r2")]
    ml_cluster_charts = [ml_map["ml_map"], ml_map["ml_clusters"]]
    borough_filter_id = f"NATIVE_FILTER-{pipe}-borough"

    native_filters = [
        native_filter(
            f"{pipe}-borough", "Borough", "filter_select",
            [
                {"datasetId": daily_ds.id, "column": {"name": "borough"}},
                {"datasetId": gtfs_ds.id, "column": {"name": "borough"}},
                {"datasetId": forecast_ds.id, "column": {"name": "borough"}},
                {"datasetId": clusters_ds.id, "column": {"name": "borough"}},
            ],
            list(daily_charts.values()) + list(gtfs_charts.values()) + ml_fc_charts + ml_cluster_charts,
            ["TAB-overview", "TAB-ml", "TAB-delay"],
        ),
        native_filter(
            f"{pipe}-station", "Stasiun", "filter_select",
            [
                {"datasetId": daily_ds.id, "column": {"name": "station_complex"}},
                {"datasetId": gtfs_ds.id, "column": {"name": "station_complex"}},
                {"datasetId": forecast_ds.id, "column": {"name": "station_complex"}},
                {"datasetId": clusters_ds.id, "column": {"name": "station_complex"}},
            ],
            list(daily_charts.values()) + list(gtfs_charts.values()) + ml_fc_charts + ml_cluster_charts,
            ["TAB-overview", "TAB-ml", "TAB-delay"],
            cascade_parent_ids=[borough_filter_id],
        ),
        native_filter(
            f"{pipe}-periode", "Periode Historis", "filter_time", [{}],
            hist_charts, ["TAB-overview", "TAB-hourly", "TAB-delay"],
            root_path=["TAB-overview", "TAB-hourly", "TAB-delay"],
        ),
        native_filter(
            f"{pipe}-ml-date", "Pilih Tanggal", "filter_select",
            [{"datasetId": forecast_ds.id, "column": {"name": "forecast_label"}}],
            ml_date_charts, ["TAB-ml"], root_path=["TAB-ml"],
            excluded_charts=ml_date_excluded,
        ),
        native_filter(
            f"{pipe}-ml-hour", "Jam (00–23)", "filter_select",
            [{"datasetId": forecast_ds.id, "column": {"name": "hour_label"}}],
            ml_hour_charts, ["TAB-ml"], root_path=["TAB-ml"],
            excluded_charts=ml_hour_excluded,
        ),
        native_filter(
            f"{pipe}-ml-cluster", "Tipe Kawasan", "filter_select",
            [
                {"datasetId": forecast_ds.id, "column": {"name": "cluster_label"}},
                {"datasetId": clusters_ds.id, "column": {"name": "cluster_label"}},
                {"datasetId": daily_ds.id, "column": {"name": "cluster_label"}},
            ],
            list(daily_charts.values()) + ml_fc_charts + ml_cluster_charts,
            ["TAB-overview", "TAB-ml"],
        ),
    ]

    dashboard = upsert_dashboard(
        slug, title, all_charts.values(), layout, native_filters,
        refresh_frequency=0, expand_filters=False,
    )
    return dashboard, {
        "dashboard_id": dashboard.id,
        "slug": dashboard.slug,
        "refresh_frequency": 0,
        "chart_count": len(all_charts),
    }


# =============================================================================
# Dashboard 3: Live GTFS-RT (mta-nyc-live-gtfs, auto-refresh 30 detik, Light Mode)
# =============================================================================

def publish_live_gtfs_dashboard(op_db, queries):
    minute_ds = dataset(
        op_db,
        "superset_live_gtfs_minute",
        "Monitoring keterlambatan kereta GTFS-RT per menit dari Spark ETL dan Spark ELT.",
        [
            ("pipeline", "Pipeline", "TEXT"),
            ("observed_minute", "Menit (UTC)", "TIMESTAMPTZ"),
            ("route_id", "Kode Rute", "TEXT"),
            ("route_label", "Jalur Subway", "TEXT"),
            ("direction_label", "Arah", "TEXT"),
            ("observations", "Observasi", "INTEGER"),
            ("delay_observations", "Terukur", "INTEGER"),
            ("late_observations", "Telat >5 mnt", "INTEGER"),
            ("sum_delay_s", "Total Telat (dtk)", "DOUBLE PRECISION"),
            ("max_delay_s", "Maks Telat (dtk)", "DOUBLE PRECISION"),
            ("stopped_at", "Berhenti", "INTEGER"),
        ],
        ("pipeline", "observed_minute", "route_id", "route_label", "direction_label"),
        [
            ("total_obs", "Observasi", "SUM(observations)", ",.0f"),
            ("total_late", "Telat >5 mnt", "SUM(late_observations)", ",.0f"),
            ("late_ratio", "Telat >5 mnt", "SUM(late_observations)::numeric / NULLIF(SUM(delay_observations), 0)", ".1%"),
            ("ontime_pct", "Tepat Waktu (%)", "100.0 * (1.0 - SUM(late_observations)::numeric / NULLIF(SUM(delay_observations), 0))", ".1f"),
            ("avg_delay_min", "Telat (mnt)", "SUM(sum_delay_s) / NULLIF(SUM(delay_observations), 0) / 60.0", "+.2f"),
            ("max_delay_min", "Maks (mnt)", "MAX(max_delay_s) / 60.0", "+.1f"),
            ("total_stopped", "Di Peron", "SUM(stopped_at)", ",.0f"),
            ("obs_fmt", "Observasi Teks", "to_char(COALESCE(SUM(observations), 0), 'FM999,999,990')", ""),
            ("etl_obs_fmt", "Observasi ETL",
             "to_char(COALESCE(SUM(observations) FILTER (WHERE pipeline = 'ETL'), 0), 'FM999,999,990')", ""),
            ("elt_obs_fmt", "Observasi ELT",
             "to_char(COALESCE(SUM(observations) FILTER (WHERE pipeline = 'ELT'), 0), 'FM999,999,990')", ""),
            ("delay_fmt", "Telat Teks",
             "to_char(COALESCE(SUM(sum_delay_s) / NULLIF(SUM(delay_observations), 0) / 60.0, 0), 'FMSG9990.00') || ' mnt'", ""),
            ("etl_delay_fmt", "Telat ETL",
             "to_char(COALESCE((SUM(sum_delay_s) FILTER (WHERE pipeline = 'ETL')) / NULLIF(SUM(delay_observations) FILTER (WHERE pipeline = 'ETL'), 0) / 60.0, 0), 'FMSG9990.00') || ' mnt'", ""),
            ("elt_delay_fmt", "Telat ELT",
             "to_char(COALESCE((SUM(sum_delay_s) FILTER (WHERE pipeline = 'ELT')) / NULLIF(SUM(delay_observations) FILTER (WHERE pipeline = 'ELT'), 0) / 60.0, 0), 'FMSG9990.00') || ' mnt'", ""),
            ("late_fmt", "Proporsi Telat Teks",
             "to_char(100.0 * COALESCE(SUM(late_observations)::numeric / NULLIF(SUM(delay_observations), 0), 0), 'FM990.0') || '%'", ""),
            ("etl_late_fmt", "Telat >5 Mnt ETL",
             "to_char(100.0 * COALESCE((SUM(late_observations) FILTER (WHERE pipeline = 'ETL'))::numeric / NULLIF(SUM(delay_observations) FILTER (WHERE pipeline = 'ETL'), 0), 0), 'FM990.0') || '%'", ""),
            ("elt_late_fmt", "Telat >5 Mnt ELT",
             "to_char(100.0 * COALESCE((SUM(late_observations) FILTER (WHERE pipeline = 'ELT'))::numeric / NULLIF(SUM(delay_observations) FILTER (WHERE pipeline = 'ELT'), 0), 0), 'FM990.0') || '%'", ""),
            ("ontime_ctx_fmt", "Konteks Tepat Waktu",
             "to_char(COALESCE(100.0 * (1.0 - SUM(late_observations)::numeric / NULLIF(SUM(delay_observations), 0)), 0), 'FM990.0') || '% tetap tepat waktu'", ""),
            ("late_rail_pct", "Rail Telat",
             "LEAST(100, GREATEST(4, ROUND(100.0 * COALESCE(SUM(late_observations)::numeric / NULLIF(SUM(delay_observations), 0), 0))))", ",.0f"),
        ],
        schema="public",
        main_dttm_col="observed_minute",
        dttm_cols=("observed_minute",),
        sql=queries["superset_live_gtfs_minute"],
        cache_timeout=15,
    )

    batch_ds = dataset(
        op_db,
        "superset_live_stream_batches",
        "Log micro-batch & latensi pemrosesan Spark ETL vs Spark ELT.",
        [
            ("pipeline", "Pipeline", "TEXT"),
            ("card_cls", "Kelas Kartu", "TEXT"),
            ("badge_cls", "Kelas Badge", "TEXT"),
            ("batch_id", "Batch", "BIGINT"),
            ("processed_at", "Waktu Proses", "TIMESTAMPTZ"),
            ("messages", "Pesan", "INTEGER"),
            ("skipped_snapshots", "Duplikat", "INTEGER"),
            ("minute_rows", "Baris Menit", "INTEGER"),
            ("hour_rows", "Baris Jam", "INTEGER"),
            ("duration_s", "Durasi (dtk)", "DOUBLE PRECISION"),
            ("e2e_latency_s", "Latensi (dtk)", "DOUBLE PRECISION"),
        ],
        ("pipeline", "card_cls", "badge_cls", "processed_at"),
        [
            ("batch_count", "Batch", "COUNT(*)", ",.0f"),
            ("total_messages", "Pesan Kafka", "SUM(messages)", ",.0f"),
            ("avg_duration_s", "Durasi (dtk)", "AVG(duration_s)", ".2f"),
            ("avg_latency_s", "Latensi (dtk)", "AVG(e2e_latency_s)", ".1f"),
            ("latest_batch", "Batch Akhir", "MAX(batch_id)", ",.0f"),
            ("latency_fmt", "Latensi Teks", "to_char(COALESCE(AVG(e2e_latency_s), 0), 'FM999,990.0') || ' dtk'", ""),
            ("etl_latency_fmt", "Latensi ETL",
             "to_char(COALESCE(AVG(e2e_latency_s) FILTER (WHERE pipeline = 'ETL'), 0), 'FM999,990.0') || ' dtk'", ""),
            ("elt_latency_fmt", "Latensi ELT",
             "to_char(COALESCE(AVG(e2e_latency_s) FILTER (WHERE pipeline = 'ELT'), 0), 'FM999,990.0') || ' dtk'", ""),
            ("duration_fmt", "Durasi Teks", "to_char(COALESCE(AVG(duration_s), 0), 'FM999,990.00') || ' dtk'", ""),
            ("batches_fmt", "Batch Teks", "to_char(COUNT(*), 'FM999,990')", ""),
            ("msgs_fmt", "Pesan Teks", "to_char(COALESCE(SUM(messages), 0), 'FM999,999,990')", ""),
        ],
        schema="public",
        main_dttm_col="processed_at",
        dttm_cols=("processed_at",),
        sql=queries["superset_live_stream_batches"],
        cache_timeout=15,
    )

    batch_cards_tpl = """
<div class="mta-card-grid">
{{#each data}}
  <div class="mta-mcard {{card_cls}}">
    <div class="mta-mcard-head">
      <span class="mta-mcard-status">Jalur {{pipeline}} Langsung</span>
      <span class="mta-mcard-live-tag"><span class="mta-dot-live"></span>Aktif 30 dtk</span>
    </div>
    <div class="mta-metrics-grid-4">
      <div class="mta-mstat"><span class="mta-mstat-lbl">Siklus</span><span class="mta-mstat-val">{{batches_fmt}}</span></div>
      <div class="mta-mstat"><span class="mta-mstat-lbl">Data Masuk</span><span class="mta-mstat-val">{{msgs_fmt}}</span></div>
      <div class="mta-mstat"><span class="mta-mstat-lbl">Waktu Olah</span><span class="mta-mstat-val">{{duration_fmt}}</span></div>
      <div class="mta-mstat"><span class="mta-mstat-lbl">Total Jeda</span><span class="mta-mstat-val">{{latency_fmt}}</span></div>
    </div>
  </div>
{{/each}}
</div>
""".strip()

    minute_charts = save_charts(
        minute_ds,
        [
            ("live_obs", "Observasi", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["etl_obs_fmt", "elt_obs_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_compare_kpi_template(
                    "mta-ico-signal", "Perjalanan Terpantau", "etl_obs_fmt", "elt_obs_fmt",
                    "Catatan 24 jam terakhir",
                ),
            }),
            ("live_avg_delay", "Telat (Mnt)", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["etl_delay_fmt", "elt_delay_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_compare_kpi_template(
                    "mta-ico-clock", "Rata-rata Telat", "etl_delay_fmt", "elt_delay_fmt",
                    "Selisih dari jadwal resmi MTA",
                ),
            }),
            ("live_late_ratio", "Telat >5 Mnt", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["etl_late_fmt", "elt_late_fmt", "ontime_ctx_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_compare_kpi_template(
                    "mta-ico-warning", "Telat >5 Menit", "etl_late_fmt", "elt_late_fmt",
                    "{{ontime_ctx_fmt}}", is_alert=True,
                ),
            }),
            ("live_ontime_gauge", "Tepat Waktu (%)", "gauge_chart", gauge_params("ontime_pct", max_val=100, suffix="%")),
            ("live_delay_ts", "Keterlambatan Kereta (ETL vs ELT)", "echarts_timeseries_smooth", {
                "x_axis": "observed_minute", "time_grain_sqla": "PT1M", "x_axis_time_format": "%H:%M",
                "metrics": ["avg_delay_min"], "groupby": ["pipeline"], "row_limit": 5000,
                "y_axis_format": "+.1f", "color_scheme": "supersetColors", "show_legend": True,
                "legendType": "plain", "rich_tooltip": True, "showTooltipTotal": False, "area": False,
            }),
            ("live_late_ts", "Kereta Telat >5 Mnt (per Jam)", "echarts_timeseries_bar", {
                "x_axis": "observed_minute", "time_grain_sqla": "PT1H", "x_axis_time_format": "%H:%M",
                "metrics": ["total_late"], "groupby": ["pipeline"], "row_limit": 200,
                "y_axis_format": ",.0f", "color_scheme": "supersetColors", "show_legend": True,
                "legendType": "plain", "rich_tooltip": True,
            }),
            ("live_top_routes", "Top 12 Jalur Subway Terlambat (>5 Mnt)", "echarts_timeseries_bar", {
                "x_axis": "route_label", "metrics": ["total_late"], "groupby": ["pipeline"], "row_limit": 24,
                "orientation": "horizontal", "show_value": False, "y_axis_format": ",.0f",
                "timeseries_limit_metric": "total_late", "order_desc": True,
                "x_axis_sort": "total_late", "x_axis_sort_asc": True, "x_axis_label_interval": 0,
                "color_scheme": "supersetColors", "show_legend": True, "legendType": "plain", "rich_tooltip": True,
            }),
        ],
        previous_titles={
            "live_obs": ("[LIVE] Total Observasi Kereta", "Total Observasi Kereta", "Observasi Kereta"),
            "live_avg_delay": ("[LIVE] Rata-rata Keterlambatan (Menit)", "Rata-rata Keterlambatan (Menit)", "Rata-rata Telat"),
            "live_late_ratio": ("[LIVE] Proporsi Kereta Telat >5 Menit", "Proporsi Kereta Telat >5 Menit", "Telat >5 Menit"),
            "live_ontime_gauge": "Tingkat Tepat Waktu",
            "live_delay_ts": (
                "[LIVE] Keterlambatan Rata-rata per Menit · ETL vs ELT (Menit)",
                "Keterlambatan Rata-rata per Menit · ETL vs ELT (Menit)",
                "Keterlambatan per Menit · ETL vs ELT",
                "Keterlambatan · ETL vs ELT",
            ),
            "live_late_ts": (
                "[LIVE] Jumlah Kereta Terlambat (>5 Menit) per Menit · ETL vs ELT",
                "Jumlah Kereta Terlambat (>5 Menit) per Menit · ETL vs ELT",
                "Kereta Telat (>5 Mnt) · ETL vs ELT",
                "Kereta Telat >5 Mnt",
            ),
            "live_top_routes": (
                "[LIVE] Top 12 Rute Paling Sering Terlambat (>5 Menit)",
                "Top 12 Rute Paling Sering Terlambat (>5 Menit)",
                "Top 12 Rute Terlambat (>5 Mnt)",
            ),
        },
        granularity="observed_minute",
        time_range=LIVE_TIME_RANGE,
    )

    batch_charts = save_charts(
        batch_ds,
        [
            ("live_batch_latency", "Latensi (Dtk)", "handlebars", {
                "query_mode": "aggregate", "groupby": [], "metrics": ["etl_latency_fmt", "elt_latency_fmt"], "row_limit": 1,
                "handlebarsTemplate": mta_compare_kpi_template(
                    "mta-ico-bolt", "Kecepatan Pembaruan", "etl_latency_fmt", "elt_latency_fmt",
                    "Jeda kereta hingga tampil di layar",
                ),
            }),
            ("live_batch_table", "Ringkasan Kecepatan Jalur Data", "handlebars", {
                "query_mode": "aggregate",
                "groupby": ["pipeline", "card_cls"],
                "metrics": ["total_messages", "batches_fmt", "msgs_fmt", "duration_fmt", "latency_fmt"],
                "timeseries_limit_metric": "total_messages", "order_desc": True,
                "row_limit": 4,
                "handlebarsTemplate": batch_cards_tpl,
            }),
        ],
        previous_titles={
            "live_batch_latency": ("[LIVE] Latensi E2E Streaming (Detik)", "Latensi E2E Streaming (Detik)", "Latensi Stream"),
            "live_batch_table": (
                "[LIVE] Kesehatan & Latensi Micro-Batch Streaming (ETL vs ELT)",
                "Kesehatan & Latensi Micro-Batch Streaming (ETL vs ELT)",
                "Latensi Micro-Batch · ETL vs ELT",
                "Kesehatan & Latensi Micro-Batch",
            ),
        },
        granularity="processed_at",
        time_range=LIVE_TIME_RANGE,
    )

    all_charts = minute_charts | batch_charts
    layout, root, add, row, markdown = make_layout_builder(LIVE_TITLE)
    grid = add("GRID_ID", "GRID", root)
    markdown("nav-live", grid, portal_nav_markdown(LIVE_SLUG), height=6)
    row("live-kpis", grid, all_charts, [
        ("live_obs", 3), ("live_avg_delay", 3), ("live_late_ratio", 3), ("live_batch_latency", 3),
    ], 15)
    row("live-ts", grid, all_charts, [
        ("live_delay_ts", 4), ("live_late_ts", 4), ("live_ontime_gauge", 4),
    ], 38)
    row("live-bottom", grid, all_charts, [("live_top_routes", 6), ("live_batch_table", 6)], 40)

    native_filters = [
        native_filter(
            "live-periode", "Rentang Waktu", "filter_time", [{}],
            all_charts.values(), [], default_time_range=LIVE_TIME_RANGE,
        ),
        native_filter(
            "live-pipeline", "Pipeline", "filter_select",
            [
                {"datasetId": minute_ds.id, "column": {"name": "pipeline"}},
                {"datasetId": batch_ds.id, "column": {"name": "pipeline"}},
            ],
            all_charts.values(), [],
        ),
        native_filter(
            "live-route", "Jalur Subway", "filter_select",
            [{"datasetId": minute_ds.id, "column": {"name": "route_label"}}],
            minute_charts.values(), [],
        ),
        native_filter(
            "live-direction", "Arah", "filter_select",
            [{"datasetId": minute_ds.id, "column": {"name": "direction_label"}}],
            minute_charts.values(), [],
        ),
    ]

    dashboard = upsert_dashboard(
        LIVE_SLUG, LIVE_TITLE, all_charts.values(), layout, native_filters,
        refresh_frequency=LIVE_REFRESH_SECONDS, expand_filters=False,
    )
    return dashboard, {
        "dashboard_id": dashboard.id,
        "slug": dashboard.slug,
        "refresh_frequency": LIVE_REFRESH_SECONDS,
        "chart_count": len(all_charts),
    }


def publish():
    legacy_dash, legacy_info = publish_legacy_snapshot()
    op_db = operational_database_connection()
    queries = operational_sql_definitions()
    ml_ds_tuple = ml_datasets(op_db, queries)
    ml_map = shared_ml_charts(*ml_ds_tuple)

    etl_dash, etl_info = publish_pipeline_dashboard(op_db, "etl", ETL_SLUG, ETL_TITLE, queries, ml_ds_tuple, ml_map)
    elt_dash, elt_info = publish_pipeline_dashboard(op_db, "elt", ELT_SLUG, ELT_TITLE, queries, ml_ds_tuple, ml_map)
    live_dash, live_info = publish_live_gtfs_dashboard(op_db, queries)

    db.session.commit()
    summary = {
        **legacy_info,
        "dashboards": {
            SLUG: legacy_info,
            ETL_SLUG: etl_info,
            ELT_SLUG: elt_info,
            LIVE_SLUG: live_info,
        },
    }
    print(json.dumps(summary))
    return [legacy_dash, etl_dash, elt_dash, live_dash]


def export(dashboards, output):
    from superset.commands.dashboard.export import ExportDashboardsCommand
    from superset.utils.core import override_user

    items = dashboards if isinstance(dashboards, (list, tuple)) else [dashboards]
    operator = security_manager.user_model(username="tubes-export", roles=[security_manager.find_role("Admin")])
    with db.session.no_autoflush, override_user(operator), ZipFile(output, "w", ZIP_DEFLATED) as bundle:
        for name, content in ExportDashboardsCommand([d.id for d in items]).run():
            bundle.writestr(f"mta_nyc/{name}", content())


def main():
    global db, security_manager, SqlaTable, SqlMetric, TableColumn, Database, Dashboard, Slice
    from superset.app import create_app

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export", help="Simpan bundle YAML Superset ke ZIP.")
    arguments = parser.parse_args()
    with create_app().app_context():
        from superset import db, security_manager
        from superset.connectors.sqla.models import SqlaTable, SqlMetric, TableColumn
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        dashboards = publish()
        if arguments.export:
            export(dashboards, arguments.export)


if __name__ == "__main__":
    main()
