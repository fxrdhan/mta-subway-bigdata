"""Publikasikan dashboard MTA NYC (Tubes Snapshot, ETL, ELT, dan Live GTFS-RT) ke Superset."""

import argparse
import json
import os
from urllib.parse import quote_plus
from zipfile import ZIP_DEFLATED, ZipFile

# --- Dashboard slugs & judul ---
SLUG = "mta-nyc-ridership"
TITLE = "MTA NYC · Snapshot ERA5 (Jan–Feb 2026)"

ETL_SLUG = "mta-nyc-etl"
ETL_TITLE = "Dashboard ETL · MTA Subway NYC (701 Hari & Prediksi ML)"

ELT_SLUG = "mta-nyc-elt"
ELT_TITLE = "Dashboard ELT · MTA Subway NYC (701 Hari & Prediksi ML)"

LIVE_SLUG = "mta-nyc-live-gtfs"
LIVE_TITLE = "Live GTFS-RT · Keterlambatan Kereta NYC (ETL vs ELT)"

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

# --- Design Tokens (Clearday Transit · Light Mode Only, lihat DESIGN.md) ---
KPI_FONT = {"header_font_size": 0.34, "subheader_font_size": 0.14}
NYC_MAP_STYLE = "https://tile.openstreetmap.org/{z}/{x}/{y}.png"
NYC_VIEWPORT = {
    "longitude": -73.955,
    "latitude": 40.728,
    "zoom": 10.4,
    "bearing": 0,
    "pitch": 0,
}

LABEL_COLORS = {
    "ETL": "#1257E3",
    "ELT": "#0D9488",
    "Hari kerja": "#1257E3",
    "Akhir pekan": "#D97706",
    "omny": "#1257E3",
    "metrocard": "#94A3B8",
    "Manhattan": "#1257E3",
    "Brooklyn": "#0D9488",
    "Queens": "#D97706",
    "Bronx": "#6366F1",
    "Staten Island": "#64748B",
    "Kawasan Perkantoran": "#1257E3",
    "Pusat Transit": "#D97706",
    "Kawasan Permukiman": "#0D9488",
    "Lainnya": "#64748B",
    "Hujan": "#1257E3",
    "Kering": "#D97706",
    "total_rides": "#1257E3",
    "Penumpang": "#1257E3",
    "avg_daily_rides": "#1257E3",
    "Rata-rata / Hari": "#1257E3",
    "total_predicted": "#1257E3",
    "Total Prediksi": "#1257E3",
    "avg_predicted": "#1257E3",
    "Prediksi": "#1257E3",
    "avg_baseline": "#64748B",
    "Baseline": "#64748B",
    "avg_peak_threshold": "#E11D48",
    "Batas P80": "#E11D48",
    "avg_delay_min": "#1257E3",
    "Telat (mnt)": "#1257E3",
    "total_late": "#E11D48",
    "Telat >5 mnt": "#E11D48",
    "station_count": "#1257E3",
    "Stasiun": "#1257E3",
    "fact_observations": "#1257E3",
}

DASHBOARD_CSS = """
.dashboard,
.dashboard-content,
.grid-container {
    background-color: #F8FAFC !important;
    font-family: "Inter", system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
}
.dashboard-component-chart-holder {
    background: #FFFFFF !important;
    border: 1px solid #E2E8F0 !important;
    border-radius: 14px !important;
    box-shadow: 0 1px 2px rgba(15, 23, 42, 0.03) !important;
    transition: border-color 180ms ease;
    overflow: hidden !important;
}
.dashboard-component-chart-holder:hover {
    border-color: #CBD5E1 !important;
}
.dashboard-component-chart-holder .chart-header .header-title {
    color: #0F172A !important;
    font-weight: 600 !important;
    font-size: 13.5px !important;
    letter-spacing: -0.01em;
}
.big-number-total,
.big-number-total .header-line,
.big-number-total .subheader-line,
.dashboard-component-chart-holder table {
    font-variant-numeric: tabular-nums lining-nums !important;
}
.big-number-total {
    overflow: hidden !important;
}
.big-number-total .header-line {
    color: #0F172A !important;
    font-weight: 700 !important;
}
.big-number-total .subheader-line {
    color: #475569 !important;
    margin-top: 2px !important;
}
.dashboard-markdown {
    background: #FFFFFF !important;
    border: 1px solid #E2E8F0 !important;
    border-left: 3px solid #1257E3 !important;
    border-radius: 10px !important;
    padding: 8px 14px !important;
    color: #475569 !important;
    font-size: 13px !important;
    line-height: 1.4 !important;
    overflow: hidden !important;
}
.dashboard-markdown p {
    margin: 0 !important;
}
.dashboard-markdown strong {
    color: #0F172A !important;
}
.dashboard-markdown a {
    color: #1257E3 !important;
    font-weight: 600 !important;
    text-decoration: none !important;
}
.dashboard-markdown a:hover {
    color: #0E46BD !important;
    text-decoration: underline !important;
}
.dashboard-component-tabs .ant-tabs-nav {
    background: #FFFFFF !important;
    border-bottom: 1px solid #E2E8F0 !important;
    padding: 0 12px !important;
}
.dashboard-component-tabs .ant-tabs-tab-active .ant-tabs-tab-btn {
    color: #1257E3 !important;
    font-weight: 600 !important;
}
.dashboard-component-tabs .ant-tabs-ink-bar {
    background: #1257E3 !important;
}
""".strip()


def portal_nav_markdown(active_slug):
    """Bar navigasi portal 1 baris bersih tanpa paragraf berlebih."""
    items = [
        (ELT_SLUG, "ELT (Utama)"),
        (ETL_SLUG, "ETL"),
        (LIVE_SLUG, "Live GTFS-RT · 30 dtk"),
        (SLUG, "Snapshot ERA5"),
    ]
    links = [
        f"**{label}**" if slug == active_slug else f"[{label}](/superset/dashboard/{slug}/)"
        for slug, label in items
    ]
    return " · ".join(links)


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
    g.stop_id,
    coalesce(gs.display_name, g.stop_id) AS station_complex,
    coalesce(s.borough, 'Tidak diketahui') AS borough,
    g.observations,
    g.delay_observations,
    g.sum_delay_s
FROM {g_schema}.gtfs_delay_hourly AS g
LEFT JOIN public.dim_gtfs_stop AS gs ON gs.stop_id = g.stop_id
LEFT JOIN {r_schema}.dim_station AS s ON s.station_complex_id = gs.station_complex_id
""".strip()

    queries["superset_ml_forecast"] = """
SELECT
    forecast_date::timestamp AS forecast_day,
    to_char(forecast_date, 'DD Mon') AS forecast_label,
    horizon_day,
    CASE
        WHEN horizon_day = 1 THEN '1 Hari (Besok)'
        WHEN horizon_day <= 3 THEN '2–3 Hari'
        WHEN horizon_day <= 7 THEN '4–7 Hari'
        WHEN horizon_day <= 14 THEN '8–14 Hari'
        ELSE '15–30 Hari'
    END AS horizon_bucket,
    hour_of_day,
    lpad(hour_of_day::text, 2, '0') || ':00' AS hour_label,
    CASE day_of_week
        WHEN 1 THEN 'Senin' WHEN 2 THEN 'Selasa' WHEN 3 THEN 'Rabu'
        WHEN 4 THEN 'Kamis' WHEN 5 THEN 'Jumat' WHEN 6 THEN 'Sabtu'
        ELSE 'Minggu'
    END AS day_name,
    station_complex_id,
    station_complex,
    CASE
        WHEN length(trim(regexp_replace(station_complex, '\\s*\\([^)]*\\)', '', 'g'))) > 26
        THEN left(trim(regexp_replace(station_complex, '\\s*\\([^)]*\\)', '', 'g')), 25) || '…'
        ELSE trim(regexp_replace(station_complex, '\\s*\\([^)]*\\)', '', 'g'))
    END AS station_short,
    borough,
    cluster_id,
    CASE cluster_label
        WHEN 'Commercial core' THEN 'Kawasan Perkantoran'
        WHEN 'Mixed and transfer hubs' THEN 'Pusat Transit'
        WHEN 'Residential' THEN 'Kawasan Permukiman'
        ELSE cluster_label
    END AS cluster_label,
    CASE WHEN is_peak THEN 'Padat (≥P80)' ELSE 'Normal' END AS peak_status,
    CASE WHEN is_holiday THEN 'Libur AS' ELSE 'Biasa' END AS holiday_status,
    is_peak,
    is_holiday,
    is_bridge_day,
    predicted_ridership,
    baseline_ridership,
    peak_threshold,
    trained_at
FROM public.mart_ml_forecast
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
    data_start,
    data_end,
    CASE WHEN is_current THEN 'Aktif' ELSE 'Arsip' END AS model_status,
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

def _database_connection(name, uri):
    database = db.session.query(Database).filter_by(database_name=name).one_or_none()
    if database is None:
        database = Database(database_name=name, expose_in_sqllab=False)
        db.session.add(database)
    database.set_sqlalchemy_uri(uri)
    db.session.flush()
    return database


def database_connection():
    return _database_connection(DATABASE, DB_URI)


def operational_database_connection():
    return _database_connection(OP_DATABASE, operational_db_uri())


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


def nyc_map_params(metric_name, *, dimension="cluster_label", multiplier=0.015, min_radius=4, max_radius=20, autozoom=False):
    """Konfigurasi peta interaktif NYC (deck_scatter + OpenStreetMap tanpa API key)."""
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
        "color_picker": {"r": 18, "g": 87, "b": 227, "a": 0.85},
        "filled": True,
        "stroked": True,
        "autozoom": autozoom,
        "viewport": NYC_VIEWPORT,
        "row_limit": 500,
        "legend_position": None,
        "legend_format": "SMART_NUMBER",
        "tooltip_contents": ["station_complex", "borough", dimension],
    }


def donut_params(groupby_col, metric_name, *, show_legend=False):
    """Konfigurasi Donut Chart bergaya bersih dengan label luar (kontras tinggi, nol pagination)."""
    return {
        "groupby": [groupby_col],
        "metric": metric_name,
        "donut": True,
        "innerRadius": 44,
        "outerRadius": 66,
        "show_labels": True,
        "labels_outside": True,
        "label_line": True,
        "label_type": "key_percent",
        "number_format": "SMART_NUMBER",
        "show_legend": show_legend,
        "legendType": "plain",
        "legendOrientation": "bottom",
        "color_scheme": "supersetColors",
        "row_limit": 10,
        "sort_by_metric": True,
    }


def gauge_params(metric_name, *, max_val=100, suffix="%"):
    """Konfigurasi Gauge Chart rapi tanpa tabrakan tick maupun angka tengah."""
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
    cascade_parent_ids=None,
    multi_select=True,
    default_time_range=None,
):
    default_mask = {"extraFormData": {}, "filterState": {}, "ownState": {}}
    if default_time_range:
        default_mask["extraFormData"] = {"time_range": default_time_range}
        default_mask["filterState"] = {"value": default_time_range}
    control_values = {"enableEmptyFilter": False}
    if kind == "filter_select":
        control_values.update({"defaultToFirstItem": False, "multiSelect": multi_select})
    return {
        "id": f"NATIVE_FILTER-{identifier}",
        "name": label,
        "filterType": kind,
        "type": "NATIVE_FILTER",
        "targets": targets,
        "scope": {"rootPath": root_path or ["ROOT_ID"], "excluded": []},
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
        "label_colors": LABEL_COLORS,
        "shared_label_colors": LABEL_COLORS,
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
        ("rides", "Total penumpang", "total_rides", ",.0f"),
        ("transfers", "Total transfer", "total_transfers", ",.0f"),
        ("omny", "Pangsa OMNY", "omny_share", ".1%"),
        ("monthly_delta", "Februari vs Januari", "month_delta", "+.1%"),
    ]
    definitions = [
        (key, title, "big_number_total", {"metric": metric, "y_axis_format": fmt})
        for key, title, metric, fmt in cards
    ]
    common = {
        "metrics": ["total_rides"], "groupby": [], "row_limit": 1000, "show_legend": False,
        "y_axis_format": "SMART_NUMBER", "color_scheme": "supersetColors", "rich_tooltip": True,
    }
    for key, title, grain, date_format in (
        ("daily", "Penumpang Harian (Jan–Feb 2026)", "P1D", "%d %b"),
        ("monthly", "Penumpang Bulanan (Jan–Feb 2026)", "P1M", "%b %Y"),
    ):
        definitions.append((key, title, "echarts_timeseries_smooth", common | {
            "x_axis": "service_day", "time_grain_sqla": grain, "x_axis_time_format": date_format,
            "markerEnabled": grain == "P1M", "area": grain == "P1D", "opacity": 0.14,
        }))
    definitions.extend([
        ("histogram", "Distribusi Penumpang per Observasi", "echarts_timeseries_bar", common | {
            "x_axis": "rides_bin", "metrics": ["fact_observations"], "row_limit": 50,
            "x_axis_sort": "rides_bin", "x_axis_sort_asc": True, "order_desc": False,
            "x_axis_number_format": ",d", "orientation": "vertical",
        }),
        ("borough", "Penumpang per Borough", "echarts_timeseries_bar", common | {
            "x_axis": "borough", "row_limit": 10, "orientation": "horizontal", "show_value": True,
            "timeseries_limit_metric": "total_rides", "order_desc": True,
            "x_axis_sort": "total_rides", "x_axis_sort_asc": True,
        }),
    ])
    previous_titles = {
        "daily": ("Pergerakan penumpang harian", "Rata-rata penumpang harian lebih tinggi di Februari"),
        "monthly": ("Volume penumpang per bulan", "Total penumpang bulanan lebih tinggi di Januari"),
        "histogram": ("Distribusi penumpang per observasi", "84,7% observasi berisi 0–49 penumpang"),
        "borough": ("Perbandingan penumpang per borough", "Manhattan mencatat 55,6% penumpang"),
    }
    return save_charts(source, definitions, previous_titles)


def weather_charts(source):
    averages = ["avg_rain", "avg_dry"]
    comparison = {
        "x_axis": "local_hour", "metrics": averages, "groupby": [], "row_limit": 50,
        "x_axis_sort": "local_hour", "x_axis_sort_asc": True, "order_desc": False,
        "x_axis_number_format": "02d", "y_axis_format": "SMART_NUMBER",
        "color_scheme": "supersetColors", "show_legend": True, "rich_tooltip": True,
        "orientation": "vertical",
    }
    definitions = [
        (key, f"{day_type} · Rata-rata per Jam", "echarts_timeseries_bar", comparison | {
            "adhoc_filters": [{
                "clause": "WHERE", "expressionType": "SIMPLE",
                "subject": "day_type", "operator": "==", "comparator": day_type,
            }],
        })
        for key, day_type in (("weather_weekday", "Hari kerja"), ("weather_weekend", "Akhir pekan"))
    ]
    definitions.append((
        "weather_samples", "Sampel Jam & Selisih Rata-rata", "table", {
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
        "weather_weekday": "Hari kerja · Rata-rata penumpang per jam",
        "weather_weekend": "Akhir pekan · Rata-rata penumpang per jam",
        "weather_samples": "Jumlah jam sampel dan selisih rata-rata",
    })


def service_charts(source):
    metrics = ["delayed_rides", "reference_rides"]
    definitions = [
        ("service_pairs", "Stasiun × Jam", "big_number_total",
         {"metric": "paired_hours", "y_axis_format": ",d"}),
        ("service_actual", "Saat Terlambat", "big_number_total",
         {"metric": "delayed_rides", "y_axis_format": ",.1f"}),
        ("service_reference", "Jam Acuan", "big_number_total",
         {"metric": "reference_rides", "y_axis_format": ",.1f"}),
    ]
    for key, condition in (("service_rain", "Hujan"), ("service_dry", "Kering")):
        definitions.append((key, f"{condition} · Penumpang per Jam", "echarts_timeseries_bar", {
            "x_axis": "local_hour", "metrics": metrics, "groupby": [], "row_limit": 48,
            "x_axis_sort": "local_hour", "x_axis_sort_asc": True, "order_desc": False,
            "x_axis_number_format": "02d", "y_axis_format": ",.0f", "show_legend": True,
            "color_scheme": "supersetColors", "rich_tooltip": True, "orientation": "vertical",
            "adhoc_filters": [{"clause": "WHERE", "expressionType": "SIMPLE", "operator": "==",
                               "subject": "weather_condition", "comparator": condition}],
        }))
    definitions.append(("service_groups", "Perbandingan Cuaca & Jenis Hari", "table", {
        "query_mode": "aggregate", "groupby": ["weather_condition", "day_type"],
        "metrics": ["paired_hours", *metrics, "service_delta"], "row_limit": 10,
        "timeseries_limit_metric": "paired_hours", "order_desc": True, "show_cell_bars": False,
        "column_config": {"service_delta": {"d3NumberFormat": "+.1%"}},
    }))
    return save_charts(source, definitions, {
        "service_pairs": "Stasiun × jam dengan pembanding",
        "service_actual": ("Penumpang saat ada keterlambatan", "Rata-rata saat ada keterlambatan"),
        "service_reference": ("Penumpang pada jam acuan", "Rata-rata pada jam acuan"),
        "service_rain": "Hujan · Penumpang per stasiun per jam",
        "service_dry": "Kering · Penumpang per stasiun per jam",
        "service_groups": "Perbandingan menurut cuaca dan jenis hari",
    })


def position(chart):
    layout, root, add, row, markdown = make_layout_builder(TITLE)
    tabs = add("TABS-trend", "TABS", root)
    daily = add("TAB-daily", "TAB", tabs, text="Ringkasan")
    monthly = add("TAB-monthly", "TAB", tabs, text="Bulanan")
    weather = add("TAB-weather", "TAB", tabs, text="Cuaca · ERA5")
    service = add("TAB-service", "TAB", tabs, text="Keterlambatan · GTFS-RT")
    markdown("nav-legacy", daily, portal_nav_markdown(SLUG), height=5)
    row("kpis", daily, chart, [("rides", 3), ("transfers", 3), ("omny", 3), ("monthly_delta", 3)], 15)
    row("daily", daily, chart, [("daily", 12)], 40)
    row("details", daily, chart, [("histogram", 7), ("borough", 5)], 40)
    row("monthly", monthly, chart, [("monthly", 12)], 48)
    row("weather-charts", weather, chart, [("weather_weekday", 6), ("weather_weekend", 6)], 48)
    row("weather-samples", weather, chart, [("weather_samples", 12)], 54)
    row("service-kpis", service, chart, [("service_pairs", 4), ("service_actual", 4), ("service_reference", 4)], 15)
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
# Datasets & Charts ML Bersama (dipakai ETL & ELT — parity 100%, gaya Cockpit)
# =============================================================================

def ml_datasets(op_db, queries):
    forecast = dataset(
        op_db,
        "superset_ml_forecast",
        "Prediksi batch penumpang per jam 30 hari ke depan (428 stasiun × 30 hari × 24 jam) dari train.py.",
        [
            ("forecast_day", "Tanggal", "TIMESTAMP"),
            ("forecast_label", "Tanggal", "TEXT"),
            ("horizon_day", "Horizon", "SMALLINT"),
            ("horizon_bucket", "Rentang Hari", "TEXT"),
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
            "forecast_day", "forecast_label", "horizon_day", "horizon_bucket", "hour_of_day", "hour_label",
            "day_name", "station_complex_id", "station_complex", "station_short", "borough", "cluster_label",
            "peak_status", "holiday_status",
        ),
        [
            ("total_predicted", "Total Prediksi", "SUM(predicted_ridership)", ",.0f"),
            ("avg_predicted", "Prediksi", "AVG(predicted_ridership)", ",.0f"),
            ("max_predicted", "Puncak / Jam", "MAX(predicted_ridership)", ",.0f"),
            ("avg_baseline", "Baseline", "AVG(baseline_ridership)", ",.0f"),
            ("avg_peak_threshold", "Batas P80", "AVG(peak_threshold)", ",.0f"),
            ("peak_hours_count", "Jam Padat", "SUM(CASE WHEN is_peak THEN 1 ELSE 0 END)", ",.0f"),
            ("peak_share", "Jam Padat", "AVG(CASE WHEN is_peak THEN 1.0 ELSE 0.0 END)", ".1%"),
            ("peak_pct", "Jam Padat (%)", "100.0 * AVG(CASE WHEN is_peak THEN 1.0 ELSE 0.0 END)", ".1f"),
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
            ("data_start", "Awal Data", "TIMESTAMP"),
            ("data_end", "Akhir Data", "TIMESTAMP"),
            ("model_status", "Status", "TEXT"),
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
        ("name", "trained_at", "model_status", "is_current", "gate_passed", "gate_reason"),
        [
            ("active_r2", "R²", "MAX(r2) FILTER (WHERE is_current)", ".4f"),
            ("active_mae", "MAE", "MIN(mae) FILTER (WHERE is_current)", ",.2f"),
            ("active_wmape", "WMAPE", "MIN(wmape) FILTER (WHERE is_current)", ".2%"),
            ("active_peak_f1", "Peak F1", "MAX(peak_f1) FILTER (WHERE is_current)", ".4f"),
            ("avg_mae", "MAE", "AVG(mae)", ",.2f"),
            ("avg_rmse", "RMSE", "AVG(rmse)", ",.2f"),
            ("avg_wmape", "WMAPE", "AVG(wmape)", ".2%"),
            ("avg_r2", "R²", "AVG(r2)", ".4f"),
            ("avg_peak_f1", "Peak F1", "AVG(peak_f1)", ".4f"),
            ("avg_sil_k3", "Sil k=3", "AVG(silhouette_k3)", ".4f"),
        ],
        schema="public",
        main_dttm_col="trained_at",
        dttm_cols=("trained_at", "data_start", "data_end"),
        sql=queries["superset_ml_metrics"],
    )
    return forecast, clusters, metrics


def shared_ml_charts(forecast_ds, clusters_ds, metrics_ds):
    """Visualisasi Cockpit Tab Prediksi ML 30 Hari (Peta Klaster, Spline, Donut, Gauge, Tabel)."""
    fc_defs = [
        ("ml_total", "Total Prediksi", "big_number_total", {
            "metric": "total_predicted", "y_axis_format": "SMART_NUMBER",
        }),
        ("ml_peak", "Puncak / Jam", "big_number_total", {
            "metric": "max_predicted", "y_axis_format": ",.0f",
        }),
        ("ml_peak_share", "Jam Padat (≥P80)", "big_number_total", {
            "metric": "peak_share", "y_axis_format": ".1%",
        }),
        ("ml_peak_gauge", "Jam Padat (%)", "gauge_chart", gauge_params("peak_pct", max_val=100, suffix="%")),
        ("ml_curve_24h", "Prediksi 24 Jam vs Baseline & P80", "echarts_timeseries_smooth", {
            "x_axis": "hour_of_day",
            "metrics": ["avg_predicted", "avg_baseline", "avg_peak_threshold"],
            "groupby": [], "row_limit": 24,
            "x_axis_sort": "hour_of_day", "x_axis_sort_asc": True, "order_desc": False,
            "x_axis_number_format": "02d", "y_axis_format": "SMART_NUMBER",
            "color_scheme": "supersetColors", "show_legend": True, "legendType": "plain",
            "rich_tooltip": True, "markerEnabled": False,
        }),
        ("ml_daily_30d", "Prediksi Harian (30 Hari)", "echarts_timeseries_smooth", {
            "x_axis": "forecast_day", "time_grain_sqla": "P1D", "x_axis_time_format": "%d %b",
            "metrics": ["total_predicted"], "groupby": [], "row_limit": 60,
            "y_axis_format": "SMART_NUMBER", "color_scheme": "supersetColors", "show_legend": False,
            "rich_tooltip": True, "markerEnabled": False, "area": True, "opacity": 0.14,
        }),
        ("ml_peak_table", "Jadwal Jam Padat & Prediksi", "table", {
            "query_mode": "aggregate",
            "groupby": ["forecast_label", "hour_label", "station_short", "borough", "peak_status"],
            "metrics": ["avg_predicted", "avg_peak_threshold"],
            "timeseries_limit_metric": "avg_predicted", "order_desc": True,
            "row_limit": 500, "page_length": 8, "show_cell_bars": True,
            "column_config": {
                "avg_predicted": {"d3NumberFormat": ",.0f"},
                "avg_peak_threshold": {"d3NumberFormat": ",.0f"},
            },
        }),
    ]
    cl_defs = [
        ("ml_map", "Peta Klaster & Ambang P80 NYC", "deck_scatter", nyc_map_params(
            "avg_threshold", dimension="cluster_label", multiplier=0.25, min_radius=4, max_radius=18, autozoom=True,
        )),
        ("ml_clusters", "Klaster K-Means", "pie", donut_params("cluster_label", "station_count")),
    ]
    met_defs = [
        ("ml_r2", "Akurasi (R²)", "big_number_total", {
            "metric": "active_r2", "y_axis_format": ".4f",
        }),
        ("ml_metrics_table", "Evaluasi Model & Gate", "table", {
            "query_mode": "aggregate",
            "groupby": ["name", "model_status"],
            "metrics": ["avg_mae", "avg_rmse", "avg_wmape", "avg_r2", "avg_peak_f1", "avg_sil_k3"],
            "timeseries_limit_metric": "avg_r2", "order_desc": True,
            "row_limit": 10, "page_length": 5, "show_cell_bars": False,
            "column_config": {
                "avg_mae": {"d3NumberFormat": ",.2f"},
                "avg_rmse": {"d3NumberFormat": ",.2f"},
                "avg_wmape": {"d3NumberFormat": ".2%"},
                "avg_r2": {"d3NumberFormat": ".4f"},
                "avg_peak_f1": {"d3NumberFormat": ".4f"},
                "avg_sil_k3": {"d3NumberFormat": ".4f"},
            },
        }),
    ]
    return (
        save_charts(forecast_ds, fc_defs, {
            "ml_total": "Total Prediksi Penumpang",
            "ml_peak": "Puncak Prediksi per Jam",
            "ml_peak_share": "Proporsi Jam Padat (≥P80)",
            "ml_peak_gauge": "Rasio Jam Padat (≥P80)",
            "ml_curve_24h": "Kurva Prediksi 24 Jam vs Baseline & Ambang P80",
            "ml_daily_30d": "Tren Prediksi Harian (H+1 s.d. H+30)",
            "ml_peak_table": ("Jadwal Jam Padat (P80) & Detail Prediksi Stasiun", "Jadwal Jam Padat & Prediksi Stasiun"),
        }, granularity="forecast_day")
        | save_charts(clusters_ds, cl_defs, {
            "ml_clusters": ("Sebaran Stasiun per Tipe Kawasan (PCA-2 + K-Means)", "Klaster Stasiun (K-Means)", "Proporsi Klaster K-Means"),
        }, granularity="updated_at")
        | save_charts(metrics_ds, met_defs, {
            "ml_r2": "Akurasi Model Aktif (R²)",
            "ml_metrics_table": "Ringkasan Metrik & Riwayat Champion–Challenger Gate",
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
            ("transfer_rides", "Transfer", "BIGINT"),
            ("omny_rides", "OMNY", "BIGINT"),
            ("non_omny_rides", "Non-OMNY", "BIGINT"),
        ],
        (
            "service_day", "year", "month", "day_type", "station_complex_id", "station_complex",
            "station_short", "borough", "cluster_label", "latitude", "longitude",
        ),
        [
            ("total_rides", "Penumpang", "SUM(rides)", ",.0f"),
            ("total_transfers", "Transfer", "SUM(transfer_rides)", ",.0f"),
            ("omny_share", "Pangsa OMNY", "COALESCE(SUM(omny_rides), 0)::numeric / NULLIF(SUM(rides), 0)", ".1%"),
            ("avg_daily_rides", "Rata-rata / Hari", "SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_day), 0)", ",.0f"),
            ("active_days", "Hari", "COUNT(DISTINCT service_day)", ",.0f"),
        ],
        schema="public",
        main_dttm_col="service_day",
        sql=queries[f"superset_{pipe}_ridership_daily"],
    )

    hourly = dataset(
        op_db,
        f"superset_{pipe}_ridership_hourly",
        f"Agregat penumpang per jam, hari, dan metode pembayaran dari jalur {tag}.",
        [
            ("service_hour", "Jam Layanan", "TIMESTAMP"),
            ("service_day", "Tanggal", "TIMESTAMP"),
            ("hour_of_day", "Jam (0–23)", "SMALLINT"),
            ("hour_label", "Jam", "TEXT"),
            ("day_name", "Hari", "TEXT"),
            ("day_type", "Jenis Hari", "TEXT"),
            ("payment_method", "Metode Bayar", "TEXT"),
            ("rides", "Penumpang", "BIGINT"),
            ("transfer_rides", "Transfer", "BIGINT"),
        ],
        ("service_hour", "service_day", "hour_of_day", "hour_label", "day_name", "day_type", "payment_method"),
        [
            ("total_rides", "Penumpang", "SUM(rides)", ",.0f"),
            ("avg_hourly_rides", "Rata-rata / Jam", "SUM(rides)::numeric / NULLIF(COUNT(DISTINCT service_hour), 0)", ",.0f"),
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
            ("route_id", "Rute", "TEXT"),
            ("stop_id", "Kode Stop", "TEXT"),
            ("station_complex", "Stasiun", "TEXT"),
            ("borough", "Borough", "TEXT"),
            ("observations", "Observasi", "INTEGER"),
            ("delay_observations", "Terukur", "INTEGER"),
            ("sum_delay_s", "Total Telat (dtk)", "DOUBLE PRECISION"),
        ],
        ("delay_hour", "route_id", "stop_id", "station_complex", "borough"),
        [
            ("total_obs", "Observasi", "SUM(observations)", ",.0f"),
            ("avg_delay_min", "Telat (mnt)", "SUM(sum_delay_s) / NULLIF(SUM(delay_observations), 0) / 60.0", "+.2f"),
            ("route_count", "Rute", "COUNT(DISTINCT route_id)", ",.0f"),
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
    daily_charts = save_charts(
        daily_ds,
        [
            (f"{pipe}_rides", "Total Penumpang", "big_number_total", {
                "metric": "total_rides", "y_axis_format": "SMART_NUMBER",
            }),
            (f"{pipe}_transfers", "Total Transfer", "big_number_total", {
                "metric": "total_transfers", "y_axis_format": "SMART_NUMBER",
            }),
            (f"{pipe}_omny", "Pangsa OMNY", "big_number_total", {
                "metric": "omny_share", "y_axis_format": ".1%",
            }),
            (f"{pipe}_avg_day", "Rata-rata / Hari", "big_number_total", {
                "metric": "avg_daily_rides", "y_axis_format": ",.0f",
            }),
            (f"{pipe}_map", "Peta Stasiun NYC (428 Stasiun)", "deck_scatter", nyc_map_params(
                "avg_daily_rides", dimension="cluster_label", multiplier=0.012, min_radius=4, max_radius=20, autozoom=True,
            )),
            (f"{pipe}_top_stations", "Top 12 Stasiun Tersibuk", "echarts_timeseries_bar", common_line | {
                "x_axis": "station_short", "row_limit": 12, "orientation": "horizontal", "show_value": True,
                "timeseries_limit_metric": "total_rides", "order_desc": True,
                "x_axis_sort": "total_rides", "x_axis_sort_asc": True, "x_axis_label_interval": 0,
            }),
            (f"{pipe}_trend_daily", "Tren Penumpang Harian", "echarts_timeseries_smooth", common_line | {
                "x_axis": "service_day", "time_grain_sqla": "P1D", "x_axis_time_format": "%d %b %y",
                "markerEnabled": False, "area": True, "opacity": 0.14,
            }),
            (f"{pipe}_trend_monthly", "Rata-rata Harian per Bulan", "echarts_timeseries_smooth", common_line | {
                "metrics": ["avg_daily_rides"],
                "x_axis": "service_day", "time_grain_sqla": "P1M", "x_axis_time_format": "%b '%y",
                "markerEnabled": True, "area": True, "opacity": 0.12,
            }),
            (f"{pipe}_borough", "Porsi per Borough", "pie", donut_params("borough", "total_rides")),
        ],
        previous_titles={
            f"{pipe}_rides": f"[{tag}] Total Penumpang",
            f"{pipe}_transfers": f"[{tag}] Total Transfer",
            f"{pipe}_omny": f"[{tag}] Pangsa OMNY",
            f"{pipe}_avg_day": (f"[{tag}] Rata-rata Penumpang / Hari", "Rata-rata Penumpang / Hari"),
            f"{pipe}_trend_daily": (f"[{tag}] Tren Penumpang Harian (Seluruh Periode)", "Tren Penumpang Harian (Seluruh Periode)"),
            f"{pipe}_trend_monthly": (f"[{tag}] Tren Penumpang Bulanan", "Tren Penumpang Bulanan"),
            f"{pipe}_borough": (f"[{tag}] Sebaran Penumpang per Borough", "Sebaran Penumpang per Borough", "Penumpang per Borough"),
            f"{pipe}_top_stations": (f"[{tag}] Top 15 Stasiun Terpadat", "Top 15 Stasiun Terpadat"),
        },
    )

    hourly_charts = save_charts(
        hourly_ds,
        [
            (f"{pipe}_heatmap", "Heatmap Kepadatan (Jam × Hari)", "heatmap_v2", {
                "x_axis": "hour_label", "groupby": "day_name", "metric": "avg_hourly_rides",
                "linear_color_scheme": "blue_white_yellow", "show_values": False, "show_legend": True,
                "show_percentage": False, "normalize_across": "heatmap",
                "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_asc",
                "yscale_interval": -1, "xscale_interval": -1, "y_axis_format": "SMART_NUMBER",
                "row_limit": 500,
            }),
            (f"{pipe}_hourly_profile", "Profil 24 Jam (Kerja vs Akhir Pekan)", "echarts_timeseries_smooth", {
                "x_axis": "hour_of_day", "metrics": ["avg_hourly_rides"], "groupby": ["day_type"],
                "row_limit": 48, "x_axis_sort": "hour_of_day", "x_axis_sort_asc": True, "order_desc": False,
                "x_axis_number_format": "02d", "y_axis_format": "SMART_NUMBER",
                "color_scheme": "supersetColors", "show_legend": True, "legendType": "plain",
                "rich_tooltip": True, "markerEnabled": False, "area": True, "opacity": 0.12,
            }),
            (f"{pipe}_payment", "Pangsa Metode Bayar", "pie", donut_params("payment_method", "total_rides")),
        ],
        previous_titles={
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
                "x_axis": "fare_class_category", "metrics": ["total_rides"], "groupby": [], "row_limit": 10,
                "orientation": "horizontal", "show_value": True, "y_axis_format": "SMART_NUMBER",
                "timeseries_limit_metric": "total_rides", "order_desc": True,
                "x_axis_sort": "total_rides", "x_axis_sort_asc": True,
                "color_scheme": "supersetColors", "show_legend": False, "rich_tooltip": True,
            }),
        ],
        previous_titles={f"{pipe}_fare_class": (f"[{tag}] Distribusi Kategori Tarif", "Distribusi Kategori Tarif")},
    )

    gtfs_charts = save_charts(
        gtfs_ds,
        [
            (f"{pipe}_gtfs_obs", "Observasi Kereta", "big_number_total", {
                "metric": "total_obs", "y_axis_format": ",.0f",
            }),
            (f"{pipe}_gtfs_delay", "Telat (Mnt)", "big_number_total", {
                "metric": "avg_delay_min", "y_axis_format": "+.2f",
            }),
            (f"{pipe}_gtfs_routes", "Rute Terpantau", "big_number_total", {
                "metric": "route_count", "y_axis_format": ",.0f",
            }),
            (f"{pipe}_gtfs_trend", "Keterlambatan per Jam (Menit)", "echarts_timeseries_smooth", {
                "x_axis": "delay_hour", "time_grain_sqla": "PT1H", "x_axis_time_format": "%d %b %H:%M",
                "metrics": ["avg_delay_min"], "groupby": [], "row_limit": 1000,
                "y_axis_format": "+.1f", "color_scheme": "supersetColors", "show_legend": False,
                "rich_tooltip": True, "area": True, "opacity": 0.14,
            }),
            (f"{pipe}_gtfs_top_routes", "Top 12 Rute Terlambat (Menit)", "echarts_timeseries_bar", {
                "x_axis": "route_id", "metrics": ["avg_delay_min"], "groupby": [], "row_limit": 12,
                "orientation": "horizontal", "show_value": True, "y_axis_format": "+.2f",
                "timeseries_limit_metric": "avg_delay_min", "order_desc": True,
                "x_axis_sort": "avg_delay_min", "x_axis_sort_asc": True,
                "color_scheme": "supersetColors", "show_legend": False, "rich_tooltip": True,
            }),
            (f"{pipe}_gtfs_table", "Rincian Keterlambatan Stasiun & Rute", "table", {
                "query_mode": "aggregate", "groupby": ["route_id", "station_complex", "borough"],
                "metrics": ["total_obs", "avg_delay_min"], "timeseries_limit_metric": "avg_delay_min",
                "order_desc": True, "row_limit": 200, "page_length": 10, "show_cell_bars": False,
                "column_config": {"avg_delay_min": {"d3NumberFormat": "+.2f"}},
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
            ),
            f"{pipe}_gtfs_table": (f"[{tag}] Rincian Keterlambatan per Stasiun & Rute", "Rincian Keterlambatan per Stasiun & Rute"),
        },
        granularity="delay_hour",
    )

    all_charts = daily_charts | hourly_charts | fare_charts | gtfs_charts | ml_map

    # --- Layout Cockpit (padat ala Streamlit, full-width, tanpa pemborosan ruang) ---
    layout, root, add, row, markdown = make_layout_builder(title)
    tabs = add(f"TABS-{pipe}", "TABS", root)
    t_over = add("TAB-overview", "TAB", tabs, text="Ringkasan")
    t_hour = add("TAB-hourly", "TAB", tabs, text="Pola Jam & Tarif")
    t_ml = add("TAB-ml", "TAB", tabs, text="Prediksi ML · 30 Hari")
    t_gtfs = add("TAB-delay", "TAB", tabs, text="Keterlambatan · GTFS-RT")

    # Tab 1: Cockpit Ringkasan (Peta NYC + Top 12 Stasiun + Tren & Donut Borough)
    markdown(f"nav-{pipe}", t_over, portal_nav_markdown(slug), height=5)
    row(f"{pipe}-kpis", t_over, all_charts, [
        (f"{pipe}_rides", 3), (f"{pipe}_transfers", 3), (f"{pipe}_omny", 3), (f"{pipe}_avg_day", 3),
    ], 15)
    row(f"{pipe}-cockpit", t_over, all_charts, [
        (f"{pipe}_map", 7), (f"{pipe}_top_stations", 5),
    ], 50)
    row(f"{pipe}-trends", t_over, all_charts, [
        (f"{pipe}_trend_daily", 4), (f"{pipe}_trend_monthly", 4), (f"{pipe}_borough", 4),
    ], 38)

    # Tab 2: Pola Jam & Tarif (Heatmap Jam x Hari + Profil 24j + Donut Bayar + Tarif)
    row(f"{pipe}-hour", t_hour, all_charts, [
        (f"{pipe}_heatmap", 7), (f"{pipe}_hourly_profile", 5),
    ], 44)
    row(f"{pipe}-pay-fare", t_hour, all_charts, [
        (f"{pipe}_payment", 4), (f"{pipe}_fare_class", 8),
    ], 40)

    # Tab 3: Cockpit Prediksi ML 30 Hari (Peta Klaster + Kurva 24j + 30d + Donut + Gauge + Tabel)
    row(f"{pipe}-ml-kpis", t_ml, all_charts, [
        ("ml_total", 3), ("ml_peak", 3), ("ml_peak_share", 3), ("ml_r2", 3),
    ], 15)
    row(f"{pipe}-ml-hero", t_ml, all_charts, [
        ("ml_map", 5), ("ml_curve_24h", 7),
    ], 44)
    row(f"{pipe}-ml-mid", t_ml, all_charts, [
        ("ml_daily_30d", 4), ("ml_clusters", 4), ("ml_peak_gauge", 4),
    ], 36)
    row(f"{pipe}-ml-table", t_ml, all_charts, [("ml_peak_table", 12)], 42)
    row(f"{pipe}-ml-metrics", t_ml, all_charts, [("ml_metrics_table", 12)], 26)

    # Tab 4: Keterlambatan GTFS-RT (1 baris link ke Live 30 dtk)
    markdown(
        f"{pipe}-gtfs-link", t_gtfs,
        f"Data historis jalur **{tag}** · [Buka Monitoring Live 30 Detik →](/superset/dashboard/{LIVE_SLUG}/)",
        height=5,
    )
    row(f"{pipe}-gtfs-kpis", t_gtfs, all_charts, [
        (f"{pipe}_gtfs_obs", 4), (f"{pipe}_gtfs_delay", 4), (f"{pipe}_gtfs_routes", 4),
    ], 15)
    row(f"{pipe}-gtfs-charts", t_gtfs, all_charts, [
        (f"{pipe}_gtfs_trend", 7), (f"{pipe}_gtfs_top_routes", 5),
    ], 40)
    row(f"{pipe}-gtfs-table", t_gtfs, all_charts, [(f"{pipe}_gtfs_table", 12)], 44)

    # --- Native Filters (sidebar collapsed by default, Borough -> Stasiun cascading) ---
    hist_charts = list(daily_charts.values()) + list(hourly_charts.values()) + list(fare_charts.values()) + list(gtfs_charts.values())
    ml_fc_charts = [ml_map[k] for k in ("ml_total", "ml_peak", "ml_peak_share", "ml_peak_gauge", "ml_curve_24h", "ml_daily_30d", "ml_peak_table")]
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
            f"{pipe}-ml-bucket", "Rentang Hari", "filter_select",
            [{"datasetId": forecast_ds.id, "column": {"name": "horizon_bucket"}}],
            ml_fc_charts, ["TAB-ml"], root_path=["TAB-ml"],
        ),
        native_filter(
            f"{pipe}-ml-date", "Tanggal Prediksi", "filter_time", [{}],
            ml_fc_charts, ["TAB-ml"], root_path=["TAB-ml"],
        ),
        native_filter(
            f"{pipe}-ml-hour", "Jam (00–23)", "filter_select",
            [{"datasetId": forecast_ds.id, "column": {"name": "hour_label"}}],
            ml_fc_charts, ["TAB-ml"], root_path=["TAB-ml"],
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
            ("route_id", "Rute", "TEXT"),
            ("direction_label", "Arah", "TEXT"),
            ("observations", "Observasi", "INTEGER"),
            ("delay_observations", "Terukur", "INTEGER"),
            ("late_observations", "Telat >5 mnt", "INTEGER"),
            ("sum_delay_s", "Total Telat (dtk)", "DOUBLE PRECISION"),
            ("max_delay_s", "Maks Telat (dtk)", "DOUBLE PRECISION"),
            ("stopped_at", "Berhenti", "INTEGER"),
        ],
        ("pipeline", "observed_minute", "route_id", "direction_label"),
        [
            ("total_obs", "Observasi", "SUM(observations)", ",.0f"),
            ("total_late", "Telat >5 mnt", "SUM(late_observations)", ",.0f"),
            ("late_ratio", "Telat >5 mnt", "SUM(late_observations)::numeric / NULLIF(SUM(delay_observations), 0)", ".1%"),
            ("ontime_pct", "Tepat Waktu (%)", "100.0 * (1.0 - SUM(late_observations)::numeric / NULLIF(SUM(delay_observations), 0))", ".1f"),
            ("avg_delay_min", "Telat (mnt)", "SUM(sum_delay_s) / NULLIF(SUM(delay_observations), 0) / 60.0", "+.2f"),
            ("max_delay_min", "Maks (mnt)", "MAX(max_delay_s) / 60.0", "+.1f"),
            ("total_stopped", "Di Peron", "SUM(stopped_at)", ",.0f"),
        ],
        schema="public",
        main_dttm_col="observed_minute",
        dttm_cols=("observed_minute",),
        sql=queries["superset_live_gtfs_minute"],
    )

    batch_ds = dataset(
        op_db,
        "superset_live_stream_batches",
        "Log micro-batch & latensi pemrosesan Spark ETL vs Spark ELT.",
        [
            ("pipeline", "Pipeline", "TEXT"),
            ("batch_id", "Batch", "BIGINT"),
            ("processed_at", "Waktu Proses", "TIMESTAMPTZ"),
            ("messages", "Pesan", "INTEGER"),
            ("skipped_snapshots", "Duplikat", "INTEGER"),
            ("minute_rows", "Baris Menit", "INTEGER"),
            ("hour_rows", "Baris Jam", "INTEGER"),
            ("duration_s", "Durasi (dtk)", "DOUBLE PRECISION"),
            ("e2e_latency_s", "Latensi (dtk)", "DOUBLE PRECISION"),
        ],
        ("pipeline", "processed_at"),
        [
            ("batch_count", "Batch", "COUNT(*)", ",.0f"),
            ("total_messages", "Pesan Kafka", "SUM(messages)", ",.0f"),
            ("avg_duration_s", "Durasi (dtk)", "AVG(duration_s)", ".2f"),
            ("avg_latency_s", "Latensi (dtk)", "AVG(e2e_latency_s)", ".1f"),
            ("latest_batch", "Batch Akhir", "MAX(batch_id)", ",.0f"),
        ],
        schema="public",
        main_dttm_col="processed_at",
        dttm_cols=("processed_at",),
        sql=queries["superset_live_stream_batches"],
    )

    minute_charts = save_charts(
        minute_ds,
        [
            ("live_obs", "Observasi", "big_number_total", {
                "metric": "total_obs", "y_axis_format": ",.0f",
            }),
            ("live_avg_delay", "Telat (Mnt)", "big_number_total", {
                "metric": "avg_delay_min", "y_axis_format": "+.2f",
            }),
            ("live_late_ratio", "Telat >5 Mnt", "big_number_total", {
                "metric": "late_ratio", "y_axis_format": ".1%",
            }),
            ("live_ontime_gauge", "Tepat Waktu (%)", "gauge_chart", gauge_params("ontime_pct", max_val=100, suffix="%")),
            ("live_delay_ts", "Keterlambatan · ETL vs ELT", "echarts_timeseries_smooth", {
                "x_axis": "observed_minute", "time_grain_sqla": "PT1M", "x_axis_time_format": "%H:%M",
                "metrics": ["avg_delay_min"], "groupby": ["pipeline"], "row_limit": 1500,
                "y_axis_format": "+.1f", "color_scheme": "supersetColors", "show_legend": True,
                "legendType": "plain", "rich_tooltip": True, "area": False,
            }),
            ("live_late_ts", "Kereta Telat >5 Mnt", "echarts_timeseries_bar", {
                "x_axis": "observed_minute", "time_grain_sqla": "PT1M", "x_axis_time_format": "%H:%M",
                "metrics": ["total_late"], "groupby": ["pipeline"], "row_limit": 1500,
                "y_axis_format": ",.0f", "color_scheme": "supersetColors", "show_legend": True,
                "legendType": "plain", "rich_tooltip": True,
            }),
            ("live_top_routes", "Top 12 Rute Terlambat (>5 Mnt)", "echarts_timeseries_bar", {
                "x_axis": "route_id", "metrics": ["total_late"], "groupby": ["pipeline"], "row_limit": 24,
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
            "live_delay_ts": ("[LIVE] Keterlambatan Rata-rata per Menit · ETL vs ELT (Menit)", "Keterlambatan Rata-rata per Menit · ETL vs ELT (Menit)", "Keterlambatan per Menit · ETL vs ELT"),
            "live_late_ts": ("[LIVE] Jumlah Kereta Terlambat (>5 Menit) per Menit · ETL vs ELT", "Jumlah Kereta Terlambat (>5 Menit) per Menit · ETL vs ELT", "Kereta Telat (>5 Mnt) · ETL vs ELT"),
            "live_top_routes": ("[LIVE] Top 12 Rute Paling Sering Terlambat (>5 Menit)", "Top 12 Rute Paling Sering Terlambat (>5 Menit)"),
        },
        granularity="observed_minute",
        time_range=LIVE_TIME_RANGE,
    )

    batch_charts = save_charts(
        batch_ds,
        [
            ("live_batch_latency", "Latensi (Dtk)", "big_number_total", {
                "metric": "avg_latency_s", "y_axis_format": ".1f",
            }),
            ("live_batch_table", "Latensi Micro-Batch · ETL vs ELT", "table", {
                "query_mode": "aggregate", "groupby": ["pipeline"],
                "metrics": ["batch_count", "latest_batch", "total_messages", "avg_duration_s", "avg_latency_s"],
                "timeseries_limit_metric": "total_messages", "order_desc": True,
                "row_limit": 10, "page_length": 5, "show_cell_bars": False,
                "column_config": {
                    "avg_duration_s": {"d3NumberFormat": ".2f"},
                    "avg_latency_s": {"d3NumberFormat": ".1f"},
                },
            }),
        ],
        previous_titles={
            "live_batch_latency": ("[LIVE] Latensi E2E Streaming (Detik)", "Latensi E2E Streaming (Detik)", "Latensi Stream"),
            "live_batch_table": ("[LIVE] Kesehatan & Latensi Micro-Batch Streaming (ETL vs ELT)", "Kesehatan & Latensi Micro-Batch Streaming (ETL vs ELT)"),
        },
        granularity="processed_at",
        time_range=LIVE_TIME_RANGE,
    )

    all_charts = minute_charts | batch_charts
    layout, root, add, row, markdown = make_layout_builder(LIVE_TITLE)
    grid = add("GRID_ID", "GRID", root)
    markdown("nav-live", grid, portal_nav_markdown(LIVE_SLUG), height=5)
    row("live-kpis", grid, all_charts, [
        ("live_obs", 3), ("live_avg_delay", 3), ("live_late_ratio", 3), ("live_batch_latency", 3),
    ], 15)
    row("live-ts", grid, all_charts, [
        ("live_delay_ts", 4), ("live_late_ts", 4), ("live_ontime_gauge", 4),
    ], 38)
    row("live-bottom", grid, all_charts, [("live_top_routes", 6), ("live_batch_table", 6)], 42)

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
            "live-route", "Rute", "filter_select",
            [{"datasetId": minute_ds.id, "column": {"name": "route_id"}}],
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
