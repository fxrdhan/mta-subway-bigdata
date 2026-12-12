"""Publikasikan dashboard Tubes ke metadata Superset lokal."""

import argparse
import json
import os
from zipfile import ZIP_DEFLATED, ZipFile

from superset.app import create_app

SLUG = "mta-nyc-ridership"
TITLE = "Penumpang MTA New York · Januari–Februari 2026"
SCHEMA = "tubes_elt_mart"
TABLE = "dashboard_ridership_daily"
SERVICE_TABLE = "dashboard_ridership_service"
WEATHER_TABLE = "dashboard_ridership_weather_hourly"
DATABASE = "MTA Tubes · PostgreSQL"
MART_HOST = os.environ.get("TUBES_MART_HOST", "mart")
DB_URI = f"postgresql+psycopg2://mta_dashboard@{MART_HOST}:5432/mta_tubes"


def database_connection():
    database = db.session.query(Database).filter_by(database_name=DATABASE).one_or_none()
    if database is None:
        database = Database(database_name=DATABASE, expose_in_sqllab=False)
        database.set_sqlalchemy_uri(DB_URI)
        db.session.add(database)
        db.session.flush()
    return database


def dataset(database, table, description, columns, dimensions, metrics):
    source = db.session.query(SqlaTable).filter_by(
        database_id=database.id, schema=SCHEMA, table_name=table
    ).one_or_none()
    if source is None:
        source = SqlaTable(schema=SCHEMA, table_name=table, database=database, main_dttm_col="service_day")
        db.session.add(source)
        db.session.flush()
    source.description = description

    existing_columns = {col.column_name: col for col in source.columns}
    for name, label, dtype in columns:
        column = existing_columns.get(name)
        if column is None:
            column = TableColumn(column_name=name, table=source)
            db.session.add(column)
        column.verbose_name = label
        column.type = dtype
        column.is_dttm = name == "service_day"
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
        "daily": "Pergerakan penumpang harian",
        "monthly": "Volume penumpang per bulan",
        "histogram": "Distribusi penumpang per observasi",
        "borough": "Perbandingan penumpang per borough",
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
    return save_charts(source, definitions)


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
    # The view emits both payment methods even if one has zero passengers.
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
        "service_actual": "Penumpang saat ada keterlambatan",
        "service_reference": "Penumpang pada jam acuan",
    })


def save_charts(source, definitions, previous_titles=None):
    previous_titles = previous_titles or {}
    result = {}
    for key, name, viz_type, extra in definitions:
        chart = db.session.query(Slice).filter(
            Slice.datasource_id == source.id,
            Slice.slice_name.in_({name, previous_titles.get(key, name)}),
        ).one_or_none()
        if chart is None:
            chart = Slice(slice_name=name, datasource_id=source.id, datasource_type="table",
                          datasource_name=source.table_name)
            db.session.add(chart)
        chart.slice_name = name
        if key == "histogram":
            chart.description = "Sumbu X menunjukkan batas bawah interval 50 penumpang. Sumbu Y menghitung baris fakta. Interval terakhir memuat nilai ≥1.000."
        chart.viz_type = viz_type
        chart.params = json.dumps({
            "datasource": f"{source.id}__table", "viz_type": viz_type,
            "granularity_sqla": "service_day", "time_range": "No filter", "adhoc_filters": [],
            **extra,
        })
        db.session.flush()
        chart.params = json.dumps(json.loads(chart.params) | {"slice_id": chart.id})
        result[key] = chart
    return result


def position(chart):
    layout = {"DASHBOARD_VERSION_KEY": "v2"}

    def add(node_id, kind, parents=(), **meta):
        node = {"id": node_id, "type": kind, "children": [], "meta": meta}
        if parents:
            node["parents"] = list(parents)
            layout[parents[-1]]["children"].append(node_id)
        layout[node_id] = node
        return (*parents, node_id)

    def row(key, parents, entries, height):
        path = add(f"ROW-{key}", "ROW", parents, background="BACKGROUND_TRANSPARENT")
        for name, width in entries:
            item = chart[name]
            add(f"CHART-{name}", "CHART", path, chartId=item.id, sliceName=item.slice_name,
                uuid=str(item.uuid), width=width, height=height)

    root = add("ROOT_ID", "ROOT")
    layout["GRID_ID"] = {"id": "GRID_ID", "type": "GRID", "children": [], "parents": ["ROOT_ID"]}
    layout["HEADER_ID"] = {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": TITLE}}
    tabs = add("TABS-trend", "TABS", root)
    daily = add("TAB-daily", "TAB", tabs, text="Ringkasan · Harian")
    monthly = add("TAB-monthly", "TAB", tabs, text="Tren bulanan")
    weather = add("TAB-weather", "TAB", tabs, text="Cuaca · ERA5")
    row("kpis", daily, [("rides", 3), ("transfers", 3), ("omny", 3), ("monthly_delta", 3)], 23)
    for key, tab in (("daily", daily), ("monthly", monthly)):
        caption = add(f"ROW-context-{key}", "ROW", tab, background="BACKGROUND_TRANSPARENT")
        markdown = "Judul temuan merujuk ke seluruh snapshot. Angka dan grafik mengikuti filter aktif."
        if key == "daily":
            markdown += " Histogram memakai interval 50 penumpang dan menggabungkan nilai ≥1.000."
        add(f"MARKDOWN-context-{key}", "MARKDOWN", caption, code=markdown, width=12, height=6)
    row("daily", daily, [("daily", 12)], 39)
    row("details", daily, [("histogram", 7), ("borough", 5)], 40)
    row("monthly", monthly, [("monthly", 12)], 48)
    weather_context = add("ROW-context-weather", "ROW", weather, background="BACKGROUND_TRANSPARENT")
    add(
        "MARKDOWN-context-weather", "MARKDOWN", weather_context, width=12, height=11,
        code=(
            "**Bandingkan penumpang pada jam New York dan jenis hari yang sama.** "
            "Hujan berarti ERA5 mencatat curah hujan di atas 0 mm. Kering berarti tanpa presipitasi. "
            "Grafik menampilkan pasangan dengan sampel di kedua kondisi. Lihat jumlah jam sampel di tabel."
        ),
    )
    row("weather-charts", weather, [("weather_weekday", 6), ("weather_weekend", 6)], 48)
    row("weather-samples", weather, [("weather_samples", 12)], 54)
    service = add("TAB-service", "TAB", tabs, text="Keterlambatan · GTFS-RT")
    context = add("ROW-context-service", "ROW", service, background="BACKGROUND_TRANSPARENT")
    add("MARKDOWN-context-service", "MARKDOWN", context, width=12, height=15, code=(
        "**Satu sampel berarti satu stasiun dalam satu jam dengan minimal satu kedatangan lebih dari "
        "5 menit di atas jadwal.** Acuan memakai jam tanpa keterlambatan sebesar itu di stasiun, jam lokal, "
        "jenis hari dan cuaca yang sama selama Januari–Februari. Filter periode memilih sampel, acuan tetap. "
        "Waktu tiba merupakan estimasi GTFS-RT dari Subway Data NYC. Selisih bersifat deskriptif."
    ))
    row("service-kpis", service, [("service_pairs", 4), ("service_actual", 4), ("service_reference", 4)], 20)
    row("service-groups", service, [("service_groups", 12)], 32)
    row("service-weather", service, [("service_rain", 6), ("service_dry", 6)], 47)
    return layout


def filters(sources, chart):
    labels = [
        ("periode", "Periode", "filter_time", None),
        ("borough", "Borough", "filter_select", "borough"),
        ("bayar", "Metode bayar", "filter_select", "payment_method"),
    ]
    return [{
        "id": f"NATIVE_FILTER-{identifier}", "name": label, "filterType": kind, "type": "NATIVE_FILTER",
        "targets": [{"datasetId": source.id, "column": {"name": column}} for source in sources] if column else [{}],
        "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
        "chartsInScope": [item.id for item in chart.values()], "tabsInScope": ["TAB-daily", "TAB-monthly", "TAB-weather", "TAB-service"],
        "cascadeParentIds": [], "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
        "controlValues": {"enableEmptyFilter": False, "defaultToFirstItem": False, "multiSelect": True},
    } for identifier, label, kind, column in labels]


def publish():
    database = database_connection()
    source = daily_dataset(database)
    weather = weather_dataset(database)
    service = service_dataset(database)
    chart = charts(source) | weather_charts(weather) | service_charts(service)
    dashboard = db.session.query(Dashboard).filter_by(slug=SLUG).one_or_none()
    if dashboard is None:
        dashboard = Dashboard(slug=SLUG, dashboard_title=TITLE)
        db.session.add(dashboard)
    dashboard.dashboard_title = TITLE
    dashboard.published = True
    dashboard.slices = list(chart.values())
    dashboard.position_json = json.dumps(position(chart))
    dashboard.json_metadata = json.dumps({
        "native_filter_configuration": filters((source, weather, service), chart), "cross_filters_enabled": False,
        "chart_configuration": {}, "default_filters": "{}", "timed_refresh_immune_slices": [],
        "color_scheme": "supersetColors", "expand_filters": True, "refresh_frequency": 0,
    })
    db.session.commit()
    print(json.dumps({"dashboard_id": dashboard.id, "slug": dashboard.slug, "dataset_id": source.id,
                      "weather_dataset_id": weather.id, "service_dataset_id": service.id,
                      "chart_ids": {key: value.id for key, value in chart.items()}}))
    return dashboard


def export(dashboard, output):
    from superset.commands.dashboard.export import ExportDashboardsCommand
    from superset.utils.core import override_user

    operator = security_manager.user_model(username="tubes-export", roles=[security_manager.find_role("Admin")])
    with db.session.no_autoflush, override_user(operator), ZipFile(output, "w", ZIP_DEFLATED) as bundle:
        for name, content in ExportDashboardsCommand([dashboard.id]).run():
            bundle.writestr(f"mta_nyc/{name}", content())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--export", help="Simpan bundle YAML Superset ke ZIP.")
    arguments = parser.parse_args()
    with create_app().app_context():
        from superset import db, security_manager
        from superset.connectors.sqla.models import SqlaTable, SqlMetric, TableColumn
        from superset.models.core import Database
        from superset.models.dashboard import Dashboard
        from superset.models.slice import Slice

        dashboard = publish()
        if arguments.export:
            export(dashboard, arguments.export)
