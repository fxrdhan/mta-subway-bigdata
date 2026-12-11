"""Publikasikan dashboard Tubes ke metadata Superset lokal."""

import argparse
import json
from zipfile import ZIP_DEFLATED, ZipFile

from superset.app import create_app

SLUG = "mta-nyc-ridership"
TITLE = "Penumpang MTA New York · Januari–Februari 2026"
SCHEMA = "tubes_elt_mart"
TABLE = "dashboard_ridership_daily"
DATABASE = "MTA Tubes · PostgreSQL"
DB_URI = "postgresql+psycopg2://mta_dashboard@mart:5432/mta_tubes"


def dataset():
    database = db.session.query(Database).filter_by(database_name=DATABASE).one_or_none()
    if database is None:
        database = Database(database_name=DATABASE, expose_in_sqllab=False)
        database.set_sqlalchemy_uri(DB_URI)
        db.session.add(database)
        db.session.flush()

    source = db.session.query(SqlaTable).filter_by(
        database_id=database.id, schema=SCHEMA, table_name=TABLE
    ).one_or_none()
    if source is None:
        source = SqlaTable(
            schema=SCHEMA, table_name=TABLE, database=database, main_dttm_col="service_day",
            description="Pengelompokan fakta mart ELT per tanggal New York, borough, metode bayar, dan interval penumpang.",
        )
        db.session.add(source)
        db.session.flush()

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
    existing_columns = {col.column_name: col for col in source.columns}
    for name, label, dtype in columns:
        column = existing_columns.get(name)
        if column is None:
            column = TableColumn(column_name=name, table=source)
            db.session.add(column)
        column.verbose_name = label
        column.type = dtype
        column.is_dttm = name == "service_day"
        column.groupby = name in ("service_day", "borough", "payment_method", "rides_bin")
        column.filterable = column.groupby
    source.filter_select_enabled = True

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
    result = {}
    for key, name, viz_type, extra in definitions:
        chart = db.session.query(Slice).filter(
            Slice.datasource_id == source.id,
            Slice.slice_name.in_({name, previous_titles.get(key, name)}),
        ).one_or_none()
        if chart is None:
            chart = Slice(slice_name=name, datasource_id=source.id, datasource_type="table",
                          datasource_name=TABLE)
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
    return layout


def filters(source, chart):
    labels = [
        ("periode", "Periode", "filter_time", None),
        ("borough", "Borough", "filter_select", "borough"),
        ("bayar", "Metode bayar", "filter_select", "payment_method"),
    ]
    return [{
        "id": f"NATIVE_FILTER-{identifier}", "name": label, "filterType": kind, "type": "NATIVE_FILTER",
        "targets": [{"datasetId": source.id, "column": {"name": column}}] if column else [{}],
        "scope": {"rootPath": ["ROOT_ID"], "excluded": []},
        "chartsInScope": [item.id for item in chart.values()], "tabsInScope": ["TAB-daily", "TAB-monthly"],
        "cascadeParentIds": [], "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
        "controlValues": {"enableEmptyFilter": False, "defaultToFirstItem": False, "multiSelect": True},
    } for identifier, label, kind, column in labels]


def publish():
    source = dataset()
    chart = charts(source)
    dashboard = db.session.query(Dashboard).filter_by(slug=SLUG).one_or_none()
    if dashboard is None:
        dashboard = Dashboard(slug=SLUG, dashboard_title=TITLE)
        db.session.add(dashboard)
    dashboard.dashboard_title = TITLE
    dashboard.published = True
    dashboard.slices = list(chart.values())
    dashboard.position_json = json.dumps(position(chart))
    dashboard.json_metadata = json.dumps({
        "native_filter_configuration": filters(source, chart), "cross_filters_enabled": False,
        "chart_configuration": {}, "default_filters": "{}", "timed_refresh_immune_slices": [],
        "color_scheme": "supersetColors", "expand_filters": True, "refresh_frequency": 0,
    })
    db.session.commit()
    print(json.dumps({"dashboard_id": dashboard.id, "slug": dashboard.slug, "dataset_id": source.id,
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
