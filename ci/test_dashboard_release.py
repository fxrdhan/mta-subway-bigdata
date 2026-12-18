"""No network, app credentials or Kubernetes permissions required."""
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

from tubes.superset import provision_dashboard as provision
from tubes.superset.k8s import sync_dashboard as app


class ReleaseTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.state = Path(self.work.name) / "dashboard-release.json"
        sha = "a" * 40
        self.src = b"print('published')"
        self.item = dict(id=9, sha=sha, ref=sha, environment=app.ENV, production_environment=True,
                         task="deploy", creator={"login": "github-actions[bot]"},
                         payload=dict(run_id=57, attempt=2, sha256=hashlib.sha256(self.src).hexdigest()))
        self.run = dict(id=57, run_attempt=2, event="workflow_dispatch", conclusion="success",
                        head_branch="main", head_sha=sha, head_repository={"full_name": app.REPO},
                        path=".github/workflows/deploy.yml", display_title="Superset deploy · main")
        self.status = dict(state="success", log_url="https://ci.example.org/repos/1/pipeline/3")
        self.data = {
            f"/deployments?environment={app.ENV}&per_page=1": [self.item],
            "/actions/runs/57/attempts/2": self.run,
            "/deployments/9/statuses?per_page=1": [self.status],
            "/git/ref/heads/main": {"object": {"sha": sha}},
        }
        self.served = []
        self.responses = {
            f"https://raw.githubusercontent.com/{app.REPO}/{sha}/tubes/superset/provision_dashboard.py": self.src,
            "http://127.0.0.1:8088/health": b"OK",
        }
        stub = patch.multiple(app, STATE=self.state, github=self.data.__getitem__,
                              download=self.responses.__getitem__, publish=self.served.append)
        stub.start()
        self.addCleanup(stub.stop)

    def test_apply_once_and_restore_offline(self):
        app.sync()
        self.assertEqual(json.loads(self.state.read_text())["deployment"], 9)
        app.sync()
        self.assertEqual(self.served, [self.src])
        self.data.clear()
        app.main("restore")
        self.assertEqual(self.served, [self.src, self.src])

    def test_reject_other_requests(self):
        for obj, field, value in [
            (self.item, "environment", "superset-verify"), (self.item, "creator", {"login": "unknown"}),
            (self.run, "event", "pull_request"), (self.run, "head_branch", "other"),
            (self.run, "display_title", "Superset verify · main"), (self.run, "conclusion", None),
            (self.run, "head_repository", {"full_name": "example/fork"}),
            (self.run, "head_sha", "b"*40), (self.run, "path", "another.yml"),
            (self.status, "state", "failure"), (self.status, "log_url", "https://example.org/"),
            (self.data["/git/ref/heads/main"]["object"], "sha", "c"*40),
        ]:
            with self.subTest(field=field), patch.dict(obj, {field: value}):
                app.sync()
                self.assertFalse(self.served)
                self.assertFalse(self.state.exists())

    def test_fail_closed_and_retry(self):
        with patch.dict(self.item["payload"], {"sha256": "0" * 64}), self.assertRaises(ValueError):
            app.sync()
        self.assertFalse(self.served)
        with patch.object(app, "publish", side_effect=RuntimeError), self.assertRaises(RuntimeError):
            app.sync()
        self.assertFalse(self.state.exists())
        app.sync()
        self.assertEqual(self.served, [self.src])


class _FakeQuery:
    def __init__(self, items):
        self._items = list(items)

    def filter_by(self, **kwargs):
        return _FakeQuery([
            item for item in self._items
            if all(getattr(item, k, None) == v for k, v in kwargs.items())
        ])

    def filter(self, *predicates):
        return _FakeQuery([item for item in self._items if all(pred(item) for pred in predicates)])

    def one_or_none(self):
        if len(self._items) > 1:
            raise AssertionError(f"Expected at most 1 item, found {len(self._items)}")
        return self._items[0] if self._items else None


class _FakeSession:
    def __init__(self):
        self.store = {}
        self.committed = False
        self._seq = 0

    def add(self, obj):
        self.store.setdefault(type(obj), []).append(obj)

    def flush(self):
        for items in self.store.values():
            for obj in items:
                if getattr(obj, "id", None) is None:
                    self._seq += 1
                    obj.id = self._seq

    def commit(self):
        self.flush()
        self.committed = True

    def query(self, model):
        return _FakeQuery(self.store.get(model, []))


class _FakeField:
    def __init__(self, name):
        self.name = name

    def __eq__(self, value):
        return lambda obj: getattr(obj, self.name, None) == value

    def in_(self, values):
        allowed = set(values)
        return lambda obj: getattr(obj, self.name, None) in allowed


class _FakeDatabase:
    def __init__(self, database_name, expose_in_sqllab=False):
        self.id = None
        self.database_name = database_name
        self.expose_in_sqllab = expose_in_sqllab
        self.sqlalchemy_uri = None

    def set_sqlalchemy_uri(self, uri):
        self.sqlalchemy_uri = uri


class _FakeSqlaTable:
    def __init__(self, schema, table_name, database, main_dttm_col=None):
        self.id = None
        self.database = database
        self.database_id = database.id
        self.schema = schema
        self.table_name = table_name
        self.main_dttm_col = main_dttm_col
        self.description = ""
        self.sql = None
        self.columns = []
        self.metrics = []
        self.filter_select_enabled = False

    def get_perm(self):
        return f"[{self.database.database_name}].[{self.table_name}](id:{self.id})"


class _FakeColumn:
    def __init__(self, column_name, table):
        self.id = None
        self.column_name = column_name
        self.table = table
        table.columns.append(self)


class _FakeMetric:
    def __init__(self, metric_name, table):
        self.id = None
        self.metric_name = metric_name
        self.table = table
        table.metrics.append(self)


class _FakeSlice:
    datasource_id = _FakeField("datasource_id")
    slice_name = _FakeField("slice_name")

    def __init__(self, slice_name, datasource_id, datasource_type, datasource_name):
        self.id = None
        self.uuid = uuid.uuid4()
        self.slice_name = slice_name
        self.datasource_id = datasource_id
        self.datasource_type = datasource_type
        self.datasource_name = datasource_name
        self.viz_type = None
        self.params = "{}"
        self.description = ""


class _FakeDashboard:
    def __init__(self, slug, dashboard_title):
        self.id = None
        self.slug = slug
        self.dashboard_title = dashboard_title
        self.published = False
        self.slices = []
        self.position_json = "{}"
        self.json_metadata = "{}"
        self.css = ""


class _FakeSecurity:
    def __init__(self):
        self.grants = []

    def find_role(self, name):
        return name

    def add_permission_view_menu(self, perm, view_menu):
        return (perm, view_menu)

    def add_permission_role(self, role, perm):
        self.grants.append((role, perm))


class ProvisionMultiDashboardTests(unittest.TestCase):
    def test_release_size_and_uri_builder(self):
        source_path = Path(provision.__file__)
        self.assertLessEqual(source_path.stat().st_size, app.LIMIT)
        uri = provision.operational_db_uri({
            "MTA_OP_PGHOST": "pg.internal",
            "MTA_OP_PGPORT": "5433",
            "MTA_OP_PGDATABASE": "mta",
            "MTA_OP_PGUSER": "mta_grafana",
            "MTA_OP_PGPASSWORD": "p@ss/word:1",
        })
        self.assertEqual(uri, "postgresql+psycopg2://mta_grafana:p%40ss%2Fword%3A1@pg.internal:5433/mta")
        self.assertEqual(
            provision.operational_db_uri({"MTA_OP_DB_URI": "postgresql+psycopg2://ro@db:5432/mta"}),
            "postgresql+psycopg2://ro@db:5432/mta",
        )

    def test_virtual_sql_clean(self):
        queries = provision.operational_sql_definitions()
        expected = {
            "superset_etl_ridership_daily", "superset_etl_ridership_hourly",
            "superset_etl_fare_class", "superset_etl_gtfs_hourly",
            "superset_elt_ridership_daily", "superset_elt_ridership_hourly",
            "superset_elt_fare_class", "superset_elt_gtfs_hourly",
            "superset_ml_forecast", "superset_ml_clusters", "superset_ml_metrics",
            "superset_live_gtfs_minute", "superset_live_stream_batches",
        }
        self.assertEqual(set(queries), expected)
        for name, sql in queries.items():
            with self.subTest(dataset=name):
                self.assertTrue(sql.startswith("SELECT"))
                self.assertFalse(sql.endswith(";"))

    def test_publish_four_dashboards_and_validate_metadata(self):
        session = _FakeSession()
        fake_db = type("_FakeDB", (), {"session": session})()
        sec = _FakeSecurity()
        buf = io.StringIO()
        with patch.multiple(
            provision,
            create=True,
            db=fake_db,
            security_manager=sec,
            Database=_FakeDatabase,
            SqlaTable=_FakeSqlaTable,
            TableColumn=_FakeColumn,
            SqlMetric=_FakeMetric,
            Slice=_FakeSlice,
            Dashboard=_FakeDashboard,
        ), patch("sys.stdout", buf):
            dashboards = provision.publish()
            # Idempotent second run must reuse existing records without duplicates.
            dashboards_second = provision.publish()

        self.assertTrue(session.committed)
        self.assertEqual([d.slug for d in dashboards], list(provision.DASHBOARD_SLUGS))
        self.assertEqual([d.id for d in dashboards], [d.id for d in dashboards_second])

        tables_by_id = {t.id: t for t in session.store[_FakeSqlaTable]}
        by_slug = {d.slug: d for d in dashboards}
        self.assertEqual(json.loads(by_slug["mta-nyc-ridership"].json_metadata)["refresh_frequency"], 0)
        self.assertEqual(json.loads(by_slug["mta-nyc-etl"].json_metadata)["refresh_frequency"], 0)
        self.assertEqual(json.loads(by_slug["mta-nyc-elt"].json_metadata)["refresh_frequency"], 0)
        self.assertEqual(json.loads(by_slug["mta-nyc-live-gtfs"].json_metadata)["refresh_frequency"], 30)

        for slug, dash in by_slug.items():
            with self.subTest(dashboard=slug):
                self.assertTrue(dash.published)
                slice_ids = {s.id for s in dash.slices}
                layout = json.loads(dash.position_json)
                root_children = layout["ROOT_ID"]["children"]
                self.assertEqual(root_children, ["GRID_ID"])
                grid_children = layout["GRID_ID"]["children"]
                self.assertTrue(grid_children)
                # Portal switcher bar must sit at the top of GRID_ID (above TABS/KPIs), never duplicated inside tabs.
                nav_rows = [
                    nid for nid, node in layout.items()
                    if isinstance(node, dict) and node.get("type") == "MARKDOWN" and "mta-nav" in node.get("meta", {}).get("code", "")
                ]
                self.assertEqual(len(nav_rows), 1)
                self.assertEqual(layout[grid_children[0]]["children"], nav_rows)
                nav_html = layout[nav_rows[0]]["meta"]["code"]
                self.assertEqual(nav_html.count("mta-nav-ext"), 3)
                self.assertIn("Analisis Harian (ELT)", nav_html)
                self.assertIn("Batch (ETL)", nav_html)
                if slug != "mta-nyc-live-gtfs":
                    self.assertEqual(layout[grid_children[1]]["type"], "TABS")
                chart_nodes = [n for n in layout.values() if isinstance(n, dict) and n.get("type") == "CHART"]
                self.assertEqual({n["meta"]["chartId"] for n in chart_nodes}, slice_ids)
                meta = json.loads(dash.json_metadata)
                self.assertIn("#EDF2FA", meta["css"])
                self.assertIn("Plus Jakarta Sans", meta["css"])
                self.assertIn("mta-ico-train", meta["css"])
                self.assertNotIn("gradient(", meta["css"])
                self.assertIn("--ease-out", meta["css"])
                self.assertIn("prefers-reduced-motion", meta["css"])
                self.assertIn('data-test="dashboard-filters-panel"', meta["css"])
                self.assertIn('data-test="filter-bar__apply-button"', meta["css"])
                self.assertIn(".editable-title::before", meta["css"])
                # Guard against main-thread stutter / rc-motion conflicts on WebGL & ECharts tabs.
                self.assertNotIn("mtaTabEnter", meta["css"])
                self.assertNotIn("mtaPopoverIn", meta["css"])
                self.assertNotIn("mtaChipIn", meta["css"])
                self.assertNotIn("clip-path:", meta["css"])
                self.assertEqual(meta["label_colors"]["ETL"], "#0039A6")
                self.assertEqual(meta["label_colors"]["ELT"], "#0F766E")
                self.assertEqual(meta["map_label_colors"]["Manhattan"], "#0039A6")
                filters_by_id = {f["id"]: f for f in meta["native_filter_configuration"]}
                if slug in ("mta-nyc-etl", "mta-nyc-elt"):
                    pipe = "etl" if slug.endswith("etl") else "elt"
                    self.assertEqual(
                        filters_by_id[f"NATIVE_FILTER-{pipe}-station"]["cascadeParentIds"],
                        [f"NATIVE_FILTER-{pipe}-borough"],
                    )
                    # ML tab uses Streamlit-like simple dropdowns (Pilih Tanggal + Jam), no conflicting horizon bucket.
                    ml_tab_filters = [
                        flt for flt in meta["native_filter_configuration"]
                        if "TAB-ml" in flt.get("scope", {}).get("rootPath", [])
                    ]
                    self.assertTrue(ml_tab_filters)
                    for flt in ml_tab_filters:
                        self.assertNotEqual(flt["filterType"], "filter_time")
                    self.assertNotIn(f"NATIVE_FILTER-{pipe}-ml-bucket", filters_by_id)
                    charts_by_name = {s.slice_name: s.id for s in dash.slices}
                    date_flt = filters_by_id[f"NATIVE_FILTER-{pipe}-ml-date"]
                    hour_flt = filters_by_id[f"NATIVE_FILTER-{pipe}-ml-hour"]
                    # Selecting 1 date keeps 30-day trend intact; selecting 1 hour keeps 24h curve & daily total intact,
                    # while updating Perkiraan / Jam, Jam Padat (≥P80), and Top 6 Stasiun Tersibuk.
                    self.assertIn(charts_by_name["Prediksi Harian (30 Hari)"], date_flt["scope"]["excluded"])
                    self.assertIn(charts_by_name["Prediksi 24 Jam vs Baseline & P80"], hour_flt["scope"]["excluded"])
                    self.assertIn(charts_by_name["Perkiraan / Hari"], hour_flt["scope"]["excluded"])
                    self.assertIn(charts_by_name["Perkiraan / Jam"], hour_flt["chartsInScope"])
                    self.assertIn(charts_by_name["Jam Padat (≥P80)"], hour_flt["chartsInScope"])
                    self.assertIn(charts_by_name["Top 6 Stasiun Tersibuk (Prediksi / Jam)"], hour_flt["chartsInScope"])
                    curve_params = json.loads(
                        next(s for s in dash.slices if s.slice_name == "Prediksi 24 Jam vs Baseline & P80").params
                    )
                    self.assertEqual(curve_params["metrics"], ["net_predicted", "net_baseline", "net_peak_threshold"])
                    self.assertFalse(curve_params["showTooltipTotal"])
                for flt in meta["native_filter_configuration"]:
                    for target in flt["targets"]:
                        if not target:
                            continue
                        ds = tables_by_id[target["datasetId"]]
                        cols = {c.column_name: c for c in ds.columns}
                        col_name = target["column"]["name"]
                        self.assertIn(col_name, cols)
                        self.assertTrue(cols[col_name].filterable)
                for slc in dash.slices:
                    self.assertFalse(slc.slice_name.startswith(("[ETL]", "[ELT]", "[LIVE]")))
                    params = json.loads(slc.params)
                    if slc.viz_type == "big_number_total" and slug != "mta-nyc-ridership":
                        self.assertLessEqual(len(slc.slice_name), 22, slc.slice_name)
                    if slc.viz_type == "big_number_total":
                        self.assertLessEqual(params["header_font_size"], 0.35)
                        self.assertLessEqual(params["subheader_font_size"], 0.14)
                    if slc.viz_type == "handlebars":
                        tpl = params.get("handlebarsTemplate", "")
                        self.assertTrue(tpl.strip())
                        # Guard against internal infrastructure jargon leaking into Bos-facing cards.
                        for forbidden in ("DuckDB", "MinIO", "Skema public", "Skema etl", "holdout kronologis", "telemetri", "CHAMPION", "PostgreSQL", "DEV. JADWAL"):
                            self.assertNotIn(forbidden, tpl, f"Forbidden jargon '{forbidden}' in {slc.slice_name}")
                    if slc.viz_type == "deck_scatter":
                        self.assertIn("World_Light_Gray_Base", params.get("mapbox_style", ""))
                        self.assertFalse(params.get("autozoom", True))
                    if slc.slice_name == "Keterlambatan Kereta (ETL vs ELT)":
                        self.assertGreaterEqual(params["row_limit"], 3000)
                    if slc.slice_name == "Riwayat Performa Model Prediksi":
                        self.assertIn("trained_at", params["groupby"])
                        self.assertEqual(params["timeseries_limit_metric"], "trained_epoch")
                    if slc.slice_name in ("Top 12 Jalur Subway Terlambat (Menit)", "Stasiun Paling Terlambat"):
                        self.assertTrue(
                            any(
                                f.get("subject") == "delay_observations" and f.get("operator") == ">" and f.get("comparator") == 0
                                for f in params.get("adhoc_filters", [])
                            ),
                            f"Missing delay_observations > 0 filter in {slc.slice_name}",
                        )
                    if slc.slice_name == "Stasiun Paling Terlambat":
                        self.assertNotIn("delay_bar_pct", params.get("metrics", []))
                    ds = tables_by_id[slc.datasource_id]
                    col_names = {c.column_name for c in ds.columns}
                    metric_names = {m.metric_name for m in ds.metrics}
                    if "metric" in params:
                        self.assertIn(params["metric"], metric_names)
                    for m in params.get("metrics", []):
                        self.assertIn(m, metric_names)
                    if "x_axis" in params:
                        self.assertIn(params["x_axis"], col_names)
                    gb = params.get("groupby", [])
                    for g in ([gb] if isinstance(gb, str) else gb):
                        self.assertIn(g, col_names)
                if slug in ("mta-nyc-etl", "mta-nyc-elt"):
                    viz_set = {s.viz_type for s in dash.slices}
                    self.assertTrue({"deck_scatter", "pie", "handlebars"} <= viz_set)
                    self.assertNotIn("heatmap_v2", viz_set)
                    self.assertNotIn("Jam Padat (%)", {s.slice_name for s in dash.slices})
                    self.assertIn("Distribusi Penumpang Harian per Stasiun", {s.slice_name for s in dash.slices})
                    self.assertIn("Ringkasan Eksekutif", {s.slice_name for s in dash.slices})
                    self.assertFalse(meta["expand_filters"])
                if slug == "mta-nyc-live-gtfs":
                    self.assertIn("gauge_chart", {s.viz_type for s in dash.slices})

        # Existing operational DB password must not be wiped when MTA_OP_PGPASSWORD is unset.
        op_db_obj = next(d for d in session.store[_FakeDatabase] if d.database_name == provision.OP_DATABASE)
        op_db_obj.set_sqlalchemy_uri("postgresql+psycopg2://mta_grafana:existing-secret@pg:5432/mta")
        with patch.multiple(provision, create=True, db=fake_db, Database=_FakeDatabase):
            provision.operational_database_connection(env={"MTA_OP_PGHOST": "pg", "MTA_OP_PGUSER": "mta_grafana"})
        self.assertEqual(op_db_obj.sqlalchemy_uri, "postgresql+psycopg2://mta_grafana:existing-secret@pg:5432/mta")


        # Forecast delta formatting must not overflow to +###.#% on extreme station-hour ratios,
        # and peak station counts must only display when filtered to a single day + single hour.
        forecast_ds = next(t for t in session.store[_FakeSqlaTable] if t.table_name == "superset_ml_forecast")
        fc_metrics = {m.metric_name: m.expression for m in forecast_ds.metrics}
        for key in ("daily_delta_fmt", "hourly_delta_fmt"):
            self.assertIn("FMSG999,990.0", fc_metrics[key])
            self.assertNotIn("FMSG990.0", fc_metrics[key])
        self.assertIn("COUNT(DISTINCT forecast_day) = 1", fc_metrics["peak_ctx_fmt"])

        # Production Superset CSP must allow 'unsafe-eval' for Superset's built-in handlebars viz plugin
        # and ignore anonymous PUT /api/v1/dashboard/<id>/colors to prevent 401 -> /login/ redirects.
        k8s_cfg = (Path(provision.__file__).parent / "k8s" / "superset_config.py").read_text(encoding="utf-8")
        self.assertIn("'unsafe-eval'", k8s_cfg)
        self.assertIn("https://server.arcgisonline.com", k8s_cfg)
        self.assertIn("_DASHBOARD_COLORS_RE", k8s_cfg)
        self.assertIn("/colors", k8s_cfg)


if __name__ == "__main__":
    unittest.main()
