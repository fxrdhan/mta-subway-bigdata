"""Dashboard Subway NYC: ridership patterns, stations, hourly patterns, a ridership prediction, and pipeline status.

Reads only from PostgreSQL with a read-only account (libpq environment variables PGHOST, PGUSER, ...).
The viewer picks the data source: the daily pipeline (schema public), the Week 10 ETL notebook (schema etl),
or the Week 11 ELT notebook (schema elt). The read-only account needs USAGE and SELECT on each schema.
Run: streamlit run streamlit_app.py
"""
from __future__ import annotations

import datetime as dt
import io

import joblib
import numpy as np
import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st
from pandas.tseries.holiday import USFederalHolidayCalendar

st.set_page_config(page_title="Dashboard Subway NYC", page_icon="🚇", layout="wide")
DAY_NAMES = {1: "Senin", 2: "Selasa", 3: "Rabu", 4: "Kamis", 5: "Jumat", 6: "Sabtu", 7: "Minggu"}
COLORS = {"OMNY": "#1EA185", "MetroCard": "#F29B26", "weekday": "#445469", "weekend": "#BD392F"}

# Data sources, keyed by schema. Schema names are only ever taken from these keys, never from user input.
# The run log and quality tables use slightly different column names in each pipeline.
SOURCES = {
    "public": {"label": "Pipeline harian (ELT)", "about": "pipeline ELT harian kelompok (CronJob mta-batch-elt)",
               "runs": "days_fetched, rows_fetched, coalesce(message, months_built) AS keterangan", "rule": "tag"},
    "etl": {"label": "Tugas Minggu 10 · ETL", "about": "notebook ETL Tugas Minggu 10",
            "runs": "stage, days_extracted, rows_extracted, coalesce(message, months_loaded) AS keterangan", "rule": "rule"},
    "elt": {"label": "Tugas Minggu 11 · ELT", "about": "notebook ELT Tugas Minggu 11",
            "runs": "stage, days_extracted, rows_extracted, files_loaded, "
                    "coalesce(message, months_transformed) AS keterangan", "rule": "rule"},
}
REQUIRED = {"dim_station", "fact_ridership_daily_station", "fact_ridership_hourly", "pipeline_run", "quality_month"}


@st.cache_resource
def connection() -> psycopg.Connection:
    return psycopg.connect(application_name="mta-app", autocommit=True)


@st.cache_data(ttl=600, show_spinner=False)
def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    with connection().cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


@st.cache_resource(ttl=3600, show_spinner=False)
def current_model() -> dict | None:
    rows = query("SELECT artifact FROM public.ml_model WHERE is_current ORDER BY trained_at DESC LIMIT 1")
    return joblib.load(io.BytesIO(bytes(rows.iloc[0, 0]))) if len(rows) else None


def schema_tables() -> dict[str, set[str]]:
    """Tables of each source schema that the account can use."""
    rows = query("SELECT schemaname::text, array_agg(tablename::text) FROM pg_tables "
                 "WHERE schemaname = ANY(%s) AND has_schema_privilege(schemaname, 'USAGE') GROUP BY 1", (list(SOURCES),))
    return {schema: set(tables) for schema, tables in rows.itertuples(index=False)}


def fmt(n: float) -> str:
    return f"{n:,.0f}".replace(",", ".")


def overview(s: str) -> None:
    daily = query("SELECT day, sum(ridership)::bigint AS total, sum(omny_ridership)::bigint AS omny "
                  f"FROM {s}.fact_ridership_daily_station GROUP BY day ORDER BY day")
    daily["day"] = pd.to_datetime(daily["day"])
    last = daily["day"].max()
    week = daily[daily["day"] > last - pd.Timedelta(days=7)]["total"].sum()
    prev = daily[(daily["day"] <= last - pd.Timedelta(days=7)) & (daily["day"] > last - pd.Timedelta(days=14))]["total"].sum()
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Data terakhir", f"{last:%d %b %Y}")
    c2.metric("Penumpang 7 hari terakhir", fmt(week), f"{(week / prev - 1) * 100:+.1f}% dari minggu sebelumnya" if prev else None)
    c3.metric("Rata-rata per hari (30 hari)", fmt(daily.tail(30)["total"].mean()))
    c4.metric("Pangsa OMNY (30 hari)", f"{daily.tail(30)['omny'].sum() / daily.tail(30)['total'].sum() * 100:.1f}%")

    start, end = st.slider("Rentang tanggal", min_value=daily["day"].min().date(), max_value=last.date(),
                           value=(max(daily["day"].min().date(), last.date() - dt.timedelta(days=180)), last.date()),
                           format="DD MMM YYYY", key=f"range_{s}")
    view = daily[(daily["day"].dt.date >= start) & (daily["day"].dt.date <= end)].copy()
    view["MetroCard"] = view["total"] - view["omny"]
    long = view.rename(columns={"omny": "OMNY"}).melt("day", ["OMNY", "MetroCard"], var_name="Metode", value_name="Penumpang")
    fig = px.area(long, x="day", y="Penumpang", color="Metode", color_discrete_map=COLORS,
                  labels={"day": "Tanggal"}, title="Penumpang harian menurut metode pembayaran")
    fig.update_layout(hovermode="x unified", legend_title_text="")
    st.plotly_chart(fig, use_container_width=True)


def stations(s: str, tables: set[str]) -> None:
    data = query(
        "SELECT s.station_complex_id, s.station_complex, s.borough, s.latitude, s.longitude, "
        f"avg(d.ridership)::double precision AS rata_harian FROM {s}.dim_station s JOIN {s}.fact_ridership_daily_station d "
        f"USING (station_complex_id) WHERE d.day > (SELECT max(day) - 30 FROM {s}.fact_ridership_daily_station) "
        "GROUP BY s.station_complex_id, s.station_complex, s.borough, s.latitude, s.longitude "
        "ORDER BY rata_harian DESC")
    left, right = st.columns([3, 2])
    with left:
        fig = px.scatter_map(data, lat="latitude", lon="longitude", size="rata_harian", color="rata_harian",
                             hover_name="station_complex", hover_data={"borough": True, "rata_harian": ":,.0f",
                                                                       "latitude": False, "longitude": False},
                             color_continuous_scale="OrRd", size_max=28, zoom=9.6, height=560,
                             center={"lat": float(data["latitude"].mean()), "lon": float(data["longitude"].mean())},
                             map_style="carto-positron", title="Rata-rata penumpang harian per kompleks stasiun (30 hari)")
        fig.update_layout(coloraxis_colorbar_title="Penumpang")
        st.plotly_chart(fig, use_container_width=True)
    with right:
        top = data.head(15).iloc[::-1]
        fig = px.bar(top, x="rata_harian", y="station_complex", orientation="h", title="15 stasiun tersibuk",
                     labels={"rata_harian": "Rata-rata harian", "station_complex": ""}, color_discrete_sequence=["#BD392F"])
        st.plotly_chart(fig, use_container_width=True)

    choice = st.selectbox("Pilih stasiun", data["station_complex"] + " · " + data["borough"], index=0, key=f"station_{s}")
    sid = data.loc[(data["station_complex"] + " · " + data["borough"]) == choice, "station_complex_id"].iloc[0]
    a, b = st.columns(2)
    if "mart_station_hour_profile" in tables:
        profile = query(f"SELECT day_type, hour_of_day, mean_ridership FROM {s}.mart_station_hour_profile "
                        "WHERE station_complex_id = %s ORDER BY hour_of_day", (sid,))
        fig = px.line(profile, x="hour_of_day", y="mean_ridership", color="day_type", markers=True,
                      color_discrete_map=COLORS, title="Profil per jam (rata-rata seluruh data)",
                      labels={"hour_of_day": "Jam", "mean_ridership": "Rata-rata penumpang", "day_type": ""})
        a.plotly_chart(fig, use_container_width=True)
    else:
        # The notebook pipelines keep hourly facts for the whole network only, so the station profile is per weekday.
        profile = query("SELECT extract(isodow FROM day)::int AS dow, avg(ridership)::double precision AS mean_ridership "
                        f"FROM {s}.fact_ridership_daily_station WHERE station_complex_id = %s GROUP BY 1 ORDER BY 1", (sid,))
        profile["hari"] = profile["dow"].map(DAY_NAMES)
        fig = px.bar(profile, x="hari", y="mean_ridership", title="Profil per hari (rata-rata seluruh data)",
                     labels={"hari": "", "mean_ridership": "Rata-rata penumpang"}, color_discrete_sequence=["#445469"])
        a.plotly_chart(fig, use_container_width=True)
        a.caption("Profil per jam tiap stasiun hanya disimpan pipeline harian; sumber ini menyimpan fakta per jam "
                  "untuk seluruh jaringan (tab Pola jam).")
    series = query(f"SELECT day, ridership FROM {s}.fact_ridership_daily_station WHERE station_complex_id = %s ORDER BY day",
                   (sid,))
    fig = px.line(series, x="day", y="ridership", title="Penumpang harian", labels={"day": "Tanggal", "ridership": "Penumpang"},
                  color_discrete_sequence=["#445469"])
    b.plotly_chart(fig, use_container_width=True)


def hourly_patterns(s: str) -> None:
    weeks = st.select_slider("Periode", options=[4, 8, 13, 26, 52], value=8, format_func=lambda w: f"{w} minggu terakhir")
    heat = query(
        f"WITH h AS (SELECT hour, sum(ridership) AS r FROM {s}.fact_ridership_hourly "
        f"WHERE hour > (SELECT max(hour) FROM {s}.fact_ridership_hourly) - make_interval(weeks => %s) GROUP BY hour) "
        "SELECT extract(isodow FROM hour)::int AS dow, extract(hour FROM hour)::int AS jam, avg(r)::double precision AS r "
        "FROM h GROUP BY 1, 2 ORDER BY 1, 2", (weeks,))
    grid = heat.pivot(index="dow", columns="jam", values="r").rename(index=DAY_NAMES)
    fig = px.imshow(grid, aspect="auto", color_continuous_scale="OrRd", labels={"x": "Jam", "y": "", "color": "Penumpang"},
                    title="Rata-rata penumpang seluruh jaringan per jam dan hari")
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Jam sibuk pagi dan sore di hari kerja terlihat jelas; akhir pekan lebih landai dan bergeser ke siang.")


def prediction(s: str) -> None:
    art = current_model()
    if art is None:
        st.info("Model belum tersedia. Model dilatih mingguan dari data silver oleh job pelatihan.")
        return
    if s != "public":
        st.caption("Model prediksi dilatih mingguan dari data silver pipeline harian, sehingga sama untuk semua sumber data.")
    names = art["station_names"]
    options = sorted(art["station_mean"].index, key=lambda s: names.get(s, s))
    c1, c2, c3 = st.columns([3, 2, 2])
    sid = c1.selectbox("Stasiun", options, format_func=lambda s: names.get(s, s))
    day = c2.date_input("Tanggal", value=art["data_end"].date() + dt.timedelta(days=1))
    hour = c3.slider("Jam", 0, 23, 8)

    hours = pd.DataFrame({"hour": range(24)})
    holidays = USFederalHolidayCalendar().holidays(pd.Timestamp(day), pd.Timestamp(day))
    dow = pd.Timestamp(day).isoweekday()
    day_type = "weekend" if dow >= 6 else "weekday"
    x = pd.DataFrame({
        "station_mean": art["station_mean"][sid],
        "profile_mean": [art["profile"].get((sid, day_type, h), np.nan) for h in hours["hour"]],
        "hour": hours["hour"], "dow": dow, "month": day.month, "is_holiday": int(len(holidays) > 0),
    })[art["features"]]
    hours["Prediksi model"] = np.clip(art["model"].predict(x), 0, None)
    hours["Rata-rata profil"] = x["profile_mean"]

    m1, m2, m3 = st.columns(3)
    m1.metric(f"Prediksi pukul {hour:02d}.00", fmt(hours.loc[hour, "Prediksi model"]) + " penumpang")
    m2.metric("Total prediksi sehari", fmt(hours["Prediksi model"].sum()))
    m3.metric("Hari", f"{DAY_NAMES[dow]}{' (libur nasional AS)' if len(holidays) else ''}")
    long = hours.melt("hour", ["Prediksi model", "Rata-rata profil"], var_name="Seri", value_name="Penumpang")
    fig = px.line(long, x="hour", y="Penumpang", color="Seri", markers=True, labels={"hour": "Jam"},
                  color_discrete_sequence=["#BD392F", "#8D98A9"], title=f"Prediksi per jam, {names.get(sid, sid)}, {day:%d %b %Y}")
    fig.add_vline(x=hour, line_dash="dot", line_color="#445469")
    fig.update_layout(legend_title_text="")
    st.plotly_chart(fig, use_container_width=True)
    m = art["metrics"]
    st.caption(f"Model: HistGradientBoosting (loss Poisson) dari data silver {art['data_start']:%d %b %Y} sampai "
               f"{art['data_end']:%d %b %Y}. Uji pada {m['holdout_days']} hari terakhir: MAE {m['mae']:.1f} penumpang per jam "
               f"per stasiun (rata-rata profil saja: {m['baseline_profile_mae']:.1f}), R² {m['r2']:.3f}.")


def pipeline_status(s: str) -> None:
    runs = query(f"SELECT status, started_at, finished_at, {SOURCES[s]['runs']} FROM {s}.pipeline_run "
                 "ORDER BY started_at DESC LIMIT 10")
    st.subheader("Run terakhir")
    st.dataframe(runs, hide_index=True, use_container_width=True)
    rule = SOURCES[s]["rule"]
    quality = query(f"SELECT to_char(month, 'YYYY-MM') AS bulan, {rule} AS tag, rows FROM {s}.quality_month "
                    f"WHERE rows > 0 ORDER BY month, {rule}")
    st.subheader("Temuan kualitas data per bulan")
    st.dataframe(quality.pivot(index="bulan", columns="tag", values="rows").fillna(0).astype(int), use_container_width=True)
    st.caption("negative_transfers dan station_mode_mismatch diperbaiki otomatis; dst_transition_hour hanya ditandai. "
               "Aturan lain menghentikan run bila dilanggar sehingga dashboard tetap memakai data terakhir yang valid.")


st.title("Dashboard Subway NYC")
tables = schema_tables()
available = [s for s in SOURCES if REQUIRED <= tables.get(s, set())]
if not available:
    st.error("Tidak ada sumber data yang dapat dibaca.")
    st.stop()
wanted = st.query_params.get("sumber", "public")
source = st.radio("Sumber data", available, index=available.index(wanted) if wanted in available else 0,
                  format_func=lambda s: SOURCES[s]["label"], horizontal=True)
st.query_params["sumber"] = source
last_run = query(f"SELECT max(started_at) FROM {source}.pipeline_run WHERE status = 'success'").iloc[0, 0]
note = "" if source == "public" or pd.isna(last_run) else (
    f" Skema `{source}` berisi hasil run terakhir notebook ({pd.Timestamp(last_run).tz_convert('UTC'):%d %b %Y %H.%M} UTC) "
    "dan tidak diperbarui otomatis.")
st.caption(f"Data MTA Subway Hourly Ridership (data.ny.gov), diolah {SOURCES[source]['about']} · kelompok Smile · "
           f"Big Data TK47G06.{note}")
tabs = st.tabs(["Ringkasan", "Stasiun", "Pola jam", "Prediksi", "Pipeline"])
with tabs[0]:
    overview(source)
with tabs[1]:
    stations(source, tables[source])
with tabs[2]:
    hourly_patterns(source)
with tabs[3]:
    prediction(source)
with tabs[4]:
    pipeline_status(source)
