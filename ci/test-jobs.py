"""Exercise the real entrypoints against a disposable database and synthetic MTA inputs."""
import datetime as dt
import io
import math
import os
from pathlib import Path
import sys
import time
from unittest.mock import patch

import psycopg
import pyarrow as pa

from mta_pipeline import soda

DAYS = 35
START = dt.date(2026, 1, 19)
STATIONS = 4
ROWS = DAYS * STATIONS * 24


def input_day(day):
    rows = []
    for n in range(STATIONS):
        for hour in range(24):
            count = 20 + 5*n + hour + (250 if hour == 7 + n*3 else 0) + day.weekday()
            rows.append((dt.datetime.combine(day, dt.time(hour)), "subway", str(n), f"Station {n}",
                         "Queens", "omny", "OMNY - Full Fare", count, 1, 40.72, -73.92,
                         "POINT (-73.92 40.72)"))
    return pa.Table.from_pylist([dict(zip(soda.COLUMNS, row)) for row in rows], schema=soda.SCHEMA)


def batch(pg):
    from mta_pipeline import __main__ as job

    tables = {START + dt.timedelta(i): input_day(START + dt.timedelta(i)) for i in range(DAYS)}
    revision = dt.datetime(2026, 3, 1, tzinfo=dt.timezone.utc)
    stats = {d: soda.DayStats(len(t), int(sum(t["ridership"].to_pylist())), len(t), revision)
             for d, t in tables.items()}
    stops = [(str(n), str(n), f"Stop {n}", f"Station {n}", "A") for n in range(STATIONS)]
    with patch.object(soda, "day_stats", return_value=stats), \
         patch.object(soda, "fetch_day", side_effect=lambda day, count: tables[day]) as fetch, \
         patch.object(soda, "fetch_gtfs_stops", return_value=stops):
        assert job.main([]) == 0
        assert job.main([]) == 0
        assert fetch.call_count == DAYS
    runs = pg.execute("SELECT status,days_fetched,rows_fetched FROM pipeline_run ORDER BY started_at").fetchall()
    assert runs == [("success", DAYS, ROWS), ("success", 0, 0)], runs
    values = pg.execute("SELECT count(*),sum(ridership),sum(transfers) FROM fact_ridership_hourly").fetchone()
    assert values == (DAYS * 24, sum(v.ridership for v in stats.values()), ROWS), values
    assert pg.execute("SELECT count(*) FROM dim_gtfs_stop").fetchone()[0] == STATIONS
    assert pg.execute("SELECT count(*) FROM silver_month").fetchone()[0] == 2
    assert pg.execute("SELECT count(*) FROM fact_ridership_daily_station").fetchone()[0] == DAYS*STATIONS
    print(f"PASS batch: {ROWS} raw rows, 2 months, {values[0]} hourly rows, {values[1]} rides, zero re-fetches")


def training(pg):
    import joblib
    from mta_pipeline import train

    assert train.main(["--days", str(DAYS)]) == 0
    rows = pg.execute("SELECT metrics,artifact FROM ml_model WHERE is_current").fetchall()
    assert len(rows) == 1
    metrics, blob = rows[0]
    assert metrics["train_rows"] + metrics["test_rows"] == ROWS
    assert metrics["holdout_days"] == 7
    numeric_vals = [v for k, v in metrics.items() if k != "gate_status"]
    assert all(isinstance(v, (int, float)) and math.isfinite(v) for v in numeric_vals), metrics
    assert str(metrics.get("gate_status", "")).startswith("promoted"), metrics
    clusters = pg.execute("SELECT count(*), count(DISTINCT cluster_id), min(peak_threshold) "
                          "FROM mart_station_cluster").fetchone()
    assert clusters[:2] == (STATIONS, 3) and clusters[2] > 0
    fc = pg.execute("SELECT count(*), min(horizon_day), max(horizon_day) FROM mart_ml_forecast").fetchone()
    assert fc == (STATIONS * train.DEFAULT_FORECAST_DAYS * 24, 1, train.DEFAULT_FORECAST_DAYS), fc
    mm = pg.execute("SELECT count(*), bool_and(is_current), bool_and(gate_passed) FROM mart_ml_metrics").fetchone()
    assert mm == (1, True, True), mm
    saved, = (Path(os.environ["LAKE"]) / "models" / "ridership").glob("*.joblib")
    assert saved.read_bytes() == bytes(blob)
    model = joblib.load(io.BytesIO(bytes(blob)))
    sample = train.pd.DataFrame(
        [[45.0, 50.0, 52.0, 8, 2, 0.5, 0.86, 0, 0, 0, 0, 0, 0, 1, 1.0]],
        columns=model["features"],
    )
    assert math.isfinite(float(model["model"].predict(sample)[0]))
    print("PASS training: saved model reloaded, prediction finite, 3 clusters, 30d forecast,", metrics)


if __name__ == "__main__":
    host = os.getenv("PGHOST", "")
    if not __debug__ or os.getenv("PGDATABASE") != "mta_ci_check" or \
            not (host in ("/socket", "127.0.0.1") or host.startswith("/tmp/tmp.")) or \
            not os.getenv("LAKE", "").startswith(("/scratch/", "/tmp/", "/private/tmp/")):
        raise SystemExit("Use an isolated test database and a local scratch lake")
    for attempt in range(45):
        try:
            connection = psycopg.connect(autocommit=True, connect_timeout=3)
            break
        except psycopg.OperationalError:
            if attempt == 44:
                raise
            time.sleep(1)
    with connection:
        if sys.argv[1] == "batch":
            assert connection.execute("SELECT to_regclass('pipeline_run')").fetchone()[0] is None
            batch(connection)
        elif sys.argv[1] == "training":
            assert connection.execute("SELECT count(*) FROM ml_model").fetchone()[0] == 0
            training(connection)
        else:
            raise SystemExit("Expected batch or training")
