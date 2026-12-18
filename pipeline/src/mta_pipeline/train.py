"""Trains the hourly ridership model from silver and stores it in MinIO and PostgreSQL.

Upgraded ML pipeline (v2):
- Blocked out-of-fold (leave-one-block-out, 5 chronological blocks) target encoding for station_mean,
  profile_mean, and dow_profile_mean inside train_df, keeping the 28-day holdout test set strictly unseen.
- Future-date-safe features: cyclical seasonality (month_sin/cos), US federal holidays, bridge & post-holiday
  flags, borough, K-Means station cluster_id (k=3, fit on train only during holdout), and trailing 28-day
  station trend ratio.
- Deterministic HistGradientBoostingRegressor (loss="poisson", early_stopping=False) with native categoricals.
- Extended metrics (MAE, RMSE, WMAPE, R2, Peak Precision/Recall/F1, Silhouette k=2..5) + Champion-Challenger
  promotion gate.
- Batch Prediction generator (default 30 days ahead -> 1/3/7/14/30d filters) persisted to `mart_ml_forecast`
  and `mart_ml_metrics`.

Usage: python -m mta_pipeline.train [--days 730] [--forecast-days 30]
"""
from __future__ import annotations

import argparse
import datetime as dt
import gc
import io
import json
import logging
import math
import pathlib
import sys
import uuid

import joblib
import numpy as np
import pandas as pd
from pandas.tseries.holiday import AbstractHolidayCalendar, USFederalHolidayCalendar
from sklearn.cluster import KMeans
from sklearn.decomposition import PCA
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import (
    f1_score,
    mean_absolute_error,
    precision_score,
    r2_score,
    recall_score,
    root_mean_squared_error,
    silhouette_score,
)

from . import db, lake
from .config import Settings

log = logging.getLogger("mta_pipeline.train")
NAME = "ridership_hourly_hgb"
MODEL_VERSION = 2
FEATURES = [
    "station_mean",
    "profile_mean",
    "dow_profile_mean",
    "hour",
    "dow",
    "month_sin",
    "month_cos",
    "is_holiday",
    "holiday_tier",
    "is_bridge_day",
    "is_post_holiday",
    "is_post_peak_holiday",
    "borough",
    "cluster_id",
    "recent_28d_ratio",
]
CATEGORICAL_FEATURES = ["dow", "holiday_tier", "borough", "cluster_id"]
MINOR_HOLIDAY_NAMES = {
    "Birthday of Martin Luther King, Jr.",
    "Washington's Birthday",
    "Juneteenth National Independence Day",
    "Columbus Day",
    "Veterans Day",
}
MAJOR_HOLIDAY_NAMES = {
    "New Year's Day",
    "Memorial Day",
    "Independence Day",
    "Labor Day",
}
PEAK_HOLIDAY_NAMES = {
    "Thanksgiving Day",
    "Christmas Day",
}


def _sub_holiday_calendar(names: set[str]) -> AbstractHolidayCalendar:
    rules = [r for r in USFederalHolidayCalendar.rules if r.name in names]
    return type("_SubUSCalendar", (AbstractHolidayCalendar,), {"rules": rules})()


_MINOR_CAL = _sub_holiday_calendar(MINOR_HOLIDAY_NAMES)
_MAJOR_CAL = _sub_holiday_calendar(MAJOR_HOLIDAY_NAMES)
_PEAK_CAL = _sub_holiday_calendar(PEAK_HOLIDAY_NAMES)
HOLDOUT_DAYS = 28
PEAK_QUANTILE = 0.80
DEFAULT_FORECAST_DAYS = 30
GATE_MAX_MAE_RATIO = 1.15
GATE_MAX_F1_DROP = 0.08
CLUSTER_NAMES = {0: "Commercial core", 1: "Mixed and transfer hubs", 2: "Residential"}
CLUSTER_LABELS_ID = {
    0: "Kawasan Perkantoran",
    1: "Pusat Transit",
    2: "Kawasan Permukiman",
}


def station_hours(con, settings: Settings, days: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Zero-filled station x hour totals over up to the last `days` days of silver, plus station metadata."""
    glob = lake.silver_glob(settings)
    meta = con.execute(
        f"""
        SELECT station_complex_id,
               arg_max(station_complex, transit_timestamp) AS station_complex,
               coalesce(arg_max(borough, transit_timestamp), 'Unknown') AS borough
        FROM read_parquet('{glob}')
        GROUP BY 1
        ORDER BY 1
        """
    ).df()

    sql = f"""
        WITH h AS (SELECT station_complex_id, transit_timestamp AS ts, sum(ridership) AS r
                   FROM read_parquet('{glob}') GROUP BY ALL),
             span AS (SELECT min(ts) AS a, max(ts) AS b FROM h),
             hours AS (SELECT unnest(generate_series(
                           greatest((SELECT a FROM span), (SELECT b FROM span) - INTERVAL {days} DAY + INTERVAL 1 HOUR),
                           (SELECT b FROM span), INTERVAL 1 HOUR)) AS ts),
             st AS (SELECT station_complex_id,
                           coalesce(arg_max(borough, transit_timestamp), 'Unknown') AS borough
                    FROM read_parquet('{glob}') GROUP BY 1)
        SELECT st.station_complex_id AS station,
               st.borough AS borough,
               hours.ts,
               coalesce(h.r, 0)::FLOAT AS r
        FROM st CROSS JOIN hours
        LEFT JOIN h ON h.station_complex_id = st.station_complex_id AND h.ts = hours.ts
    """
    frame = con.execute(sql).df()
    frame["station"] = frame["station"].astype("category")
    frame["borough"] = frame["borough"].astype("category")
    frame["r"] = frame["r"].astype(np.float32)
    return frame, meta


def calendar_features(ts: pd.Series) -> pd.DataFrame:
    """Future-safe calendar, seasonal, tiered US federal holiday, and bridge-day features."""
    lo = ts.min().normalize() - pd.Timedelta(days=3)
    hi = ts.max().normalize() + pd.Timedelta(days=3)
    holidays = USFederalHolidayCalendar().holidays(lo, hi)
    hol_set = set(holidays)
    minor_set = set(_MINOR_CAL.holidays(lo, hi))
    major_set = set(_MAJOR_CAL.holidays(lo, hi))
    peak_set = set(_PEAK_CAL.holidays(lo, hi))
    pre_set = {d - pd.Timedelta(days=1) for d in holidays} - hol_set
    post_set = {d + pd.Timedelta(days=1) for d in holidays} - hol_set
    post_peak_set = {d + pd.Timedelta(days=1) for d in peak_set} - peak_set
    bridge_set = pre_set | post_set

    norm = ts.dt.normalize()
    tier = np.zeros(len(ts), dtype=np.int8)
    tier[norm.isin(minor_set)] = 1
    tier[norm.isin(major_set)] = 2
    tier[norm.isin(peak_set)] = 3

    dow = ts.dt.isocalendar().day.astype(np.int8)
    doy = ts.dt.day_of_year.astype(np.float32)
    angle = (2.0 * np.pi * doy / 365.25).astype(np.float32)
    return pd.DataFrame({
        "hour": ts.dt.hour.astype(np.int8),
        "dow": dow,
        "month": ts.dt.month.astype(np.int8),
        "month_sin": np.sin(angle).astype(np.float32),
        "month_cos": np.cos(angle).astype(np.float32),
        "is_holiday": norm.isin(hol_set).astype(np.int8),
        "holiday_tier": tier,
        "is_bridge_day": norm.isin(bridge_set).astype(np.int8),
        "is_post_holiday": norm.isin(post_set).astype(np.int8),
        "is_post_peak_holiday": norm.isin(post_peak_set).astype(np.int8),
    }, index=ts.index)


def day_type(dow: pd.Series) -> pd.Series:
    return pd.Categorical(np.where(dow >= 6, "weekend", "weekday"), categories=["weekday", "weekend"])


def lookups(frame: pd.DataFrame) -> tuple[pd.Series, pd.Series, pd.Series, pd.Series]:
    """Station mean, weekday/weekend hourly profile, day-of-week hourly profile, and recent 28d trend ratio."""
    station_mean = frame.groupby("station", observed=False)["r"].mean().astype(np.float64)
    profile = frame.groupby(["station", "day_type", "hour"], observed=False)["r"].mean().astype(np.float64)
    dow_profile = frame.groupby(["station", "dow", "hour"], observed=False)["r"].mean().astype(np.float64)

    n_days = max(1, int((frame["ts"].max() - frame["ts"].min()).total_seconds() // 86400) + 1)
    rec_days = min(28, max(1, n_days // 2))
    rec_cut = frame["ts"].max() - pd.Timedelta(days=rec_days)
    rec_mean = frame[frame["ts"] > rec_cut].groupby("station", observed=False)["r"].mean()
    recent_ratio = (rec_mean / station_mean.replace(0.0, np.nan)).fillna(1.0).clip(0.3, 2.5).astype(np.float64)
    return station_mean, profile, dow_profile, recent_ratio


def oof_lookups(frame: pd.DataFrame, n_blocks: int = 5) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """Blocked out-of-fold (leave-one-block-out) target encodings and strictly past 28-day trend ratio."""
    n_days = max(1, int((frame["ts"].max() - frame["ts"].min()).total_seconds() // 86400) + 1)
    eff_blocks = min(n_blocks, max(2, n_days // 5)) if n_days >= 4 else 1

    if eff_blocks < 2:
        sm, prof, dow_prof, rec_ratio = lookups(frame)
        sm_arr = frame["station"].map(sm).to_numpy(dtype=np.float32)
        prof_arr = prof.reindex(
            pd.MultiIndex.from_arrays([frame["station"], frame["day_type"], frame["hour"]])
        ).to_numpy(dtype=np.float32)
        dow_arr = dow_prof.reindex(
            pd.MultiIndex.from_arrays([frame["station"], frame["dow"], frame["hour"]])
        ).to_numpy(dtype=np.float32)
        rec_arr = frame["station"].map(rec_ratio).to_numpy(dtype=np.float32)
        return sm_arr, prof_arr, dow_arr, rec_arr

    ts_min, ts_max = frame["ts"].min(), frame["ts"].max()
    edges = pd.date_range(ts_min, ts_max + pd.Timedelta(seconds=1), periods=eff_blocks + 1)
    block = pd.cut(frame["ts"], bins=edges, labels=False, include_lowest=True).astype(np.int8)

    encoded: list[np.ndarray] = []
    for key_cols in (["station"], ["station", "day_type", "hour"], ["station", "dow", "hour"]):
        tot_sum = frame.groupby(key_cols, observed=False)["r"].transform("sum").to_numpy(dtype=np.float64)
        tot_cnt = frame.groupby(key_cols, observed=False)["r"].transform("count").to_numpy(dtype=np.float64)
        blk_sum = frame.groupby(key_cols + [block], observed=False)["r"].transform("sum").to_numpy(dtype=np.float64)
        blk_cnt = frame.groupby(key_cols + [block], observed=False)["r"].transform("count").to_numpy(dtype=np.float64)
        rem_cnt = tot_cnt - blk_cnt
        vals = np.where(
            rem_cnt > 0,
            (tot_sum - blk_sum) / np.maximum(rem_cnt, 1.0),
            tot_sum / np.maximum(tot_cnt, 1.0),
        )
        encoded.append(vals.astype(np.float32))

    # Strictly past trailing 28-day mean / OOF station mean at day granularity (zero future leakage).
    norm_day = frame["ts"].dt.normalize()
    daily = (
        pd.DataFrame({"d": norm_day, "station": frame["station"], "r": frame["r"]})
        .groupby(["d", "station"], observed=False)["r"]
        .mean()
        .unstack("station")
    )
    win = min(28, max(3, n_days // 3))
    min_p = min(7, max(1, win // 3))
    roll = daily.rolling(win, min_periods=min_p).mean().shift(1)
    roll_long = roll.stack(future_stack=True)
    day_keys = pd.MultiIndex.from_arrays([norm_day, frame["station"]])
    roll_vals = roll_long.reindex(day_keys).to_numpy(dtype=np.float32)
    sm_oof = encoded[0]
    ratio = np.where((sm_oof > 0) & np.isfinite(roll_vals), roll_vals / np.maximum(sm_oof, 1e-6), 1.0)
    rec_arr = np.clip(ratio, 0.3, 2.5).astype(np.float32)

    return encoded[0], encoded[1], encoded[2], rec_arr


def build_feature_matrix(
    frame: pd.DataFrame,
    sm_vals: np.ndarray,
    prof_vals: np.ndarray,
    dow_prof_vals: np.ndarray,
    rec_vals: np.ndarray,
    borough_map: dict[str, int],
    cluster_id_map: dict[str, int],
) -> pd.DataFrame:
    borough_codes = frame["borough"].astype(str).map(borough_map).to_numpy(dtype=np.float32)
    cluster_codes = frame["station"].astype(str).map(cluster_id_map).to_numpy(dtype=np.float32)
    return pd.DataFrame({
        "station_mean": np.asarray(sm_vals, dtype=np.float32),
        "profile_mean": np.asarray(prof_vals, dtype=np.float32),
        "dow_profile_mean": np.asarray(dow_prof_vals, dtype=np.float32),
        "hour": frame["hour"].to_numpy(dtype=np.int8),
        "dow": frame["dow"].to_numpy(dtype=np.int8),
        "month_sin": frame["month_sin"].to_numpy(dtype=np.float32),
        "month_cos": frame["month_cos"].to_numpy(dtype=np.float32),
        "is_holiday": frame["is_holiday"].to_numpy(dtype=np.int8),
        "holiday_tier": frame["holiday_tier"].to_numpy(dtype=np.int8),
        "is_bridge_day": frame["is_bridge_day"].to_numpy(dtype=np.int8),
        "is_post_holiday": frame["is_post_holiday"].to_numpy(dtype=np.int8),
        "is_post_peak_holiday": frame["is_post_peak_holiday"].to_numpy(dtype=np.int8),
        "borough": borough_codes,
        "cluster_id": cluster_codes,
        "recent_28d_ratio": np.asarray(rec_vals, dtype=np.float32),
    })[FEATURES]


def features_from_lookups(
    frame: pd.DataFrame,
    station_mean: pd.Series,
    profile: pd.Series,
    dow_profile: pd.Series,
    recent_ratio: pd.Series,
    borough_map: dict[str, int],
    cluster_id_map: dict[str, int],
) -> pd.DataFrame:
    sm_vals = frame["station"].map(station_mean).fillna(0.0).to_numpy(dtype=np.float32)
    prof_keys = pd.MultiIndex.from_arrays([frame["station"], frame["day_type"], frame["hour"]])
    prof_vals = profile.reindex(prof_keys).fillna(0.0).to_numpy(dtype=np.float32)
    dow_keys = pd.MultiIndex.from_arrays([frame["station"], frame["dow"], frame["hour"]])
    dow_vals = dow_profile.reindex(dow_keys).to_numpy(dtype=np.float32)
    dow_vals = np.where(np.isfinite(dow_vals), dow_vals, prof_vals).astype(np.float32)
    rec_vals = frame["station"].map(recent_ratio).fillna(1.0).to_numpy(dtype=np.float32)
    return build_feature_matrix(frame, sm_vals, prof_vals, dow_vals, rec_vals, borough_map, cluster_id_map)


def peak_thresholds(frame: pd.DataFrame, quantile: float = PEAK_QUANTILE) -> pd.Series:
    """Per-station hourly ridership threshold (80th percentile) defining peak hours."""
    return frame.groupby("station", observed=False)["r"].quantile(quantile).astype(np.float64)


def station_clusters(frame: pd.DataFrame) -> tuple[pd.DataFrame, dict[int, float], float]:
    """Segment stations into 3 K-Means clusters via PCA(2) over 48 weekday/weekend hourly shares."""
    piv = (
        frame.groupby(["station", "day_type", "hour"], observed=False)["r"]
        .mean()
        .unstack(["day_type", "hour"], fill_value=0.0)
    )
    cols = pd.MultiIndex.from_product([["weekday", "weekend"], range(24)], names=["day_type", "hour"])
    piv = piv.reindex(columns=cols, fill_value=0.0)
    wd, we = piv["weekday"], piv["weekend"]
    wd_sum = wd.sum(axis=1).replace(0, np.nan)
    we_sum = we.sum(axis=1).replace(0, np.nan)
    wd_share = wd.div(wd_sum, axis=0).fillna(0.0)
    we_share = we.div(we_sum, axis=0)
    # Safeguard: stations temporarily closed on weekends (e.g. short windows) inherit mean weekend shape
    # instead of hijacking an entire cluster.
    if we_share.isna().any().any():
        we_share = we_share.fillna(we_share.mean(axis=0)).fillna(0.0)
    x_raw = np.hstack([wd_share.to_numpy(dtype=np.float64), we_share.to_numpy(dtype=np.float64)])

    n_samples = len(piv)
    n_comp = min(2, n_samples, x_raw.shape[1])
    if n_comp >= 2 and n_samples >= 3:
        pca = PCA(n_components=n_comp, random_state=0)
        x = pca.fit_transform(x_raw)
        pca_var = round(float(np.sum(pca.explained_variance_ratio_)), 4)
    else:
        x = x_raw
        pca_var = 1.0

    silhouettes: dict[int, float] = {}
    for cand_k in (2, 3, 4, 5):
        if 2 <= cand_k < n_samples:
            cand_labels = KMeans(n_clusters=cand_k, n_init=30, random_state=0).fit_predict(x)
            if len(np.unique(cand_labels)) >= 2:
                silhouettes[cand_k] = round(float(silhouette_score(x, cand_labels)), 4)

    k = min(len(CLUSTER_NAMES), n_samples)
    if k < 2:
        raw_labels = np.zeros(n_samples, dtype=int)
    else:
        raw_labels = KMeans(n_clusters=k, n_init=30, random_state=0).fit_predict(x)

    morning = 100.0 * wd_share[[6, 7, 8, 9]].sum(axis=1)
    evening = 100.0 * wd_share[[16, 17, 18, 19]].sum(axis=1)
    weekend_ratio = (100.0 * we.sum(axis=1) / wd_sum).fillna(0.0)

    # Order clusters by ascending weekday morning share so names stay stable across runs.
    order = pd.Series(morning.to_numpy()).groupby(raw_labels).mean().sort_values().index
    remap = {int(raw): idx for idx, raw in enumerate(order)}
    cluster_ids = [remap[int(lbl)] for lbl in raw_labels]

    df = pd.DataFrame({
        "station_complex_id": piv.index.astype(str),
        "cluster_id": cluster_ids,
        "cluster_name": [CLUSTER_NAMES.get(cid, f"Cluster {cid}") for cid in cluster_ids],
        "morning_share": morning.to_numpy(dtype=np.float64),
        "evening_share": evening.to_numpy(dtype=np.float64),
        "weekend_ratio": weekend_ratio.to_numpy(dtype=np.float64),
    }).set_index("station_complex_id")
    return df, silhouettes, pca_var


def fit(x: pd.DataFrame, y: pd.Series | np.ndarray) -> HistGradientBoostingRegressor:
    min_leaf = min(80, max(5, len(x) // 100))
    max_leaves = min(127, max(15, len(x) // 40))
    model = HistGradientBoostingRegressor(
        loss="poisson",
        max_iter=500,
        learning_rate=0.05,
        max_leaf_nodes=max_leaves,
        min_samples_leaf=min_leaf,
        l2_regularization=5.0,
        early_stopping=False,
        categorical_features=CATEGORICAL_FEATURES,
        random_state=0,
    )
    return model.fit(x, np.asarray(y, dtype=np.float32))


def evaluate_predictions(
    y_true: np.ndarray,
    y_pred: np.ndarray,
    prof_pred: np.ndarray,
    dow_pred: np.ndarray,
    thresholds: np.ndarray,
    holdout_days: int,
    train_rows: int,
    test_rows: int,
    silhouettes: dict[int, float],
) -> dict:
    yt = np.asarray(y_true, dtype=np.float64)
    yp = np.clip(np.asarray(y_pred, dtype=np.float64), 0.0, None)
    wmape = 100.0 * float(np.sum(np.abs(yt - yp))) / max(float(np.sum(np.abs(yt))), 1e-9)
    y_peak = (yt >= thresholds).astype(int)
    p_peak = (yp >= thresholds).astype(int)
    metrics: dict[str, float | int | str | None] = {
        "holdout_days": int(holdout_days),
        "mae": round(float(mean_absolute_error(yt, yp)), 2),
        "rmse": round(float(root_mean_squared_error(yt, yp)), 2),
        "wmape": round(wmape, 2),
        "r2": round(float(r2_score(yt, yp)), 4),
        "baseline_profile_mae": round(float(mean_absolute_error(yt, prof_pred)), 2),
        "baseline_dow_mae": round(float(mean_absolute_error(yt, dow_pred)), 2),
        "peak_precision": round(float(precision_score(y_peak, p_peak, zero_division=0)), 4),
        "peak_recall": round(float(recall_score(y_peak, p_peak, zero_division=0)), 4),
        "peak_f1": round(float(f1_score(y_peak, p_peak, zero_division=0)), 4),
        "train_rows": int(train_rows),
        "test_rows": int(test_rows),
    }
    for cand_k in (2, 3, 4, 5):
        if cand_k in silhouettes:
            metrics[f"silhouette_k{cand_k}"] = silhouettes[cand_k]
    return metrics


def evaluate_gate(pg, metrics: dict, skip_gate: bool = False) -> tuple[bool, str]:
    """Champion-Challenger gate preventing degraded models from overwriting the active model."""
    if skip_gate:
        return True, "promoted_forced"

    numeric_keys = ("mae", "rmse", "wmape", "r2", "baseline_profile_mae", "peak_f1")
    if any(not math.isfinite(float(metrics[k])) for k in numeric_keys):
        return False, "rejected: non-finite evaluation metric"

    base_mae = float(metrics["baseline_profile_mae"])
    cand_mae = float(metrics["mae"])
    if base_mae > 0 and cand_mae >= base_mae:
        return False, f"rejected: mae {cand_mae:.2f} >= baseline_profile_mae {base_mae:.2f}"

    row = pg.execute(
        "SELECT metrics FROM ml_model WHERE name = %s AND is_current ORDER BY trained_at DESC LIMIT 1",
        (NAME,),
    ).fetchone()
    if row is None or not isinstance(row[0], dict):
        return True, "promoted_initial"

    prev = row[0]
    prev_mae = prev.get("mae")
    if isinstance(prev_mae, (int, float)) and prev_mae > 0 and cand_mae > float(prev_mae) * GATE_MAX_MAE_RATIO:
        return False, f"rejected: mae {cand_mae:.2f} degraded >15% vs champion {float(prev_mae):.2f}"

    prev_f1 = prev.get("peak_f1")
    cand_f1 = float(metrics["peak_f1"])
    if isinstance(prev_f1, (int, float)) and prev_f1 > 0 and cand_f1 < float(prev_f1) - GATE_MAX_F1_DROP:
        return False, f"rejected: peak_f1 {cand_f1:.4f} dropped >0.08 vs champion {float(prev_f1):.4f}"

    return True, "promoted"


def build_batch_forecast(
    artifact: dict,
    meta: pd.DataFrame,
    clusters: pd.DataFrame,
    forecast_days: int,
) -> pd.DataFrame:
    """Generate station x date x 24h predictions for the next `forecast_days` days."""
    if forecast_days <= 0:
        return pd.DataFrame()

    start_date = artifact["data_end"].date() + dt.timedelta(days=1)
    future_dates = [start_date + dt.timedelta(days=offset) for offset in range(forecast_days)]
    future_ts = pd.date_range(
        pd.Timestamp(start_date),
        pd.Timestamp(future_dates[-1]) + pd.Timedelta(hours=23),
        freq="h",
    )
    cal = calendar_features(pd.Series(future_ts))
    cal["ts"] = future_ts
    cal["forecast_date"] = future_ts.date
    cal["horizon_day"] = np.repeat(np.arange(1, forecast_days + 1, dtype=np.int16), 24)
    cal["day_type"] = day_type(cal["dow"])

    stations = meta[["station_complex_id", "station_complex", "borough"]].drop_duplicates("station_complex_id").copy()
    stations["station_complex_id"] = stations["station_complex_id"].astype(str)
    n_st = len(stations)
    n_ts = len(cal)

    # Cartesian product: each station repeated across all forecast_days * 24 hours.
    grid = pd.DataFrame({
        "station": np.repeat(stations["station_complex_id"].to_numpy(), n_ts),
        "station_complex": np.repeat(stations["station_complex"].to_numpy(), n_ts),
        "borough": np.repeat(stations["borough"].to_numpy(), n_ts),
        "forecast_date": np.tile(cal["forecast_date"].to_numpy(), n_st),
        "horizon_day": np.tile(cal["horizon_day"].to_numpy(), n_st),
        "hour": np.tile(cal["hour"].to_numpy(), n_st),
        "dow": np.tile(cal["dow"].to_numpy(), n_st),
        "month_sin": np.tile(cal["month_sin"].to_numpy(), n_st),
        "month_cos": np.tile(cal["month_cos"].to_numpy(), n_st),
        "is_holiday": np.tile(cal["is_holiday"].to_numpy(), n_st),
        "holiday_tier": np.tile(cal["holiday_tier"].to_numpy(), n_st),
        "is_bridge_day": np.tile(cal["is_bridge_day"].to_numpy(), n_st),
        "is_post_holiday": np.tile(cal["is_post_holiday"].to_numpy(), n_st),
        "is_post_peak_holiday": np.tile(cal["is_post_peak_holiday"].to_numpy(), n_st),
        "day_type": pd.Categorical(np.tile(cal["day_type"].to_numpy(), n_st), categories=["weekday", "weekend"]),
    })

    borough_map = {b: i for i, b in enumerate(artifact["borough_categories"])}
    cluster_id_map = artifact["station_cluster_id"]
    x_fut = features_from_lookups(
        grid,
        artifact["station_mean"],
        artifact["profile"],
        artifact["dow_profile"],
        artifact["recent_28d_ratio"],
        borough_map,
        cluster_id_map,
    )
    preds = np.clip(artifact["model"].predict(x_fut), 0.0, None)
    peaks = grid["station"].map(artifact["peak_threshold"]).fillna(0.0).to_numpy(dtype=np.float64)
    cids = grid["station"].map(cluster_id_map).fillna(1).astype(np.int16).to_numpy()
    clabels = [CLUSTER_LABELS_ID.get(int(c), f"Cluster {int(c)}") for c in cids]

    return pd.DataFrame({
        "station_complex_id": grid["station"],
        "station_complex": grid["station_complex"],
        "borough": grid["borough"],
        "forecast_date": grid["forecast_date"],
        "hour_of_day": grid["hour"].astype(np.int16),
        "horizon_day": grid["horizon_day"].astype(np.int16),
        "day_of_week": grid["dow"].astype(np.int16),
        "is_holiday": grid["is_holiday"].astype(bool),
        "is_bridge_day": grid["is_bridge_day"].astype(bool),
        "predicted_ridership": np.round(preds, 2),
        "baseline_ridership": np.round(x_fut["dow_profile_mean"].to_numpy(dtype=np.float64), 2),
        "peak_threshold": np.round(peaks, 2),
        "is_peak": (preds >= peaks) & (peaks > 0),
        "cluster_id": cids,
        "cluster_label": clabels,
        "trained_at": artifact["trained_at"],
    })


def _finite_or_none(value):
    """Replace non-finite floats (NaN/Inf) with None so PostgreSQL jsonb serialization never fails."""
    if isinstance(value, (float, np.floating)):
        v = float(value)
        return v if math.isfinite(v) else None
    if isinstance(value, dict):
        return {k: _finite_or_none(val) for k, val in value.items()}
    if isinstance(value, list):
        return [_finite_or_none(val) for val in value]
    return value


def save(
    settings: Settings,
    pg,
    artifact: dict,
    blob: bytes,
    clusters: pd.DataFrame,
    forecast: pd.DataFrame,
    promoted: bool,
    gate_reason: str,
) -> None:
    stamp = artifact["trained_at"].strftime("%Y%m%dT%H%M%SZ")
    if settings.on_s3:
        import boto3  # only needed in the cluster
        s3 = boto3.client(
            "s3",
            endpoint_url=("https://" if settings.s3_use_ssl else "http://") + settings.s3_endpoint,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            region_name="us-east-1",
        )
        bucket = settings.lake.removeprefix("s3://")
        keys = (f"models/ridership/{stamp}.joblib", "models/ridership/latest.joblib") if promoted else (
            f"models/ridership/{stamp}.joblib",
        )
        for key in keys:
            s3.put_object(Bucket=bucket, Key=key, Body=blob)
    else:
        folder = pathlib.Path(settings.lake, "models", "ridership")
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{stamp}.joblib").write_bytes(blob)

    model_id = uuid.uuid4()
    m = artifact["metrics"]
    clean_metrics_json = json.dumps(_finite_or_none(m), allow_nan=False)
    with pg.transaction():
        if promoted:
            pg.execute("UPDATE ml_model SET is_current = false WHERE name = %s", (NAME,))
            pg.execute("UPDATE mart_ml_metrics SET is_current = false WHERE name = %s", (NAME,))
        pg.execute(
            "INSERT INTO ml_model VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
            (
                model_id,
                NAME,
                artifact["trained_at"],
                artifact["data_start"],
                artifact["data_end"],
                clean_metrics_json,
                blob,
                promoted,
            ),
        )
        pg.execute(
            """
            INSERT INTO mart_ml_metrics (
                model_id, name, trained_at, data_start, data_end, is_current,
                gate_passed, gate_reason, holdout_days, train_rows, test_rows,
                mae, rmse, wmape, r2, baseline_profile_mae, baseline_dow_mae,
                peak_precision, peak_recall, peak_f1,
                silhouette_k2, silhouette_k3, silhouette_k4, silhouette_k5
            ) VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s, %s
            )
            """,
            (
                model_id,
                NAME,
                artifact["trained_at"],
                artifact["data_start"],
                artifact["data_end"],
                promoted,
                promoted,
                gate_reason,
                int(m["holdout_days"]),
                int(m["train_rows"]),
                int(m["test_rows"]),
                float(m["mae"]),
                float(m["rmse"]),
                float(m["wmape"]),
                float(m["r2"]),
                float(m["baseline_profile_mae"]),
                float(m["baseline_dow_mae"]),
                float(m["peak_precision"]),
                float(m["peak_recall"]),
                float(m["peak_f1"]),
                _finite_or_none(m.get("silhouette_k2")),
                _finite_or_none(m.get("silhouette_k3")),
                _finite_or_none(m.get("silhouette_k4")),
                _finite_or_none(m.get("silhouette_k5")),
            ),
        )
        # Keep the five newest models of this name, always preserving the active champion.
        pg.execute(
            "DELETE FROM ml_model WHERE name = %s AND NOT is_current AND model_id NOT IN "
            "(SELECT model_id FROM ml_model WHERE name = %s ORDER BY trained_at DESC LIMIT 5)",
            (NAME, NAME),
        )
        pg.execute(
            "DELETE FROM mart_ml_metrics WHERE name = %s AND NOT is_current AND model_id NOT IN "
            "(SELECT model_id FROM mart_ml_metrics WHERE name = %s ORDER BY trained_at DESC LIMIT 10)",
            (NAME, NAME),
        )

        if promoted:
            pg.execute("TRUNCATE mart_station_cluster")
            with pg.cursor() as cur, cur.copy(
                "COPY mart_station_cluster (station_complex_id, cluster_id, cluster_name, morning_share, "
                "evening_share, weekend_ratio, peak_threshold, updated_at) FROM STDIN"
            ) as copy:
                trained_at = artifact["trained_at"]
                for sid, row in clusters.iterrows():
                    copy.write_row((
                        str(sid),
                        int(row["cluster_id"]),
                        str(row["cluster_name"]),
                        float(row["morning_share"]),
                        float(row["evening_share"]),
                        float(row["weekend_ratio"]),
                        float(row["peak_threshold"]),
                        trained_at,
                    ))

            if not forecast.empty:
                pg.execute("TRUNCATE mart_ml_forecast")
                with pg.cursor() as cur, cur.copy(
                    "COPY mart_ml_forecast (station_complex_id, station_complex, borough, forecast_date, "
                    "hour_of_day, horizon_day, day_of_week, is_holiday, is_bridge_day, predicted_ridership, "
                    "baseline_ridership, peak_threshold, is_peak, cluster_id, cluster_label, trained_at) FROM STDIN"
                ) as copy:
                    for row in forecast.itertuples(index=False, name=None):
                        copy.write_row(row)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mta-pipeline-train", description=__doc__)
    parser.add_argument("--days", type=int, default=730, help="maximum days of silver history to train on")
    parser.add_argument(
        "--forecast-days",
        type=int,
        default=DEFAULT_FORECAST_DAYS,
        help="future days to precompute into mart_ml_forecast (default: 30; covers 1/3/7/14/30d filters)",
    )
    parser.add_argument("--skip-gate", action="store_true", help="bypass Champion-Challenger promotion gate")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    settings = Settings.from_env()
    con, pg = lake.connect(settings), db.connect()
    db.apply_schema(pg)

    frame, meta = station_hours(con, settings, args.days)
    cal = calendar_features(frame["ts"])
    for col in cal.columns:
        frame[col] = cal[col]
    del cal
    frame["day_type"] = day_type(frame["dow"])

    actual_days = max(1, int((frame["ts"].max() - frame["ts"].min()).total_seconds() // 86400) + 1)
    borough_categories = sorted(meta["borough"].astype(str).unique().tolist())
    borough_map = {b: i for i, b in enumerate(borough_categories)}
    log.info(
        "training frame: %s rows, %s stations, %d days (%s to %s)",
        f"{len(frame):,}",
        frame["station"].nunique(),
        actual_days,
        frame["ts"].min(),
        frame["ts"].max(),
    )

    # Evaluate on the last 28 days (or up to 20% of the window for short preview/CI runs).
    holdout_days = min(HOLDOUT_DAYS, max(1, actual_days // 5))
    cutoff = frame["ts"].max() - pd.Timedelta(days=holdout_days)
    train_df = frame[frame["ts"] <= cutoff].copy()
    test_df = frame[frame["ts"] > cutoff].copy()

    # Leak-free holdout evaluation: K-Means, peak thresholds, OOF encodings, and trend ratio fit on train ONLY.
    train_clusters, train_sil, _ = station_clusters(train_df)
    train_cl_map = train_clusters["cluster_id"].astype(int).to_dict()
    train_peaks = peak_thresholds(train_df)

    sm_oof, prof_oof, dow_oof, rec_oof = oof_lookups(train_df)
    x_train = build_feature_matrix(train_df, sm_oof, prof_oof, dow_oof, rec_oof, borough_map, train_cl_map)
    eval_model = fit(x_train, train_df["r"])
    del x_train, sm_oof, prof_oof, dow_oof, rec_oof
    gc.collect()

    sm_tr, prof_tr, dow_tr, rec_tr = lookups(train_df)
    x_test = features_from_lookups(test_df, sm_tr, prof_tr, dow_tr, rec_tr, borough_map, train_cl_map)
    pred = np.clip(eval_model.predict(x_test), 0.0, None)
    test_thr = test_df["station"].map(train_peaks).fillna(0.0).to_numpy(dtype=np.float64)

    metrics = evaluate_predictions(
        y_true=test_df["r"].to_numpy(),
        y_pred=pred,
        prof_pred=x_test["profile_mean"].to_numpy(dtype=np.float64),
        dow_pred=x_test["dow_profile_mean"].to_numpy(dtype=np.float64),
        thresholds=test_thr,
        holdout_days=holdout_days,
        train_rows=len(train_df),
        test_rows=len(test_df),
        silhouettes=train_sil,
    )
    del train_df, test_df, x_test, eval_model, train_clusters
    gc.collect()

    promoted, gate_reason = evaluate_gate(pg, metrics, skip_gate=args.skip_gate)
    metrics["gate_status"] = gate_reason
    log.info("holdout metrics: %s (promoted=%s)", metrics, promoted)

    # Final model, peak thresholds, and K-Means clusters on all available rows.
    sm_all, prof_all, dow_all, rec_all = lookups(frame)
    peaks = peak_thresholds(frame)
    clusters, full_sil, pca_var = station_clusters(frame)
    clusters = clusters.assign(peak_threshold=peaks).fillna({"peak_threshold": 0.0})
    metrics["kmeans_pca_var"] = pca_var
    for cand_k in (2, 3, 4, 5):
        if cand_k in full_sil:
            metrics[f"silhouette_k{cand_k}"] = full_sil[cand_k]

    full_cl_map = clusters["cluster_id"].astype(int).to_dict()
    sm_oof_all, prof_oof_all, dow_oof_all, rec_oof_all = oof_lookups(frame)
    x_all = build_feature_matrix(frame, sm_oof_all, prof_oof_all, dow_oof_all, rec_oof_all, borough_map, full_cl_map)
    model = fit(x_all, frame["r"])
    del x_all, sm_oof_all, prof_oof_all, dow_oof_all, rec_oof_all
    gc.collect()

    station_names = dict(zip(meta["station_complex_id"].astype(str), meta["station_complex"].astype(str)))
    station_borough = dict(zip(meta["station_complex_id"].astype(str), meta["borough"].astype(str)))
    trained_at = dt.datetime.now(dt.timezone.utc)
    artifact = {
        "name": NAME,
        "model_version": MODEL_VERSION,
        "model": model,
        "features": FEATURES,
        "categorical_features": CATEGORICAL_FEATURES,
        "station_mean": sm_all,
        "profile": prof_all,
        "dow_profile": dow_all,
        "recent_28d_ratio": rec_all,
        "borough_categories": borough_categories,
        "station_borough": station_borough,
        "peak_threshold": peaks,
        "station_cluster": clusters["cluster_name"].to_dict(),
        "station_cluster_id": full_cl_map,
        "cluster_names": CLUSTER_NAMES,
        "cluster_labels_id": CLUSTER_LABELS_ID,
        "silhouette_scores": full_sil,
        "kmeans_pca_var": pca_var,
        "station_names": station_names,
        "metrics": metrics,
        "trained_at": trained_at,
        "data_start": frame["ts"].min().to_pydatetime(),
        "data_end": frame["ts"].max().to_pydatetime(),
    }

    forecast = build_batch_forecast(artifact, meta, clusters, args.forecast_days) if promoted else pd.DataFrame()
    buffer = io.BytesIO()
    joblib.dump(artifact, buffer, compress=3)
    blob = buffer.getvalue()
    save(settings, pg, artifact, blob, clusters, forecast, promoted=promoted, gate_reason=gate_reason)
    log.info(
        "saved model (%s KB, promoted=%s, gate=%s), %d clusters, %s batch forecast rows (%d days)",
        f"{len(blob) // 1024:,}",
        promoted,
        gate_reason,
        len(clusters),
        f"{len(forecast):,}",
        args.forecast_days if promoted else 0,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
