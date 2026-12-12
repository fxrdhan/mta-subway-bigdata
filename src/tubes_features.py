"""Descriptive station-hour features. All calculations precede ETL loading."""
import pyarrow as pa
import pyarrow.compute as pc

KEY = ["transit_hour_utc", "station_complex_id"]


def ratio(n, d):
    """Keep unknown and zero denominators undefined."""
    return pc.divide(n.cast(pa.float64()), pc.if_else(pc.greater(d, 0), d, None))


def normalize(x):
    lo, hi = pc.min_max(x).as_py().values()
    return pc.divide(pc.subtract(x, lo).cast(pa.float64()), max(1, hi - lo))


def build_features(hourly):
    y, transfers = hourly["ridership"], hourly["transfers"]
    q1, q3 = pc.quantile(y, q=[.25, .75], interpolation="linear").to_pylist()
    fence = 1.5 * (q3 - q1)
    rain = pc.greater(hourly["rain_mm"], 0)
    snow_only = pc.and_(pc.invert(rain), pc.greater(hourly["snowfall_cm"], 0))
    return pa.table({
        **{name: hourly[name] for name in KEY},
        "ridership_norm": normalize(y),
        "transfers_norm": normalize(transfers),
        "is_outlier": pc.or_(pc.less(y, q1 - fence), pc.greater(y, q3 + fence)),
        "is_weekend": pc.greater_equal(pc.day_of_week(hourly["service_date"]), 5),
        "is_commute": pc.is_in(hourly["local_hour"], value_set=pa.array([7, 8, 9, 16, 17, 18])),
        "weather_rain": rain,
        "weather_snow_only": snow_only,
        "weather_other": pc.invert(pc.or_(rain, snow_only)),
        "transfer_share": ratio(transfers, y),
        "late_share": ratio(hourly["late_arrivals"], hourly["scheduled_matches"]),
        "has_arrival": pc.is_valid(hourly["arrivals"]),
        "has_schedule": pc.fill_null(pc.greater(hourly["scheduled_matches"], 0), False),
    })
