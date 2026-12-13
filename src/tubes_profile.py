"""Profile the frozen sources and the unchanged station volumes used to compute IQR."""
import argparse
import csv
import datetime as dt
import json
import time
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as ac
import pyarrow.parquet as pq
from tubes_gtfs import BASE, COLUMNS, HISTORY, read_csvs, verified_files
from tubes_notebook import open_snapshot
from tubes_snapshot import DEFAULT_PATH, ROOT
from tubes_warehouse import DEFAULT_ETL


def write(path, rows):
    with path.open("w", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def write_frequency(output, volumes):
    """Keep enough information for a real boxplot without distributing the full mart."""
    counts = Counter(map(int, volumes))
    write(output / "ridership_frequency.csv",
          [dict(ridership=k, station_hours=v) for k, v in sorted(counts.items())])


def profile(output, directory):
    import matplotlib
    matplotlib.use("Agg")
    from matplotlib import pyplot as plt

    output.mkdir(parents=True, exist_ok=True)
    manifest = json.loads(BASE.read_bytes())
    snap = open_snapshot(DEFAULT_PATH)
    missing, events = [], []

    def add(source, field, dtype, n, before, keep, after):
        missing.append(dict(source=source, column=field, raw_type=dtype, raw_rows=n, missing_raw=before,
                            pct_raw=round(100*before/n, 6), retained_rows=keep, missing_retained=after,
                            pct_retained=round(100*after/keep, 6)))

    detail = pq.ParquetFile(directory / "etl.parquet")
    for name, meta in manifest["sources"].items():
        fields = manifest["validation"][name + "_nulls_by_column"]
        events.append(dict(source=name, event="remote_extract", format=meta["format"], rows=meta["rows"],
                           columns=len(fields), bytes=meta["output_bytes"], elapsed_s=meta["duration_seconds"],
                           date_utc=manifest["created_at_utc"], status=meta["status"]))
        if name == "ridership":
            for col, count in fields.items():
                arr = detail.read(columns=[col])[col]
                add(name, col, str(arr.type), meta["rows"], count, len(arr), arr.null_count)
        else:
            from tubes_notebook import WEATHER_COLUMNS, weather_for_etl
            weather = weather_for_etl(snap.weather_path)
            reverse = {v: k for k, v in WEATHER_COLUMNS.items()}
            for col, count in fields.items():
                field = weather[reverse.get(col, "transit_hour_utc")]
                add(name, col, "number", meta["rows"], count, len(field), field.null_count)
    counts = {key: Counter() for key in COLUMNS}
    for path in verified_files(HISTORY):
        clock = time.perf_counter()
        for name, raw in read_csvs(path):
            cols = COLUMNS[name].split()
            batch = ac.read_csv(pa.BufferReader(raw), convert_options=ac.ConvertOptions(
                column_types={k: pa.string() for k in cols}, strings_can_be_null=True, null_values=[""]))
            events.append(dict(source=path.name+"/"+name, event="archive_read", format="CSV", rows=len(batch),
                               columns=len(cols), bytes=len(raw), elapsed_s=round(time.perf_counter()-clock, 6),
                               date_utc=dt.datetime.now(dt.UTC).isoformat(timespec="seconds"), status="SUCCESS"))
            keep = batch
            if name == "rt_stop_times":
                age = pc.abs(pc.subtract(batch["marked_past"].cast(pa.int64()), batch["arrival_time"].cast(pa.int64())))
                keep = batch.filter(pc.less_equal(age, 120))
            elif name == "stop_times":
                keep = batch.filter(pc.is_valid(batch["arrival_time"]))
            for stage, table in [("raw", batch), ("eligible", keep)]:
                counts[name][stage] += len(table)
                for col in cols:
                    counts[name][stage, col] += table[col].null_count
            clock = time.perf_counter()
    for name, fields in COLUMNS.items():
        c = counts[name]
        for col in fields.split():
            add(name, col, "text", c["raw"], c["raw", col], c["eligible"], c["eligible", col])
    write(output / "missing.csv", missing)
    write(output / "extract.csv", events)
    t = pq.read_table(directory / "station_hour.parquet")
    f = pq.read_table(directory / "features.parquet")
    if not t.select(["transit_hour_utc", "station_complex_id"]).equals(
            f.select(["transit_hour_utc", "station_complex_id"])):
        raise ValueError("Feature rows misaligned")
    y = t["ridership"].combine_chunks().to_numpy()
    write_frequency(output, y)
    annotated = t.select(["ridership"]).append_column("is_outlier", f["is_outlier"])
    q1, median, q3 = pc.quantile(t["ridership"], q=[.25,.5,.75]).to_pylist()
    stats = dict(station_hours=len(y), passengers=int(y.sum()), q1=q1, median=median, q3=q3,
                 lower=q1-1.5*(q3-q1), upper=q3+1.5*(q3-q1), mean=float(y.mean()),
                 flags=pc.sum(f["is_outlier"]).as_py(), max=int(y.max()), min=int(y.min()))
    if stats["flags"] != int(((y < stats["lower"]) | (y > stats["upper"])).sum()):
        raise ValueError("Unexpected IQR flags")
    (output / "iqr.json").write_text(json.dumps(stats, indent=2)+"\n")
    fig, ax = plt.subplots(figsize=(9, 3), layout="constrained")
    b = ax.boxplot([y, annotated["ridership"].to_numpy()], orientation="horizontal", patch_artist=True,
                   widths=.48, flierprops={"markersize": 2, "markeredgecolor":"#b25935","alpha":.45},
                   medianprops={"color":"#112e44", "linewidth":2})
    for box, color in zip(b["boxes"], ["#a8cedc", "#54b7a3"]):
        box.set_facecolor(color)
    ax.set_xscale("log")
    ax.set_yticks([1, 2], ["Sebelum", "Sesudah diberi tanda"])
    ax.invert_yaxis()
    ax.set_xlabel("Penumpang per kompleks per jam (skala logaritmik)")
    ax.spines[["top","right","left"]].set_visible(False)
    ax.grid(axis="x", alpha=.2)
    ax.axvline(stats["upper"], linestyle="--", color="#ae593e", linewidth=1.2)
    ax.set_title("Seluruh jam sibuk dipertahankan", loc="left", weight="bold", fontsize=13)
    fig.savefig(output / "iqr.png", dpi=165)
    print(stats)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "data/raw/tubes/profile")
    parser.add_argument("--directory", type=Path, default=DEFAULT_ETL.parent)
    args = parser.parse_args()
    profile(args.output, args.directory)
