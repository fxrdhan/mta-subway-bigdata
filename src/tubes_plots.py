"""Reproduce the report charts from committed data, without a live database."""

import argparse
import csv
import json
from datetime import date
from math import isclose
from pathlib import Path
from statistics import mean, stdev

import matplotlib

matplotlib.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.ticker import FuncFormatter, NullLocator
import numpy as np

BASE = Path(__file__).resolve().parents[1] / "tubes"
EVIDENCE = BASE / "evidence"
SCALES = (25, 50, 75, 100)
METHODS = ("ETL", "ELT")
# Width of a figure in the Week 11 Word template, in points.
WIDTH = 379
STYLE = {
    "font.family": "STIXGeneral", "font.size": 9.5, "axes.labelsize": 10,
    "legend.fontsize": 9.5, "legend.frameon": False, "legend.handlelength": 2.4,
    "axes.spines.top": False, "axes.spines.right": False, "axes.linewidth": .75,
    "axes.axisbelow": True, "axes.labelpad": 4, "grid.color": ".80",
    "grid.linewidth": .45, "grid.linestyle": ":", "hatch.linewidth": .55,
    "lines.linewidth": 1.05, "xtick.major.size": 3, "ytick.major.size": 3,
    "svg.hashsalt": "mta-subway", "figure.facecolor": "white",
}


def read(path):
    with path.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def num(v, digits=0):
    return f"{float(v):,.{digits}f}".translate(str.maketrans(",.-", ".,−"))


def canvas(height, left, bottom, top=.945, right=.974):
    fig, ax = plt.subplots(figsize=(WIDTH / 72, height / 72))
    fig.subplots_adjust(left=left, bottom=bottom, top=top, right=right)
    ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: num(x)))
    return fig, ax


def distribution():
    stats = json.loads((EVIDENCE / "iqr.json").read_text())
    counts = read(EVIDENCE / "ridership_frequency.csv")
    values = np.repeat([int(r["ridership"]) for r in counts],
                       [int(r["station_hours"]) for r in counts])
    quantiles = np.quantile(values, [.25, .5, .75])
    fence = 1.5 * (quantiles[2] - quantiles[0])
    low, high = quantiles[0] - fence, quantiles[2] + fence
    flagged = (values < low) | (values > high)
    observed = [len(values), values.sum(), values.min(), *quantiles, values.max(), low, high, flagged.sum()]
    fields = "station_hours passengers min q1 median q3 max lower upper flags"
    if observed != [stats[k] for k in fields.split()]:
        raise ValueError("Frequency data and IQR evidence disagree")

    fig, ax = canvas(156, .16, .264, .822, .955)
    # The flag is an annotation. Neither the whiskers nor the observations change.
    ax.boxplot([values, values], positions=[2, 1], orientation="horizontal", widths=.46,
               patch_artist=True, boxprops={"facecolor": "white", "linewidth": .85},
               medianprops={"color": "black", "linewidth": 1.4},
               whiskerprops={"linewidth": .85}, capprops={"linewidth": .85},
               flierprops={"marker": ".", "markersize": 1.65, "markeredgewidth": 0,
                           "markerfacecolor": ".20"})
    ax.axvline(high, color="black", ls="--", lw=.8)
    ax.text(high, 1.06, f"Batas atas = {num(high)}", transform=ax.get_xaxis_transform(),
            ha="center", va="bottom")
    ax.set_xscale("log")
    ax.set_xlim(.75, 34000)
    ax.set_xticks([1, 10, 100, 1000, 10000], ["1", "10", "100", "1.000", "10.000"])
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_yticks([2, 1], ["Sebelum", "Sesudah"])
    ax.grid(axis="x")
    ax.set_xlabel("Perjalanan per kompleks per jam (skala logaritmik)")
    return fig


def monthly():
    jan, feb = read(EVIDENCE / "analysis/03_monthly.csv")
    growth = read(EVIDENCE / "analysis/05_growth.csv")[-1]
    delta = [100 * (float(feb[k]) / float(jan[k]) - 1) for k in ("rides", "daily_mean")]
    if [round(v, 2) for v in delta] != [float(growth[k]) for k in ("total_change_pct", "daily_change_pct")]:
        raise ValueError("Monthly changes disagree with query 05")
    fig, ax = canvas(110, .235, .355, .965)
    ax.axvline(0, color="black", lw=.75)
    ax.barh([1, 0], delta, color=[".28", ".86"], edgecolor="black", height=.44, linewidth=.7)
    for y, v in zip([1, 0], delta):
        side = 1 if v < 0 else -1
        ax.text(side * .26, y, ("+" if v > 0 else "") + num(v, 2) + "%",
                ha="left" if v < 0 else "right", va="center")
    ax.set_yticks([1, 0], ["Total bulanan", "Rata-rata harian"])
    ax.set_xticks(range(-6, 7, 2))
    ax.set_xlim(-6.3, 6.3)
    ax.set_ylim(-.5, 1.5)
    ax.set_xlabel("Perubahan Februari terhadap Januari (%)")
    ax.grid(axis="x")
    return fig


def stations():
    records = read(EVIDENCE / "analysis/04_top.csv")
    values = [int(r["rides"]) for r in records]
    labels = []
    for r in records:
        name = r["station_complex"].split(" (")[0]
        if len(name) > 29:
            name = name.replace("/", " /\n", 1)
        if name == "34 St-Penn Station":
            name += f" (ID {r['station_complex_id']})"
        labels.append(name)
    fig, ax = canvas(247, .375, .156, .99, .982)
    y = np.arange(len(labels), dtype=float)
    y[0] -= .32
    y[-1] += .32
    ax.barh(y, np.array(values) / 1e6, color=".38", edgecolor="black", height=.49, linewidth=.55)
    for i, v in enumerate(values):
        ax.text(v / 1e6 + .12, y[i], num(v), va="center", fontsize=9)
    ax.set_yticks(y, labels, fontsize=9)
    ax.set_ylim(y[-1] + .81, y[0] - .81)
    ax.set_xlim(0, max(values) / 1e6 * 1.30)
    ax.grid(axis="x")
    ax.set_xlabel("Jumlah perjalanan (juta)")
    return fig


def daily():
    rows = sorted(read(EVIDENCE / "analysis/07_moving.csv"), key=lambda r: r["service_date"])
    x = [date.fromisoformat(r["service_date"]).day for r in rows]
    fig, ax = canvas(182, .115, .219, .813)
    ax.bar(x, [int(r["rides"]) / 1e6 for r in rows], width=.58, edgecolor="black",
           color=".84", linewidth=.65, label="Volume harian")
    ax.plot(x, [float(r["moving_7d"]) / 1e6 for r in rows], "ko-", markersize=3.6,
            label="Rata-rata bergerak 7 hari")
    ax.set_xticks(x)
    ax.set_xlabel("Tanggal pada Februari 2026")
    ax.set_ylabel("Perjalanan (juta)")
    ax.grid(axis="y")
    ax.legend(ncol=2, loc="lower center", bbox_to_anchor=(.5, 1.005))
    return fig


def weekends():
    by_region = {}
    for r in read(EVIDENCE / "analysis/08_cross.csv"):
        by_region.setdefault(r["borough"], {})[r["is_weekend"]] = float(r["rides_per_day"])
    pairs = sorted(((100 * (1 - v["t"] / v["f"]), k) for k, v in by_region.items()), reverse=True)
    values, boroughs = zip(*pairs)
    fig, ax = canvas(155, .208, .26, .96)
    ax.set_yticks(range(len(boroughs)), boroughs)
    ax.barh(range(len(boroughs)), values, color=".78", edgecolor="black", height=.53, linewidth=.65)
    ax.invert_yaxis()
    for y, v in enumerate(values):
        ax.text(v + 1.1, y, num(v, 2) + "%", va="center")
    ax.set_xlim(0, max(values) * 1.22)
    ax.grid(axis="x")
    ax.set_xlabel("Penurunan volume harian pada akhir pekan (%)")
    return fig


def benchmarks():
    summary = {(int(r["scale_pct"]), r["method"], r["metric"]): r
               for r in read(BASE / "benchmark/summary.csv")}
    runs = read(BASE / "benchmark/runs.csv")
    metrics = ["total_s", "combined_peak_bytes", "postgres_total_bytes",
               "postgres_raw_bytes", "postgres_staging_bytes", "postgres_mart_bytes"]
    result = {}
    for method in METHODS:
        for scale in SCALES:
            subset = [r for r in runs if r["method"] == method and int(r["scale_pct"]) == scale]
            if sorted(int(r["repeat"]) for r in subset) != [1, 2, 3]:
                raise ValueError(f"Expected three distinct repetitions for {method} {scale}%")
            for metric in metrics:
                unit = 1 if metric == "total_s" else 1024**2
                data = [float(r[metric]) / unit for r in subset]
                ref = summary[scale, method, metric]
                pair = mean(data), stdev(data)
                if any(not isclose(v, float(ref[k]), abs_tol=1e-6)
                       for v, k in zip(pair, ("mean", "sample_sd"))):
                    raise ValueError(f"Inconsistent benchmark for {metric}, {method}, {scale}%")
                result.setdefault((metric, method), []).append(pair)
    return result


def line_chart(result, key, unit):
    fig, ax = canvas(164, .153, .238, .815)
    for method, fmt, fill in [("ETL", "o-", "black"), ("ELT", "s--", "white")]:
        avg, sd = zip(*result[key, method])
        ax.errorbar(SCALES, avg, yerr=sd, fmt=fmt, color="black", markersize=4.4,
                    markerfacecolor=fill, capsize=3, elinewidth=.8, label=method)
    ax.set_xticks(SCALES)
    ax.set_ylim(bottom=0)
    ax.yaxis.set_major_locator(plt.MaxNLocator(nbins=5, steps=[1, 2, 2.5, 5, 10]))
    ax.set_xlim(20, 105)
    ax.grid(axis="y")
    ax.set_xlabel("Proporsi data (%)")
    ax.set_ylabel(unit)
    ax.legend(loc="lower center", bbox_to_anchor=(.5, 1.0), ncol=2, borderaxespad=.15)
    return fig


def storage(result):
    fig, ax = canvas(208, .157, .195, .855, .984)
    ticks, labels = [], []
    for j, scale in enumerate(SCALES):
        for k, method in enumerate(METHODS):
            x = j * 3 + k
            ticks.append(x)
            labels.append(method)
            bottom = 0
            for stage, color, pattern in [("mart", ".37", ""), ("staging", "white", "////"), ("raw", ".82", "")]:
                value = result[f"postgres_{stage}_bytes", method][j][0]
                ax.bar(x, value, bottom=bottom, width=.78, edgecolor="black", linewidth=.65,
                       color=color, hatch=pattern, label=stage.capitalize() if x == 1 else None)
                bottom += value
            if not isclose(bottom, result["postgres_total_bytes", method][j][0], abs_tol=1e-5):
                raise ValueError(f"Inconsistent storage for {method}, {scale}%")
        ax.text(j * 3 + .5, -.174, f"{scale}%", transform=ax.get_xaxis_transform(),
                ha="center", va="top", fontweight="bold")
    ax.set_xticks(ticks, labels, fontsize=9)
    ax.set_ylabel("Ukuran PostgreSQL (MiB)")
    ax.legend(ncol=3, loc="lower center", bbox_to_anchor=(.5, 1.015), borderaxespad=.1)
    ax.grid(axis="y")
    return fig


def render(output, svg=False):
    output.mkdir(parents=True, exist_ok=True)
    result = benchmarks()
    plots = {
        "04-iqr": distribution,
        "08-bulanan": monthly,
        "09-peringkat": stations,
        "10-harian": daily,
        "11-wilayah": weekends,
        "13-waktu-eksekusi": lambda: line_chart(result, "total_s", "Waktu eksekusi (detik)"),
        "14-memori": lambda: line_chart(result, "combined_peak_bytes", "Memori puncak (MiB)"),
        "15-penyimpanan": lambda: storage(result),
    }
    with plt.rc_context(STYLE):
        for name, draw in plots.items():
            fig = draw()
            try:
                fig.savefig(output / f"{name}.png", dpi=684, metadata={"Software": "Matplotlib"})
                if svg:
                    fig.savefig(output / f"{name}.svg", metadata={"Date": None})
            finally:
                plt.close(fig)
    print(f"{len(plots)} plots generated in {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=BASE / "figures")
    parser.add_argument("--svg", action="store_true", help="Also export print-ready SVGs.")
    args = parser.parse_args()
    render(args.output, args.svg)
