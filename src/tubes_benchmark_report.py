"""Ringkas hasil benchmark berpasangan dan buat grafik untuk laporan Tubes."""

from __future__ import annotations

import argparse
import csv
import json
import platform
from pathlib import Path
from statistics import mean, stdev

import pyarrow as pa

from tubes_benchmark import BENCH_ROOT, SCALES
from tubes_snapshot import ROOT, SNAPSHOT_ID

METHODS = ("ETL", "ELT")
MIB = 1024**2
METRICS = {
    "total_s": 1,
    "extract_s": 1,
    "transform_s": 1,
    "load_s": 1,
    "staging_s": 1,
    "mart_s": 1,
    "client_peak_rss_bytes": MIB,
    "postgres_peak_bytes": MIB,
    "combined_peak_bytes": MIB,
    "postgres_raw_bytes": MIB,
    "postgres_staging_bytes": MIB,
    "postgres_mart_bytes": MIB,
    "postgres_total_bytes": MIB,
    "intermediate_bytes": MIB,
}


def read_results(directory: Path, repeats: int) -> list[dict]:
    records = []
    for scale in SCALES:
        hashes = set()
        for repeat in range(1, repeats + 1):
            pair = json.loads((directory / f"pair-{scale}-{repeat}.json").read_text())
            if len(pair) != 2 or {row["method"] for row in pair} != set(METHODS):
                raise ValueError(f"Pasangan {scale}% / {repeat} tidak lengkap.")
            for row in pair:
                if (row["scale_pct"], row["repeat"], row["differing_rows"]) != (scale, repeat, 0):
                    raise ValueError(f"Pasangan {scale}% / {repeat} tidak lulus.")
                hashes.add(row["input_sha256"])
            if any(pair[0][k] != pair[1][k] for k in ("rows", "ridership_total", "transfers_total")):
                raise ValueError(f"Metrik hasil pada pasangan {scale}% / {repeat} berbeda.")
            records.extend(pair)
        if len(hashes) != 1:
            raise ValueError(f"Input berubah antar pengulangan {scale}%.")
    return records


def summarize(records: list[dict]) -> dict[tuple[int, str], dict]:
    summary = {}
    for scale in SCALES:
        for method in METHODS:
            rows = [r for r in records if r["scale_pct"] == scale and r["method"] == method]
            stats = {}
            for metric, unit in METRICS.items():
                values = [r[metric] / unit for r in rows if metric in r]
                if values:
                    stats[metric] = (mean(values), stdev(values))
            summary[scale, method] = stats
    return summary


def write_csv(path: Path, records: list[dict]) -> None:
    fields = list(dict.fromkeys(key for row in records for key in row))
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fields, lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)


def plot(path: Path, summary: dict) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
    specs = (
        ("total_s", "Waktu end-to-end", "detik"),
        ("combined_peak_bytes", "Memori puncak gabungan", "MiB"),
        ("postgres_total_bytes", "Storage PostgreSQL", "MiB"),
    )
    fig, axes = plt.subplots(1, 3, figsize=(12.4, 4.0), constrained_layout=True)
    fig.suptitle("Benchmark ETL dan ELT · Ridership MTA dan ERA5", weight="bold", fontsize=15)
    for axis, (key, title, units) in zip(axes, specs):
        for method, color, marker in (("ETL", "#126782", "o"), ("ELT", "#BF4C24", "s")):
            means, deviations = zip(*(summary[scale, method][key] for scale in SCALES))
            axis.errorbar(SCALES, means, yerr=deviations, color=color, marker=marker, capsize=3,
                          linewidth=2, label=method)
        axis.set(title=title, ylabel=units, xlabel="Porsi baris ridership (%)",
                 xticks=SCALES, ylim=(0, None))
        axis.grid(axis="y", alpha=0.22)
        axis.legend(frameon=False, loc="lower right" if key == "combined_peak_bytes" else "upper left")
    fig.savefig(path, dpi=180, facecolor="white")
    plt.close(fig)


def number(value: float, places: int = 0) -> str:
    return f"{value:,.{places}f}".translate(str.maketrans(",.", ".,"))


def report(output: Path, records: list[dict], summary: dict, repeats: int) -> None:
    inputs = {record["scale_pct"]: record for record in records}
    lines = [
        "# Benchmark ETL dan ELT MTA",
        "",
        f"Snapshot `{SNAPSHOT_ID}` diuji pada empat skala dengan {repeats} pasangan per skala "
        f"({len(records)} eksekusi). Tiap pasangan lulus perbandingan seluruh 19 kolom "
        "berdasarkan primary key, dengan nol baris berbeda dan nol baris yatim.",
        "",
        "![Grafik waktu, memori, dan penyimpanan](benchmark.png)",
        "",
        "## Waktu, memori, dan storage",
        "",
        "Angka dalam tabel adalah rata-rata ± simpangan baku sampel. Ukuran dalam MiB (1.048.576 byte).",
        "",
        "| Skala | Baris ridership | Pipeline | End-to-end (s) | Memori puncak gabungan (MiB) | Storage PostgreSQL (MiB) | Parquet sementara ETL (MiB) |",
        "| ---: | ---: | --- | ---: | ---: | ---: | ---: |",
    ]

    def avg(scale: int, method: str, key: str) -> str:
        item = summary[scale, method].get(key)
        return f"{number(item[0], 2)} ± {number(item[1], 2)}" if item else "—"

    for scale in SCALES:
        for method in METHODS:
            values = [avg(scale, method, key) for key in
                      ("total_s", "combined_peak_bytes", "postgres_total_bytes", "intermediate_bytes")]
            lines.append(f"| {scale}% | {number(inputs[scale]['rows'])} | {method} | {' | '.join(values)} |")

    lines.extend([
        "",
        "## Waktu per tahap",
        "",
        "ETL mengukur baca/dekompresi/parse CSV, join dan penulisan Parquet di Python, lalu load hingga mart "
        "terkomit. Pada ELT, ekstraksi dan raw load memakai satu aliran COPY, sehingga waktunya diukur bersama. "
        "Transformasi ELT mencakup staging, join, dan pembuatan mart dengan constraint.",
        "",
        "| Skala | ETL baca CSV (s) | ETL transform (s) | ETL load (s) | ELT baca + raw load (s) | ELT staging (s) | ELT mart (s) |",
        "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ])
    for scale in SCALES:
        cells = [avg(scale, method, metric) for method, metric in (
            ("ETL", "extract_s"), ("ETL", "transform_s"), ("ETL", "load_s"),
            ("ELT", "load_s"), ("ELT", "staging_s"), ("ELT", "mart_s"),
        )]
        lines.append(f"| {scale}% | {' | '.join(cells)} |")

    lines.extend([
        "",
        "## Kesamaan hasil",
        "",
        "| Skala | Baris yang cocok | Total penumpang | Total transfer | Baris dengan nilai berbeda |",
        "| ---: | ---: | ---: | ---: | ---: |",
    ])
    for scale in SCALES:
        row = inputs[scale]
        lines.append(f"| {scale}% | {number(row['rows'])} | {number(row['ridership_total'])} "
                     f"| {number(row['transfers_total'])} | 0 |")

    etl = summary[100, "ETL"]
    elt = summary[100, "ELT"]
    etl_growth = etl["total_s"][0] / summary[25, "ETL"]["total_s"][0]
    elt_growth = elt["total_s"][0] / summary[25, "ELT"]["total_s"][0]
    lines.extend([
        "",
        "## Pembacaan hasil",
        "",
        f"- Pada 100%, ETL rata-rata {number(etl['total_s'][0], 2)} s dan ELT {number(elt['total_s'][0], 2)} s. "
        f"Rasio waktu ELT terhadap ETL adalah {number(elt['total_s'][0] / etl['total_s'][0], 2)}×.",
        f"- Dari 25% ke 100%, waktu end-to-end bertambah {number(etl_growth, 2)}× untuk ETL "
        f"dan {number(elt_growth, 2)}× untuk ELT ketika jumlah baris meningkat sekitar 4×.",
        f"- Pada 100%, load ETL rata-rata {number(etl['load_s'][0], 2)} s. "
        f"ELT memakai {number(elt['load_s'][0], 2)} s untuk baca + raw load, "
        f"{number(elt['staging_s'][0], 2)} s untuk staging, dan "
        f"{number(elt['mart_s'][0], 2)} s untuk mart dengan constraint.",
        f"- Pada 100%, memori puncak gabungan ETL rata-rata {number(etl['combined_peak_bytes'][0], 2)} MiB "
        f"dan ELT {number(elt['combined_peak_bytes'][0], 2)} MiB. "
        "Rincian puncak Python, PostgreSQL, dan jumlah sampel tersedia di CSV.",
        f"- Storage PostgreSQL ELT pada 100% terdiri dari raw {number(elt['postgres_raw_bytes'][0], 2)} MiB, "
        f"staging {number(elt['postgres_staging_bytes'][0], 2)} MiB, dan mart "
        f"{number(elt['postgres_mart_bytes'][0], 2)} MiB. ETL menyimpan mart "
        f"{number(etl['postgres_mart_bytes'][0], 2)} MiB dan membuat Parquet sementara "
        f"{number(etl['intermediate_bytes'][0], 2)} MiB.",
        "",
        "## Protokol dan batas pengukuran",
        "",
        "- Subset dibentuk dari prefiks urutan file CSV di manifest. Jumlah baris dihitung dengan membulatkan "
        "ke bawah pada 25%, 50%, dan 75%. File CSV pada batas subset dipotong pada batas record. "
        "Setiap skala memakai satu inventaris SHA-256 yang sama untuk semua pengulangan dan kedua metode. "
        "JSON ERA5 lengkap dipakai pada seluruh skala.",
        "- Semua pasangan berjalan berurutan pada satu mesin, dengan image PostgreSQL 16 yang sama. "
        "PostgreSQL benchmark dibatasi 4 CPU dan memori 3 GiB, dengan `shared_buffers=128MB`, "
        "`work_mem=64MB`, dan `maintenance_work_mem=256MB`. Arrow memakai 4 thread komputasi. "
        "Tiap pasangan memakai database baru, urutan kedua metode diselang-seling, dan proses PostgreSQL "
        "dimulai ulang di antara kedua metode. Cache filesystem mesin dipertahankan.",
        f"- Runtime pemrosesan memakai Python {platform.python_version()} dan PyArrow {pa.__version__}.",
        "- Kedua metode menambahkan PK dan FK secara bulk pada tabel benchmark yang baru. "
        "Pembuatan dan validasi constraint termasuk waktu end-to-end hingga commit. "
        "Waktu persiapan subset, startup PostgreSQL, dan pemeriksaan kesetaraan setelah commit dicatat di luar waktu pipeline. "
        "Pemuatan snapshot benchmark mengukur jalur pertama kali ke skema kosong.",
        "- Memori puncak gabungan adalah maksimum jumlah RSS proses Python dan memori anon + shared memory "
        "container PostgreSQL pada sampel yang sama, sekitar tiap 0,2 detik. Puncak masing-masing komponen "
        "juga dicatat di CSV. Page cache filesystem berada di luar cakupan metrik ini.",
        "- Storage PostgreSQL memakai `pg_total_relation_size` untuk tabel, indeks, dan TOAST tiap lapisan "
        "setelah commit. Ukuran berkas sumber yang sama, WAL, dan spill sementara PostgreSQL berada di luar angka ini.",
        "",
        "[CSV per eksekusi](runs.csv) · [CSV ringkasan statistik](summary.csv) · "
        "[Skrip benchmark](../../src/tubes_benchmark.py)",
    ])
    (output / "README.md").write_text("\n".join(lines) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=BENCH_ROOT)
    parser.add_argument("--output", type=Path, default=ROOT / "tubes/benchmark")
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 3:
        parser.error("Perlu minimal tiga pengulangan per skala untuk laporan Tubes.")
    records = read_results(args.directory, args.repeats)
    summary = summarize(records)
    args.output.mkdir(parents=True, exist_ok=True)
    write_csv(args.output / "runs.csv", sorted(records, key=lambda r: (r["scale_pct"], r["repeat"], r["order"])))
    stats = [
        {"scale_pct": scale, "method": method, "metric": metric,
         "unit": "seconds" if METRICS[metric] == 1 else "MiB", "mean": round(avg, 6), "sample_sd": round(sd, 6)}
        for (scale, method), values in summary.items() for metric, (avg, sd) in values.items()
    ]
    write_csv(args.output / "summary.csv", stats)
    plot(args.output / "benchmark.png", summary)
    report(args.output, records, summary, args.repeats)


if __name__ == "__main__":
    main()
