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
                if row.get("rules_passed") != 6 or row.get("violations") != 0 or not row.get("journal_days"):
                    raise ValueError("Need complete three-source results and six validation checks")
                hashes.add(row["input_sha256"])
            if any(pair[0][k] != pair[1][k] for k in ("rows", "ridership_total", "transfers_total", "station_hours", "journal_days")):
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


def plot(path: Path, summary: dict, inputs: dict) -> None:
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
    fig.suptitle("Benchmark ETL dan ELT · Ridership MTA, ERA5 dan GTFS-RT", weight="bold", fontsize=15)
    x = [inputs[k]["rows"] / 1_000_000 for k in SCALES]
    for axis, (key, title, units) in zip(axes, specs):
        for method, color, marker in (("ETL", "#126782", "o"), ("ELT", "#BF4C24", "s")):
            means, deviations = zip(*(summary[scale, method][key] for scale in SCALES))
            axis.errorbar(x, means, yerr=deviations, color=color, marker=marker, capsize=3,
                          linewidth=2, label=method)
        axis.set(title=title, ylabel=units, xlabel="Jumlah baris MTA (juta)",
                 xticks=x, ylim=(0, None))
        axis.set_xticklabels([number(v, 2) for v in x])
        axis.grid(axis="y", alpha=0.22)
        axis.legend(frameon=False, loc="lower right" if key == "combined_peak_bytes" else "upper left")
    fig.savefig(path, dpi=180, facecolor="white")
    plt.close(fig)


def number(value: float, places: int = 0) -> str:
    return f"{value:,.{places}f}".translate(str.maketrans(",.", ".,"))


def report(output: Path, records: list[dict], summary: dict, repeats: int) -> None:
    inputs = {record["scale_pct"]: record for record in records}
    etl, elt = summary[100, "ETL"], summary[100, "ELT"]

    def avg(scale: int, method: str, key: str) -> str:
        item = summary[scale, method].get(key)
        return f"{number(item[0], 2)} ± {number(item[1], 2)}" if item else "—"

    def comparison(key: str) -> str:
        return f"{number(etl[key][0], 2)} untuk ETL dan {number(elt[key][0], 2)} untuk ELT"

    lines = [
        "# Benchmark · Berapa biaya mengolah MTA, ERA5 dan GTFS-RT?",
        "",
        "[Panduan Tubes](../README.md) · [Hasil tiap eksekusi](runs.csv) · "
        "[Statistik tiap metrik](summary.csv) · [Skrip eksperimen](../../src/tubes_benchmark.py)",
        "",
        f"**Hasil kedua jalur sama pada {len(records) // 2} pasangan uji.** "
        f"Pada skala penuh, kedua tabel memuat {number(inputs[100]['rows'])} baris. "
        "Pemeriksaan mencakup 19 kolom fakta detail, 15 kolom fakta kompleks per jam dan 14 kolom fitur. Masing-masing eksekusi lulus enam aturan akhir dengan nol pelanggaran.",
        "",
        "## Tiga pertanyaan untuk memilih jalur",
        "",
        f"1. **Seberapa cepat mart siap?** Rata-rata waktu dalam detik adalah {comparison('total_s')}. "
        f"Rasio waktu ELT terhadap ETL mencapai {number(elt['total_s'][0] / etl['total_s'][0], 2)}×.",
        f"2. **Berapa memori puncaknya?** Rata-rata puncak gabungan dalam MiB adalah {comparison('combined_peak_bytes')}. "
        "Puncak Python dan PostgreSQL bisa terjadi pada waktu berbeda.",
        f"3. **Berapa ruang yang tetap terpakai?** Ukuran PostgreSQL dalam MiB adalah {comparison('postgres_total_bytes')}. "
        f"Pada ELT, masing-masing lapisan menyimpan {number(elt['postgres_raw_bytes'][0], 2)} MiB (raw), "
        f"{number(elt['postgres_staging_bytes'][0], 2)} MiB (staging) dan {number(elt['postgres_mart_bytes'][0], 2)} MiB (mart).",
        "",
        "![Waktu sampai commit, memori puncak dan ukuran PostgreSQL pada empat skala](benchmark.png)",
        "",
        "Angka di atas memakai skala 100%. Untuk menilai ruang selama pemrosesan, perhitungkan pula "
        "Parquet sementara ETL. ELT menyimpan data mentah di PostgreSQL sehingga transformasi dapat ditelusuri dari SQL. "
        "Tim menggunakan mart ELT sebagai sumber Superset.",
        "",
        "## Hasil pada setiap skala",
        "",
        f"Setiap angka ditulis sebagai **rata-rata ± simpangan baku sampel** dari {repeats} eksekusi. "
        "Satuan waktu adalah detik dan 1 MiB sama dengan 1.048.576 byte.",
        "",
        "| Skala | Jalur | Waktu total (s) | Puncak memori (MiB) | PostgreSQL (MiB) | Parquet sementara (MiB) |",
        "| ---: | --- | ---: | ---: | ---: | ---: |",
    ]
    for scale in SCALES:
        for method in METHODS:
            values = [avg(scale, method, key) for key in
                      ("total_s", "combined_peak_bytes", "postgres_total_bytes", "intermediate_bytes")]
            lines.append(f"| {scale}% | {method} | {' | '.join(values)} |")

    lines.extend([
        "",
        "### Di tahap mana waktu terpakai?",
        "",
        "ETL baca mengukur pembacaan dan parsing CSV MTA. Transform mencakup pengolahan ERA5, pembacaan arsip GTFS, pencocokan jadwal dalam DuckDB dan fitur PyArrow. ETL muat mencakup COPY, indeks dan pemeriksaan di PostgreSQL. "
        "Pada ELT, pembacaan dan penyalinan data mentah memakai satu aliran `COPY` sehingga dicatat bersama. "
        "Pembuatan mart mencakup pemasangan dan validasi kunci. Waktu total juga mencakup biaya koordinasi antartahap.",
        "",
        "| Skala | ETL baca | ETL transform | ETL muat | ELT baca + muat | ELT staging | ELT mart |",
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
        f"Pada skala penuh, pemuatan ETL menyerap {number(100 * etl['load_s'][0] / etl['total_s'][0], 1)}% "
        "dari rata-rata waktu ETL. Saat ukuran naik dari 25% ke 100%, waktu ETL menjadi "
        f"{number(etl['total_s'][0] / summary[25, 'ETL']['total_s'][0], 2)}× dan ELT menjadi "
        f"{number(elt['total_s'][0] / summary[25, 'ELT']['total_s'][0], 2)}×. "
        "Empat skala ini belum cukup untuk memprediksi kinerja pada volume yang lebih besar.",
        "",
        "### Apakah hasilnya setara?",
        "",
        "Setelah commit, [SQL pembanding](../sql/elt_parity.sql) memasangkan kedua fakta berdasarkan jam, "
        "kompleks stasiun, metode bayar dan kelas tarif. Selisih baris atau nilai menggagalkan pasangan uji.",
        "",
        "| Skala | Baris cocok | Penumpang | Transfer | Baris berbeda |",
        "| ---: | ---: | ---: | ---: | ---: |",
    ])
    for scale in SCALES:
        row = inputs[scale]
        lines.append(f"| {scale}% | {number(row['rows'])} | {number(row['ridership_total'])} "
                     f"| {number(row['transfers_total'])} | {row['differing_rows']} |")

    lines.extend([
        "",
        "### Perubahan satu fitur",
        "",
        "Untuk menambah indikator jam komuter, [ETL](../../src/tubes_features.py) memakai satu baris ekspresi PyArrow "
        "dan [ELT](../sql/elt_features.sql) satu baris SQL. Dua berkas bersama masing-masing menyumbang satu baris "
        "pada DDL dan kontrak tipe. Total per jalur adalah tiga baris dalam tiga berkas. Hitungan ini terbatas "
        "pada kode produksi dan kontrak. Jalankan `rg -n 'is_commute|local_hour IN' src/tubes_features.py "
        "tubes/sql/{features,expected_types,elt_features}.sql`. Hasil seri untuk fitur sederhana ini tidak mengukur "
        "biaya migrasi skema atau perubahan logika jadwal.",
        "",
        "## Cara mengulang eksperimen",
        "",
        f"Siapkan [snapshot bersama](../README.md#memakai-snapshot) `{SNAPSHOT_ID}` di lokasi standar. "
        "Jalankan dari akar repositori dengan Docker dan uv. Sediakan kapasitas untuk satu container "
        "benchmark serta proses Python di luar container.",
        "",
        "```bash",
        "docker pull postgres:16.14",
        "run_dir=data/raw/tubes/final-bench",
        f'uv run --locked --with psutil python src/tubes_benchmark.py run --directory "$run_dir" --repeats {repeats}',
        "uv run --locked --with psutil --with matplotlib python src/tubes_benchmark_report.py \\",
        f'  --directory "$run_dir" --repeats {repeats} --output "$run_dir/report"',
        "```",
        "",
        "Skrip melanjutkan pasangan yang sudah lulus di `run_dir`. Pilih direktori baru untuk pengukuran baru. "
        "Periksa `pair-100-1.json` dan hasil di `report/`. Untuk memperbarui laporan yang dilacak Git, "
        "ganti tujuan menjadi `--output tubes/benchmark`. Empat berkas akan dibuat ulang, termasuk README ini.",
        "",
        "## Cara membaca pengukuran",
        "",
        f"- **Sampel.** {len(SCALES)} skala × {repeats} pengulangan × 2 jalur menghasilkan {len(records)} eksekusi. "
        "Setiap skala mengambil baris awal sesuai urutan CSV di manifest, dibulatkan ke bawah. "
        "Seluruh JSON ERA5, jadwal dan peta tetap dipakai. Jurnal mengikuti tanggal subset dengan tambahan sehari di kedua batas. SHA-256 input harus sama untuk setiap pasangan dan pengulangan pada skala itu. "
        "Potongan awal dapat memiliki komposisi hari dan cuaca berbeda dari snapshot penuh.",
        "- **Lingkungan.** Kedua metode bergantian mendapat giliran pertama pada satu mesin. Setiap pasangan "
        "memakai database baru. PostgreSQL dimulai ulang di antara jalur, sementara cache sistem berkas dipertahankan. "
        "PostgreSQL 16.14 memakai wal_level=minimal, autovacuum dan JIT nonaktif selama eksperimen. Container dibatasi 4 CPU dan 3 GiB dengan `shared_buffers=128MB`, `work_mem=64MB` dan "
        "`maintenance_work_mem=256MB`. Arrow memakai empat thread komputasi.",
        f"- **Versi pembuat laporan.** Python {platform.python_version()} dan PyArrow {pa.__version__}.",
        "- **Waktu.** Pengukuran dimulai saat membaca input lokal dan berakhir saat mart dikomit. "
        "Unduhan API, persiapan subset, startup database, verifikasi silang dan pembuatan view Superset berada di luar interval. Validasi kualitas masing-masing jalur termasuk dalam waktu.",
        "- **Memori.** Setiap sekitar 0,2 detik, pengukur menjumlahkan RSS Python dan memori anonim serta "
        "memori bersama container PostgreSQL. Nilai terbesar dari sampel gabungan menjadi puncak setiap eksekusi.",
        "- **Penyimpanan.** `pg_total_relation_size` menghitung tabel, indeks dan TOAST setelah commit. "
        "Skema log bersama, berkas sumber, WAL dan berkas sementara PostgreSQL tidak dihitung. Parquet ETL dilaporkan terpisah.",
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
    plot(args.output / "benchmark.png", summary, {r["scale_pct"]: r for r in records})
    report(args.output, records, summary, args.repeats)


if __name__ == "__main__":
    main()
