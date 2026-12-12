"""Publish small benchmark evidence files, excluding host paths and data extracts."""

import argparse
import csv
import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
QUERIES = [
    (
        "Jumlah setiap tabel",
        "Bandingkan tabel fisik dengan jumlah yang dicatat saat pemuatan.",
        "Keenam tabel cocok dengan log. Selisih nol juga berlaku untuk kedua tingkat fakta.",
    ),
    (
        "Kunci yatim",
        "Uji tiga foreign key melalui LEFT JOIN.",
        "Ketiga jumlah yatim nol. Seluruh detail memiliki tanggal, kompleks dan kategori tarif yang dikenal.",
    ),
    (
        "KPI bulanan",
        "Hitung total dan rata-rata per hari.",
        "Januari mencatat 101.897.556 perjalanan. Februari memiliki 96.638.102 dalam tiga hari lebih sedikit.",
    ),
    (
        "Sepuluh kompleks teratas",
        "Urutkan volume dari yang terbesar dengan ID sebagai pemecah seri.",
        "Kompleks 611 teratas dengan 7.051.566 perjalanan. Delapan posisi pertama ada di Manhattan.",
    ),
    (
        "Pertumbuhan dengan LAG",
        "Bandingkan total dan rata-rata terhadap bulan sebelumnya.",
        "Total Februari turun 5,16%, tetapi rata-rata hariannya naik 5,00%. Januari tidak punya acuan sebelumnya.",
    ),
    (
        "Peringkat per wilayah",
        "Ambil dua peringkat teratas di setiap wilayah memakai ROW_NUMBER.",
        "Atlantic Av-Barclays Ctr memimpin Brooklyn tanpa masuk daftar sepuluh terbesar kota.",
    ),
    (
        "Rata-rata bergerak",
        "Bandingkan sepuluh tanggal terakhir terhadap rerata tujuh hari berjalan.",
        "Volume 23 Februari sebesar 861.364 jauh di bawah rerata 2.959.850,71. Jendela menghaluskan fluktuasi harian.",
    ),
    (
        "Wilayah dan jenis hari",
        "Gabungkan fakta dengan dua dimensi dan bandingkan rerata per hari.",
        "Di kelima wilayah, rata-rata akhir pekan lebih rendah dari hari kerja. Manhattan tetap teratas.",
    ),
]


def rows(path):
    with path.open() as src:
        return list(csv.DictReader(src))


def verify_pair(source, scale, rep):
    tag = f"{scale}-{rep}"
    pair = json.loads((source / f"pair-{tag}.json").read_bytes())
    if len(pair) != 2 or {x["method"] for x in pair} != {"ETL", "ELT"}:
        raise ValueError("Incomplete pair")
    if any(
        (x["scale_pct"], x["repeat"], x["rules_passed"], x["violations"], x["differing_rows"])
        != (scale, rep, 6, 0, 0)
        for x in pair
    ):
        raise ValueError(f"Invalid metrics {tag}")
    logs = rows(source / f"loads-{tag}.csv")
    for event in logs:
        if (
            int(event["rows_loaded"]) < 1
            or int(event["column_count"]) != len(json.loads(event["columns_json"]))
            or event["status"] != "SUCCESS"
            or float(event["duration_s"]) < 0
        ):
            raise ValueError(f"Invalid load record in {tag}")
    for table, count in [
        ("fact_station_hour", pair[0]["station_hours"]),
        ("station_features", pair[0]["station_hours"]),
        ("fact_ridership_detail", pair[0]["rows"]),
    ]:
        for schema in ["tubes_etl", "tubes_elt_mart"]:
            totals = [int(x["rows_loaded"]) for x in logs if x["target_table"] == schema + "." + table]
            if totals != [count]:
                raise ValueError(f"Table count mismatch in {tag} for {schema}.{table}")
    for key, n in [("profile", 1), ("quality", 12)]:
        evidence = rows(source / f"{key}-{tag}.csv")
        if len(evidence) != n * 2:
            raise ValueError("Incomplete audit")
        group = [
            [{k: v for k, v in x.items() if k != "pipeline"} for x in evidence if x["pipeline"] == method]
            for method in ("ETL", "ELT")
        ]
        if group[0] != group[1] or len(group[0]) != n:
            raise ValueError(f"{key} differs in {tag}")
        if key == "quality" and sum(x["phase"] == "after" and x["status"] == "PASS" for x in group[0]) != 6:
            raise ValueError(f"Quality failure {tag}")
    return len(logs)


def all_logs(source, target, scales=(25, 50, 75, 100)):
    for key in ("loads", "quality", "profile"):
        with (target / (key + "_all.csv")).open("w", newline="") as handle:
            writer = None
            for scale in scales:
                for repeat in (1, 2, 3):
                    for row in rows(source / f"{key}-{scale}-{repeat}.csv"):
                        record = {"scale_pct": scale, "repeat": repeat, **row}
                        if writer is None:
                            writer = csv.DictWriter(handle, fieldnames=list(record), lineterminator="\n")
                            writer.writeheader()
                        writer.writerow(record)


def publish(source, target):
    for scale in (25, 50, 75, 100):
        for repeat in (1, 2, 3):
            print(scale, repeat, verify_pair(source, scale, repeat), "verified load events")
    target.mkdir(exist_ok=True, parents=True)
    all_logs(source, target)
    for key in ["loads", "quality", "profile"]:
        shutil.copyfile(source / f"{key}-100-1.csv", target / (key + ".csv"))
    out = target / "analysis"
    out.mkdir(exist_ok=True)
    queries = sorted((ROOT / "tubes/sql/analysis").glob("*.sql"))
    lines = [
        "# Delapan pertanyaan untuk mart ELT",
        "",
        "Hasil berasal dari pengulangan pertama skala penuh. Semua berkas memuat maksimal sepuluh baris. "
        "Tanda panjang berarti tidak ada nilai pembanding. Kueri dapat dijalankan sendiri di PostgreSQL "
        "setelah [memuat arsip](../../README.md#memakai-snapshot).",
        "",
    ]
    for path, (title, goal, conclusion), length in zip(
        queries, QUERIES, [6, 1, 2, 10, 2, 10, 10, 10], strict=True
    ):
        name = path.stem + ".csv"
        result = rows(source / name)
        if len(result) != length or any(x.get("difference", "0") != "0" for x in result):
            raise ValueError(name)
        shutil.copyfile(source / name, out / name)
        lines.extend(
            [
                f"## {path.stem[:2]} · {title}",
                "",
                goal,
                "",
                f"[SQL](../../sql/analysis/{path.name}) · [CSV]({name})",
                "",
                "| " + " | ".join(result[0]) + " |",
                "| " + " | ".join(["---"] * len(result[0])) + " |",
            ]
        )
        for row in result:
            lines.append("| " + " | ".join(v or "—" for v in row.values()) + " |")
        lines.extend(["", conclusion, ""])
    (out / "README.md").write_text("\n".join(lines))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, default=ROOT / "data/raw/tubes/final-bench")
    parser.add_argument("--output", type=Path, default=ROOT / "tubes/evidence")
    args = parser.parse_args()
    publish(args.directory, args.output)
