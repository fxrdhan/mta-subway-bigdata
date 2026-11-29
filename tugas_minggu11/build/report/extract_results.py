"""Extracts the figures used by Dokumentasi_ELT from the executed notebook into results11.json, and the figures of the
implementation diagram into diagram_numbers.json next to it.
Usage: python extract_results.py <executed.ipynb> <results11.json>"""
import ast
import datetime as dt
import io
import json
import re
import sys
from pathlib import Path

import pandas as pd

nb = json.load(open(sys.argv[1]))
OUT = Path(sys.argv[2])
cells = [c for c in nb["cells"] if c["cell_type"] == "code"]
MONTHS = "Januari Februari Maret April Mei Juni Juli Agustus September Oktober November Desember".split()


def cell(marker):
    for c in cells:
        if marker in "".join(c["source"]):
            return c
    raise KeyError(marker)


def text(marker):
    out = []
    for o in cell(marker).get("outputs", []):
        if o["output_type"] == "stream":
            out.append("".join(o["text"]))
        elif o["output_type"] in ("execute_result", "display_data") and "text/html" not in o["data"]:
            out.append("".join(o["data"].get("text/plain", "")))
    return "\n".join(out)


def frame(marker, k=-1):
    htmls = ["".join(o["data"]["text/html"]) for o in cell(marker).get("outputs", [])
             if o["output_type"] in ("execute_result", "display_data") and "text/html" in o["data"]]
    return pd.read_html(io.StringIO(htmls[k]), index_col=0, thousands=None, keep_default_na=False)[0]


def series(block):
    """Parses a printed pandas Series ('key   value' lines)."""
    out = {}
    for line in block.splitlines():
        m = re.match(r"^(\S.*?)\s{2,}(\S.*)$", line)
        if m and not line.startswith(("Name:", "dtype")):
            out[m.group(1).strip()] = m.group(2).strip()
    return out


intc = lambda s: int(float(str(s).replace(",", "")))
day_id = lambda d: f"{d.day} {MONTHS[d.month - 1]} {d.year}"
rows_of = lambda df: [[str(v) for v in r] for r in df.itertuples(index=False)]
errors = [o for c in cells for o in c.get("outputs", []) if o["output_type"] == "error"]
assert not errors, f"notebook has errors: {[e['ename'] for e in errors]}"

times = [c["metadata"].get("execution", {}) for c in cells]
start = min(pd.Timestamp(t["iopub.execute_input"]) for t in times if "iopub.execute_input" in t)
end = max(pd.Timestamp(t["shell.execute_reply"]) for t in times if "shell.execute_reply" in t)
R = {"run_date_id": day_id(start.date()), "total_min": round((end - start).total_seconds() / 60)}

# ---------------- Batch ----------------
B = {"workers": 6}
m = re.search(r"Sumber dapat diakses: (\d+) hari \((\S+) s\.d\. (\S+)\), ([\d,]+) baris", text("server = server_fingerprints()"))
B["server_days"], B["server_rows"] = int(m.group(1)), intc(m.group(4))
first, last = dt.date.fromisoformat(m.group(2)), dt.date.fromisoformat(m.group(3))
B["first_day_id"], B["last_day_id"] = day_id(first), day_id(last)
m = re.search(r"perlu ekstraksi (\d+) hari", text("days_to_extract, removed_days = plan_days("))
B["days"] = int(m.group(1))
t = text("extracted = extract(days_to_extract, server)")
B["rows"] = intc(re.search(r"Proses Extract selesai: ([\d,]+) baris", t).group(1))
B["extract_min"] = float(re.search(r"Waktu ekstraksi: ([\d.]+) menit", t).group(1))
B["landing_mb"] = int(re.search(r"ukuran: (\d+) MB", t).group(1))
B["cols"] = int(re.search(r"jumlah kolom: (\d+)", text("n_rows = duck_value")).group(1))
m = re.search(r"Baris duplikat persis: ([\d,]+) \| duplikat kunci .*?: ([\d,]+)", text('dup_keys = count_duplicates(KEY_COLUMNS, "landing")'))
B["dup_rows"], B["dup_keys"] = intc(m.group(1)), intc(m.group(2))
sb = series(text("summary_before = {"))
B["missing"], B["type_before"] = intc(sb["nilai_kosong"]), sb["tipe ridership/transfers"]
B["total_ridership"], B["total_transfers"] = intc(sb["total ridership"]), intc(sb["total transfers"])

t = text("files_loaded = load_raw(")
B["files_loaded"] = int(re.search(r"dimuat ke storage: (\d+) berkas", t).group(1))
B["load_s"] = int(re.search(r"Waktu load: (\d+) detik", t).group(1))
lc = series(text("load_check = pd.Series"))
B["load_check"] = lc
B["bronze_mb"] = float(lc["ukuran total MinIO (MB)"])
B["stored_rows"] = intc(lc["baris dibaca kembali dari MinIO"])
B["md5_same"] = intc(lc["MD5 sama (isi identik)"])

t = text("monthly_violations = violations_by_month()")
m = re.search(r"Inspeksi ([\d,]+) baris mentah di MinIO selesai dalam (\d+) detik \| duplikat kunci: ([\d,]+)", t)
B["inspect_s"], B["bronze_dup_keys"] = int(m.group(2)), intc(m.group(3))
insp = frame("monthly_violations = violations_by_month()")
B["inspection"] = [[k, intc(r["pelanggaran"]), r["dampak"]] for k, r in insp.iterrows()]
B["counts"] = {k: intc(r["pelanggaran"]) for k, r in insp.iterrows()}
t = text("built = transform(months_to_transform)")
B["months"] = int(re.search(r"ditransformasi: (\d+) bulan silver", t).group(1))
B["transform_min"] = float(re.search(r"Waktu transformasi: ([\d.]+) menit", t).group(1))
B["validation"] = [[k, v == "True"] for k, v in series(text("validation = validate(after")).items()]
comp = frame("comparison = pd.DataFrame.from_dict")
B["comparison"] = [[k, str(r.iloc[0]), str(r.iloc[1])] for k, r in comp.iterrows()]
B["total_transfers_after"] = intc(comp.loc["total transfers"].iloc[1])
B["silver_cols"] = intc(comp.loc["kolom"].iloc[1])

t = text("written = publish(built, monthly_violations)")
B["publish_s"] = int(re.search(r"Waktu penyimpanan ke PostgreSQL: (\d+) detik", t).group(1))
written = {k: intc(v) for k, v in series(t).items() if re.fullmatch(r"[\d,]+", v)}
B["written"] = written
B["facts_written"] = sum(v for k, v in written.items() if k.startswith("fact"))
B["stored"] = {k: intc(v) for k, v in series(text("layers = lake_layers()")).items() if re.fullmatch(r"[\d,]+", v)}
B["stations"] = B["stored"]["dim_station"]
B["layers"] = rows_of(frame("layers = lake_layers()"))
cons = frame("consistency = pd.DataFrame([compare_fact")
B["consistency"] = [[r["tabel"], intc(r["baris gold (MinIO)"]), intc(r["baris PostgreSQL"]),
                     intc(r["total ridership gold"]), intc(r["total ridership PostgreSQL"]), str(r["sama"]) == "True"]
                    for _, r in cons.iterrows()]
pres = frame("raw_after = check_raw_storage()")
B["raw_preserved"] = [[k, str(r["setelah Load"]), str(r["setelah Transform"]), str(r["sama"]) == "True"] for k, r in pres.iterrows()]
t = text('transformed_csv = OUTPUT / "transformed_dataset.csv"')
m = re.search(r"raw_dataset\.csv: ([\d.]+) MB, ([\d,]+) baris", t)
B["raw_csv_mb"], B["raw_csv_rows"] = float(m.group(1)), intc(m.group(2))
m = re.search(r"transformed_dataset\.csv: ([\d.]+) MB, ([\d,]+) baris", t)
B["csv_mb"], B["csv_rows"] = float(m.group(1)), intc(m.group(2))
m = re.search(r"mencakup (\S+) s\.d\. (\S+)", t)
B["raw_csv_from_id"], B["raw_csv_to_id"] = day_id(dt.date.fromisoformat(m.group(1))), day_id(dt.date.fromisoformat(m.group(2)))

runs_frame = frame("second = run_elt(force_days=1)")
def as_list(value):
    """'[2026-11, 2026-10]' (list as rendered in the HTML table) -> ['2026-11', '2026-10']."""
    return [x.strip(" '\"") for x in str(value).strip("[]").split(",") if x.strip(" '\"")]


def run_result(row):
    return {"hari": intc(row["hari"]), "baris_extract": intc(row["baris_extract"]), "berkas_load": intc(row["berkas_load"]),
            "bulan": as_list(row["bulan"]), "tanggal": as_list(row["tanggal"])}
B["second"], B["third"] = run_result(runs_frame.iloc[0]), run_result(runs_frame.iloc[1])
t = text("refreshed_day = dt.date")
m = re.search(r"Versi berkas mentah untuk (\S+): (\d+) \| baris fakta sebelum run kedua dan ketiga: ([\d,]+), sesudah: ([\d,]+)", t)
B["refreshed_day_id"], B["versions_n"] = day_id(dt.date.fromisoformat(m.group(1))), int(m.group(2))
B["facts_before_runs"], B["facts_after_runs"] = intc(m.group(3)), intc(m.group(4))
B["versions"] = [[str(r["object_key"]), intc(r["rows"]), str(r["loaded_at"]), str(r["is_current"]) == "True",
                  str(r["ada di MinIO"]) == "True", str(r["MD5 cocok"]) == "True"] for _, r in frame("refreshed_day = dt.date").iterrows()]
stage = series(text("run_log = pg_frame"))
B["stage_seconds"] = {k: float(v) for k, v in stage.items() if re.fullmatch(r"[\d.]+", v)}
runs = frame("run_log = pg_frame")
B["runs"] = [[str(r["mulai"]), str(r["selesai"]), r["status"], r["tahap"],
              intc(r["hari"]) if str(r["hari"]) not in ("", "nan") else 0,
              intc(r["baris"]) if str(r["baris"]) not in ("", "nan") else 0,
              intc(r["berkas"]) if str(r["berkas"]) not in ("", "nan") else 0,
              str(r["bulan"]), str(r["keterangan"])] for _, r in runs.iterrows()]
m = re.search(r"dimuat: (\d+) dari (\d+)", text("order_check = pg_frame"))
B["order_ok"], B["order_total"] = int(m.group(1)), int(m.group(2))
B["tests"] = rows_of(frame("test_table = pd.DataFrame(tests"))
B["row_flow"] = rows_of(frame("row_flow = pd.DataFrame"))
t = text("approach = pd.DataFrame")
lines = [l for l in t.splitlines() if l.strip()]
nums = [intc(x) for x in lines[1].split()] if len(lines) > 1 and re.fullmatch(r"[\d\s]+", lines[1]) else []
B["etl_vs_elt"] = dict(zip(["common", "same", "different", "revised"], nums))
appr = frame("approach = pd.DataFrame")
B["approach"] = [[k, str(r.iloc[0]), str(r.iloc[1])] for k, r in appr.iterrows()]
R["batch"] = B

# ---------------- Streaming ----------------
S = {}
m = re.search(r"Jumlah pesan: (\d+) \| jumlah atribut per pesan: (\d+)", text("messages = read_messages(prime_start, window_end)"))
S["messages_read"], S["message_attrs"] = int(m.group(1)), int(m.group(2))
S["static_files"] = [[str(r["tanggal layanan"]), str(r["objek"]), intc(r["bytes"]), str(r["ada di MinIO"]) == "True"]
                     for _, r in frame("static_files = pg_frame(").iterrows()]
S["raw_schema"] = re.findall(r"^\s*(\w+)\s+(VARCHAR|BLOB|INTEGER|BIGINT|TIMESTAMP[^\n]*|DATE)\s*$",
                             text("Struktur data mentah GTFS-RT di bronze"), re.M)
k = series(text("low, high = consumer.get_watermark_offsets"))
S["kafka_stored"], S["kafka_low"], S["kafka_high"] = intc(k["pesan tersimpan di Kafka"]), intc(k["offset terendah tersimpan"]), intc(k["offset tertinggi"])
bz = series(text("bronze_objects = list_objects("))
S["load_batches"], S["load_msgs"] = intc(bz["batch Load tercatat"]), intc(bz["pesan dimuat (log Load)"])
S["bronze_files"], S["bronze_mb"] = intc(bz["berkas Parquet di bronze"]), float(bz["ukuran bronze (MB)"])
S["bronze_dates"], S["bronze_rows"] = intc(bz["partisi tanggal"]), intc(bz["baris di bronze"])
S["bronze_offsets"], S["bronze_gapless"] = bz["offset bronze"], bz["offset tanpa celah"] == "True"
S["bronze_by_date"] = rows_of(frame("bronze_objects = list_objects("))
ident = series(text("kafka_md5 = {"))
S["window_range"] = ident["jendela pemeriksaan"]
S["window_bronze"], S["window_kafka"], S["identical"] = intc(ident["pesan di bronze"]), intc(ident["pesan di Kafka"]), intc(ident["payload identik (MD5)"])
sm = series(text("summary_stream = pd.Series"))
S["window_msgs"] = intc(sm["pesan (snapshot feed)"])
for key, col in [("entities", "entitas"), ("trip_updates", "trip_update"), ("vehicles", "vehicle"), ("alerts_raw", "alert"),
                 ("stop_time_updates", "stop_time_update"), ("arah_kosong", "arah_kosong"), ("status_kosong", "status_kosong"),
                 ("prediksi_lampau", "prediksi_lampau"), ("snapshot_berulang", "snapshot_berulang")]:
    S[key] = intc(sm[col])
S["window_mb"] = float(sm["ukuran total (MB)"])
S["mb_per_hour"] = round(S["window_mb"] / (S["window_msgs"] / 16) * 60, 1)
t = text("agg = gt.aggregate(window)")
m = re.search(r"Jadwal statis: (\S+) \(([\d.]+) MB, MD5 cocok: (\w+)\) \| ([\d,]+) trip, ([\d,]+) jadwal", t)
S["static_key"], S["static_mb"], S["static_md5_ok"] = m.group(1), float(m.group(2)), m.group(3) == "True"
S["static_trips"], S["static_stop_times"] = intc(m.group(4)), intc(m.group(5))
m = re.search(r"ditransformasi: (\d+) observasi, (\d+) baris menit, (\d+) baris jam, (\d+) kedatangan, (\d+) gangguan", t)
S["obs"], S["minute_rows"], S["hour_rows"], S["arrivals"], S["alerts"] = map(int, m.groups())
S["validation"] = [[k, v == "True"] for k, v in series(text("validation_stream = {")).items()]
comp = frame("comparison_stream = pd.DataFrame")
S["comparison"] = [[k, str(r.iloc[0]), str(r.iloc[1])] for k, r in comp.iterrows()]
S["matched_pct"] = int(re.search(r"ada untuk (\d+)%", comp.loc["keterlambatan"].iloc[1]).group(1))
counts = series(text("structure_stream = pg_frame"))
S["pg_minute"], S["pg_hourly"] = intc(counts["elt.gtfs_delay_minute"]), intc(counts["elt.gtfs_delay_hourly"])
S["silver"] = {name: [intc(f), float(mb)] for name, f, mb in
               re.findall(r"^(alerts|arrivals|observations)\s+(\d+)\s+([\d.]+)$", text("structure_stream = pg_frame"), re.M)}
t = text("consistency_stream = (")
m = re.search(r"berbeda (\d+) dari (\d+) \| silver: menit dengan jumlah observasi sama (\d+) dari (\d+) \| "
              r"kedatangan ditemukan di silver (\d+) dari (\d+)", t)
S["keys_diff"], S["keys_compared"], S["silver_same"], S["full_minutes"], S["arrivals_found"], S["arrival_ids"] = map(int, m.groups())
integ = series(text("integration_stream = pd.Series"))
S["integration"] = integ
S["transform_batches"] = intc(integ["batch Transform tercatat"])
S["avg_batch_s"] = float(integ["rata-rata durasi batch Transform (s)"])
S["latency_s"] = float(integ["latensi median feed → PostgreSQL, kondisi normal (s)"])
S["catchup_batches"] = intc(integ["batch Transform saat mengejar pesan lama"])
S["steady_batches"] = intc(integ["batch Transform kondisi normal (≤ 32 pesan)"])
S["load_lag"] = intc(integ["lag Load (pesan Kafka belum di bronze)"])
S["transform_lag"] = intc(integ["lag Transform (pesan bronze belum ditransformasi)"])
S["tests"] = rows_of(frame("stream_test_table = pd.DataFrame"))
S["row_flow"] = rows_of(frame("stream_row_flow = pd.DataFrame"))
R["stream"] = S

json.dump(R, open(OUT, "w"), indent=1, ensure_ascii=False)

fmt = lambda x: f"{x:,}".replace(",", ".")
diagram = {
    "days": f"{B['days']} hari",
    "rows": f"{B['rows'] / 1e6:.1f} juta baris".replace(".", ","),
    "bronze_mb": f"{B['bronze_mb']:.0f} MB",
    "facts": f"{fmt(B['facts_written'])} baris fakta",
    "stream_rate": "16 pesan per menit",
    "tests_batch": len(B["tests"]),
    "tests_stream": len(S["tests"]),
}
(OUT.parent / "diagram_numbers.json").write_text(json.dumps(diagram, indent=1, ensure_ascii=False))
print(json.dumps({k: (v if not isinstance(v, dict) else {kk: vv for kk, vv in v.items() if not isinstance(vv, (list, dict))})
                  for k, v in R.items()}, indent=1, ensure_ascii=False)[:4000])
print("diagram:", diagram)
