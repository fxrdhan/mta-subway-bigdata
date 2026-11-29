# Implementation diagram for Tugas Minggu 11: what actually runs in the lab cluster (batch Job and streaming services),
# drawn in the slide style of the Week 9 diagrams (docs/diagrams/pipeline_etl_elt/slide/make_slides.py).
# Usage: python make_diagram.py  -> writes implementasi_elt.html/.png next to this file.
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
SLIDE = HERE.parents[1] / "docs" / "diagrams" / "pipeline_etl_elt" / "slide"
sys.path.insert(0, str(SLIDE))
import make_slides as ms  # noqa: E402

ms.HERE = SLIDE  # icons are read from the Week 9 folder

# Figures from the executed notebook (ELT_Pipeline_executed.ipynb), filled in by build/report/extract_results.py.
N = {
    "days": "690 hari", "rows": "48,2 juta baris", "bronze_mb": "400 MB", "facts": "330.000 baris fakta",
    "stream_rate": "16 pesan per menit", "tests_batch": 19, "tests_stream": 19,
}


def build(n=N):
    bw, sw, bh = 193, 118, 156
    batch = ms.lane("JALUR BATCH · Job <b>elt-notebook</b> · sekali jalan, inkremental",
                    ms.box("orange", "download", "Extract", "requests, 6 thread; <i>fingerprint</i> per hari; Parquet di <i>landing</i>",
                           badge=1, width=bw, height=bh, sm=True)
                    + ms.ARROW
                    + ms.box("teal", "cloud-upload", "Load", "boto3: unggah apa adanya, cek MD5; katalog <code>raw_ridership_file</code>",
                             badge=2, width=bw, height=bh, sm=True, bid="lb"))
    stream = ms.lane("JALUR STREAMING · Deployment · terus-menerus",
                     ms.box("orange", "radio-tower", "Extract", "<b>mta-gtfs-producer</b>: 8 feed tiap 30 detik",
                            badge=1, width=sw, height=bh, sm=True)
                     + ms.ARROW
                     + ms.box("slate", "server", "Kafka", "<b>mta-kafka</b>: topik mta-gtfs-stream",
                              width=sw, height=bh, sm=True)
                     + ms.ARROW
                     + ms.box("teal", "cloud-upload", "Load", "Spark <b>gtfs-raw-load</b>: pesan apa adanya tiap menit",
                              badge=2, width=sw, height=bh, sm=True, bid="ls"))
    ingest = f'<div class="col" style="gap:16px">{batch}{stream}</div>'

    cell = '<div style="display:flex;align-items:center;justify-content:center">{}</div>'
    lake = ('<div class="cont gray" style="padding-top:38px"><div class="clbl">Data lake MinIO · s3://mta/elt/</div>'
            '<div style="display:grid;grid-template-columns:122px 34px 132px 34px 124px;grid-template-rows:auto auto;'
            'row-gap:18px;align-items:center">'
            + cell.format(ms.box("slate", "database", "Bronze", "ridership mentah per hari (Parquet)", width=122, height=150, sm=True, bid="bz1"))
            + cell.format(ms.ARROW)
            + cell.format(ms.box("green", "settings", "Transform", "DuckDB membaca bronze dari MinIO: 12 aturan, fitur, agregasi",
                                 badge=3, width=132, height=200, sm=True, bid="trb"))
            + cell.format(ms.ARROW)
            + '<div class="col" style="gap:12px">'
            + ms.box("teal", "layers", "Silver", "baris bersih per bulan", width=124, height=106, sm=True)
            + ms.box("orange", "layers", "Gold", "3 fakta + 2 dimensi", width=124, height=106, sm=True, bid="gold")
            + "</div>"
            + cell.format(ms.box("slate", "archive", "Bronze", "snapshot GTFS-RT mentah + ZIP jadwal", width=122, height=150, sm=True, bid="bz2"))
            + cell.format(ms.ARROW)
            + cell.format(ms.box("green", "zap", "Transform", "Spark <b>gtfs-transform</b>: keterlambatan vs jadwal",
                                 badge=3, width=132, height=150, sm=True, bid="trs"))
            + cell.format(ms.ARROW)
            + ms.box("teal", "layers", "Silver", "observasi, kedatangan, gangguan; agregatnya (gold) ke PostgreSQL",
                     width=124, height=150, sm=True, bid="silver2")
            + "</div></div>")
    store = ('<div class="col" style="gap:22px;align-items:center">'
             + ms.cyl("warehouse", "PostgreSQL 16", "skema <b>elt</b>",
                      ["fact_ridership_* (3)", "dim_station, dim_date", "raw_ridership_file", "silver_month, pipeline_run",
                       "gtfs_delay_minute / hourly", "gtfs_*_batch"], width=214, bid="pg")
             + ms.box("dark", "archive", "Dataset CSV", "raw_dataset.csv (bronze)<br>transformed_dataset.csv (gold)", width=214, sm=True, bid="csv")
             + "</div>")
    main = ms.SOURCES + ms.ARROW + ingest + ms.gap(44) + lake + ms.gap(44) + store
    conns = [["lb", "bz1"], ["ls", "bz2"], ["gold", "pg", {"ty": 0.3}], ["silver2", "pg", {"ty": 0.72}],
             ["gold", "csv", {"fy": 0.8, "dash": True, "elbow": "late"}]]
    cards = [
        ("Cara dijalankan", "Batch: Job sekali jalan di node Jupyter. Stream: producer, Kafka, dan Spark yang dimulai ulang otomatis."),
        ("Volume data", f"Batch: {n['days']}, {n['rows']} ({n['bronze_mb']} di bronze) menjadi {n['facts']}. Stream: {n['stream_rate']}."),
        ("Data mentah", "Disimpan dulu dan tetap ada: revisi menjadi berkas baru, MD5 diperiksa; Transform hanya membaca bronze."),
        ("Pencatatan", "<code>elt.pipeline_run</code>, <code>elt.raw_ridership_file</code>, <code>elt.gtfs_raw_load_batch</code>, <code>elt.gtfs_transform_batch</code>."),
        ("Pengujian", f"{n['tests_batch']} uji batch dan {n['tests_stream']} uji streaming di notebook; hasil dibaca ulang dari target."),
    ]
    return ms.page("Implementasi ELT Pipeline Data Subway MTA", "Muat mentah dulu, transformasi <em>setelah</em> data tersimpan",
                   main, cards, "#1EA185", main_h=570, conns=conns)


if __name__ == "__main__":
    import json
    import subprocess
    import tempfile
    from urllib.parse import quote
    numbers = dict(N, **json.loads(Path(sys.argv[1]).read_text())) if len(sys.argv) > 1 else N
    out = HERE / "implementasi_elt.html"
    out.write_text(build(numbers))
    with tempfile.TemporaryDirectory() as profile:
        subprocess.run([ms.CHROME, "--headless=new", "--disable-gpu", "--hide-scrollbars", f"--user-data-dir={profile}",
                        "--force-device-scale-factor=2", f"--window-size={ms.W},935", "--virtual-time-budget=10000",
                        f"--screenshot={HERE / 'implementasi_elt.png'}", "file://" + quote(str(out))], check=True, capture_output=True)
    print("wrote implementasi_elt.png")
