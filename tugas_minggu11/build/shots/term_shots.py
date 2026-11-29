"""Runs the evidence commands against the cluster and renders their real output as terminal screenshots.

Usage: python term_shots.py [out_dir]       -> 04, 10, 11, 16, 17 (needs the helper pod from elt-tools.yaml)
       python term_shots.py job [out_dir]   -> 19, taken while the elt-notebook Job is running
out_dir defaults to tugas_minggu11/screenshots."""
import subprocess
import sys
from pathlib import Path

import shots

args = sys.argv[1:]
JOB = bool(args) and args[0] == "job"
args = args[1:] if JOB else args
OUT = Path(args[0]) if args else Path(__file__).resolve().parents[2] / "screenshots"
OUT.mkdir(parents=True, exist_ok=True)
NS = ["-n", "mta-pipeline"]


def run(display: str, argv: list[str]) -> tuple[str, str]:
    r = subprocess.run(argv, capture_output=True, text=True, timeout=180)
    return display, (r.stdout + r.stderr).rstrip()


def psql(sql: str) -> tuple[str, str]:
    return run(f'kubectl -n mta-pipeline exec elt-tools -c psql -- psql -c "{sql}"',
               ["kubectl", *NS, "exec", "elt-tools", "-c", "psql", "--", "psql", "-P", "pager=off", "-c", sql])


def mc(command: str, keep=None) -> tuple[str, str]:
    """`mc` inside the helper pod; `keep` filters the output lines (for long listings)."""
    display, output = run(f"kubectl -n mta-pipeline exec elt-tools -c mc -- mc {command}",
                          ["kubectl", *NS, "exec", "elt-tools", "-c", "mc", "--", "sh", "-c", f"mc {command}"])
    return display, keep(output) if keep else output


def head_tail(text: str, head: int = 4, tail: int = 4) -> str:
    lines = text.splitlines()
    if len(lines) <= head + tail + 1:
        return text
    return "\n".join(lines[:head] + [f"... ({len(lines) - head - tail} baris lain)"] + lines[-tail:])


if JOB:
    APPS = "elt-notebook,mta-kafka,mta-gtfs-producer,mta-spark-elt"
    objects = ["job/elt-notebook", "deploy/mta-gtfs-producer", "deploy/mta-spark-elt", "sts/mta-kafka"]
    nb_logs = subprocess.run(["kubectl", *NS, "logs", "job/elt-notebook"], capture_output=True, text=True).stdout
    shots.terminal(OUT / "19_kubernetes_komponen.png", "Komponen ELT di namespace mta-pipeline", [
        run("kubectl -n mta-pipeline get " + " ".join(objects), ["kubectl", *NS, "get", *objects]),
        run(f"kubectl -n mta-pipeline get pods -l 'app in ({APPS})'", ["kubectl", *NS, "get", "pods", "-l", f"app in ({APPS})"]),
        ("kubectl -n mta-pipeline logs job/elt-notebook | grep -v WARNING",
         "\n".join(l for l in nb_logs.splitlines() if "WARNING" not in l)),
    ])
    shots.close()
    sys.exit()

shots.terminal(OUT / "04_minio_bronze.png", "MinIO · data mentah (bronze) dan hasil transformasi", [
    mc("du --depth 3 lake/mta/elt/"),
    mc("ls --recursive lake/mta/elt/bronze/ridership/ | tail -4"),
    mc("find lake/mta/elt/bronze/gtfs-rt/ --name '*.parquet'", keep=head_tail),
], maxw=1600)

shots.terminal(OUT / "10_postgres_elt.png", "PostgreSQL · skema elt", [
    psql(r"\dt+ elt.*"),
    psql("SELECT day, object_key, rows, md5, is_current FROM elt.raw_ridership_file ORDER BY day DESC, loaded_at DESC LIMIT 4"),
    psql("SELECT 'fact_ridership_hourly' AS tabel, count(*) AS baris, sum(ridership) AS total_ridership FROM elt.fact_ridership_hourly "
         "UNION ALL SELECT 'fact_ridership_daily_station', count(*), sum(ridership) FROM elt.fact_ridership_daily_station "
         "UNION ALL SELECT 'fact_ridership_daily_fare_class', count(*), sum(ridership) FROM elt.fact_ridership_daily_fare_class"),
], maxw=1700)

KAFKA_BIN = "/opt/kafka/bin"
shots.terminal(OUT / "11_kafka.png", "Apache Kafka · topik mta-gtfs-stream", [
    run(f"kubectl -n mta-pipeline exec mta-kafka-0 -- {KAFKA_BIN}/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic mta-gtfs-stream",
        ["kubectl", *NS, "exec", "mta-kafka-0", "--", f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
         "--describe", "--topic", "mta-gtfs-stream"]),
    run(f"kubectl -n mta-pipeline exec mta-kafka-0 -- {KAFKA_BIN}/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic mta-gtfs-stream",
        ["kubectl", *NS, "exec", "mta-kafka-0", "--", f"{KAFKA_BIN}/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092",
         "--topic", "mta-gtfs-stream"]),
    run("kubectl -n mta-pipeline logs deploy/mta-gtfs-producer --tail=3",
        ["kubectl", *NS, "logs", "deploy/mta-gtfs-producer", "--tail=3"]),
])

logs = subprocess.run(["kubectl", *NS, "logs", "deploy/mta-spark-elt", "--tail=600"], capture_output=True, text=True).stdout
batch_lines = "\n".join([l for l in logs.splitlines() if "INFO load batch" in l or "INFO transform batch" in l][-8:])
shots.terminal(OUT / "17_spark_logs.png", "Spark Structured Streaming · query Load dan Transform", [
    ("kubectl -n mta-pipeline logs deploy/mta-spark-elt | grep -E 'load batch|transform batch' | tail -8", batch_lines),
    psql("SELECT batch_id, processed_at::timestamp(0), rows, offset_from, offset_to FROM elt.gtfs_raw_load_batch "
         "ORDER BY batch_id DESC LIMIT 3"),
    psql("SELECT batch_id, processed_at::timestamp(0), raw_files, messages, offset_from, offset_to, observations, minute_rows "
         "FROM elt.gtfs_transform_batch ORDER BY batch_id DESC LIMIT 3"),
], maxw=1750)

shots.terminal(OUT / "16_stream_storage.png", "Silver GTFS-RT di MinIO dan gold di PostgreSQL", [
    mc("du --depth 2 lake/mta/elt/silver/gtfs-rt/"),
    psql("SELECT minute, route_id, direction, observations, late_observations, round(avg_delay_s) AS avg_delay_s, stopped_at "
         "FROM elt.gtfs_delay_minute_v WHERE minute = (SELECT max(minute) - interval '2 minutes' FROM elt.gtfs_delay_minute) "
         "ORDER BY observations DESC LIMIT 6"),
], maxw=1600)
shots.close()
