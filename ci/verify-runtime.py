"""Match running files to the cache and an expected commit, then check Streamlit or GTFS progress."""
import argparse
import json
import re
import subprocess
import time

PODS = {"streamlit": "mta-app", "producer": "mta-gtfs-producer", "etl": "mta-spark-streaming",
        "elt": "mta-spark-elt"}
RUNTIME = """
import json, os, pathlib, sys
sys.path.insert(0, '/opt/mta')
import launch
p = pathlib.Path('/tmp/mta-release.json')
state = json.loads(p.read_text())
role = state['role']
deployment, sha, files = launch.read(role)
if (state['sha'], state['id']) != (sha, deployment):
    raise SystemExit('Waiting for process to adopt the new release')
os.kill(state['pid'], 0)
for name, text in files.items():
    if (pathlib.Path(state['directory']) / name).read_text() != text:
        raise SystemExit('Running file mismatch')
if role == 'streamlit':
    from urllib.request import urlopen
    with urlopen('http://127.0.0.1:8501/_stcore/health', timeout=8) as response:
        if response.status != 200 or response.read().strip() != b'ok':
            raise SystemExit('Streamlit unhealthy')
print(json.dumps([role, deployment, sha, len(files)]))
"""
PROGRESS = """
import json, psycopg
rows = {}
with psycopg.connect(application_name='mta-ci-check', connect_timeout=12) as db:
    for name in ('etl.gtfs_stream_batch', 'elt.gtfs_raw_load_batch', 'elt.gtfs_transform_batch'):
        row = db.execute('SELECT batch_id,offset_to FROM ' + name +
                         ' WHERE offset_to IS NOT NULL ORDER BY batch_id DESC LIMIT 1').fetchone()
        rows[name] = row
print(json.dumps(rows))
"""


def probe(role, script):
    result = subprocess.check_output(["kubectl", "-n", "mta-pipeline", "exec",
                                      "deployment/" + PODS[role], "--", "python3", "-Bc", script],
                                     timeout=55, text=True)
    return json.loads(result)


def verify(target, expected, timeout):
    roles = ["streamlit"] if target == "streamlit" else ["producer", "etl", "elt"]
    ids = set()
    for role in roles:
        actual, deployment, sha, count = probe(role, RUNTIME)
        if role != actual or sha != expected:
            raise SystemExit(f"Unexpected {role} release: {sha}")
        ids.add(deployment)
        print(role, "deployment", deployment, sha, count, "files verified", flush=True)
    if len(ids) != 1:
        raise SystemExit("Mixed deployments")
    if target == "streaming":
        first = probe("streamlit", PROGRESS)
        deadline = time.monotonic() + timeout
        print("Initial batches and Kafka offsets", first, flush=True)
        while time.monotonic() < deadline:
            time.sleep(20)
            latest = probe("streamlit", PROGRESS)
            if all(latest[k][0] > row[0] and latest[k][1] > row[1] for k, row in first.items()):
                print("All three advanced", latest)
                return
        raise SystemExit("No confirmed progress across all streams")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("target", choices=["streamlit", "streaming"])
    parser.add_argument("sha", help="Full commit from the GitHub Actions summary")
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args()
    if not re.fullmatch("[a-f0-9]{40}", args.sha):
        parser.error("Expected a full commit SHA")
    verify(args.target, args.sha, args.timeout)
