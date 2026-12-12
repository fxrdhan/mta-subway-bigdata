"""Apply successful, explicitly dispatched main releases of the MTA dashboard."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
from urllib.request import Request, urlopen

REPO = "fxrdhan/mta-subway-bigdata"
API = f"https://api.github.com/repos/{REPO}"
ENV = "superset-production"
STATE = Path("/state/superset/dashboard-release.json")
BUNDLED = Path(__file__).resolve().parent / "provision_dashboard.py"
LIMIT = 256 * 1024
POLL = 150


def download(url):
    request = Request(url, headers={"User-Agent": "mta-superset-release"})
    with urlopen(request, timeout=15) as response:
        if response.url != url:
            raise ValueError("Unexpected redirect")
        data = response.read(LIMIT + 1)
    if len(data) > LIMIT:
        raise ValueError("Response too large")
    return data


def github(path):
    return json.loads(download(API + path))


def checked_source(record):
    source = record["source"].encode("utf-8")
    if not source or hashlib.sha256(source).hexdigest() != record["sha256"]:
        raise ValueError("Dashboard digest mismatch")
    compile(source, "provision_dashboard.py", "exec")
    return source


def approved(item, target, previous_id):
    """Require the precise successful Actions attempt and its Woodpecker deployment."""
    deployment, sha = int(item["id"]), item["sha"]
    if deployment <= previous_id or not re.fullmatch("[0-9a-f]{40}", sha):
        return False
    if not (item["environment"] == f"{target}-production" and item["production_environment"]
            and item["task"] == "deploy" and item["ref"] == sha
            and item["creator"]["login"] == "github-actions[bot]"):
        return False

    if github("/git/ref/heads/main")["object"]["sha"] != sha:
        return False
    payload = item["payload"]
    run_id, attempt = int(payload["run_id"]), int(payload["attempt"])
    run = github(f"/actions/runs/{run_id}/attempts/{attempt}")
    if not (run["event"] == "workflow_dispatch" and run["conclusion"] == "success"
            and run["path"] == ".github/workflows/deploy.yml"
            and run["display_title"] == f"{target.capitalize()} deploy · main"
            and run["head_repository"]["full_name"] == REPO
            and run["head_branch"] == "main" and run["head_sha"] == sha
            and run["id"] == run_id and run["run_attempt"] == attempt):
        return False
    statuses = github(f"/deployments/{deployment}/statuses?per_page=1")
    if not statuses or statuses[0]["state"] != "success":
        return False
    if not re.fullmatch(r"https://[^/]+/repos/\d+/pipeline/\d+(?:/\d+)?", statuses[0]["log_url"]):
        return False

    return True


def candidate(previous_id):
    # Only the newest production request may advance this installation.
    requests = github(f"/deployments?environment={ENV}&per_page=1")
    if not requests:
        return None
    item = requests[0]
    if not approved(item, "superset", previous_id):
        return None
    deployment, sha, payload = int(item["id"]), item["sha"], item["payload"]
    # The URL never comes from the event. Only this repository and file are eligible.
    url = f"https://raw.githubusercontent.com/{REPO}/{sha}/tubes/superset/provision_dashboard.py"
    return {"deployment": deployment, "sha": sha, "sha256": payload["sha256"],
            "source": download(url).decode("utf-8")}


def publish(source):
    subprocess.run([sys.executable, "-"], input=source, check=True, timeout=180)


def current():
    return json.loads(STATE.read_text()) if STATE.exists() else {}


def sync():
    previous = current()
    release = candidate(previous.get("deployment", 0))
    if not release:
        return
    source = checked_source(release)
    # Keep the last successful version if provisioning or the health check fails.
    with tempfile.TemporaryDirectory(dir=STATE.parent) as work:
        staged = Path(work) / "release.json"
        staged.write_text(json.dumps(release))
        publish(source)
        if download("http://127.0.0.1:8088/health").strip() != b"OK":
            raise RuntimeError("Superset health check failed")
        os.replace(staged, STATE)
    print("Superset dashboard applied", release["deployment"], release["sha"], flush=True)


def main(mode):
    if mode == "restore":
        saved = current()
        publish(checked_source(saved) if saved else BUNDLED.read_bytes())
    elif mode == "once":
        sync()
    elif mode == "watch":
        while True:
            try:
                sync()
            except Exception as exc:
                print("Dashboard sync will retry:", type(exc).__name__, flush=True)
                time.sleep(300)
            time.sleep(POLL)
    else:
        raise SystemExit("Expected restore, once or watch")


if __name__ == "__main__":
    main(sys.argv[1])
