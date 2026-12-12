"""Fetch verified releases into a cache. Only the publisher has write access."""
import datetime
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile
import time

if __package__:
    from tubes.superset.k8s import sync_dashboard as gate
else:
    import sync_dashboard as gate

FILES = json.loads(Path(__file__).with_name("release-files.json").read_text())
ROOT = Path("/releases")


def digest(files):
    lines = []
    for name, text in sorted(files.items()):
        if not text or len(text.encode()) > gate.LIMIT:
            raise ValueError("Invalid source size")
        if name.endswith(".py"):
            compile(text, name, "exec")
        elif name == "pipeline/src/mta_pipeline/schema.sql":
            if not text.strip():
                raise ValueError("Empty pipeline schema")
        elif name.endswith(".geojson"):
            if not json.loads(text)["features"]:
                raise ValueError("Empty borough map")
        else:
            raise ValueError("Unexpected source type")
        lines.append(f"{hashlib.sha256(text.encode()).hexdigest()}  {name}\n")
    return hashlib.sha256("".join(lines).encode()).hexdigest()


def paths(target):
    return sorted(path for group in FILES[target].values() for path in group)


def verify(target, bundle):
    if (bundle["target"] != target or sorted(bundle["files"]) != paths(target)
            or digest(bundle["files"]) != bundle["digest"]):
        raise ValueError("Unexpected files or checksum")


def publish(target, item):
    dest = ROOT / (target + ".json")
    previous = json.loads(dest.read_text())["id"] if dest.exists() else 0
    if not gate.approved(item, target, previous):
        return False
    sha = item["sha"]
    base = f"https://raw.githubusercontent.com/{gate.REPO}/{sha}/"
    files = {name: gate.download(base + name).decode() for name in paths(target)}
    bundle = dict(target=target, id=int(item["id"]), sha=sha,
                  digest=item["payload"]["sha256"], files=files)
    verify(target, bundle)
    with tempfile.TemporaryDirectory(dir=ROOT) as work:
        staged = Path(work) / "release.json"
        staged.write_text(json.dumps(bundle))
        staged.chmod(0o644)
        os.replace(staged, dest)
    print("Published", target, bundle["id"], sha, flush=True)
    return True


def watch():
    # One public API poll for all consumers. Recover older requests on startup.
    first = True
    ignored = set()
    while True:
        try:
            requests = gate.github("/deployments?per_page=20")
            for target in FILES:
                env = target + "-production"
                latest = next((r for r in requests if r["environment"] == env), None)
                if not latest and first:
                    older = gate.github(f"/deployments?environment={env}&per_page=1")
                    latest = older[0] if older else None
                if not latest or latest["id"] in ignored:
                    continue
                try:
                    if publish(target, latest):
                        ignored.add(latest["id"])
                    elif time.time() - timestamp(latest["created_at"]) > 1800:
                        ignored.add(latest["id"])
                except Exception as error:
                    print("Release check failed", target, type(error).__name__, flush=True)
            first = False
        except Exception as error:
            print("GitHub poll failed", type(error).__name__, flush=True)
        time.sleep(150)


def timestamp(value):
    return datetime.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


if __name__ == "__main__":
    if sys.argv[1:] == ["watch"]:
        watch()
    elif sys.argv[1:] == ["check"]:
        for component in FILES:
            print(component, digest({name: Path(name).read_text() for name in paths(component)}))
    else:
        raise SystemExit("Expected watch or check")
