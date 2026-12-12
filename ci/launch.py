"""Run one component from a read-only release cache, preserving the container's environment."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile

if __package__:
    from . import releases
else:
    import releases

stopping = False


def stop(*_):
    global stopping
    stopping = True


def read(role):
    target, = (name for name, roles in releases.FILES.items() if role in roles)
    bundle = json.loads((releases.ROOT / (target + ".json")).read_text())
    releases.verify(target, bundle)
    files = {Path(p).name: bundle["files"][p] for p in releases.FILES[target][role]}
    return bundle["id"], bundle["sha"], files


def shutdown(child):
    if child.poll() is not None:
        return
    # A Spark checkpoint must have only one active writer. Wait for the process
    # group to exit before starting the replacement, even after a slow shutdown.
    try:
        os.killpg(child.pid, signal.SIGTERM)
    except ProcessLookupError:
        child.wait()
        return
    try:
        child.wait(timeout=40)
    except subprocess.TimeoutExpired:
        os.killpg(child.pid, signal.SIGKILL)
        child.wait()


def run(role, command):
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    deployment, sha, files = read(role)
    while not stopping:
        with tempfile.TemporaryDirectory(prefix="mta-") as work:
            for name, text in files.items():
                (Path(work) / name).write_text(text)
            args = [str(Path(work) / arg[5:]) if arg.startswith("/app/") else arg for arg in command]
            env = os.environ.copy()
            env["PYTHONPATH"] = work + os.pathsep + env.get("PYTHONPATH", "")
            child = subprocess.Popen(args, env=env, start_new_session=True)
            try:
                while not stopping:
                    print("Release started", role, deployment, sha, flush=True)
                    with tempfile.NamedTemporaryFile(dir="/tmp", mode="w", delete=False) as out:
                        json.dump({"role": role, "id": deployment, "sha": sha, "pid": child.pid,
                                   "directory": work}, out)
                    os.replace(out.name, "/tmp/mta-release.json")
                    while not stopping:
                        try:
                            return child.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            pass
                        try:
                            new_id, new_sha, new_files = read(role)
                        except (OSError, ValueError, KeyError):
                            print("Cannot read release, retaining current process", flush=True)
                            continue
                        if new_id > deployment:
                            break
                    if stopping:
                        break
                    if new_files != files:
                        deployment, sha, files = new_id, new_sha, new_files
                        break
                    # Another component changed, or an identical release was requested.
                    deployment, sha = new_id, new_sha
            finally:
                shutdown(child)
    return 0


if __name__ == "__main__":
    sys.exit(run(sys.argv[1], sys.argv[2:]))
