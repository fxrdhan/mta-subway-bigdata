"""Pin a CronJob to a verified release before Python imports mta_pipeline."""
from pathlib import Path
import sys

if __package__:
    from . import launch
else:
    import launch

JOBS = {"batch": "__main__.py", "training": "train.py"}


def stage(role, directory):
    entry = JOBS[role]
    deployment, sha, files = launch.read(role)
    if not {"__init__.py", entry, "schema.sql"}.issubset(files):
        raise ValueError("Incomplete scheduled release")
    for name, content in files.items():
        (directory / name).write_text(content, encoding="utf-8")
    print(f"Staged {role} deployment {deployment} commit {sha} files {len(files)}", flush=True)


if __name__ == "__main__":
    stage(sys.argv[1], Path("/package"))
