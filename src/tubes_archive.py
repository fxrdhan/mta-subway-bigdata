"""Bundle or restore only the files pinned by the two Git manifests."""
import argparse
import hashlib
import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile, ZipInfo

from tubes_gtfs import BASE, MANIFEST, HISTORY, verified_files
from tubes_notebook import open_snapshot
from tubes_snapshot import DEFAULT_PATH, SNAPSHOT_ID


def inventory():
    root = Path(SNAPSHOT_ID)
    files = {root / "manifest.json": BASE, Path("history") / "manifest.json": MANIFEST}
    for source in json.loads(BASE.read_bytes())["sources"].values():
        for entry in source["files"]:
            files[root / entry["path"]] = DEFAULT_PATH / entry["path"]
    for entry in json.loads(MANIFEST.read_bytes())["files"]:
        files[Path("history") / entry["path"]] = HISTORY / entry["path"]
    if any(p.is_absolute() or ".." in p.parts for p in files):
        raise ValueError("Invalid manifest paths")
    return files


def pack(target):
    open_snapshot(DEFAULT_PATH)
    verified_files(HISTORY)
    with ZipFile(target, "x") as archive:
        for name, source in inventory().items():
            archive.writestr(ZipInfo(name.as_posix()), source.read_bytes())


def restore(archive_path):
    root = DEFAULT_PATH.parent
    root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=root) as work, ZipFile(archive_path) as archive:
        tmp = Path(work)
        files = inventory()
        if sorted(archive.namelist()) != sorted(p.as_posix() for p in files):
            raise ValueError("Archive must match both manifests exactly")
        for name, source in files.items():
            path = tmp / name
            path.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(name.as_posix()) as src, path.open("xb") as dst:
                shutil.copyfileobj(src, dst)
            if name.name == "manifest.json" and path.read_bytes() != source.read_bytes():
                raise ValueError("Unexpected manifest")
        open_snapshot(tmp / SNAPSHOT_ID)
        verified_files(tmp / "history")
        # Refuse to overwrite a nonidentical existing snapshot.
        if DEFAULT_PATH.exists():
            open_snapshot(DEFAULT_PATH)
        if HISTORY.exists():
            verified_files(HISTORY)
        for directory in (DEFAULT_PATH, HISTORY):
            if not directory.exists():
                (tmp / directory.name).rename(directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("pack", "restore"))
    parser.add_argument("archive", type=Path)
    args = parser.parse_args()
    (pack if args.action == "pack" else restore)(args.archive)
    with args.archive.open("rb") as src:
        print(len(inventory()), "verified files, SHA256", hashlib.file_digest(src, "sha256").hexdigest())
