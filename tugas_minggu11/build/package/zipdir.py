"""Zips a folder as a standard deflate ZIP, compressing the CSV files with Zopfli (about 7% smaller than zip -9,
still readable by every unzip tool). Other files use ordinary deflate.
Usage: uv run --no-project --with zopfli python zipdir.py <folder> <zip>   (run from the folder's parent)
"""
import sys
import zipfile
from pathlib import Path

import zopfli.zlib

folder, target = Path(sys.argv[1]), Path(sys.argv[2])
default_compressor = zipfile._get_compressor


class ZopfliDeflate:
    """Buffers the entry and deflates it in one go; ZIP stores raw deflate, so the zlib header and trailer are cut."""

    def __init__(self):
        self.chunks = []

    def compress(self, data: bytes) -> bytes:
        self.chunks.append(data)
        return b""

    def flush(self) -> bytes:
        return zopfli.zlib.compress(b"".join(self.chunks), numiterations=5)[2:-4]


def zopfli_compressor(compress_type, compresslevel=None):
    if compresslevel == 0:  # marker used below for CSV entries
        return ZopfliDeflate()
    return default_compressor(compress_type, compresslevel)


zipfile._get_compressor = zopfli_compressor
with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
    for path in sorted([folder, *folder.rglob("*")]):
        if path.is_dir():
            zf.write(path, f"{path.as_posix()}/")
        else:
            zf.write(path, path.as_posix(), compresslevel=0 if path.suffix == ".csv" else 9)
