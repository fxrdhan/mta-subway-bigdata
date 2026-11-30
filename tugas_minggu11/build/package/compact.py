"""Compact copies of the screenshots for the submission package, which must stay under the 10 MB upload limit.

Each PNG is scaled to half size (the screenshots are taken at device scale 2) and reduced to a 256-colour palette.
Text stays readable; the originals in screenshots/ are not changed.
Usage: uv run --no-project --with pillow python compact.py <screenshots dir> <out dir>
"""
import sys
from pathlib import Path

from PIL import Image

src, out = Path(sys.argv[1]), Path(sys.argv[2])
out.mkdir(parents=True, exist_ok=True)
before = after = 0
for path in sorted(src.glob("*.png")):
    im = Image.open(path).convert("RGB")
    im = im.resize((round(im.width / 2), round(im.height / 2)), Image.LANCZOS)
    im = im.quantize(256, method=Image.Quantize.FASTOCTREE, dither=Image.Dither.NONE)
    im.save(out / path.name, optimize=True)
    before += path.stat().st_size
    after += (out / path.name).stat().st_size
print(f"compacted screenshots: {before / 1e6:.2f} MB -> {after / 1e6:.2f} MB")
