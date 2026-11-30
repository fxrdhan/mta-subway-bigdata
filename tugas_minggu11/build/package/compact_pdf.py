"""Stores the images of a PDF as 256-colour indexed images, the way compact.py stores the screenshot PNG files.

LibreOffice re-encodes every PNG as a full RGB (Flate) or JPEG image, which makes the PDF about twice as large as
its screenshots. Each opaque RGB image is scaled down to at most MAX_WIDTH pixels and replaced by an indexed version
when that is smaller. Text, links, and layout stay as they are.
Usage: uv run --no-project --with pypdf --with pillow python compact_pdf.py <in.pdf> <out.pdf>
"""
import io
import sys
import zlib
from pathlib import Path

from PIL import Image
from pypdf import PdfReader, PdfWriter
from pypdf.generic import ArrayObject, ByteStringObject, NameObject, NumberObject

MAX_WIDTH = 1700  # the widest figure is a landscape page (about 9 in), so this keeps about 190 dpi

src, dst = Path(sys.argv[1]), Path(sys.argv[2])
writer = PdfWriter(clone_from=PdfReader(src))
done, changed = set(), 0
for page in writer.pages:
    for ref in (page["/Resources"].get("/XObject") or {}).values():
        if ref.idnum in done:
            continue
        done.add(ref.idnum)
        obj = ref.get_object()
        if obj.get("/Subtype") != "/Image" or obj.get("/ColorSpace") != "/DeviceRGB" or obj.get("/BitsPerComponent") != 8:
            continue
        if obj.get("/Filter") == "/DCTDecode":
            rgb = Image.open(io.BytesIO(obj._data)).convert("RGB")
        elif obj.get("/Filter") == "/FlateDecode":
            rgb = Image.frombytes("RGB", (obj["/Width"], obj["/Height"]), obj.get_data())
        else:
            continue
        alpha = None
        if "/SMask" in obj:  # the diagram: flatten it onto the white page instead of keeping a transparency mask
            mask = obj["/SMask"].get_object()
            if mask.get("/Filter") != "/FlateDecode" or mask.get("/BitsPerComponent") != 8:
                continue
            alpha = Image.frombytes("L", (mask["/Width"], mask["/Height"]), mask.get_data()).resize(rgb.size)
            if [float(v) for v in mask.get("/Decode", [0, 1])] == [1.0, 0.0]:  # LibreOffice stores the mask inverted
                alpha = alpha.point(lambda v: 255 - v)
            white = Image.new("RGB", rgb.size, "white")
            rgb = Image.composite(rgb, white, alpha)
        if rgb.width > MAX_WIDTH:
            rgb = rgb.resize((MAX_WIDTH, round(rgb.height * MAX_WIDTH / rgb.width)), Image.LANCZOS)
        indexed = rgb.quantize(256, method=Image.Quantize.FASTOCTREE, dither=Image.Dither.NONE)
        data = zlib.compress(indexed.tobytes(), 9)
        before = len(obj._data) + (len(obj["/SMask"].get_object()._data) if alpha is not None else 0)
        if len(data) >= before:
            continue
        if alpha is not None:
            del obj["/SMask"]
        palette = bytes(indexed.getpalette()[:768]).ljust(768, b"\0")
        obj[NameObject("/ColorSpace")] = ArrayObject(
            [NameObject("/Indexed"), NameObject("/DeviceRGB"), NumberObject(255), ByteStringObject(palette)])
        obj[NameObject("/Width")] = NumberObject(indexed.width)
        obj[NameObject("/Height")] = NumberObject(indexed.height)
        obj[NameObject("/BitsPerComponent")] = NumberObject(8)
        obj[NameObject("/Filter")] = NameObject("/FlateDecode")
        obj.pop(NameObject("/DecodeParms"), None)
        obj._data = data
        obj[NameObject("/Length")] = NumberObject(len(data))
        changed += 1
writer.compress_identical_objects(remove_duplicates=True, remove_unreferenced=True)
writer.write(dst)
print(f"compacted PDF: {changed} of {len(done)} images, {src.stat().st_size / 1e6:.2f} MB -> {dst.stat().st_size / 1e6:.2f} MB")
