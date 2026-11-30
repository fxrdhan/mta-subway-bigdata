#!/bin/sh
# Assembles the submission package dist/Tugas_Minggu11_Smile/ and dist/Tugas_Minggu11_Smile.zip.
# Usage: sh build/package/package.sh <dir with raw_dataset.csv and transformed_dataset.csv> [Dokumentasi_ELT.pdf] [screenshots dir]
# The CSV files are the ones the elt-notebook Job writes to /work/output; the PDF defaults to the copy in docs/ and the
# screenshots to screenshots/. The upload limit is 10 MB, so the README builds the package from compact screenshots
# (compact.py) and a PDF rebuilt from them, and the CSV files are zipped with Zopfli (zipdir.py).
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
W=$(cd "$HERE/../.." && pwd)
DATA=$(cd "$1" && pwd)
PDF=${2:-$W/../docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.pdf}
SHOTS=$(cd "${3:-$W/screenshots}" && pwd)
P=$W/dist/Tugas_Minggu11_Smile

rm -rf "$P" "$P.zip"
mkdir -p "$P/Source_Code" "$P/Dataset" "$P/Documentation" "$P/Screenshots"
cp "$W/ELT_Pipeline.ipynb" "$P/Source_Code/"
# Hanya berkas sumber; cache Python (__pycache__) tidak ikut.
mkdir -p "$P/Source_Code/streaming" "$P/Source_Code/k8s"
cp "$W"/streaming/*.py "$P/Source_Code/streaming/"
cp "$W"/k8s/*.yaml "$P/Source_Code/k8s/"
cp "$HERE/README_Source_Code.md" "$P/Source_Code/README.md"
cp "$DATA/raw_dataset.csv" "$DATA/transformed_dataset.csv" "$P/Dataset/"
cp "$PDF" "$P/Documentation/Dokumentasi_ELT.pdf"
cp "$SHOTS"/*.png "$P/Screenshots/"
(cd "$W/dist" && uv run --no-project --with zopfli python "$HERE/zipdir.py" Tugas_Minggu11_Smile Tugas_Minggu11_Smile.zip)
BYTES=$(wc -c < "$P.zip" | tr -d ' ')
echo "wrote $P.zip ($BYTES bytes)"
[ "$BYTES" -lt 10000000 ] || { echo "the package is over the 10 MB upload limit" >&2; exit 1; }
