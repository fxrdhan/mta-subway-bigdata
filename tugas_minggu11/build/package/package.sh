#!/bin/sh
# Assembles the submission package dist/Tugas_Minggu11_Smile/ and dist/Tugas_Minggu11_Smile.zip.
# Usage: sh build/package/package.sh <dir with raw_dataset.csv and transformed_dataset.csv> [Dokumentasi_ELT.pdf]
# The CSV files are the ones the elt-notebook Job writes to /work/output; the PDF defaults to the copy in docs/.
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
W=$(cd "$HERE/../.." && pwd)
DATA=$(cd "$1" && pwd)
PDF=${2:-$W/../docs/TugasMinggu11_BIG-DATA_TK47G06_101032330094-101032300131.pdf}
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
cp "$W"/screenshots/*.png "$P/Screenshots/"
(cd "$W/dist" && zip -qrX Tugas_Minggu11_Smile.zip Tugas_Minggu11_Smile)
echo "wrote $P.zip ($(du -h "$P.zip" | cut -f1))"
