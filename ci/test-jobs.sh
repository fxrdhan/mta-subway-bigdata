#!/usr/bin/env bash
# For disposable Debian 13 postgres containers only. No production service or TCP listener.
set -euo pipefail
if [[ $(id -u) == 0 ]]; then
    apt_options=(-o Dir::Etc::sourcelist=/etc/apt/sources.list.d/debian.sources -o Dir::Etc::sourceparts=-)
    apt-get "${apt_options[@]}" update -qq
    DEBIAN_FRONTEND=noninteractive apt-get "${apt_options[@]}" install -qq -y --no-install-recommends python3-venv >/dev/null
    exec gosu postgres bash "$0"
fi
work=$(mktemp -d)
export PGHOST="$work" PGUSER=postgres PGDATABASE=mta_ci_check LAKE="$work/lake"
export DUCKDB_TEMP="$work/duck" DUCKDB_THREADS=2 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export PYTHONDONTWRITEBYTECODE=1 DOWNLOAD_WORKERS=2
python3 -m venv "$work/env"
source "$work/env/bin/activate"
python - <<'PY' > "$work/requirements.txt"
import tomllib
from pathlib import Path
project = tomllib.loads(Path("pipeline/pyproject.toml").read_text())["project"]
print(*project["dependencies"], *project["optional-dependencies"]["ml"], sep="\n")
PY
python -m pip install --disable-pip-version-check --only-binary=:all: -q --no-cache-dir -r "$work/requirements.txt"
initdb -D "$work/db" -U postgres --auth-local=peer --auth-host=reject --no-sync >/dev/null
pg_ctl -D "$work/db" -l "$work/postgres.log" -o "-k $work -c listen_addresses='' -c shared_buffers=16MB" -w start
trap 'pg_ctl -D "$work/db" -m fast -w stop' EXIT
createdb mta_ci_check
for role in batch training; do
    mkdir -p "$work/$role/mta_pipeline"
    python - "$role" "$work" <<'PY'
from pathlib import Path
import shutil
import sys
from ci import releases
role, work = sys.argv[1:]
for path in releases.paths(role):
    shutil.copyfile(path, Path(work) / role / "mta_pipeline" / Path(path).name)
PY
    PYTHONPATH="$work/$role" python ci/test-jobs.py "$role"
done
