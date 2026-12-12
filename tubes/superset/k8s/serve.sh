#!/bin/sh
set -eu

cd /app
umask 077
mkdir -p /state/superset
export SUPERSET_CONFIG_PATH=/opt/tubes/superset_config.py
export PYTHONPATH=/state/superset/driver
if ! python -c 'import psycopg2' 2>/dev/null; then
    uv pip install --no-cache --no-deps --target "$PYTHONPATH" psycopg2-binary==2.9.11
fi
python - <<'PY'
import secrets
import time
from pathlib import Path

import psycopg2

path = Path("/state/superset/secret-key")
if not path.exists():
    temporary = path.with_suffix(".tmp")
    temporary.write_text(secrets.token_urlsafe(48))
    temporary.replace(path)

while True:
    try:
        with psycopg2.connect(host="127.0.0.1", dbname="mta_tubes", user="mta_dashboard", connect_timeout=3) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM tubes_elt_mart.dashboard_ridership_weather_hourly LIMIT 1")
                if cur.fetchone():
                    break
    except psycopg2.Error:
        pass
    time.sleep(5)
PY
superset db upgrade
superset init
python /opt/tubes/sync_dashboard.py restore
python -u /opt/tubes/sync_dashboard.py watch &
exec gunicorn --bind 0.0.0.0:8088 --workers 1 --threads 4 --timeout 60 'superset.app:create_app()'
