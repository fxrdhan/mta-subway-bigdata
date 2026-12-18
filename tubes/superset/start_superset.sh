#!/bin/sh
set -eu

cd /app
export SUPERSET_CONFIG_PATH=/opt/tubes-superset/superset_config.py
python - <<'PY'
from pathlib import Path
import secrets
import os

path = Path("/var/lib/tubes-superset/secret-key")
try:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
except FileExistsError:
    pass
else:
    with os.fdopen(descriptor, "w") as handle:
        handle.write(secrets.token_urlsafe(48))
PY
superset db upgrade
superset init
exec gunicorn --bind 0.0.0.0:8088 --workers 1 --threads 4 --timeout 60 "superset.app:create_app()"
