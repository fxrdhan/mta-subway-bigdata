"""Read-only Superset behind the project Access application."""

import os
from pathlib import Path

from flask import redirect, request

SECRET_KEY = Path("/state/superset/secret-key").read_text().strip()
SQLALCHEMY_DATABASE_URI = "postgresql+psycopg2://superset_meta@127.0.0.1:5432/superset_meta"
CACHE_DIR = Path("/state/superset/cache")
CACHE_DIR.mkdir(parents=True, exist_ok=True)
CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": str(CACHE_DIR / "meta"),
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_THRESHOLD": 1000,
}
DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": str(CACHE_DIR / "data"),
    "CACHE_DEFAULT_TIMEOUT": 300,
    "CACHE_THRESHOLD": 1000,
}
FILTER_STATE_CACHE_CONFIG = {
    "CACHE_TYPE": "FileSystemCache",
    "CACHE_DIR": str(CACHE_DIR / "filter"),
    "CACHE_DEFAULT_TIMEOUT": 600,
    "CACHE_THRESHOLD": 500,
}
AUTH_ROLE_PUBLIC = "Public"
PUBLIC_ROLE_LIKE = "Public"
ENABLE_PROXY_FIX = True
PROXY_FIX_CONFIG = {"x_for": 1, "x_proto": 1, "x_host": 0, "x_port": 0, "x_prefix": 0}
SESSION_COOKIE_SECURE = True
HTML_SANITIZATION = True
HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {
        "*": ["className", "style"],
    },
}
APP_NAME = "Superset · MTA Tubes"
HOME_SLUG = os.environ.get("SUPERSET_HOME_SLUG", "mta-nyc-elt").strip() or "mta-nyc-elt"


def FLASK_APP_MUTATOR(app):
    @app.before_request
    def dashboard_home():
        if request.path == "/":
            return redirect(f"/superset/dashboard/{HOME_SLUG}/")
