"""Read-only Superset behind the project Access application."""

import os
import re
from pathlib import Path

from flask import jsonify, redirect, request
from flask_login import current_user

SECRET_KEY = Path("/state/superset/secret-key").read_text().strip()
SQLALCHEMY_DATABASE_URI = "postgresql+psycopg2://superset_meta@127.0.0.1:5432/superset_meta"
# Keep data/metadata cache on pod-local ephemeral disk (/tmp emptyDir), not NFS PVC.
# Filter state stays on Superset's default SupersetMetastoreCache.
CACHE_DIR = Path("/tmp/superset-cache")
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
AUTH_ROLE_PUBLIC = "Public"
PUBLIC_ROLE_LIKE = "Public"
ENABLE_PROXY_FIX = True
PROXY_FIX_CONFIG = {"x_for": 1, "x_proto": 1, "x_host": 0, "x_port": 0, "x_prefix": 0}
SESSION_COOKIE_SECURE = True
TALISMAN_CONFIG = {
    "content_security_policy": {
        "base-uri": ["'self'"],
        "default-src": ["'self'"],
        "img-src": [
            "'self'",
            "blob:",
            "data:",
            "https://apachesuperset.gateway.scarf.sh",
            "https://static.scarf.sh/",
            "ows.terrestris.de",
            "https://cdn.document360.io",
            "https://server.arcgisonline.com",
        ],
        "worker-src": ["'self'", "blob:"],
        "connect-src": [
            "'self'",
            "https://api.mapbox.com",
            "https://events.mapbox.com",
            "https://tile.openstreetmap.org",
            "https://tile.osm.ch",
            "https://a.basemaps.cartocdn.com",
            "https://server.arcgisonline.com",
        ],
        "object-src": "'none'",
        "style-src": [
            "'self'",
            "'unsafe-inline'",
            "https://fonts.googleapis.com",
            "https://fonts.gstatic.com",
            "https://use.typekit.net",
            "https://use.typekit.com",
        ],
        "script-src": ["'self'", "'strict-dynamic'", "'unsafe-eval'"],
        "font-src": [
            "'self'",
            "https://fonts.googleapis.com",
            "https://fonts.gstatic.com",
            "https://use.typekit.net",
            "https://use.typekit.com",
        ],
    },
    "content_security_policy_nonce_in": ["script-src"],
    "force_https": False,
    "session_cookie_secure": True,
}
HTML_SANITIZATION = True
HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {
        "*": ["className", "style"],
    },
}
APP_NAME = "Superset · MTA Tubes"
HOME_SLUG = os.environ.get("SUPERSET_HOME_SLUG", "mta-nyc-elt").strip() or "mta-nyc-elt"


_DASHBOARD_COLORS_RE = re.compile(r"^/api/v1/dashboard/[^/]+/colors$")


def FLASK_APP_MUTATOR(app):
    @app.before_request
    def dashboard_home():
        if request.path == "/":
            return redirect(f"/superset/dashboard/{HOME_SLUG}/")
        if (
            request.method == "PUT"
            and _DASHBOARD_COLORS_RE.match(request.path)
            and not getattr(current_user, "is_authenticated", False)
        ):
            return jsonify({"result": []}), 200
