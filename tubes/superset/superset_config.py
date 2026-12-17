"""Local, read-only Superset dashboard for the Tubes mart."""

from pathlib import Path

STATE = Path("/var/lib/tubes-superset")
SECRET_KEY = (STATE / "secret-key").read_text().strip()
SQLALCHEMY_DATABASE_URI = f"sqlite:///{STATE / 'superset.db'}"
CACHE_DIR = STATE / "cache"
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
SUPERSET_WEBSERVER_TIMEOUT = 60
TALISMAN_ENABLED = False
HTML_SANITIZATION = True
HTML_SANITIZATION_SCHEMA_EXTENSIONS = {
    "attributes": {
        "*": ["className", "style"],
    },
}
APP_NAME = "Superset · MTA Tubes"
