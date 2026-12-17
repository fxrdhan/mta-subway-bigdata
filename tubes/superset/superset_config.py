"""Local, read-only Superset dashboard for the Tubes mart."""

from pathlib import Path

STATE = Path("/var/lib/tubes-superset")
SECRET_KEY = (STATE / "secret-key").read_text().strip()
SQLALCHEMY_DATABASE_URI = f"sqlite:///{STATE / 'superset.db'}"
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
