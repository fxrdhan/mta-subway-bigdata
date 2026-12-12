#!/usr/bin/env bash
# Initial load only. Never drop an existing mart.
set -euo pipefail
archive=${1:?Pass a PostgreSQL custom archive for tubes_elt_mart}
[[ -s "$archive" ]] || { echo "Missing or empty archive" >&2; exit 1; }
cluster=(kubectl -n mta-pipeline exec -i deploy/mta-superset -c postgres --)
sql=(psql -X -U postgres -v ON_ERROR_STOP=1)

"${cluster[@]}" "${sql[@]}" -d postgres <<'SQL'
SELECT 'CREATE DATABASE mta_tubes' WHERE NOT EXISTS
    (SELECT FROM pg_database WHERE datname = 'mta_tubes') \gexec
SELECT 'CREATE ROLE superset_meta LOGIN' WHERE NOT EXISTS
    (SELECT FROM pg_roles WHERE rolname = 'superset_meta') \gexec
SELECT 'CREATE DATABASE superset_meta OWNER superset_meta' WHERE NOT EXISTS
    (SELECT FROM pg_database WHERE datname = 'superset_meta') \gexec
REVOKE ALL ON DATABASE mta_tubes, superset_meta FROM PUBLIC;
GRANT CONNECT ON DATABASE superset_meta TO superset_meta;
SQL
exists=$("${cluster[@]}" "${sql[@]}" -d mta_tubes -Atc "SELECT to_regnamespace('tubes_elt_mart') IS NOT NULL")
if [[ "$exists" != f ]]; then
    echo 'An existing mart will not be overwritten.' >&2
    exit 1
fi

remote=$("${cluster[@]}" mktemp /tmp/tubes-mart.XXXXXXXX)
trap '"${cluster[@]}" rm -f "$remote" </dev/null' EXIT
"${cluster[@]}" sh -c 'cat > "$1"' sh "$remote" < "$archive"
local_hash=$(shasum -a 256 "$archive" | cut -d' ' -f1)
remote_hash=$("${cluster[@]}" sha256sum "$remote" | cut -d' ' -f1)
[[ "$local_hash" == "$remote_hash" ]] || { echo "Invalid archive checksum" >&2; exit 1; }
echo "Verified archive. Restoring schema, data and constraints."
"${cluster[@]}" pg_restore -U postgres -d mta_tubes --single-transaction --exit-on-error \
    --no-owner --no-privileges "$remote"
"${cluster[@]}" "${sql[@]}" -d mta_tubes -c "ANALYZE tubes_elt_mart.fact_ridership_detail"
"${cluster[@]}" "${sql[@]}" -d mta_tubes < "$(dirname "$0")/../dashboard_source.sql"
"${cluster[@]}" "${sql[@]}" -d mta_tubes -1 -f - < "$(dirname "$0")/../service_source.sql"
