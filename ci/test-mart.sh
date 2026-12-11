#!/usr/bin/env bash
# Runs only in the disposable postgres container. No network or existing database.
set -euo pipefail
if [ "$(id -u)" = 0 ]; then
    exec gosu postgres bash "$0"
fi
work=$(mktemp -d)
export PGHOST="$work" PGUSER=postgres
initdb -D "$work/db" -U postgres --auth-local=peer --auth-host=reject --no-sync >/dev/null
pg_ctl -D "$work/db" -l "$work/postgres.log" -o "-k $work -c listen_addresses='' -c shared_buffers=16MB" -w start
trap 'pg_ctl -D "$work/db" -m fast -w stop' EXIT
createdb mta_tubes
psql -Xq -v ON_ERROR_STOP=1 -d mta_tubes -f ci/test-mart.sql
