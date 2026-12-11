#!/bin/sh
set -eu

if [ ! -f "$PGDATA/PG_VERSION" ]; then
    initdb --encoding=UTF8 --locale=C.UTF-8 --auth-local=peer --auth-host=reject
fi

exec postgres -c listen_addresses=127.0.0.1 -c hba_file=/opt/tubes/pg_hba.conf \
    -c shared_buffers=64MB -c max_connections=40
