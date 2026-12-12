#!/bin/sh
set -eu

tubes_superset_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
tubes_database=mta-tubes-postgres
tubes_rollback=mta-tubes-postgres-isolated
tubes_network=mta-tubes-bi
tubes_superset=mta-tubes-superset
tubes_image=mta-tubes-superset:6.1.0

wait_for_postgres() {
    for attempt in $(seq 1 30); do
        if docker exec "$tubes_database" pg_isready -q -U postgres -d mta_tubes; then
            return 0
        fi
        sleep 1
    done
    return 1
}

docker build --tag "$tubes_image" "$tubes_superset_dir"
if ! docker network inspect "$tubes_network" >/dev/null 2>&1; then
    docker network create "$tubes_network" >/dev/null
fi

tubes_mode=$(docker inspect --format '{{.HostConfig.NetworkMode}}' "$tubes_database")
case "$tubes_mode" in
    none)
        tubes_volume=$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/var/lib/postgresql/data"}}{{.Name}}{{end}}{{end}}' "$tubes_database")
        if [ "$tubes_volume" != mta-tubes-postgres-data ] || docker container inspect "$tubes_rollback" >/dev/null 2>&1; then
            printf '%s\n' "Container atau volume PostgreSQL Tubes tidak cocok untuk migrasi koneksi lokal." >&2
            exit 1
        fi
        tubes_pg_image=$(docker inspect --format '{{.Image}}' "$tubes_database")
        docker stop "$tubes_database" >/dev/null
        docker rename "$tubes_database" "$tubes_rollback"
        if ! docker run --detach --name "$tubes_database" --network "$tubes_network" --network-alias mart \
            --mount "type=volume,src=$tubes_volume,dst=/var/lib/postgresql/data" \
            --mount "type=bind,src=$tubes_superset_dir/pg_hba.conf,dst=/etc/postgresql/tubes-pg_hba.conf,readonly" \
            "$tubes_pg_image" -c hba_file=/etc/postgresql/tubes-pg_hba.conf -c listen_addresses='*' >/dev/null \
            || ! wait_for_postgres; then
            if docker container inspect "$tubes_database" >/dev/null 2>&1; then
                docker rm -f "$tubes_database" >/dev/null
            fi
            docker rename "$tubes_rollback" "$tubes_database"
            docker start "$tubes_database" >/dev/null
            exit 1
        fi
        ;;
    "$tubes_network")
        docker start "$tubes_database" >/dev/null
        wait_for_postgres
        ;;
    *)
        printf '%s\n' "Jaringan PostgreSQL Tubes tidak cocok dengan konfigurasi lokal dashboard." >&2
        exit 1
        ;;
esac

docker exec -i "$tubes_database" psql -X -U postgres -d mta_tubes -v ON_ERROR_STOP=1 \
    < "$tubes_superset_dir/dashboard_source.sql"

docker exec -i "$tubes_database" psql -X -U postgres -d mta_tubes -v ON_ERROR_STOP=1 -1 -f - \
    < "$tubes_superset_dir/service_source.sql"

if docker container inspect "$tubes_superset" >/dev/null 2>&1; then
    docker start "$tubes_superset" >/dev/null
else
    docker run --detach --name "$tubes_superset" --network "$tubes_network" \
        --publish 127.0.0.1:8088:8088 \
        --mount "type=volume,src=mta-tubes-superset-state,dst=/var/lib/tubes-superset" \
        --mount "type=bind,src=$tubes_superset_dir,dst=/opt/tubes-superset,readonly" \
        --entrypoint /bin/sh "$tubes_image" /opt/tubes-superset/start_superset.sh >/dev/null
fi
