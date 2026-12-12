#!/usr/bin/env bash
# Add the verified station-hour fact to an existing two-source mart, atomically.
# Only use from an operator workstation with the intended kubectl context.
set -euo pipefail
cd "$(dirname "$0")"
source_db=(docker exec -i "${TUBES_PG_CONTAINER:-mta-tubes-postgres}" psql -qAtX -v ON_ERROR_STOP=1 -U postgres -d mta_tubes)
target=(kubectl -n mta-pipeline exec -i deploy/mta-superset -c postgres --)
sql=(psql -qAtX -v ON_ERROR_STOP=1 -U postgres -d mta_tubes)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# Fail closed on any new or different base data.
check="SELECT count(*),sum(ridership),sum(transfers),sum(hashtextextended(f::text,0))
FROM tubes_elt_mart.fact_ridership_detail f;"
base=$("${source_db[@]}" -c "SET TIME ZONE 'UTC'; $check")
[[ "$base" =~ ^3517710\|198535658\|10560069\|-?[0-9]+$ ]]
digest=$("${source_db[@]}" -c "SET TIME ZONE 'UTC'; SELECT sum(hashtextextended(s::text,0))
FROM tubes_elt_mart.fact_station_hour s")
[[ "$digest" =~ ^-?[0-9]+$ ]]
"${source_db[@]}" -c "SET TIME ZONE 'UTC'; COPY tubes_elt_mart.fact_station_hour TO STDOUT WITH CSV" > "$work/fact.csv"
[[ $(wc -l < "$work/fact.csv") -eq 597660 ]]
{
    echo "BEGIN; SET LOCAL TIME ZONE 'UTC'; SET LOCAL work_mem='32MB';"
    echo "SELECT pg_advisory_xact_lock(hashtext('mta-tubes-detail'));"
    echo "SELECT concat_ws('|', count(*),sum(ridership),sum(transfers),sum(hashtextextended(f::text,0))) = '$base' AS compatible"
    echo 'FROM tubes_elt_mart.fact_ridership_detail f \gset'
    echo '\if :compatible'
    echo '\else'
    echo "DO \$\$ BEGIN RAISE EXCEPTION 'Base mart mismatch'; END \$\$;"
    echo '\endif'
    echo '\set warehouse_schema tubes_elt_mart'
    cat ../../sql/service_schema.sql
    echo 'COPY tubes_elt_mart.fact_station_hour FROM STDIN WITH CSV;'
    cat "$work/fact.csv"
    echo '\.'
    echo "DO \$\$ BEGIN IF (SELECT sum(hashtextextended(s::text,0)) FROM tubes_elt_mart.fact_station_hour s)
        IS DISTINCT FROM $digest THEN RAISE EXCEPTION 'Station-hour checksum mismatch'; END IF; END \$\$;"
    echo '\set expected_rows 3517710'
    echo '\set expected_ridership 198535658'
    echo '\set expected_transfers 10560069'
    cat ../../sql/service_verify.sql
    cat ../service_source.sql
    echo "DO \$\$ BEGIN IF (SELECT sum(samples) FROM tubes_elt_mart.dashboard_ridership_service)
       IS DISTINCT FROM 496316 THEN RAISE EXCEPTION 'Invalid station-hour pairs'; END IF; END \$\$;"
    echo 'COMMIT;'
} > "$work/migration.sql"
gzip -c "$work/migration.sql" | "${target[@]}" sh -ec 'gzip -dc | psql -qAtX -v ON_ERROR_STOP=1 -U postgres -d mta_tubes'
"${target[@]}" "${sql[@]}" -c "SET TIME ZONE 'UTC'; SELECT count(*)=597660 AND sum(hashtextextended(s::text,0))=$digest
    FROM tubes_elt_mart.fact_station_hour s" | grep -qx t
echo 'Verified station-hour mart and dashboard view.'
