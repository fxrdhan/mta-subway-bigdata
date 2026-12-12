#!/usr/bin/env bash
# Run both notebook entrypoints and every warehouse check against a new local database.
set -euo pipefail
: "${1:?Pass the directory containing the two original ZIP archives}"
archive_dir=$(cd "$1" && pwd)
cd "$(dirname "$0")/.."
uv sync --locked --python 3.13
uv run --locked python src/tubes_archive.py restore \
  "$archive_dir/MTA_ERA5_2026-01_02.zip" "$archive_dir/GTFS_2026-01_02.zip"
set -a
source .env.example
set +a
uv run --locked python src/tubes_snapshot.py verify --snapshot-dir "$TUBES_SNAPSHOT_DIR"
uv run --locked python src/tubes_gtfs.py verify --directory "$TUBES_GTFS_DIR"
export TUBES_PG_CONTAINER="mta-replay-$$"
export TUBES_OUTPUT_DIR="$PWD/data/raw/tubes/replay-$$"
mkdir "$TUBES_OUTPUT_DIR"
for attempt in {1..60}; do
  if [ "$attempt" -eq 1 ]; then
    docker run --detach --name "$TUBES_PG_CONTAINER" --network none --cpus 4 --memory 3g \
      -e POSTGRES_DB=mta_tubes -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16.14 \
      -c wal_level=minimal -c max_wal_senders=0 -c max_wal_size=192MB -c min_wal_size=32MB \
      -c jit=off -c work_mem=64MB -c maintenance_work_mem=256MB > /dev/null
    trap 'docker rm -fv "$TUBES_PG_CONTAINER" >/dev/null' EXIT
  fi
  if docker exec "$TUBES_PG_CONTAINER" sh -ec \
     'test "$(cat /proc/1/comm)" = postgres && pg_isready -U postgres -d mta_tubes' >/dev/null; then break; fi
  if [ "$attempt" -eq 60 ]; then echo "PostgreSQL unavailable" >&2; exit 1; fi
  sleep 1
done
for notebook in tugas_minggu10/ETL_Pipeline.ipynb tugas_minggu11/ELT_Pipeline.ipynb; do
  uv run --locked --with nbconvert --with ipykernel jupyter nbconvert \
    --to notebook --execute --ExecutePreprocessor.skip_cells_with_tag=mta-live \
    --TagRemovePreprocessor.enabled=True --TagRemovePreprocessor.remove_cell_tags=mta-live \
    --ExecutePreprocessor.timeout=1200 --output-dir "$TUBES_OUTPUT_DIR" "$notebook"
done
for action in load verify; do
  uv run --locked python src/tubes_warehouse.py "$action" --container "$TUBES_PG_CONTAINER" \
    --gtfs-dir "$TUBES_GTFS_DIR" --etl "$TUBES_OUTPUT_DIR/etl.parquet"
done
db=(docker exec -i "$TUBES_PG_CONTAINER" psql -Xq --csv -v ON_ERROR_STOP=1 -U postgres -d mta_tubes)
for file in tubes/sql/analysis/*.sql; do
  "${db[@]}" < "$file" > "$TUBES_OUTPUT_DIR/$(basename "$file" .sql).csv"
done
"${db[@]}" -c "SELECT * FROM meta.load_log ORDER BY event_id" > "$TUBES_OUTPUT_DIR/load_log.csv"
"${db[@]}" -c "SELECT * FROM tubes_elt_mart.quality_result ORDER BY phase DESC,rule"
"${db[@]}" < tubes/superset/dashboard_source.sql
"${db[@]}" < tubes/superset/service_source.sql
"${db[@]}" <<'SQL'
DO $$ BEGIN
    IF (SELECT sum(rides) FROM tubes_elt_mart.dashboard_ridership_daily) <> 198535658
    OR (SELECT sum(rides) FROM tubes_elt_mart.dashboard_ridership_daily
        WHERE service_day >= '2026-02-01' AND borough='Manhattan' AND payment_method='omny') <> 52730522
    THEN RAISE EXCEPTION 'Dashboard totals differ'; END IF;
END $$;
SQL
echo "Verified both notebooks, warehouse parity, eight queries and dashboard totals."
