WITH fact_counts AS (
    SELECT count(*) AS fact_rows, coalesce(sum(ridership), 0) AS ridership_total,
           coalesce(sum(transfers), 0) AS transfers_total,
           count(*) FILTER (
               WHERE dates.service_date IS NULL OR stations.station_complex_id IS NULL
                  OR fares.payment_method IS NULL
           ) AS orphan_rows
    FROM :"warehouse_schema".fact_ridership_detail AS fact
    LEFT JOIN :"warehouse_schema".dim_date AS dates ON dates.service_date = fact.service_date
    LEFT JOIN :"warehouse_schema".dim_station AS stations
        ON stations.station_complex_id = fact.station_complex_id
    LEFT JOIN :"warehouse_schema".dim_fare AS fares
        ON (fares.payment_method, fares.fare_class_category)
         = (fact.payment_method, fact.fare_class_category)
),
fact_columns AS (
    SELECT count(*) AS fact_columns
    FROM information_schema.columns
    WHERE table_schema = :'warehouse_schema' AND table_name = 'fact_ridership_detail'
),
fact_keys AS (
    SELECT count(*) FILTER (WHERE c.contype = 'p' AND c.convalidated) AS valid_pk,
           count(*) FILTER (WHERE c.contype = 'f' AND c.convalidated) AS valid_fks
    FROM pg_constraint AS c
    JOIN pg_class AS t ON t.oid = c.conrelid
    JOIN pg_namespace AS n ON n.oid = t.relnamespace
    WHERE n.nspname = :'warehouse_schema' AND t.relname = 'fact_ridership_detail'
)
SELECT fact_counts.*, fact_columns.*, fact_keys.*,
       fact_rows >= 200000 AND fact_columns >= 12
       AND fact_rows = :expected_rows AND ridership_total = :expected_ridership
       AND transfers_total = :expected_transfers AND orphan_rows = 0
       AND valid_pk = 1 AND valid_fks = 3 AS passed
FROM fact_counts CROSS JOIN fact_columns CROSS JOIN fact_keys \gset

\echo :warehouse_schema ' rows=' :fact_rows ' columns=' :fact_columns ' PK=' :valid_pk ' FK=' :valid_fks ' orphans=' :orphan_rows ' ridership=' :ridership_total ' transfers=' :transfers_total ' passed=' :passed

\if :passed
\else
    DO $$ BEGIN
        RAISE EXCEPTION 'Validasi jumlah baris, kolom, total, atau constraint tabel fakta gagal.';
    END $$;
\endif
