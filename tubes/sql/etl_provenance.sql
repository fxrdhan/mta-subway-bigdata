SELECT count(*) = 1 AND bool_and(
    snapshot_id = :'snapshot_id' AND manifest_sha256 = :'manifest_sha256'
    AND row_count = :expected_rows
    AND (parquet_sha256 = :'parquet_sha256' OR NOT EXISTS (
        -- Arrow joins can emit the same records in a different order. A fresh
        -- checksum is accepted only after comparing the full multiset.
        SELECT :input_columns FROM ridership_detail_stage
        EXCEPT ALL
        SELECT :input_columns FROM tubes_etl.fact_ridership_detail
    ))
) AS provenance_matches
FROM tubes_etl.snapshot_load \gset

\if :provenance_matches
\else
    DO $$ BEGIN
        RAISE EXCEPTION 'Skema ETL sudah memuat snapshot atau Parquet lain.';
    END $$;
\endif
