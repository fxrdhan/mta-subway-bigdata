SELECT count(*) = 1 AND bool_and(
    snapshot_id = :'snapshot_id' AND manifest_sha256 = :'manifest_sha256'
    AND parquet_sha256 = :'parquet_sha256' AND row_count = :expected_rows
) AS provenance_matches
FROM tubes_etl.snapshot_load \gset

\if :provenance_matches
\else
    DO $$ BEGIN
        RAISE EXCEPTION 'Skema ETL sudah memuat snapshot atau Parquet lain.';
    END $$;
\endif
