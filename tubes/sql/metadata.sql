CREATE SCHEMA IF NOT EXISTS meta;
CREATE TABLE IF NOT EXISTS meta.load_log (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    snapshot_id text NOT NULL,
    target_table text NOT NULL,
    source_file text NOT NULL,
    source_format text NOT NULL,
    rows_loaded bigint NOT NULL CHECK(rows_loaded>=0),
    column_count integer NOT NULL,
    size_bytes bigint NOT NULL,
    size_mb numeric GENERATED ALWAYS AS (round(size_bytes/1000000.0,6)) STORED,
    columns_json jsonb NOT NULL,
    started_at timestamptz NOT NULL,
    loaded_at timestamptz NOT NULL,
    duration_s numeric GENERATED ALWAYS AS (extract(epoch FROM loaded_at-started_at)) STORED,
    status text NOT NULL
);
CREATE OR REPLACE FUNCTION meta.log_load(snap text, target regclass, src text, fmt text,
                                         n bigint, bytes bigint, started timestamptz)
RETURNS void LANGUAGE sql AS $$
    INSERT INTO meta.load_log(snapshot_id,target_table,source_file,source_format,rows_loaded,
                             column_count,size_bytes,columns_json,started_at,loaded_at,status)
    SELECT snap,target::text,src,fmt,n,count(*),coalesce(bytes,pg_total_relation_size(target)),
           jsonb_object_agg(attname,format_type(atttypid,atttypmod)),started,clock_timestamp(),'SUCCESS'
    FROM pg_attribute WHERE attrelid=target AND attnum>0 AND NOT attisdropped
      AND attname NOT IN ('_source_file','_loaded_at');
$$;
