-- mdif V005: Silver layer config on meta.dataset (the blog's SILVER_CONTROL_TABLE load_type).
-- One ALTER, so the columns arrive together or not at all.
-- silver_load_type: append | overwrite | scd1 | scd2; NULL = follow the Bronze write mode (pre-0.6 behaviour).

ALTER TABLE ${meta}.dataset ADD COLUMNS (
  silver_load_type           STRING COMMENT 'append | overwrite | scd1 | scd2; NULL = Bronze write mode',
  silver_keys                ARRAY<STRING> COMMENT 'scd1 / scd2 keys; NULL = primary_keys after renames',
  scd2_track_columns         ARRAY<STRING> COMMENT 'scd2 change detection columns; NULL = all business columns'
);
