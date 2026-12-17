# cca_datapipeline

Class definitions and reusable code for the CCA data pipeline, designed to run in a **Google Colab** environment. This is the public, code-only half of the project — environment setup, credentials, and the notebooks that actually invoke this code live in a private repo and run directly from Colab.

## Pipeline stages

Data moves through the pipeline in the stages below, each with its own BigQuery log table (the first three also with a config table):

```
Source config (Sheet)          Indicator config (Sheet)
        |                              |
        v  ConfigSheetSyncer           v  ConfigSheetSyncer
cfg_source_tbl (BQ)            cfg_indicator_tbl (BQ)
        |                              |
        v  SourcePipeline              v  StagePipeline
src_*_exttbl (BQ, per source)  stg_* tables (BQ)
```

1. **Config sync** ([py/config_sheet_syncer.py](py/config_sheet_syncer.py)) — keeps a human-edited Google Sheet and its BigQuery config table in sync in both directions, with validation and a sync log.
2. **Source ingestion** ([py/source_pipeline.py](py/source_pipeline.py), [py/source_processors.py](py/source_processors.py)) — downloads a raw source file, converts it to Parquet, uploads it to GCS, and exposes it as a BigQuery external table.
3. **Staging** ([py/stage_pipeline.py](py/stage_pipeline.py)) — builds/refreshes `stg_*` tables from the indicator config, tracking each indicator's status through a review lifecycle, and combines them into the gap-filled view `stg_long_vw`.
4. **Change check — TODO** ([py/check_pipeline.py](py/check_pipeline.py)) — not called by the pipeline for now; will be developed later. Planned: compares the new `stg_long_tbl` with the last exported copy (`exp_stg_long_tbl`) before it is exported again: schema, keys with data vs the scope grid, and value changes, into `chk_*` tables.
5. **Export** ([py/export_pipeline.py](py/export_pipeline.py)) — materializes the long views and exports them and reference tables to GCS as Avro shards and sorted Parquet files.

## Modules

### `py/config_sheet_syncer.py` — `ConfigSheetSyncer`

Generic class for syncing a Google Sheet (human-edited config) with a BigQuery config table. The same class backs both the source-config and indicator/stage-config workflows — only the constructor arguments differ (e.g. sheet and table names, which column is the row key).

- `validate()` — checks the Sheet and BQ table are well-formed and reports column/row differences (non-blocking notes).
- `pull(force=False)` — BigQuery → Sheet.
- `push(force=False)` — Sheet → BigQuery external table → `cfg_table` (`CREATE OR REPLACE`).
- `create_external_table()` — (re)points the BQ external table at the Sheet; call whenever Sheet columns change.
- `ConfigSheetSyncer.backup_workbook(spreadsheet, backup_dir="back_up")` — static, read-only on the Google side. Saves every worksheet of the workbook into one local Excel file (`{title}_YYYYMMDD_HHMMSS.xlsx`, one tab per worksheet plus `_backup_info`). Values only, every cell as text; no formulas or formatting.
- `ConfigSheetSyncer.restore_workbook(gs_client, spreadsheet_url, xlsx_path, sheet_names=None, value_input_option="RAW", confirm_apply=False)` — static. Rebuilds the worksheets of the Google workbook at `spreadsheet_url` from such a file: same-name worksheets are cleared and refilled, missing ones are created, others are left alone. Preview unless `confirm_apply=True`. Changes nothing in BigQuery.

### `py/source_pipeline.py` — `SourcePipeline`

Executor for the source ingestion stage: pulls/caches the source config table, then for a given `afs_source_code` — downloads the raw file, hands it to a processor, compares the resulting Parquet's column names with the file already on GCS, uploads it (overwriting `{agency}/{afs_source_code}.parquet`), recreates the BigQuery external table, writes a run log, and (on success) writes back to the config table. If columns are missing vs GCS, nothing is uploaded and the run ends as `SCHEMA_MISMATCH`; `force=True` uploads anyway.

It never imports `source_processors.py` — processor classes are looked up at runtime through a `processor_registry` dict passed into the constructor, keeping the two modules decoupled.

```python
pipeline = SourcePipeline(
    bq_client, gcs_client, bucket_name, dataset_id,
    cfg_tbl_name, log_tbl_name,
    processor_registry=AFS_SOURCE_PROCESSORS,
)
pipeline.set_afs_source_code("faostat_rlis")
result = pipeline.run(force=False, cleanup=False)
```

Configuration problems (missing `afs_source_code`, missing `download_url`, etc.) raise immediately. Failures during download/transform/upload are caught, logged as `FAILED`, and don't stop a batch run over multiple sources.

### `py/source_processors.py` — processors

`BaseSourceProcessor` implements the standard FAOSTAT-style read → clean → cast-to-string → append lineage columns → write Parquet pipeline. Sources with a different file layout subclass it and override only `read_and_transform()`:

- `WbWdiProcessor` — joins in a flags file and filters null values.
- `FaostatQclProcessor` — concatenates multiple CSVs found in the extracted archive.

`AFS_SOURCE_PROCESSORS` is a `defaultdict` mapping `afs_source_code → processor class`, defaulting to `BaseSourceProcessor` for any source without a dedicated subclass.

### `py/stage_pipeline.py` — `StagePipeline`

BigQuery-only executor for the staging stage. Reads `cfg_indicator_tbl` (one row per indicator/source, with a `filter_string` column holding the ready-to-use SQL WHERE fragment), derives `stg_view`/`stg_tbl` from each row's `afs_source_code` (`src_{afs_source_code}_vw` / `stg_{afs_source_code}_tbl`), groups indicators by that pair, and executes one BigQuery job per group. Has no knowledge of the Google Sheet side — that's handled entirely by `ConfigSheetSyncer`.

Status lifecycle: `DRAFT → REVIEW` (via `update()`, the only status change this class makes) `→ ACTIVE → INACTIVE → DELETED` (manual/human steps).

- `validate()` — runs automatically on instantiation (call again only after re-syncing the config). Loads every cfg row except `INACTIVE`/`DELETED` and checks them together: status is `DRAFT`/`REVIEW`/`ACTIVE`, non-blank `afs_uid`/`afs_source_code`/`filter_string` (use `TRUE` to explicitly select every row), unique `afs_uid`, `src_{afs_source_code}_vw` exists, and the code isn't reserved (its `stg_{code}_tbl` mustn't collide with a `build_long()` object or the old `stg_long_tbl`). Invalid rows are printed and skipped; the rest are cached, and `update()`/`reconstruct()`/`build_long()` use only those without re-validating. Also adds any missing column (e.g. `step`) to an existing log table.
- `update(confirm_apply=False)` — `DRAFT` rows only. Creates each `stg_tbl` if missing; otherwise replaces those `afs_uid`'s rows (`DELETE` + `INSERT` in one transaction), so re-running never duplicates data. On success, promotes affected rows `DRAFT → REVIEW` (failed groups stay `DRAFT`). Meant for the stage notebook only, not the main run.
- `reconstruct(afs_source_codes=None, confirm_apply=False)` — `ACTIVE`/`REVIEW` rows only (`DRAFT`/`INACTIVE` excluded). Always `CREATE OR REPLACE`, full rebuild of the selected `stg_{code}_tbl`. Never changes a status.
- `build_long(confirm_apply=False)` — `ACTIVE`/`REVIEW` rows only, always every source. Builds `stg_long_vw` from every `stg_{code}_tbl` in three steps that stop at the first failure: VIEW `stg_ref_m49_uid_year_vw` (scope area × `afs_uid` × year grid, needs `scope_table_id`), VIEW `stg_union_vw` (UNION ALL of the stage tables), VIEW `stg_long_vw` (gap-filled grid + unmatched rows + indicator taxonomy). Views only, no data is read; `ExportPipeline.build_stg_table()` materializes `stg_long_vw`. Each step is also a public method (`build_ref_view()`, `build_union_view()`, `build_long_view()`). Raises before running if a needed `stg_tbl` or the scope table is missing. Run it only after a `reconstruct()` in which every group succeeded. Never changes a status.
- `find_unused_stg_tables()` — read-only. Lists `stg_*_tbl` tables that exist but aren't fed by any validated cfg row (all rows `INACTIVE`/`DELETED` or skipped), with row count and last-modified time. The old `stg_long_tbl` is never listed.

All three default to a dry-run preview and only execute once `confirm_apply=True` is passed. Groups write to different `stg_tbl`, so their BigQuery jobs run in parallel — up to `max_concurrency` at a time (default 10; `max_concurrency=1` runs them one after another). Each job is labelled `afs_pipeline=stage`, `afs_run_type`, `afs_run_id`, so a run can be found in `INFORMATION_SCHEMA.JOBS`. Every `(stg_view, stg_tbl)` group and every `build_long()` step is logged (`step` column: `BUILD_STG_TBL` for groups, the step name otherwise), so one failing group doesn't block or roll back the others.

### `py/check_pipeline.py` — `CheckPipeline` (TODO)

**TODO: not called by the pipeline for now.** The module is kept unchanged and will be developed later. It still reads `stg_long_tbl`, which is no longer built; point it at `stg_long_vw` (or `exp_stg_long_tbl`) when the work starts again. The text below describes the module as it is.

Phase Check Changes, between Stage and Export, report only (never blocks, never writes to a `stg_*` / `exp_*` object). `run_stg(confirm_apply=False)` compares the new `stg_long_tbl` (NEW) with `exp_stg_long_tbl`, the clone made by the last STG export (OLD), using the current grid `stg_ref_m49_uid_year_vw` (REF). A row has data when `afs_value` and `value` are not both `NULL`; rows without data are ignored. Three steps, logged to its own log table with `job_status` `SUCCESS` / `WARNING` / `FAILED` (a `WARNING` doesn't stop the run):

- `check_stg_schema()` — column names / types of OLD vs NEW; any difference is a `WARNING` and only the common columns are compared.
- `check_stg_dim()` — every `(afs_m49_code, afs_year, afs_uid)` of REF and of the OLD / NEW rows with data, flagged `chk_in_ref` / `chk_in_old` / `chk_in_new` → `chk_stg_long_dim_tbl` (keys ADDED / REMOVED between OLD and NEW, and keys with data outside REF). Any row is a `WARNING`. REF keys with no data on either side aren't stored; the coverage report gives the share of the grid with data per `afs_uid`, OLD vs NEW.
- `check_stg_diff()` — OLD vs NEW restricted to REF keys and rows with data, joined on the key and compared column by column → `chk_stg_long_tbl` (`ADDED` / `REMOVED` / `CHANGED`, `chk_changed_columns`, old values in `chk_old`). Compared: the `afs_` columns except the key, `afs_area_name`, `afs_iso3c` and time columns (TIMESTAMP / DATE types or a name ending in `_at`), which are kept for context only; FLOAT columns are compared after `ROUND(x, 4)`.

Both `chk_*` tables are replaced on every run. Summaries of the last run are in `reports` (DataFrames: `schema`, `dim_summary`, `coverage`, `diff_by_type`, `diff_by_column`, `diff_by_uid`).

### `py/export_pipeline.py` — `ExportPipeline`

Exports two long tables and a few reference tables to GCS: `run_src()` materializes `src_long_vw` (built by `ViewManager.run()`: UNION ALL of the `src_{code}_vw` of every non-null `afs_source_code` in `cfg_source_tbl`, missing views skipped with a warning) into `exp_src_long_tbl` (no `ORDER BY`: BigQuery doesn't use row order) and exports it as Avro shards, then merges them with DuckDB into one Parquet file sorted by `afs_m49_code, afs_source_code, afs_year` (`exp_src_long_tbl_merged.parquet` + a `_merged_YYYYMMDD.parquet` copy); `run_stg()` does the same for `stg_long_vw` (built by `StagePipeline.build_long()`): it materializes it into `exp_stg_long_tbl` (`CREATE OR REPLACE TABLE … AS SELECT *`, no `ORDER BY`; the stage views are read in full only here), then exports that table (Avro folder and Parquet file also named `exp_stg_long_tbl`), sorted by `afs_m49_code, afs_uid, afs_year`; `run_ref()` exports `cfg_stage_tbl.csv`, `dim_ref_scope_country_tbl.csv` and `dim_ref_scope_region_tbl.parquet` (each + a `_YYYYMMDD` copy). The Parquet step runs on the calling machine with DuckDB (imported only there): resumable parallel download, sorted conversion that spills to disk, row counts checked against BigQuery, parallel upload, then a server-side copy to the dated name.

## Design notes

- Each class is decoupled from its neighbors (e.g. `SourcePipeline` doesn't import `source_processors`, `StagePipeline` doesn't know about Sheets) so pieces can be tested, reused, or swapped independently.
- Destructive or write-triggering operations (`run()` with `force=True`, `update()`/`reconstruct()`/`build_long()`) require an explicit confirmation flag — nothing executes by accident from a default call.
- All BigQuery/GCS clients and credentials are constructed and injected by the calling notebook; these modules hold no auth logic of their own.
