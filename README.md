# cca_datapipeline

Class definitions and reusable code for the CCA data pipeline, designed to run in a **Google Colab** environment. This is the public, code-only half of the project — environment setup, credentials, and the notebooks that actually invoke this code live in a private repo and run directly from Colab.

## Pipeline stages

Data moves through the pipeline in three stages, each with its own BigQuery config table and log table:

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
3. **Staging** ([py/stage_pipeline.py](py/stage_pipeline.py)) — builds/refreshes `stg_*` tables from the indicator config, tracking each indicator's status through a review lifecycle.

## Modules

### `py/config_sheet_syncer.py` — `ConfigSheetSyncer`

Generic class for syncing a Google Sheet (human-edited config) with a BigQuery config table. The same class backs both the source-config and indicator/stage-config workflows — only the constructor arguments differ (e.g. whether a tmp review sheet is used, which column is the row key).

- `validate()` — checks the Sheet and BQ table are well-formed and reports column/row differences (non-blocking notes).
- `pull(force=False)` — BigQuery → Sheet.
- `push(force=False)` — Sheet → BigQuery external table → `cfg_table` (`CREATE OR REPLACE`).
- `create_external_table()` — (re)points the BQ external table at the Sheet; call whenever Sheet columns change.
- `write_to_tmp_sheet()` / `promote_tmp_to_main(confirm=True)` — optional human-review buffer before overwriting the main sheet (used by the stage/indicator config, not the source config).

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

Status lifecycle: `DRAFT → REVIEW` (via this class) `→ ACTIVE → INACTIVE → DELETED` (manual/human steps).

- `validate()` — runs automatically on instantiation (call again only after re-syncing the config). Loads every cfg row except `INACTIVE`/`DELETED` and checks them together: status is `DRAFT`/`REVIEW`/`ACTIVE`, non-blank `afs_uid`/`afs_source_code`/`filter_string` (use `TRUE` to explicitly select every row), unique `afs_uid`, and `src_{afs_source_code}_vw` exists. Invalid rows are printed and skipped; the rest are cached, and `update()`/`reconstruct()` run only those without re-validating.
- `update(confirm_apply=False)` — `DRAFT` rows only. Creates each `stg_tbl` if missing; otherwise replaces those `afs_uid`'s rows (`DELETE` + `INSERT` in one transaction), so re-running never duplicates data. On success, promotes affected rows `DRAFT → REVIEW` (failed groups stay `DRAFT`).
- `reconstruct(afs_source_code=None, confirm_apply=False)` — `ACTIVE`/`REVIEW`/`DRAFT` rows (`INACTIVE` excluded). Always `CREATE OR REPLACE`, full rebuild; on success, promotes affected `DRAFT` rows to `REVIEW`.
- `find_unused_stg_tables()` — read-only. Lists `stg_*_tbl` tables that exist but aren't fed by any validated cfg row (all rows `INACTIVE`/`DELETED` or skipped), with row count and last-modified time.

Both methods default to a dry-run preview and only execute once `confirm_apply=True` is passed. Groups write to different `stg_tbl`, so their BigQuery jobs run in parallel — up to `max_concurrency` at a time (default 10; `max_concurrency=1` runs them one after another). Each job is labelled `afs_pipeline=stage`, `afs_run_type`, `afs_run_id`, so a run can be found in `INFORMATION_SCHEMA.JOBS`. Every `(stg_view, stg_tbl)` group is logged independently, so one failing group doesn't block or roll back the others.

## Design notes

- Each class is decoupled from its neighbors (e.g. `SourcePipeline` doesn't import `source_processors`, `StagePipeline` doesn't know about Sheets) so pieces can be tested, reused, or swapped independently.
- Destructive or write-triggering operations (`run()` with `force=True`, `promote_tmp_to_main()`, `update()`/`reconstruct()`) require an explicit confirmation flag — nothing executes by accident from a default call.
- All BigQuery/GCS clients and credentials are constructed and injected by the calling notebook; these modules hold no auth logic of their own.
