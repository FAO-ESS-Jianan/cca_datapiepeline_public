# -*- coding: utf-8 -*-
"""export_pipeline.py

ExportPipeline — exports the long tables and a few reference tables from
BigQuery to GCS.

- SRC: materializes the view `src_long_vw` (UNION ALL of every
  `src_{code}_vw`, built by `ViewManager.run()` in Phase Source VW) into
  `exp_src_long_tbl`, exports it as Avro shards, then merges the shards
  into one sorted Parquet file.
- STG: clones `stg_long_tbl` (built by `StagePipeline.build_long()`,
  checked by `CheckPipeline.run_stg()`) into `exp_stg_long_tbl`, exports
  that copy as Avro shards, then merges them into one sorted Parquet file.
- REF: exports a few small tables of `dataset_id` as single files
  (`cfg_stage_tbl.csv`, `dim_ref_scope_country_tbl.csv`,
  `dim_ref_scope_region_tbl.parquet` by default).

Neither union is defined here: this class only materializes / exports.
It never writes to a `stg_*` object or a `src_*` view.

Row order. No BigQuery table is sorted: BigQuery doesn't keep or use a
table's row order (only partitioning / clustering let it skip data), so an
ORDER BY there only costs time. The merged Parquet files ARE sorted
(SRC_SORT_KEYS / STG_SORT_KEYS): Parquet keeps min/max statistics per row
group, so readers that filter on the leading sort key (DuckDB, polars,
pyarrow) skip most of the file, and sorted data also compresses better.

GCS layout under `gcs_base_uri` (e.g. gs://fao-cca-export/exports):

    exp_src_long_tbl/exp_src_long_tbl_000000000000.avro ...   Avro shards (kept)
    exp_stg_long_tbl/exp_stg_long_tbl_000000000000.avro ...
    exp_src_long_tbl_merged.parquet                    latest, replaced each run
    exp_src_long_tbl_merged_YYYYMMDD.parquet           copy of the day's version
    exp_stg_long_tbl_merged.parquet / _merged_YYYYMMDD.parquet
    cfg_stage_tbl.csv / cfg_stage_tbl_YYYYMMDD.csv     (same for the other REF tables)

Every Parquet / REF file is written under its plain name (replacing the
previous version) and then copied, server side, to the dated name; a
second run on the same day replaces that day's dated copy. Dated copies
are never deleted here (use a bucket lifecycle rule for that). The STG
copy table, its Avro folder and its Parquet file are all named
`exp_stg_long_tbl` (`stg_export_name`).

SRC workflow — `run_src()`
  1. `build_src_table()`    CREATE OR REPLACE TABLE exp_src_long_tbl AS
                            SELECT * FROM src_long_vw (no ORDER BY). The
                            views are read in full for the first time
                            here, so an error inside one src_*_vw shows
                            up in this step.
  2. `export_src_to_gcs()`  Extract job -> sharded Avro, export folder
                            emptied first (clear_export_folder).
  3. `parquet_src()`        Avro shards -> one sorted Parquet file (see
                            "Parquet step" below).

STG workflow — `run_stg()`
  0. Warns (never blocks) if CheckPipeline's `chk_stg_long_tbl` is missing
     or older than stg_long_tbl, i.e. this version wasn't checked against
     the previous export (Phase Check Changes).
  1. `build_stg_table()`    CREATE OR REPLACE TABLE exp_stg_long_tbl
                            CLONE stg_long_tbl: a frozen copy (no query
                            cost), so a rebuild of stg_long_tbl during the
                            export can't break the shards. It is also the
                            baseline the next check compares against.
  2. `export_stg_to_gcs()`  exp_stg_long_tbl -> sharded Avro (Avro, not
                            Parquet, because the table has a JSON column
                            that BigQuery's Parquet export can't handle).
  3. `parquet_stg()`        Avro shards -> one sorted Parquet file.

REF workflow — `run_ref()`
  One step per table in `ref_exports`: extract job to a single CSV (with
  header) or Parquet file, then the dated copy. A single-file extract
  only works up to 1 GB, which these tables are far below. CSV can't hold
  ARRAY / STRUCT columns.

Parquet step (runs on the machine calling it, e.g. a Colab VM):
  1. List the shards and check them: shard numbers without gaps, all from
     the same export (a gap of more than `stale_shard_gap_minutes` between
     write times means older leftovers), BigQuery table not modified since
     the export started.
  2. Check the local disk has room (shards + output + DuckDB spill).
  3. Download the shards in parallel; a shard already on disk from an
     interrupted run is reused only if it's the same GCS generation.
  4. DuckDB: read_avro(*.avro) ORDER BY sort keys -> COPY to Parquet. DuckDB
     streams and spills to disk, so the table never has to fit in RAM.
  5. Check the row count: Parquet footer = rows COPY wrote = BigQuery table.
  6. Parallel chunked upload to the plain name, then the dated copy.
  7. Delete the local files (the shards are kept after a failure, so a
     retry doesn't download them again).
  Needs `duckdb` (with its avro extension) and `psutil`; they are only
  imported by this step.

Every run_*() runs its steps in order, stops at the first failure and
writes one row per step to the log table. Nothing is executed until
`confirm_apply=True`; without it every method returns a preview.

Environment-free: the dataset, the log table id, the GCS location and the
local working folder are passed in by the caller. Table ids are always
full ids (`project.dataset.table`), dataset ids are `project.dataset`.
"""

from __future__ import annotations

import functools
import os
import re
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
from google.cloud import bigquery, storage
from google.api_core.exceptions import GoogleAPIError, NotFound


# Same cap as StagePipeline — keeps one long BQ error message from
# blowing up a log table row.
MAX_ERROR_MESSAGE_LEN = 2000

STEP_BUILD_SRC_TABLE = "BUILD_SRC_TABLE"
STEP_EXPORT_SRC_GCS = "EXPORT_SRC_GCS"
STEP_PARQUET_SRC_GCS = "PARQUET_SRC_GCS"
STEP_BUILD_STG_TABLE = "BUILD_STG_TABLE"
STEP_EXPORT_STG_GCS = "EXPORT_STG_GCS"
STEP_PARQUET_STG_GCS = "PARQUET_STG_GCS"
STEP_EXPORT_REF_GCS = "EXPORT_REF_GCS"

# Sort keys of the merged Parquet files. The src views have no afs_uid
# (it's added by StagePipeline), so SRC sorts by afs_source_code instead.
SRC_SORT_KEYS = ["afs_m49_code", "afs_source_code", "afs_year"]
STG_SORT_KEYS = ["afs_m49_code", "afs_uid", "afs_year"]

# Tables of dataset_id exported by run_ref(), with their file format.
DEFAULT_REF_EXPORTS = {
    "cfg_stage_tbl": "CSV",
    "dim_ref_scope_country_tbl": "CSV",
    "dim_ref_scope_region_tbl": "PARQUET",
}
_REF_FORMATS = {
    "CSV": (bigquery.DestinationFormat.CSV, "csv"),
    "PARQUET": (bigquery.DestinationFormat.PARQUET, "parquet"),
}

_SHARD_RE = re.compile(r"_(\d{12})\.avro$")
_GEN_SUFFIX = ".generation"  # sidecar file next to each downloaded shard

# Only used if DuckDB's read_avro reports no progress: the convert bar then
# estimates rows from this speed (2-CPU Colab VM, unsorted: 25.3M rows in
# 321s) and says "estimated".
_CONVERT_ROWS_PER_SEC_FALLBACK = 79_000
_PROGRESS_POLL_SECONDS = 0.5


def _full_id(value: str, n_parts: int, label: str) -> str:
    """Strip backticks/whitespace and check that `value` is a full id:
    `project.dataset` (n_parts=2) or `project.dataset.table` (n_parts=3)."""
    value = (value or "").strip().strip("`")
    if len(value.split(".")) < n_parts:
        shape = "project.dataset" if n_parts == 2 else "project.dataset.table"
        raise ValueError(f"{label} must be a full id ({shape}), got {value!r}")
    return value


def _split_gcs_uri(uri: str) -> Tuple[str, str]:
    """'gs://bucket/some/prefix' -> ('bucket', 'some/prefix/'); the prefix
    is '' when the URI is just the bucket."""
    uri = (uri or "").strip().rstrip("/")
    if not uri.startswith("gs://"):
        raise ValueError(f"GCS URI must start with gs://, got {uri!r}")
    bucket, _, path = uri[len("gs://"):].partition("/")
    if not bucket:
        raise ValueError(f"GCS URI has no bucket: {uri!r}")
    return bucket, f"{path}/" if path else ""


def _fmt_size(n_bytes: int) -> str:
    return f"{n_bytes / 1024**3:.2f} GB" if n_bytes >= 1024**3 else f"{n_bytes / 1024**2:.1f} MB"


def _bytes_sent() -> Optional[int]:
    """Total bytes this machine has sent over the network, or None."""
    try:
        import psutil
        counters = psutil.net_io_counters()
        return counters.bytes_sent if counters is not None else None
    except Exception:  # noqa: BLE001
        return None


class _UploadProgress:
    """Byte progress bar for an upload. The parallel upload reports no
    progress of its own, so the bar follows the machine's network counter
    (bytes sent since the upload started), capped at 99% until GCS has
    confirmed the upload. Only the bar runs in a background thread."""

    def __init__(self, size: int, desc: str):
        from tqdm.auto import tqdm
        self.size = size
        self._cap = int(size * 0.99)
        self._base = _bytes_sent()
        self._stop = threading.Event()
        self.bar = tqdm(total=size, unit="B", unit_scale=True, unit_divisor=1024, desc=desc)
        self._thread = threading.Thread(target=self._poll, name="upload-progress", daemon=True)

    def _poll(self) -> None:
        if self._base is None:
            return
        while not self._stop.wait(_PROGRESS_POLL_SECONDS):
            now = _bytes_sent()
            if now is None:
                return
            done = min(now - self._base, self._cap)
            if done > self.bar.n:
                self.bar.update(done - self.bar.n)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self._stop.set()
        self._thread.join()
        if exc_type is None:
            self.bar.update(self.size - self.bar.n)
        self.bar.close()
        return False


class ExportPipeline:
    """Exports exp_src_long_tbl / stg_long_tbl (Avro shards + one sorted
    Parquet file each) and the REF tables to GCS. See the module docstring.

    This class only reads `src_long_vw`, `stg_long_tbl` and the REF tables —
    it never creates or alters them; it owns only `exp_src_long_tbl`,
    `exp_stg_long_tbl` and its own log table.

    Usage:
        pipeline = ExportPipeline(
            bq_client=bq_client,
            gcs_client=gcs_client,
            dataset_id="my-project.my_dataset",
            log_table_id="my-project.my_dataset.log_export_tbl",
            gcs_base_uri="gs://my-bucket/exports",
            work_dir="/content/export_work",
        )
        pipeline.run_src(confirm_apply=True)
        pipeline.run_stg(confirm_apply=True)
        pipeline.run_ref(confirm_apply=True)
    """

    def __init__(
        self,
        bq_client: bigquery.Client,
        gcs_client: storage.Client,
        dataset_id: str,
        log_table_id: str,
        gcs_base_uri: str,
        src_view_name: str = "src_long_vw",
        src_table_name: str = "exp_src_long_tbl",
        stg_table_name: str = "stg_long_tbl",
        stg_export_name: str = "exp_stg_long_tbl",
        stg_check_table_name: Optional[str] = "chk_stg_long_tbl",
        ref_exports: Optional[Dict[str, str]] = None,
        src_export_compression: Optional[str] = "SNAPPY",
        stg_export_compression: Optional[str] = "SNAPPY",
        clear_export_folder: bool = True,
        work_dir: str = "/content/export_work",
        parquet_compression: str = "ZSTD",
        download_workers: int = 16,
        upload_workers: int = 16,
        upload_chunk_size: int = 64 * 1024 * 1024,
        duckdb_memory_fraction: float = 0.6,
        stale_shard_gap_minutes: int = 10,
    ):
        """
        dataset_id: full dataset id (`project.dataset`) src_long_vw /
            stg_long_tbl / the REF tables are read from and
            exp_src_long_tbl / exp_stg_long_tbl are written to.
        log_table_id: full table id of this pipeline's log table (created
            if it doesn't exist).
        gcs_base_uri: `gs://bucket[/prefix]` directory every export goes
            under — no wildcard, no filename.
        src_view_name: the view build_src_table() materializes.
        src_table_name: the SRC output table; also the name of its Avro
            folder and Parquet file.
        stg_table_name: the table build_stg_table() copies.
        stg_export_name: the STG copy table build_stg_table() writes;
            also the name of its Avro folder and Parquet file.
        stg_check_table_name: CheckPipeline's diff table; run_stg() warns
            if it is missing or older than stg_table_name. None = no
            warning.
        ref_exports: {table name in dataset_id: "CSV" | "PARQUET"} for
            run_ref(); defaults to DEFAULT_REF_EXPORTS.
        src_export_compression / stg_export_compression: Avro compression
            of the extract jobs ("SNAPPY", "DEFLATE", or None = none).
        clear_export_folder: empty an Avro folder before exporting into
            it, so it never mixes shards of two exports.
        work_dir: local scratch folder of the Parquet step.
        parquet_compression: "ZSTD" (smaller) or "SNAPPY".
        download_workers / upload_workers / upload_chunk_size: parallelism
            of the Parquet step's GCS transfers.
        duckdb_memory_fraction: share of the machine's RAM DuckDB may use
            before it spills to work_dir.
        stale_shard_gap_minutes: a gap this long between two shards' write
            times means two different exports -> the Parquet step refuses.
        """
        self.bq_client = bq_client
        self.gcs_client = gcs_client
        self.dataset_id = _full_id(dataset_id, 2, "dataset_id")
        self.log_table_id = _full_id(log_table_id, 3, "log_table_id")
        self.bucket_name, self.gcs_prefix = _split_gcs_uri(gcs_base_uri)
        self.gcs_base_uri = gcs_base_uri.rstrip("/")
        self.src_view_name = src_view_name
        self.src_table_name = src_table_name
        self.stg_table_name = stg_table_name
        self.stg_export_name = stg_export_name
        self.stg_check_table_name = stg_check_table_name
        self.ref_exports = dict(ref_exports or DEFAULT_REF_EXPORTS)
        for table, fmt in self.ref_exports.items():
            if fmt.upper() not in _REF_FORMATS:
                raise ValueError(f"ref_exports[{table!r}] must be one of {list(_REF_FORMATS)}, got {fmt!r}")
        self.src_export_compression = src_export_compression
        self.stg_export_compression = stg_export_compression
        self.clear_export_folder = clear_export_folder
        self.work_dir = work_dir
        self.parquet_compression = parquet_compression
        self.download_workers = download_workers
        self.upload_workers = upload_workers
        self.upload_chunk_size = upload_chunk_size
        self.duckdb_memory_fraction = duckdb_memory_fraction
        self.stale_shard_gap_minutes = stale_shard_gap_minutes
        self._http_pool_sized = False

    # ------------------------------------------------------------------
    # Small helpers
    # ------------------------------------------------------------------

    def _table_fqn(self, table_name: str) -> str:
        """Full id of a table / view in dataset_id."""
        return f"{self.dataset_id}.{table_name}"

    def _table_exists(self, table_id: str) -> bool:
        try:
            self.bq_client.get_table(table_id)
            return True
        except NotFound:
            return False

    @property
    def _src_view_fqn(self) -> str:
        return self._table_fqn(self.src_view_name)

    @property
    def _src_table_fqn(self) -> str:
        return self._table_fqn(self.src_table_name)

    @property
    def _stg_table_fqn(self) -> str:
        return self._table_fqn(self.stg_table_name)

    @property
    def _stg_export_table_fqn(self) -> str:
        return self._table_fqn(self.stg_export_name)

    def _gcs_uri(self, blob_name: str) -> str:
        return f"gs://{self.bucket_name}/{blob_name}"

    def _export_uri(self, export_name: str, extension: str) -> str:
        """Wildcard URI of an Avro export: BigQuery replaces the `*` with a
        12-digit shard number and writes as many shards as the table needs,
        all in the export's own subfolder."""
        return f"{self.gcs_base_uri}/{export_name}/{export_name}_*.{extension}"

    @property
    def _src_export_uri(self) -> str:
        return self._export_uri(self.src_table_name, "avro")

    @property
    def _stg_export_uri(self) -> str:
        return self._export_uri(self.stg_export_name, "avro")

    @staticmethod
    def _date_stamp() -> str:
        """Day of the dated copies (UTC): a second run on the same day
        replaces that day's copy."""
        return datetime.now(timezone.utc).strftime("%Y%m%d")

    def _file_names(self, stem: str, extension: str) -> Tuple[str, str]:
        """(plain blob name, dated blob name) of a file directly under
        gcs_base_uri, e.g. exports/x.csv and exports/x_20261201.csv."""
        return (f"{self.gcs_prefix}{stem}.{extension}",
                f"{self.gcs_prefix}{stem}_{self._date_stamp()}.{extension}")

    @staticmethod
    def _new_run_id() -> str:
        return datetime.now().strftime("%Y%m%d-%H%M%S")

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    @staticmethod
    def _format_error(exc: Exception) -> str:
        msg = str(exc)
        if len(msg) > MAX_ERROR_MESSAGE_LEN:
            msg = msg[:MAX_ERROR_MESSAGE_LEN] + " …[truncated]"
        return msg

    @staticmethod
    def _new_result(step: str, object_name: str) -> Dict[str, Any]:
        return {
            "step": step,
            "object_name": object_name,
            "job_status": "FAILED",
            "error_message": None,
            "bq_job_id": None,
            "rows_affected": None,
        }

    def _copy_blob(self, src_name: str, dst_name: str) -> None:
        """Server-side copy inside the bucket (rewrite: no download, works
        for files of any size)."""
        bucket = self.gcs_client.bucket(self.bucket_name)
        src, dst = bucket.blob(src_name), bucket.blob(dst_name)
        token, _, _ = dst.rewrite(src)
        while token is not None:
            token, _, _ = dst.rewrite(src, token=token)

    # ------------------------------------------------------------------
    # Log table
    # ------------------------------------------------------------------

    @staticmethod
    def _log_table_schema() -> List[bigquery.SchemaField]:
        return [
            bigquery.SchemaField("run_id", "STRING"),
            # BUILD_SRC_TABLE / EXPORT_SRC_GCS / PARQUET_SRC_GCS /
            # BUILD_STG_TABLE / EXPORT_STG_GCS / PARQUET_STG_GCS /
            # EXPORT_REF_GCS (older rows may also hold BUILD_SRC_VIEW,
            # BUILD_REF_TABLE, BUILD_STG_VIEW, from before those steps moved
            # to ViewManager / StagePipeline)
            bigquery.SchemaField("step", "STRING"),
            bigquery.SchemaField("object_name", "STRING"),    # table name / gcs uri
            bigquery.SchemaField("job_status", "STRING"),     # SUCCESS / FAILED
            bigquery.SchemaField("error_message", "STRING"),
            bigquery.SchemaField("bq_job_id", "STRING"),
            bigquery.SchemaField("rows_affected", "INTEGER"),
            # Only filled by the old BUILD_SRC_VIEW / BUILD_STG_VIEW steps;
            # kept so existing log tables stay compatible.
            bigquery.SchemaField("source_stg_tbls", "STRING", mode="REPEATED"),
            bigquery.SchemaField("created_at", "TIMESTAMP"),
        ]

    def _create_log_table(self) -> None:
        table = bigquery.Table(self.log_table_id, schema=self._log_table_schema())
        self.bq_client.create_table(table)
        print(f"Created log table `{self.log_table_id}`.")

    def _check_base_tables(self, required: Dict[str, str]) -> None:
        """Table-name checks only: every table / view in `required`
        (label -> full id) must exist — this class never creates them.
        The log table is created if it doesn't exist."""
        for label, table_id in required.items():
            if not self._table_exists(table_id):
                raise RuntimeError(f"{label} '{table_id}' not found. ExportPipeline does not create it.")
            print(f"{label} '{table_id}' found.")

        if not self._table_exists(self.log_table_id):
            print(f"Log table '{self.log_table_id}' not found — creating it.")
            self._create_log_table()
        else:
            print(f"Log table '{self.log_table_id}' found.")

    def _write_log(self, run_id: str, results: List[Dict[str, Any]]) -> None:
        """One log row per step, success or failure."""
        if not results:
            return
        now = self._now_iso()
        rows = [
            {
                "run_id": run_id,
                "step": r["step"],
                "object_name": r["object_name"],
                "job_status": r["job_status"],
                "error_message": r.get("error_message"),
                "bq_job_id": r.get("bq_job_id"),
                "rows_affected": r.get("rows_affected"),
                "source_stg_tbls": r.get("source_stg_tbls", []),
                "created_at": now,
            }
            for r in results
        ]
        errors = self.bq_client.insert_rows_json(self.log_table_id, rows)
        if errors:
            print(f"WARNING: failed to write {len(errors)} row(s) to {self.log_table_id}: {errors}")

    def _run_sequence(self, steps) -> pd.DataFrame:
        """Runs (name, method) steps in order with confirm_apply=True,
        stops at the first failure, writes one log row per step run."""
        run_id = self._new_run_id()
        results: List[Dict[str, Any]] = []
        total = len(steps)

        for n, (step_name, step_fn) in enumerate(steps, start=1):
            print(f"[{run_id}] STEP {n}/{total}: {step_name}...")
            r = step_fn(confirm_apply=True)
            results.append(r)
            print(f"  -> {r['job_status']}" + (f": {r['error_message']}" if r["job_status"] == "FAILED" else ""))
            if r["job_status"] != "SUCCESS":
                print(f"[{run_id}] Stopped after STEP {n}/{total} ({step_name}) failure.")
                break

        self._write_log(run_id, results)
        return pd.DataFrame(results)

    # ------------------------------------------------------------------
    # BigQuery jobs
    # ------------------------------------------------------------------

    def _run_job(self, sql: str, count_table: Optional[str] = None) -> Dict[str, Any]:
        """Runs one BQ query job. Never raises — failures are captured and
        returned. If count_table is given and the job succeeds,
        rows_affected is that table's num_rows (CREATE TABLE AS SELECT is
        DDL, so num_dml_affected_rows isn't populated)."""
        result: Dict[str, Any] = {"job_status": "FAILED", "error_message": None,
                                  "bq_job_id": None, "rows_affected": None}
        job = None
        try:
            job = self.bq_client.query(sql)
            job.result()
            result["bq_job_id"] = job.job_id
            result["job_status"] = "SUCCESS"
            if count_table:
                result["rows_affected"] = self.bq_client.get_table(self._table_fqn(count_table)).num_rows
        except (GoogleAPIError, Exception) as exc:  # noqa: BLE001 - broad on purpose
            if job is not None:
                result["bq_job_id"] = job.job_id
            result["error_message"] = self._format_error(exc)
        return result

    def _export_folder(self, export_name: str) -> str:
        """Blob prefix of one Avro export's subfolder."""
        return f"{self.gcs_prefix}{export_name}/"

    def _clear_export_folder(self, export_name: str) -> int:
        """Deletes every object under `{gcs_base_uri}/{export_name}/` (only
        that export's own subfolder). Called right before the extract job
        when clear_export_folder=True."""
        prefix = self._export_folder(export_name)
        blobs = list(self.gcs_client.list_blobs(self.bucket_name, prefix=prefix))
        if blobs:
            self.gcs_client.bucket(self.bucket_name).delete_blobs(blobs)
        print(f"Cleared {len(blobs)} old object(s) from gs://{self.bucket_name}/{prefix}")
        return len(blobs)

    def _export_avro(
        self,
        method_name: str,
        step: str,
        table_name: str,
        export_name: str,
        compression: Optional[str],
        confirm_apply: bool,
    ) -> Dict[str, Any]:
        """Shared body of export_src_to_gcs() / export_stg_to_gcs(): one
        extract job, table -> sharded Avro under {export_name}/. Never
        raises; rows_affected is the table's num_rows."""
        uri = self._export_uri(export_name, "avro")
        if not confirm_apply:
            print(f"[DRY RUN] {method_name}(): would extract `{table_name}` to '{uri}' (sharded Avro, "
                  f"compression={compression or 'none'}"
                  + (f"; gs://{self.bucket_name}/{self._export_folder(export_name)} is emptied first"
                     if self.clear_export_folder else "")
                  + "). Set confirm_apply=True to execute.")
            return {"table_name": table_name, "gcs_uri": uri, "compression": compression}

        result = self._new_result(step, uri)
        job = None
        try:
            table = self.bq_client.get_table(self._table_fqn(table_name))
            if self.clear_export_folder:
                self._clear_export_folder(export_name)
            job_config = bigquery.ExtractJobConfig(destination_format=bigquery.DestinationFormat.AVRO)
            if compression:
                job_config.compression = compression
            job = self.bq_client.extract_table(table, uri, job_config=job_config, location=table.location)
            job.result()
            result.update(job_status="SUCCESS", bq_job_id=job.job_id, rows_affected=table.num_rows)
        except (GoogleAPIError, Exception) as exc:  # noqa: BLE001 - broad on purpose
            if job is not None:
                result["bq_job_id"] = job.job_id
            result["error_message"] = self._format_error(exc)
        return result

    # ------------------------------------------------------------------
    # Parquet step — Avro shards -> one sorted Parquet file
    # ------------------------------------------------------------------

    def _size_http_pool(self) -> None:
        """The storage client's HTTP session keeps 10 connections by
        default; with 16 transfer threads urllib3 would keep opening
        throwaway connections. Give it a pool big enough for all of them."""
        if self._http_pool_sized:
            return
        import requests
        size = max(self.download_workers, self.upload_workers) + 4
        self.gcs_client._http.mount(
            "https://", requests.adapters.HTTPAdapter(pool_connections=size, pool_maxsize=size)
        )
        self._http_pool_sized = True

    def _list_shards(self, export_name: str, table_name: str) -> Tuple[list, int, int]:
        """The Avro shards of one export, sorted by shard number, plus their
        total size and the BigQuery table's row count. Raises if there are
        none, if the numbers have gaps, if they come from more than one
        export, or if the table was modified after the export started."""
        prefix = self._export_folder(export_name)
        blobs = [b for b in self.gcs_client.list_blobs(self.bucket_name, prefix=prefix)
                 if b.name.endswith(".avro")]
        if not blobs:
            raise FileNotFoundError(f"No .avro shard under gs://{self.bucket_name}/{prefix}")

        numbered = []
        for b in blobs:
            m = _SHARD_RE.search(b.name)
            if not m:
                raise RuntimeError(f"Unexpected file name (not a BigQuery shard): {b.name}")
            numbered.append((int(m.group(1)), b))
        numbered.sort(key=lambda x: x[0])
        numbers = [n for n, _ in numbered]
        blobs = [b for _, b in numbered]
        if numbers != list(range(len(numbers))):
            missing = sorted(set(range(max(numbers) + 1)) - set(numbers))
            raise RuntimeError(f"{export_name}: shard numbers have gaps, missing {missing[:10]}")

        # All shards of one extract job are written within minutes; anything
        # before the last big gap in write times is left over from an older export.
        by_time = sorted(blobs, key=lambda b: b.updated)
        gap = timedelta(minutes=self.stale_shard_gap_minutes)
        cut = 0
        for i in range(1, len(by_time)):
            if by_time[i].updated - by_time[i - 1].updated > gap:
                cut = i
        if cut:
            raise RuntimeError(
                f"{export_name}: {cut} of {len(blobs)} shard(s) come from an earlier export "
                f"(written up to {by_time[cut - 1].updated:%Y-%m-%d %H:%M} UTC). Re-run the export "
                f"with clear_export_folder=True."
            )

        export_start = by_time[0].updated
        table = self.bq_client.get_table(self._table_fqn(table_name))
        if table.modified > export_start:
            raise RuntimeError(
                f"{table_name} was modified at {table.modified:%Y-%m-%d %H:%M} UTC, after the export "
                f"started ({export_start:%Y-%m-%d %H:%M} UTC): the shards don't match it. Re-run the export."
            )

        total_bytes = sum(b.size for b in blobs)
        print(f"{export_name}: {len(blobs)} shard(s), {_fmt_size(total_bytes)}, exported "
              f"{export_start:%Y-%m-%d %H:%M} UTC; {table_name} has {table.num_rows:,} rows")
        return blobs, total_bytes, table.num_rows

    def _check_disk(self, avro_bytes: int) -> None:
        """Room for the shards + the Parquet output + DuckDB's sort spill."""
        os.makedirs(self.work_dir, exist_ok=True)
        needed = int(avro_bytes * 3.0)
        free = shutil.disk_usage(self.work_dir).free
        if free < needed:
            raise RuntimeError(f"Not enough local disk in {self.work_dir}: need ~{_fmt_size(needed)}, "
                               f"only {_fmt_size(free)} free.")
        print(f"Disk OK: ~{_fmt_size(needed)} needed, {_fmt_size(free)} free")

    def _download_shards(self, blobs: list, local_dir: str) -> float:
        """Download every shard in parallel. A shard already on disk from an
        interrupted run is reused only if it's the same GCS object version
        (same size and generation). Local files that aren't current shards
        are deleted first, since DuckDB reads every *.avro in the folder."""
        from tqdm.auto import tqdm

        os.makedirs(local_dir, exist_ok=True)
        names = {os.path.basename(b.name) for b in blobs}
        expected = names | {n + _GEN_SUFFIX for n in names}
        for f in os.listdir(local_dir):
            if f not in expected:
                os.remove(os.path.join(local_dir, f))

        def _is_current(local_path, blob):
            gen_path = local_path + _GEN_SUFFIX
            if not (os.path.exists(local_path) and os.path.exists(gen_path)):
                return False
            if os.path.getsize(local_path) != blob.size:
                return False
            with open(gen_path) as fh:
                return fh.read().strip() == str(blob.generation)

        def _one(blob):
            local_path = os.path.join(local_dir, os.path.basename(blob.name))
            gen_path = local_path + _GEN_SUFFIX
            if _is_current(local_path, blob):
                return blob.size, False
            if os.path.exists(gen_path):
                os.remove(gen_path)
            blob.download_to_filename(local_path, timeout=600, if_generation_match=blob.generation)
            with open(gen_path, "w") as fh:  # written last: marks complete downloads only
                fh.write(str(blob.generation))
            return blob.size, True

        t0 = time.time()
        downloaded = reused = 0
        failed = []
        with ThreadPoolExecutor(max_workers=self.download_workers) as pool, \
                tqdm(total=sum(b.size for b in blobs), unit="B", unit_scale=True,
                     unit_divisor=1024, desc="download") as bar:
            futures = {pool.submit(_one, b): b for b in blobs}
            for fut in as_completed(futures):
                try:
                    size, fetched = fut.result()
                    downloaded, reused = (downloaded + size, reused) if fetched else (downloaded, reused + size)
                    bar.update(size)
                except Exception as exc:  # noqa: BLE001 - report all failures at the end
                    failed.append((futures[fut].name, str(exc)[:200]))
        if failed:
            raise RuntimeError(f"{len(failed)} shard(s) failed to download (re-run to resume), "
                               f"e.g. {failed[:3]}")

        elapsed = time.time() - t0
        print(f"Downloaded {_fmt_size(downloaded)} in {elapsed:.0f}s"
              + (f"; reused {_fmt_size(reused)} already on disk" if reused else ""))
        return elapsed

    @staticmethod
    def _load_avro_extension(con) -> None:
        import duckdb
        try:
            con.execute("LOAD avro")
        except duckdb.Error:
            try:
                con.execute("INSTALL avro")
            except duckdb.Error:
                con.execute("INSTALL avro FROM community")  # older DuckDB versions
            con.execute("LOAD avro")

    @staticmethod
    def _run_copy_with_progress(con, sql: str, expected_rows: int) -> Tuple[int, float]:
        """Run the COPY in a worker thread while a tqdm bar follows
        con.query_progress() (rows = progress % x the BigQuery row count,
        exact count at the end). If read_avro reports no progress, the bar
        estimates from _CONVERT_ROWS_PER_SEC_FALLBACK. Stopping the cell
        interrupts the query."""
        import duckdb
        from tqdm.auto import tqdm

        result: Dict[str, Any] = {}
        error: Dict[str, BaseException] = {}

        def _worker():
            try:
                result["rows"] = con.execute(sql).fetchone()[0]  # COPY returns the rows written
            except BaseException as exc:  # re-raised in the calling thread
                error["e"] = exc

        total = max(int(expected_rows), 1)
        worker = threading.Thread(target=_worker, name="duckdb-copy", daemon=True)
        t0 = time.time()
        worker.start()
        real_progress_seen = False
        stage = None
        bar_format = "{l_bar}{bar}| {n_fmt}/{total_fmt} rows [{elapsed}<{remaining}, {rate_fmt}{postfix}]"
        with tqdm(total=total, unit=" rows", unit_scale=True, desc="convert", bar_format=bar_format) as bar:
            bar.set_postfix_str("starting DuckDB / reading Avro headers")
            try:
                while True:
                    worker.join(_PROGRESS_POLL_SECONDS)
                    if not worker.is_alive():
                        break
                    try:
                        pct = con.query_progress()
                    except duckdb.Error:
                        pct = -1
                    elapsed = time.time() - t0
                    if pct >= 0:
                        real_progress_seen = True
                        done = int(total * min(pct, 100.0) / 100.0)
                        new_stage = ("finalizing: writing Parquet" if pct >= 99.0
                                     else "reading Avro / sorting / writing Parquet")
                    elif not real_progress_seen and elapsed > 5:
                        done = int(min(elapsed * _CONVERT_ROWS_PER_SEC_FALLBACK, total * 0.99))
                        new_stage = "rows estimated, still working"
                    else:
                        continue
                    if done > bar.n:
                        bar.update(done - bar.n)
                    if new_stage != stage:
                        stage = new_stage
                        bar.set_postfix_str(stage)
            except KeyboardInterrupt:
                bar.set_postfix_str("interrupted")
                con.interrupt()
                worker.join()
                raise
            worker.join()
            if "e" in error:
                bar.set_postfix_str("failed")
                raise error["e"]
            rows = result["rows"]
            bar.n = rows
            bar.set_postfix_str("done")
            bar.refresh()
        return rows, time.time() - t0

    def _convert(self, local_dir: str, out_path: str, sort_by: List[str], expected_rows: int) -> Tuple[int, float]:
        """read_avro(all shards) ORDER BY sort_by -> one Parquet file.
        DuckDB gets a hard memory limit and spills to work_dir beyond it."""
        import duckdb
        import psutil

        temp_dir = os.path.join(self.work_dir, "duckdb_tmp")
        os.makedirs(temp_dir, exist_ok=True)
        if os.path.exists(out_path):
            os.remove(out_path)
        mem_gb = max(1, int(psutil.virtual_memory().total / 1024**3 * self.duckdb_memory_fraction))
        threads = os.cpu_count() or 1

        con = duckdb.connect()
        try:
            con.execute(f"SET memory_limit = '{mem_gb}GB'")
            con.execute(f"SET threads = {threads}")
            con.execute(f"SET temp_directory = '{temp_dir}'")
            # Keep progress tracking on (query_progress) without DuckDB's own bar.
            con.execute("SET enable_progress_bar = true")
            con.execute("SET enable_progress_bar_print = false")
            con.execute("SET progress_bar_time = 0")
            self._load_avro_extension(con)

            order_by = ", ".join(f'"{c}"' for c in sort_by)
            sql = f"""
                COPY (
                    SELECT * FROM read_avro('{local_dir}/*.avro')
                    ORDER BY {order_by}
                ) TO '{out_path}' (FORMAT PARQUET, COMPRESSION '{self.parquet_compression}')
            """
            rows, elapsed = self._run_copy_with_progress(con, sql, expected_rows)
        finally:
            con.close()
            shutil.rmtree(temp_dir, ignore_errors=True)

        print(f"Converted {rows:,} rows -> {_fmt_size(os.path.getsize(out_path))} "
              f"({self.parquet_compression}, sorted by {', '.join(sort_by)}) in {elapsed:.0f}s "
              f"[DuckDB memory_limit={mem_gb}GB, threads={threads}]")
        return rows, elapsed

    def _upload_file(self, local_path: str, blob_name: str) -> float:
        """Parallel chunked upload (falls back to a single stream). GCS
        writes are atomic: the object is only replaced once the whole
        upload has succeeded."""
        from google.cloud.storage import transfer_manager

        bucket = self.gcs_client.bucket(self.bucket_name)
        blob = bucket.blob(blob_name)
        size = os.path.getsize(local_path)
        t0 = time.time()
        try:
            with _UploadProgress(size, "upload"):
                transfer_manager.upload_chunks_concurrently(
                    local_path, blob,
                    content_type="application/octet-stream",
                    chunk_size=self.upload_chunk_size,
                    max_workers=self.upload_workers,
                    worker_type=transfer_manager.THREAD,
                )
        except Exception as exc:  # noqa: BLE001 - fall back to a plain upload
            print(f"Parallel upload failed ({str(exc)[:150]}); falling back to a single stream...")
            with _UploadProgress(size, "upload (single stream)"):
                blob.upload_from_filename(local_path, content_type="application/octet-stream", timeout=3600)

        uploaded = bucket.get_blob(blob_name)
        if uploaded is None or uploaded.size != size:
            raise RuntimeError(f"Upload check failed for {self._gcs_uri(blob_name)}")
        elapsed = time.time() - t0
        print(f"Uploaded {_fmt_size(size)} to {self._gcs_uri(blob_name)} in {elapsed:.0f}s")
        return elapsed

    def _parquet_one(
        self,
        method_name: str,
        step: str,
        table_name: str,
        export_name: str,
        sort_by: List[str],
        confirm_apply: bool,
    ) -> Dict[str, Any]:
        """Shared body of parquet_src() / parquet_stg(). Never raises."""
        blob_name, dated_name = self._file_names(f"{export_name}_merged", "parquet")
        if not confirm_apply:
            print(f"[DRY RUN] {method_name}(): would merge gs://{self.bucket_name}/"
                  f"{self._export_folder(export_name)}*.avro into one Parquet file sorted by "
                  f"{', '.join(sort_by)} ({self.parquet_compression}) -> {self._gcs_uri(blob_name)}, "
                  f"copied to {self._gcs_uri(dated_name)}. Set confirm_apply=True to execute.")
            return {"gcs_uri": self._gcs_uri(blob_name), "dated_uri": self._gcs_uri(dated_name),
                    "sort_by": sort_by, "compression": self.parquet_compression}

        result = self._new_result(step, self._gcs_uri(blob_name))
        root = os.path.join(self.work_dir, export_name)
        local_avro = os.path.join(root, "avro")
        local_parquet = os.path.join(root, f"{export_name}_merged.parquet")
        t_start = time.time()
        try:
            import pyarrow.parquet as pq

            self._size_http_pool()
            blobs, avro_bytes, bq_rows = self._list_shards(export_name, table_name)
            self._check_disk(avro_bytes)
            success = False
            try:
                self._download_shards(blobs, local_avro)
                rows, _ = self._convert(local_avro, local_parquet, sort_by, bq_rows)
                footer_rows = pq.ParquetFile(local_parquet).metadata.num_rows
                if not (footer_rows == rows == bq_rows):
                    raise RuntimeError(f"Row counts differ: Parquet footer {footer_rows:,}, COPY {rows:,}, "
                                       f"BigQuery {table_name} {bq_rows:,}. Re-run the export.")
                print(f"Row count OK: {rows:,} (Parquet footer = COPY = BigQuery)")
                self._upload_file(local_parquet, blob_name)
                self._copy_blob(blob_name, dated_name)
                print(f"Copied to {self._gcs_uri(dated_name)}")
                success = True
            finally:
                # The Parquet file is always removed; the shards only on
                # success, so a retry doesn't download them again.
                if os.path.exists(local_parquet):
                    os.remove(local_parquet)
                if success:
                    shutil.rmtree(root, ignore_errors=True)
            result.update(job_status="SUCCESS", rows_affected=rows)
            print(f"Done in {time.time() - t_start:.0f}s")
        except Exception as exc:  # noqa: BLE001 - a failed step is a FAILED result
            result["error_message"] = self._format_error(exc)
        return result

    # ==================================================================
    # SRC WORKFLOW — src_long_vw -> exp_src_long_tbl -> Avro -> Parquet
    # ==================================================================

    def validate_src(self) -> None:
        """Table-name checks only: src_long_vw exists (built by
        ViewManager.run()) and the log table exists (created if not)."""
        self._check_base_tables({"Source long view": self._src_view_fqn})

    def build_src_table(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """CREATE OR REPLACE TABLE exp_src_long_tbl AS SELECT * FROM
        src_long_vw — no ORDER BY (BigQuery doesn't use row order), no
        CLUSTER BY / PARTITION BY. The views are evaluated here for the
        first time, so an error inside one src_*_vw surfaces in this step."""
        sql = f"CREATE OR REPLACE TABLE `{self._src_table_fqn}`\nAS\nSELECT * FROM `{self._src_view_fqn}`"
        if not confirm_apply:
            print(f"[DRY RUN] build_src_table(): would (re)build `{self.src_table_name}` "
                  f"from `{self.src_view_name}`. Set confirm_apply=True to execute.")
            return {"sql": sql}
        result = self._run_job(sql, count_table=self.src_table_name)
        result["step"] = STEP_BUILD_SRC_TABLE
        result["object_name"] = self.src_table_name
        return result

    def export_src_to_gcs(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """exp_src_long_tbl -> Avro shards under {src_table_name}/."""
        return self._export_avro("export_src_to_gcs", STEP_EXPORT_SRC_GCS, self.src_table_name,
                                 self.src_table_name, self.src_export_compression, confirm_apply)

    def parquet_src(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """The SRC Avro shards -> {src_table_name}_merged.parquet, sorted by
        SRC_SORT_KEYS, plus the dated copy. Needs export_src_to_gcs()."""
        return self._parquet_one("parquet_src", STEP_PARQUET_SRC_GCS, self.src_table_name,
                                 self.src_table_name, SRC_SORT_KEYS, confirm_apply)

    def run_src(self, confirm_apply: bool = False) -> pd.DataFrame:
        """build_src_table -> export_src_to_gcs -> parquet_src, stopping
        at the first failure. Calls validate_src() first."""
        self.validate_src()
        if not confirm_apply:
            print(f"[DRY RUN] run_src(): would run build_src_table (`{self.src_view_name}` -> "
                  f"`{self.src_table_name}`) -> export_src_to_gcs -> parquet_src. "
                  "Set confirm_apply=True to execute.")
            return pd.DataFrame()
        return self._run_sequence([
            ("build_src_table", self.build_src_table),
            ("export_src_to_gcs", self.export_src_to_gcs),
            ("parquet_src", self.parquet_src),
        ])

    # ==================================================================
    # STG WORKFLOW — stg_long_tbl -> exp_stg_long_tbl -> Avro -> Parquet
    # ==================================================================

    def validate_stg(self) -> None:
        """Table-name checks only: stg_long_tbl exists (built by
        StagePipeline.build_long()) and the log table exists."""
        self._check_base_tables({"Stage long table": self._stg_table_fqn})

    def _warn_if_unchecked(self) -> None:
        """Prints a warning (never blocks) when CheckPipeline's diff table
        is missing or older than stg_long_tbl: this version of the table
        hasn't been compared with the previous export."""
        if not self.stg_check_table_name:
            return
        check_fqn = self._table_fqn(self.stg_check_table_name)
        try:
            check = self.bq_client.get_table(check_fqn)
        except NotFound:
            reason = f"`{self.stg_check_table_name}` doesn't exist"
        else:
            stg = self.bq_client.get_table(self._stg_table_fqn)
            if check.modified >= stg.modified:
                print(f"Check OK: `{self.stg_check_table_name}` ({check.modified:%Y-%m-%d %H:%M} UTC) is newer "
                      f"than `{self.stg_table_name}` ({stg.modified:%Y-%m-%d %H:%M} UTC).")
                return
            reason = (f"`{self.stg_check_table_name}` ({check.modified:%Y-%m-%d %H:%M} UTC) is older than "
                      f"`{self.stg_table_name}` ({stg.modified:%Y-%m-%d %H:%M} UTC)")
        bar = "!" * 70
        print(f"\n{bar}\nWARNING: {reason}: this stg_long_tbl was not checked against the previous "
              f"export (Phase Check Changes). Exporting anyway.\n{bar}")

    def build_stg_table(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """CREATE OR REPLACE TABLE exp_stg_long_tbl CLONE stg_long_tbl — a
        frozen copy with no query cost. The export and the Parquet step
        then read it, so a rebuild of stg_long_tbl meanwhile doesn't
        invalidate the shards; it is also CheckPipeline's baseline."""
        sql = (f"CREATE OR REPLACE TABLE `{self._stg_export_table_fqn}`\n"
               f"CLONE `{self._stg_table_fqn}`")
        if not confirm_apply:
            print(f"[DRY RUN] build_stg_table(): would (re)build `{self.stg_export_name}` "
                  f"from `{self.stg_table_name}`. Set confirm_apply=True to execute.")
            return {"sql": sql}
        result = self._run_job(sql, count_table=self.stg_export_name)
        result["step"] = STEP_BUILD_STG_TABLE
        result["object_name"] = self.stg_export_name
        return result

    def export_stg_to_gcs(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """exp_stg_long_tbl -> Avro shards under {stg_export_name}/. Avro,
        not Parquet, because the table has a JSON column that BigQuery's
        Parquet export doesn't support. Needs build_stg_table()."""
        return self._export_avro("export_stg_to_gcs", STEP_EXPORT_STG_GCS, self.stg_export_name,
                                 self.stg_export_name, self.stg_export_compression, confirm_apply)

    def parquet_stg(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """The STG Avro shards -> {stg_export_name}_merged.parquet, sorted
        by STG_SORT_KEYS, plus the dated copy. Needs export_stg_to_gcs()."""
        return self._parquet_one("parquet_stg", STEP_PARQUET_STG_GCS, self.stg_export_name,
                                 self.stg_export_name, STG_SORT_KEYS, confirm_apply)

    def run_stg(self, confirm_apply: bool = False) -> pd.DataFrame:
        """build_stg_table -> export_stg_to_gcs -> parquet_stg, stopping at
        the first failure. Calls validate_stg() first, then warns if the
        STG check is missing or out of date."""
        self.validate_stg()
        self._warn_if_unchecked()
        if not confirm_apply:
            print(f"[DRY RUN] run_stg(): would run build_stg_table (`{self.stg_table_name}` -> "
                  f"`{self.stg_export_name}`) -> export_stg_to_gcs ('{self._stg_export_uri}') -> "
                  "parquet_stg. Set confirm_apply=True to execute.")
            return pd.DataFrame()
        return self._run_sequence([
            ("build_stg_table", self.build_stg_table),
            ("export_stg_to_gcs", self.export_stg_to_gcs),
            ("parquet_stg", self.parquet_stg),
        ])

    # ==================================================================
    # REF WORKFLOW — small tables -> one CSV / Parquet file each
    # ==================================================================

    def validate_ref(self) -> None:
        """Every table of ref_exports exists in dataset_id; the log table
        exists (created if not)."""
        self._check_base_tables({f"REF table {t}": self._table_fqn(t) for t in self.ref_exports})

    def export_ref_table(self, table_name: str, confirm_apply: bool = False) -> Dict[str, Any]:
        """One REF table -> `{gcs_base_uri}/{table_name}.{csv|parquet}`
        (single file, replaced each run; CSV with a header row), then the
        server-side copy to `{table_name}_YYYYMMDD.{ext}`. Never raises."""
        fmt = self.ref_exports[table_name].upper()
        destination_format, ext = _REF_FORMATS[fmt]
        blob_name, dated_name = self._file_names(table_name, ext)
        uri = self._gcs_uri(blob_name)
        if not confirm_apply:
            print(f"[DRY RUN] export_ref_table({table_name!r}): would extract to {uri} ({fmt}), "
                  f"copied to {self._gcs_uri(dated_name)}. Set confirm_apply=True to execute.")
            return {"table_name": table_name, "gcs_uri": uri, "dated_uri": self._gcs_uri(dated_name)}

        result = self._new_result(STEP_EXPORT_REF_GCS, uri)
        job = None
        try:
            table = self.bq_client.get_table(self._table_fqn(table_name))
            job_config = bigquery.ExtractJobConfig(destination_format=destination_format)
            if fmt == "CSV":
                job_config.print_header = True
            job = self.bq_client.extract_table(table, uri, job_config=job_config, location=table.location)
            job.result()
            self._copy_blob(blob_name, dated_name)
            result.update(job_status="SUCCESS", bq_job_id=job.job_id, rows_affected=table.num_rows)
            print(f"{table_name}: {table.num_rows:,} rows -> {uri} (+ {self._gcs_uri(dated_name)})")
        except (GoogleAPIError, Exception) as exc:  # noqa: BLE001 - broad on purpose
            if job is not None:
                result["bq_job_id"] = job.job_id
            result["error_message"] = self._format_error(exc)
        return result

    def run_ref(self, confirm_apply: bool = False) -> pd.DataFrame:
        """export_ref_table() for every table of ref_exports, stopping at
        the first failure. Calls validate_ref() first."""
        self.validate_ref()
        if not confirm_apply:
            for table_name in self.ref_exports:
                self.export_ref_table(table_name)
            return pd.DataFrame()
        return self._run_sequence([
            (f"export_ref_table({t})", functools.partial(self.export_ref_table, t))
            for t in self.ref_exports
        ])
