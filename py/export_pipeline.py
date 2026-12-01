# -*- coding: utf-8 -*-
"""export_pipeline.py

ExportPipeline — the BigQuery-only workflow that exports two long tables
to GCS:

- SRC: materializes the view `src_long_vw` (UNION ALL of every
  `src_{code}_vw`, built by `ViewManager.run()` in Phase
  Source VW) into `exp_src_long_tbl` and exports it.
- STG: exports `stg_long_tbl` (indicator-filtered, "processed",
  gap-filled), which `StagePipeline.build_long()` builds.

Neither union is defined here: this class only materializes / exports.
It never writes to a `stg_*` object or a `src_*` view, it only reads from
them.

The pipeline is split into two independent workflows, each with its own
`validate_*()` and `run_*()` entry point and its own step methods. Always
a full rebuild (no incremental mode); each `run_*()` runs its steps in
order and stops at the first failure.

SRC workflow — `run_src()`
  1. `build_src_table()`      CREATE OR REPLACE TABLE `exp_src_long_tbl` as a
                              straight `SELECT *` of `src_long_vw` — no
                              ref table, no gap-filling, ordered by
                              afs_m49_code, afs_source_code, afs_year; no
                              CLUSTER BY / PARTITION BY (performance
                              tuning comes later). This is where an error
                              inside one of the src_*_vw first shows up,
                              since a view is only evaluated when read.
  2. `export_src_to_gcs()`    Extract job: `exp_src_long_tbl` -> Avro
                              file(s) under
                              `{gcs_base_uri}/exp_src_long_tbl/exp_src_long_tbl_*.avro`.
                              Compressed by default
                              (`src_export_compression="SNAPPY"`); pass
                              `"DEFLATE"` or `None` to change that.

STG workflow — `run_stg()`
  1. `export_stg_to_gcs()`    Extract job: `stg_long_tbl` -> Avro file(s)
                              under
                              `{gcs_base_uri}/exp_stg_long_tbl/exp_stg_long_tbl_*.avro`.
                              The GCS name (`stg_export_name`) is kept
                              as `exp_stg_long_tbl`, what this export was
                              called when the table was still built
                              here, so downstream readers of the folder
                              don't change. Avro, not Parquet, because
                              the table has a JSON column that Parquet
                              export can't handle. Compressed by default
                              (`stg_export_compression="SNAPPY"`).

Both exports use a BigQuery extract job (`extract_table`) with a
wildcard destination URI, so BigQuery shards the output across as many
files as the table needs — a table under ~1 GB still comes out as a
single shard, a larger one is split automatically, and there's no size
cap to hit either way. Each export gets its own subfolder so its shards
don't mix with the other's. An extract job only overwrites shard
files it re-creates with the same name; if a run produced fewer shards
than a previous one, the surplus old shards would be left behind and get
mixed into anything that reads the folder later. So by default
(`clear_export_folder=True`) every existing object in the export's own
subfolder (`{gcs_base_uri}/{export_name}/`) is deleted right before the
extract job runs. Nothing outside that subfolder is touched.

Environment-free: the dataset, the log table id and the GCS export
location are passed in by the caller. Table ids are always full ids
(`project.dataset.table`), dataset ids are `project.dataset`.
`src_long_vw` / `stg_long_tbl` are read from, and `exp_src_long_tbl` is
written to, `dataset_id`.

Validation only checks table names: SRC needs `src_long_vw`, STG needs
`stg_long_tbl`. The log table is created if it doesn't exist.

Nothing is executed until `confirm_apply=True` is passed explicitly, on
the step methods or `run_src()` / `run_stg()`; without it they return a
preview of the SQL/plan for review.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import pandas as pd
from google.cloud import bigquery, storage
from google.api_core.exceptions import GoogleAPIError, NotFound


# Same cap as StagePipeline — keeps one long BQ error message from
# blowing up a log table row.
MAX_ERROR_MESSAGE_LEN = 2000

STEP_BUILD_SRC_TABLE = "BUILD_SRC_TABLE"
STEP_EXPORT_SRC_GCS = "EXPORT_SRC_GCS"
STEP_EXPORT_STG_GCS = "EXPORT_STG_GCS"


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


class ExportPipeline:
    """The BigQuery-only pipeline that exports two long tables to GCS:
    src (`src_long_vw`, built by ViewManager.run(),
    materialized here into `exp_src_long_tbl`) and stg (`stg_long_tbl`,
    built by StagePipeline.build_long()). Each has its own validate_*() /
    run_*() entry point (see the module docstring).

    This class only reads `src_long_vw` and `stg_long_tbl` — it never
    creates or alters them; it owns only `exp_src_long_tbl` and its own
    log table.

    Usage:
        pipeline = ExportPipeline(
            bq_client=bq_client,
            gcs_client=gcs_client,
            dataset_id="my-project.my_dataset",
            log_table_id="my-project.my_dataset.log_export_tbl",
            gcs_base_uri="gs://my-bucket/exports",
        )
        pipeline.run_src(confirm_apply=True)
        pipeline.run_stg(confirm_apply=True)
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
        src_export_compression: Optional[str] = "SNAPPY",
        stg_export_compression: Optional[str] = "SNAPPY",
        clear_export_folder: bool = True,
    ):
        """
        dataset_id: full dataset id (`project.dataset`) src_long_vw /
            stg_long_tbl are read from and exp_src_long_tbl is written to.
        log_table_id: full table id of this pipeline's log table (created
            if it doesn't exist).
        gcs_base_uri: `gs://bucket[/prefix]` directory the exports go
            under — no wildcard, no filename.
        src_view_name: the view build_src_table() materializes (built by
            ViewManager.run()).
        src_table_name: the SRC output table; also the GCS subfolder and
            file prefix of the SRC export.
        stg_table_name: the table run_stg() exports (built by
            StagePipeline.build_long()).
        stg_export_name: GCS subfolder and file prefix of the STG export.
        """
        self.bq_client = bq_client
        self.gcs_client = gcs_client
        self.dataset_id = _full_id(dataset_id, 2, "dataset_id")
        self.log_table_id = _full_id(log_table_id, 3, "log_table_id")
        _split_gcs_uri(gcs_base_uri)  # validate early
        self.gcs_base_uri = gcs_base_uri.rstrip("/")
        self.src_view_name = src_view_name
        self.src_table_name = src_table_name
        self.stg_table_name = stg_table_name
        self.stg_export_name = stg_export_name
        # Avro compression for both exports. Defaults to "SNAPPY" so
        # exports are compressed unless the caller opts out; the other
        # supported value is "DEFLATE" (smaller but slower), and None
        # falls back to BigQuery's own default (NONE, i.e. uncompressed).
        self.src_export_compression = src_export_compression
        self.stg_export_compression = stg_export_compression
        # Delete the old shards in `{gcs_base_uri}/{export_name}/` before
        # each export, so a run that produces fewer shards than an earlier
        # one can't leave stale shards behind (see module docstring).
        self.clear_export_folder = clear_export_folder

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

    def _export_uri(self, export_name: str, extension: str) -> str:
        """A table too large for a single-file extract needs a
        wildcard URI so BigQuery can shard the output; each export gets
        its own subfolder so its shards don't mix with another
        export's. BigQuery replaces the `*` with a 12-digit shard
        number (`{export_name}_000000000000.{extension}`, ...) — how
        many shards depends on the table's size, not on anything set
        here."""
        return f"{self.gcs_base_uri}/{export_name}/{export_name}_*.{extension}"

    @property
    def _src_export_uri(self) -> str:
        return self._export_uri(self.src_table_name, "avro")

    @property
    def _stg_export_uri(self) -> str:
        return self._export_uri(self.stg_export_name, "avro")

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

    # ------------------------------------------------------------------
    # Log table
    # ------------------------------------------------------------------

    @staticmethod
    def _log_table_schema() -> List[bigquery.SchemaField]:
        return [
            bigquery.SchemaField("run_id", "STRING"),
            # BUILD_SRC_TABLE / EXPORT_SRC_GCS / EXPORT_STG_GCS (older rows
            # may also hold BUILD_SRC_VIEW, BUILD_REF_TABLE, BUILD_STG_VIEW,
            # BUILD_STG_TABLE, from before those steps moved to ViewManager /
            # StagePipeline)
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

    # ------------------------------------------------------------------
    # Validation helper (table names only)
    # ------------------------------------------------------------------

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

    # ------------------------------------------------------------------
    # Shared job runner
    # ------------------------------------------------------------------

    def _run_job(self, sql: str, count_table: Optional[str] = None) -> Dict[str, Any]:
        """Runs one BQ job. Never raises — failures are captured and
        returned so the caller (_run_sequence) can decide whether to stop.
        If count_table is given and the job succeeds, rows_affected is
        filled in from that table's current num_rows (CREATE TABLE AS
        SELECT is DDL, so num_dml_affected_rows isn't populated).
        """
        result: Dict[str, Any] = {
            "job_status": "FAILED",
            "error_message": None,
            "bq_job_id": None,
            "rows_affected": None,
        }
        job = None
        try:
            job = self.bq_client.query(sql)
            job.result()  # blocks until done; raises on job error
            result["bq_job_id"] = job.job_id
            result["job_status"] = "SUCCESS"
            if count_table:
                table = self.bq_client.get_table(self._table_fqn(count_table))
                result["rows_affected"] = table.num_rows
        except (GoogleAPIError, Exception) as exc:  # noqa: BLE001 - broad on purpose, see StagePipeline
            if job is not None:
                result["bq_job_id"] = job.job_id
            result["error_message"] = self._format_error(exc)
        return result

    def _export_folder(self, export_name: str) -> Tuple[str, str]:
        """(bucket_name, prefix) of one export's subfolder,
        i.e. `{gcs_base_uri}/{export_name}/` split into its parts."""
        bucket_name, prefix = _split_gcs_uri(self.gcs_base_uri)
        return bucket_name, f"{prefix}{export_name}/"

    def _clear_export_folder(self, export_name: str) -> int:
        """Deletes every object under `{gcs_base_uri}/{export_name}/`
        (only that export's own subfolder) and returns how many were
        deleted. Called right before the extract job when
        clear_export_folder=True."""
        bucket_name, prefix = self._export_folder(export_name)
        blobs = list(self.gcs_client.list_blobs(bucket_name, prefix=prefix))
        if blobs:
            self.gcs_client.bucket(bucket_name).delete_blobs(blobs)
        print(f"Cleared {len(blobs)} old object(s) from gs://{bucket_name}/{prefix}")
        return len(blobs)

    def _run_extract_job(
        self,
        table_name: str,
        export_name: str,
        uri: str,
        destination_format: str,
        compression: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Runs one BigQuery extract job (table -> the shard(s) at the
        wildcard `uri`). Same never-raises contract as _run_job():
        failures are captured in the returned dict. When
        clear_export_folder=True, the export's subfolder is
        emptied first (an extract job only overwrites shard files it
        re-creates with the same name, so fewer shards than last time
        would otherwise leave stale ones behind); a failure while
        clearing fails the step before anything is exported.
        `compression=None` leaves the option unset, i.e.
        BigQuery's default (NONE). rows_affected is the table's
        num_rows, since the extract can't change the row count.
        """
        result: Dict[str, Any] = {
            "job_status": "FAILED",
            "error_message": None,
            "bq_job_id": None,
            "rows_affected": None,
        }
        job = None
        try:
            table = self.bq_client.get_table(self._table_fqn(table_name))
            if self.clear_export_folder:
                self._clear_export_folder(export_name)
            job_config = bigquery.ExtractJobConfig(destination_format=destination_format)
            if compression:
                job_config.compression = compression
            job = self.bq_client.extract_table(
                table, uri, job_config=job_config, location=table.location
            )
            job.result()  # blocks until done; raises on job error
            result["bq_job_id"] = job.job_id
            result["job_status"] = "SUCCESS"
            result["rows_affected"] = table.num_rows
        except (GoogleAPIError, Exception) as exc:  # noqa: BLE001 - broad on purpose, see _run_job
            if job is not None:
                result["bq_job_id"] = job.job_id
            result["error_message"] = self._format_error(exc)
        return result

    def _export_one_table(
        self,
        method_name: str,
        step: str,
        table_name: str,
        export_name: str,
        uri: str,
        destination_format: str,
        compression: Optional[str],
        confirm_apply: bool,
    ) -> Dict[str, Any]:
        """Shared body of export_src_to_gcs() / export_stg_to_gcs()."""
        if not confirm_apply:
            print(
                f"[DRY RUN] {method_name}(): would extract `{table_name}` to '{uri}' "
                f"(sharded {destination_format} files, compression="
                f"{compression or 'BigQuery default (NONE)'}; "
                + (
                    f"every existing object in gs://{'/'.join(self._export_folder(export_name))} "
                    f"is deleted first"
                    if self.clear_export_folder
                    else "existing shards with the same name are overwritten, but extra old "
                         "shards are NOT deleted (clear_export_folder=False)"
                )
                + "). Set confirm_apply=True to execute."
            )
            return {
                "table_name": table_name,
                "gcs_uri": uri,
                "format": destination_format,
                "compression": compression,
                "clear_export_folder": self.clear_export_folder,
            }

        result = self._run_extract_job(table_name, export_name, uri, destination_format, compression)
        result["step"] = step
        result["object_name"] = uri
        return result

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
    # Logging
    # ------------------------------------------------------------------

    def _write_log(self, run_id: str, results: List[Dict[str, Any]]) -> None:
        """One log row per step, success or failure — a full execution
        history, not just an error log."""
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

    # ==================================================================
    # SRC WORKFLOW — src_long_vw -> exp_src_long_tbl -> Avro on GCS
    # ==================================================================

    def validate_src(self) -> None:
        """Table-name checks only: src_long_vw exists (built by
        ViewManager.run()) and the log table exists (created
        if not)."""
        self._check_base_tables({"Source long view": self._src_view_fqn})

    def _build_src_table_query(self) -> str:
        return (
            f"SELECT * FROM `{self._src_view_fqn}`\n"
            "ORDER BY afs_m49_code, afs_source_code, afs_year"
        )

    def build_src_table(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """CREATE OR REPLACE TABLE exp_src_long_tbl (no CLUSTER BY /
        PARTITION BY for now): a straight materialization of src_long_vw
        — no ref table, no join, no gap-filling — so it holds what's
        physically present across every src_vw in it (from start_year
        onward, the lower bound src_long_vw applies). Always a full
        rebuild. The views are evaluated here for the first time, so an
        error inside one src_*_vw surfaces in this step.
        """
        final_query = self._build_src_table_query()

        if not confirm_apply:
            print(
                f"[DRY RUN] build_src_table(): would (re)build `{self.src_table_name}` "
                f"from `{self.src_view_name}`. Set confirm_apply=True to execute."
            )
            return {"sql": final_query}

        sql = f"CREATE OR REPLACE TABLE `{self._src_table_fqn}`\nAS\n{final_query}"
        result = self._run_job(sql, count_table=self.src_table_name)
        result["step"] = STEP_BUILD_SRC_TABLE
        result["object_name"] = self.src_table_name
        return result

    def export_src_to_gcs(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Exports exp_src_long_tbl as Avro file(s) under
        `{gcs_base_uri}/{src_table_name}/{src_table_name}_*.avro`.
        Requires build_src_table() to have been run.

        Uses an extract job. The `*` lets BigQuery shard the output
        across as many files as the table needs instead of capping it
        at 1 GB in a single file; a small table still comes out as one
        shard. The export's subfolder is emptied first (see
        clear_export_folder), so the folder only ever holds the shards
        of the latest export. Compressed by default (src_export_compression=
        "SNAPPY"); pass "DEFLATE" for smaller-but-slower, or None for
        BigQuery's uncompressed default. Avro logical types are left at
        BigQuery's default (off), so e.g. TIMESTAMP columns are written
        as raw long values.
        """
        return self._export_one_table(
            "export_src_to_gcs", STEP_EXPORT_SRC_GCS,
            self.src_table_name, self.src_table_name, self._src_export_uri,
            bigquery.DestinationFormat.AVRO, self.src_export_compression,
            confirm_apply,
        )

    def run_src(self, confirm_apply: bool = False) -> pd.DataFrame:
        """build_src_table -> export_src_to_gcs, stopping at the first
        failure. Calls validate_src() first. Nothing is executed until
        confirm_apply=True; by default this only validates and prints the
        plan."""
        self.validate_src()

        if not confirm_apply:
            print(
                f"[DRY RUN] run_src(): would run build_src_table (`{self.src_view_name}` -> "
                f"`{self.src_table_name}`) -> export_src_to_gcs() -> '{self._src_export_uri}'. "
                "Set confirm_apply=True to execute."
            )
            return pd.DataFrame()

        return self._run_sequence([
            ("build_src_table", self.build_src_table),
            ("export_src_to_gcs", self.export_src_to_gcs),
        ])

    # ==================================================================
    # STG WORKFLOW — stg_long_tbl (built by StagePipeline) -> Avro on GCS
    # ==================================================================

    def validate_stg(self) -> None:
        """Table-name checks only: stg_long_tbl exists (built by
        StagePipeline.build_long()) and the log table exists (created if
        not)."""
        self._check_base_tables({"Stage long table": self._stg_table_fqn})

    def export_stg_to_gcs(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Exports stg_long_tbl as Avro file(s) under
        `{gcs_base_uri}/{stg_export_name}/{stg_export_name}_*.avro`
        (`exp_stg_long_tbl/exp_stg_long_tbl_*.avro` by default).
        Requires StagePipeline.build_long() to have been run.

        Same sharding/overwrite behaviour as export_src_to_gcs() — see
        its docstring. Avro (not Parquet) because stg_long_tbl has a
        JSON column and Parquet export doesn't support the JSON type
        ("Type JSON is not currently supported for parquet exports"),
        whereas Avro maps it to a string. Compressed by default
        (stg_export_compression="SNAPPY"); pass "DEFLATE" or None like
        src_export_compression.
        """
        return self._export_one_table(
            "export_stg_to_gcs", STEP_EXPORT_STG_GCS,
            self.stg_table_name, self.stg_export_name, self._stg_export_uri,
            bigquery.DestinationFormat.AVRO, self.stg_export_compression,
            confirm_apply,
        )

    def run_stg(self, confirm_apply: bool = False) -> pd.DataFrame:
        """validate_stg() -> export_stg_to_gcs, logged like run_src().
        Nothing is executed until confirm_apply=True; by default this
        only validates and prints the plan."""
        self.validate_stg()

        if not confirm_apply:
            print(
                f"[DRY RUN] run_stg(): would run export_stg_to_gcs(): `{self.stg_table_name}` -> "
                f"'{self._stg_export_uri}'. Set confirm_apply=True to execute."
            )
            return pd.DataFrame()

        return self._run_sequence([
            ("export_stg_to_gcs", self.export_stg_to_gcs),
        ])
