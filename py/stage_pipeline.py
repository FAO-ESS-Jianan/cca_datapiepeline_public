# -*- coding: utf-8 -*-
"""stage_pipeline.py

StagePipeline — the BigQuery-only workflow that builds/refreshes
staging tables (`stg_*`) from the stage configuration table
(`cfg_stage_tbl`).

This module only reads/writes BigQuery. It has no knowledge of the
Google Sheet side of the config lifecycle (`cfg_stage_gstbl`,
`ConfigSheetSyncer`) — that sync is handled entirely by
`ConfigSheetSyncer`. This class only *consumes* `cfg_stage_tbl` once it
has already been synced; it never creates or modifies that table's
structure.

Environment-free: the dataset and the config / log / scope table ids are
passed in by the caller. Table ids are always full ids
(`project.dataset.table`), dataset ids are `project.dataset`.
`src_{afs_source_code}_vw` is read from, and `stg_{afs_source_code}_tbl`
plus the build_long() objects are written to, `dataset_id`.

Status lifecycle reminder (for context — only the DRAFT -> REVIEW step
below is actually performed by this class, and only by update()):

    DRAFT --(this class, update())--> REVIEW --(human review in Sheet,
    then ConfigSheetSyncer.push())--> ACTIVE --(manual)--> INACTIVE
    --(manual)--> DELETED

Three entry points:

- `update()`      — status DRAFT only. Writes each DRAFT afs_uid's data
                     into its `stg_tbl` (CREATE if the table doesn't
                     exist yet; otherwise DELETE that afs_uid's old rows
                     + INSERT in one transaction, so re-running is safe).
                     On success, promotes the affected DRAFT rows to
                     REVIEW. Meant for the stage notebook (adding and
                     checking new sub_indicators), not the main run.

- `reconstruct()` — status ACTIVE / REVIEW only. Rebuilds the `stg_tbl`
                     of the given sources (or all of them) from scratch
                     (CREATE OR REPLACE). DRAFT and INACTIVE rows are not
                     included, so their data drops out of the rebuilt
                     table. Never changes any status.

- `build_long()`  — status ACTIVE / REVIEW only, always every source.
                     Combines every `stg_{code}_tbl` into one gap-filled
                     long table, in four steps (stops at the first
                     failure):
                       1. VIEW  stg_ref_m49_uid_year_vw  scope area x afs_uid x year grid
                       2. VIEW  stg_union_vw             UNION ALL of every stg_{code}_tbl
                       3. VIEW  stg_long_vw              grid LEFT JOIN union, + unmatched
                                                         rows, + indicator taxonomy
                       4. TABLE stg_long_tbl             stg_long_vw materialized
                     All the logic lives in the views; only step 4 reads
                     data. Never changes any status. Run it after a
                     reconstruct() in which every group succeeded.

DRAFT -> REVIEW, in update(), is the only status transition this class
ever performs.

Execution granularity of update() / reconstruct() is one BigQuery job
per (stg_view, stg_tbl) group.
`stg_view`/`stg_tbl` are not stored columns — they're derived from each
row's `afs_source_code` as `src_{afs_source_code}_vw` /
`stg_{afs_source_code}_tbl`, so a source view feeds exactly one `stg_tbl`
and doesn't affect any other group. (The key/column is still called
`stg_view` in the plan and log table for backward compatibility, but the
view it points to is the `src_*_vw` view.)

Each cfg row is one sub_indicator: `afs_uid` identifies the
sub_indicator, and every row written into a `stg_tbl` carries `afs_uid`
(taken from the cfg row). This is effectively "one job per
source". Groups never share a stg_tbl, so their jobs run in parallel (up
to `max_concurrency` at a time): a failure in one group never blocks or
rolls back another, and
every group's outcome (success or failure) is logged independently to
the log table, tagged with the list of `afs_uid` it covered so you can
trace any row back to the run that touched it.

All checks happen once, in `validate()`, which runs automatically when
the class is instantiated: every cfg row except INACTIVE / DELETED is
loaded and checked together (valid status, non-blank afs_uid /
afs_source_code / filter_string, unique afs_uid, existing src_*_vw, no
reserved afs_source_code). Invalid rows are printed and skipped;
`update()` / `reconstruct()` / `build_long()` only use the rows that
passed and never re-validate. Call `validate()` again (or create a new
instance) after re-syncing the config.

Nothing is executed until `confirm_apply=True` is passed explicitly;
calling `update()` / `reconstruct()` / `build_long()` without it returns
a preview DataFrame of what *would* run, for review before committing.
"""

from __future__ import annotations

import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Literal, Optional, Union

import pandas as pd
from google.cloud import bigquery
from google.api_core.exceptions import GoogleAPIError, NotFound


WriteMode = Literal["delete_insert", "create", "create_or_replace"]

REQUIRED_CFG_COLUMNS = {
    "afs_uid", "afs_source_code", "filter_string", "status",
}

# cfg rows with these statuses are never loaded, so they're left out of
# every check (an INACTIVE row can't make a live row look like a duplicate).
IGNORED_STATUSES = ["INACTIVE", "DELETED"]

# Every loaded row must have one of these statuses to pass validation.
# update() runs the DRAFT subset; reconstruct() / build_long() run
# RECONSTRUCT_STATUSES.
RUNNABLE_STATUSES = ["DRAFT", "REVIEW", "ACTIVE"]

# What reconstruct() and build_long() read. Neither changes any status.
RECONSTRUCT_STATUSES = ["ACTIVE", "REVIEW"]

# build_long() objects, all in dataset_id.
REF_VIEW_NAME = "stg_ref_m49_uid_year_vw"
UNION_VIEW_NAME = "stg_union_vw"
LONG_VIEW_NAME = "stg_long_vw"
LONG_TABLE_NAME = "stg_long_tbl"
LONG_OBJECT_NAMES = {REF_VIEW_NAME, UNION_VIEW_NAME, LONG_VIEW_NAME, LONG_TABLE_NAME}

# First afs_year of the ref grid and of stg_union_vw.
DEFAULT_START_YEAR = 2010

# Indicator taxonomy joined from cfg_stage_tbl onto stg_long_vw by afs_uid.
TAXONOMY_COLUMNS = [
    "afs_id",
    "afs_outcome_code", "afs_outcome_name",
    "afs_theme_code", "afs_theme_name",
    "afs_subtheme_code", "afs_subtheme_name",
    "afs_indicator_code", "afs_indicator_name",
    "afs_subindicator_code", "afs_subindicator_name",
]

# log table `run_type` / `step` values.
RUN_TYPE_BUILD_LONG = "BUILD_LONG"
STEP_BUILD_STG_TBL = "BUILD_STG_TBL"          # every update() / reconstruct() group
STEP_BUILD_REF_VW = "BUILD_REF_VW"
STEP_BUILD_UNION_VW = "BUILD_UNION_VW"
STEP_BUILD_LONG_VW = "BUILD_LONG_VW"
STEP_MATERIALIZE_LONG = "MATERIALIZE_LONG"

# Optional cfg column (not in REQUIRED_CFG_COLUMNS — the cfg table's
# structure is owned by ConfigSheetSyncer, and a missing column
# just means "no pre_process anywhere"). When non-blank it holds a full,
# standalone SQL query that reads from a table called `input` (the
# filter_string-filtered rows of the source view, with afs_uid prepended).
PRE_PROCESS_COLUMN = "pre_process"

# Cap stored error text so one long BigQuery error message can't blow up
# a log table row. Long enough to keep the useful part of the message;
# anything past this is truncated with a marker rather than dropped.
MAX_ERROR_MESSAGE_LEN = 2000

# Groups write to different stg_tbl and don't depend on each other, so
# update() / reconstruct() run several BigQuery jobs at once. This caps how
# many are in flight (override per call with max_concurrency=; 1 runs them
# one after another). Jobs beyond BigQuery's own concurrency limit would be
# queued by BigQuery anyway; the cap just keeps one run from crowding out
# other queries in the project.
DEFAULT_MAX_CONCURRENCY = 10

# How often running jobs are polled (job.done() — a free jobs.get call).
POLL_INTERVAL_SECONDS = 2


def _full_id(value: str, n_parts: int, label: str) -> str:
    """Strip backticks/whitespace and check that `value` is a full id:
    `project.dataset` (n_parts=2) or `project.dataset.table` (n_parts=3)."""
    value = (value or "").strip().strip("`")
    if len(value.split(".")) < n_parts:
        shape = "project.dataset" if n_parts == 2 else "project.dataset.table"
        raise ValueError(f"{label} must be a full id ({shape}), got {value!r}")
    return value


class StagePipeline:
    """The BigQuery-only pipeline that builds and refreshes stg_* tables
    from cfg_stage_tbl.

    This class only talks to BigQuery — no Sheets access, no knowledge of
    cfg_stage_gstbl. It owns and can create its own log table, but it
    never creates or alters cfg_stage_tbl — that table is owned by
    ConfigSheetSyncer.

    Instantiating the class runs validate() once: cfg_stage_tbl is read
    and checked up front, and only the rows that pass are kept for
    update() / reconstruct() / build_long().

    Usage:
        pipeline = StagePipeline(
            bq_client=bq_client,
            dataset_id="my-project.my_dataset",
            cfg_table_id="my-project.my_dataset.cfg_stage_tbl",
            log_table_id="my-project.my_dataset.log_stage_tbl",
            scope_table_id="my-project.my_dataset.dim_ref_scope_m49_tbl",
        )
        pipeline.reconstruct(["faostat_qcl", "wb_wdi"])           # preview
        results = pipeline.reconstruct(None, confirm_apply=True)  # rebuild all
        if (results["job_status"] == "SUCCESS").all():
            pipeline.build_long(confirm_apply=True)
    """

    def __init__(
        self,
        bq_client: bigquery.Client,
        dataset_id: str,
        cfg_table_id: str,
        log_table_id: str,
        scope_table_id: Optional[str] = None,
        start_year: int = DEFAULT_START_YEAR,
    ):
        """
        dataset_id: full dataset id (`project.dataset`) the src_*_vw views
            are read from and the stg_*_tbl tables / build_long() objects
            are written to.
        cfg_table_id: full table id of the stage config table (must exist).
        log_table_id: full table id of this pipeline's log table (created
            by validate() if it doesn't exist).
        scope_table_id: full table id of the m49 scope table
            (`dim_ref_scope_m49_tbl`). Only build_long() needs it, so it
            can be left out when only update() / reconstruct() are used.
        start_year: first afs_year of the ref grid and of stg_union_vw.
        """
        self.bq_client = bq_client
        self.dataset_id = _full_id(dataset_id, 2, "dataset_id")
        self.cfg_table_id = _full_id(cfg_table_id, 3, "cfg_table_id")
        self.log_table_id = _full_id(log_table_id, 3, "log_table_id")
        self.scope_table_id = _full_id(scope_table_id, 3, "scope_table_id") if scope_table_id else None
        self.start_year = int(start_year)
        self._view_columns_cache: Dict[str, List[str]] = {}
        self._cfg: pd.DataFrame = pd.DataFrame()
        self.validate()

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

    @staticmethod
    def _new_run_id() -> str:
        """Timestamp-based run id, e.g. '20260914-153045'. Sortable and
        human-readable, so two runs from the same manual session are
        easy to spot side by side in the log table."""
        return datetime.now().strftime("%Y%m%d-%H%M%S")

    @staticmethod
    def _now_iso() -> str:
        return datetime.now(timezone.utc).isoformat()

    @staticmethod
    def _format_error(exc: Exception) -> str:
        """Concise, storage-friendly error text: str(exc) truncated to
        MAX_ERROR_MESSAGE_LEN. We deliberately don't store a full
        traceback here — the BQ job_id in the same log row is enough to
        go pull full job details from the BigQuery console/API if
        needed, and keeping the log table lean matters more than having
        the traceback duplicated in two places."""
        msg = str(exc)
        if len(msg) > MAX_ERROR_MESSAGE_LEN:
            msg = msg[:MAX_ERROR_MESSAGE_LEN] + " …[truncated]"
        return msg

    def _existing_tables(self) -> set:
        """Short names of every table / view in dataset_id."""
        return {t.table_id for t in self.bq_client.list_tables(self.dataset_id)}

    def _view_columns(self, view_name: str) -> List[str]:
        """Column names of a src_*_vw view, in schema order. Cached per
        view so a plan with many pre_process rows on the same source
        only fetches the schema once."""
        if view_name not in self._view_columns_cache:
            table = self.bq_client.get_table(self._table_fqn(view_name))
            self._view_columns_cache[view_name] = [f.name for f in table.schema]
        return self._view_columns_cache[view_name]

    def _dry_run_error(self, sql: str) -> Optional[str]:
        """BigQuery dry run (no cost, nothing written). Returns None if
        the SQL is valid, otherwise the formatted error text."""
        try:
            self.bq_client.query(
                sql, job_config=bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
            )
            return None
        except Exception as exc:  # noqa: BLE001 - any failure means "not valid"
            return self._format_error(exc)

    # ------------------------------------------------------------------
    # Validation — runs once at instantiation: confirms the cfg table
    # exists, creates the log table if needed, loads and checks cfg rows
    # ------------------------------------------------------------------

    @staticmethod
    def _log_table_schema() -> List[bigquery.SchemaField]:
        """One row per update() / reconstruct() group, and one per
        build_long() step that ran.

        For build_long() rows, `stg_view` holds the step's input when it
        is a single object (the scope table for BUILD_REF_VW, stg_long_vw
        for MATERIALIZE_LONG; NULL otherwise) and `stg_tbl` the object the
        step built. The column names are kept for compatibility with
        existing log tables.

        New columns must be NULLABLE and go at the end: _ensure_log_columns
        appends them to an existing log table.
        """
        return [
            bigquery.SchemaField("run_id", "STRING"),
            bigquery.SchemaField("run_type", "STRING"),        # 'UPDATE' / 'RECONSTRUCT' / 'BUILD_LONG'
            bigquery.SchemaField("stg_view", "STRING"),        # input object
            bigquery.SchemaField("stg_tbl", "STRING"),         # output object
            bigquery.SchemaField("afs_uid_list", "STRING", mode="REPEATED"),
            bigquery.SchemaField("job_status", "STRING"),      # 'SUCCESS' / 'FAILED'
            bigquery.SchemaField("error_message", "STRING"),
            bigquery.SchemaField("bq_job_id", "STRING"),
            bigquery.SchemaField("rows_affected", "INTEGER"),
            bigquery.SchemaField("created_at", "TIMESTAMP"),
            # 'BUILD_STG_TBL' for update() / reconstruct() groups; the
            # build_long() step otherwise. NULL on rows logged before this
            # column existed (all of them update() / reconstruct() groups).
            bigquery.SchemaField("step", "STRING"),
        ]

    def _create_log_table(self) -> None:
        table = bigquery.Table(self.log_table_id, schema=self._log_table_schema())
        self.bq_client.create_table(table)
        print(f"Created log table `{self.log_table_id}`.")

    def _ensure_log_columns(self) -> None:
        """Append the columns of _log_table_schema() that an existing log
        table doesn't have yet (e.g. `step`). Existing rows get NULL.

        BigQuery may take a few minutes to accept streaming inserts into a
        column that was just added; if the first _write_log() right after
        this fails, it prints a warning (the run itself is unaffected)."""
        table = self.bq_client.get_table(self.log_table_id)
        existing = {f.name for f in table.schema}
        missing = [f for f in self._log_table_schema() if f.name not in existing]
        if not missing:
            return
        table.schema = list(table.schema) + missing
        self.bq_client.update_table(table, ["schema"])
        print(f"Added column(s) {[f.name for f in missing]} to log table `{self.log_table_id}`.")

    def validate(self) -> None:
        """All pre-flight checks, in one place. __init__ calls this
        automatically; call it again yourself only after cfg_stage_tbl
        has been re-synced (e.g. after editing the config Sheet), to
        reload and re-check it. update() / reconstruct() / build_long()
        never call it.

        1. cfg_stage_tbl must exist. This class never creates it — that
           table is owned by ConfigSheetSyncer, and a missing cfg table
           means something upstream hasn't run yet, so this raises rather
           than silently continuing.
        2. The log table is created with the schema above if it doesn't
           exist yet; an existing one gets any missing columns appended.
        3. All cfg rows except INACTIVE / DELETED are loaded and checked
           together (see _drop_invalid_rows), so uniqueness holds across
           DRAFT, REVIEW and ACTIVE at once. Invalid rows are printed and
           skipped; the rest are cached, and every cached row is runnable.
        """
        if not self._table_exists(self.cfg_table_id):
            raise RuntimeError(
                f"Config table '{self.cfg_table_id}' not found. This table is expected to "
                f"already exist (owned by ConfigSheetSyncer) — StagePipeline does not create it."
            )
        print(f"Config table '{self.cfg_table_id}' found.")

        if not self._table_exists(self.log_table_id):
            print(f"Log table '{self.log_table_id}' not found — creating it.")
            self._create_log_table()
        else:
            print(f"Log table '{self.log_table_id}' found.")
            self._ensure_log_columns()

        existing = self._existing_tables()

        df_cfg = self._load_cfg()
        n_loaded = len(df_cfg)
        self._cfg = self._drop_invalid_rows(df_cfg, existing) if n_loaded else df_cfg

        by_status = self._cfg["status"].value_counts().to_dict() if not self._cfg.empty else {}
        counts = ", ".join(f"{s}: {by_status.get(s, 0)}" for s in RUNNABLE_STATUSES)
        print(f"Validated cfg: {len(self._cfg)} runnable row(s) ({counts}), "
              f"{n_loaded - len(self._cfg)} skipped.")

    # ------------------------------------------------------------------
    # Step 1 — load cfg_stage_tbl (called by validate() only)
    # ------------------------------------------------------------------

    def _load_cfg(self) -> pd.DataFrame:
        """Read every cfg_stage_tbl row except INACTIVE / DELETED.
        A NULL status is loaded too, so _drop_invalid_rows can report it
        instead of it disappearing silently. filter_string is expected to
        already be a valid SQL WHERE-clause fragment (e.g.
        "col = 'a' AND other > 5"), so it's used as-is when building the
        WHERE clause — no parsing here. Blank/NULL filter_string rows are
        loaded but then skipped by _drop_invalid_rows.
        """
        query = f"""
        SELECT *
        FROM `{self.cfg_table_id}`
        WHERE status IS NULL OR status NOT IN UNNEST(@ignored_statuses)
        """
        job_config = bigquery.QueryJobConfig(query_parameters=[
            bigquery.ArrayQueryParameter("ignored_statuses", "STRING", IGNORED_STATUSES)
        ])
        df_cfg = self.bq_client.query(query, job_config=job_config).to_dataframe()

        missing = REQUIRED_CFG_COLUMNS - set(df_cfg.columns)
        if missing:
            raise ValueError(f"{self.cfg_table_id} is missing required columns: {missing}")

        return df_cfg

    @staticmethod
    def _normalize_codes(afs_source_codes: Union[None, str, Iterable[str]]) -> Optional[List[str]]:
        """None -> None (every source); a single code or a list -> a
        de-duplicated list, in order."""
        if afs_source_codes is None:
            return None
        if isinstance(afs_source_codes, str):
            return [afs_source_codes]
        return list(dict.fromkeys(afs_source_codes))

    def _runnable_cfg(self, statuses: List[str], afs_source_codes: Optional[List[str]] = None) -> pd.DataFrame:
        """Slice of the rows validate() cached, by status (and optionally
        by afs_source_code). No BigQuery read, no re-validation."""
        if self._cfg.empty:
            return self._cfg
        mask = self._cfg["status"].isin(statuses)
        if afs_source_codes is not None:
            mask &= self._cfg["afs_source_code"].isin(afs_source_codes)
        return self._cfg.loc[mask].reset_index(drop=True)

    @staticmethod
    def _is_blank(val: Any) -> bool:
        """True for None / NaN / NA / empty or whitespace-only strings."""
        if val is None:
            return True
        try:
            if pd.isna(val):
                return True
        except (TypeError, ValueError):
            pass
        return isinstance(val, str) and not val.strip()

    def _drop_invalid_rows(self, df_cfg: pd.DataFrame, existing_tables: set) -> pd.DataFrame:
        """Skip cfg rows that can't be processed safely. All checks run
        here, up front (from validate()), so a bad row is dropped on its
        own instead of raising mid-plan and blocking every group:

        - status not DRAFT / REVIEW / ACTIVE (incl. NULL): no entry point
          would ever run it.
        - blank afs_uid: the uid is what's written into the stg_tbl and
          what DRAFT -> REVIEW write-back matches on, so a blank one can't
          be traced or promoted (and NaN uids break sorting/grouping).
        - blank afs_source_code: no src_*_vw / stg_*_tbl can be derived.
        - blank filter_string: with no WHERE clause the sub_indicator
          would pull every row of its src_*_vw into the stg_tbl (a whole
          source copied under one afs_uid). A row that really wants every
          row must say so explicitly, e.g. filter_string = "TRUE".
        - duplicate afs_uid: each afs_uid must be exactly one cfg row
          (one sub_indicator, one filter_string / pre_process), across all
          loaded statuses. Every row of a duplicated afs_uid is skipped,
          since there's no safe way to pick one.
        - missing src_*_vw: the source view for afs_source_code doesn't
          exist in the dataset.
        - reserved afs_source_code: its stg_{code}_tbl would have the same
          name as a build_long() object (e.g. code "long" -> stg_long_tbl).

        Skipped rows are printed so they can be fixed and re-synced; they
        are never modified here (a skipped DRAFT row stays DRAFT and will
        be picked up once it's fixed).
        """
        bad_status = ~df_cfg["status"].isin(RUNNABLE_STATUSES)
        no_uid = df_cfg["afs_uid"].map(self._is_blank)
        no_src = df_cfg["afs_source_code"].map(self._is_blank)
        no_filter = df_cfg["filter_string"].map(self._is_blank)
        dup_uid = df_cfg["afs_uid"].duplicated(keep=False) & ~no_uid
        no_view = ~no_src & ~df_cfg["afs_source_code"].map(
            lambda code: self._stg_view_name(code) in existing_tables
        )
        reserved = ~no_src & df_cfg["afs_source_code"].map(
            lambda code: self._stg_tbl_name(code) in LONG_OBJECT_NAMES
        )

        checks = [
            (f"status not in ({', '.join(RUNNABLE_STATUSES)})", bad_status),
            ("blank afs_uid", no_uid),
            ("blank afs_source_code", no_src),
            ("blank filter_string", no_filter),
            ("duplicate afs_uid", dup_uid),
            ("missing src_{afs_source_code}_vw", no_view),
            (f"reserved afs_source_code (stg_{{code}}_tbl would collide with {sorted(LONG_OBJECT_NAMES)})",
             reserved),
        ]
        show_cols = ["afs_uid", "afs_source_code", "status", "filter_string"]
        for reason, mask in checks:
            if mask.any():
                print(f"WARNING: skipping {int(mask.sum())} cfg row(s) with {reason}. "
                      f"Fix them and re-sync to include them:")
                print(df_cfg.loc[mask, show_cols].to_string())

        skip = bad_status | no_uid | no_src | no_filter | dup_uid | no_view | reserved
        return df_cfg.loc[~skip].reset_index(drop=True)

    # ------------------------------------------------------------------
    # Step 2 — build the SQL plan (pure, no BQ writes)
    # ------------------------------------------------------------------

    @staticmethod
    def _format_value(val: Any) -> str:
        """Formats a scalar Python value into a valid SQL string literal
        or primitive. Used for values this class constructs itself (e.g.
        afs_uid), not for filter_string, which is already a ready-to-use
        SQL fragment supplied by the config.

        Escaping follows GoogleSQL (BigQuery) string-literal rules: quotes
        are escaped with a backslash (\\'), not doubled ('') — BigQuery
        reads 'a''b' as two adjacent literals and rejects it. Backslashes
        are escaped first so they aren't read as escape sequences, and raw
        newlines are escaped because a '...' literal can't span lines."""
        if val is None or pd.isna(val):
            return "NULL"
        if isinstance(val, str):
            escaped = (
                val.replace("\\", "\\\\")
                .replace("'", "\\'")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
            )
            return f"'{escaped}'"
        return str(val)

    @staticmethod
    def _clean_pre_process(val: Any) -> str:
        """Blank/NULL -> ''. Otherwise strip whitespace and any trailing
        ';' so the query can be nested inside a subquery."""
        if val is None or pd.isna(val):
            return ""
        return str(val).strip().rstrip(";").strip()

    @staticmethod
    def _stg_view_name(afs_source_code: str) -> str:
        return f"src_{afs_source_code}_vw"

    @staticmethod
    def _stg_tbl_name(afs_source_code: str) -> str:
        return f"stg_{afs_source_code}_tbl"

    def _build_indicator_queries(self, df_cfg: pd.DataFrame) -> pd.DataFrame:
        """One row per cfg row: the per-sub_indicator SELECT that will
        later be UNION ALL'd together with the other sub_indicators
        feeding the same stg_tbl. afs_uid identifies the sub_indicator and
        is written to the stg_tbl as the afs_uid column.

        Each cfg row is one complete sub_indicator — afs_uid is unique and
        its src_*_vw exists, both already enforced by _drop_invalid_rows. filter_string
        holds the full WHERE-clause fragment for that row; blank ones are
        already skipped by _drop_invalid_rows (the blank branch below is
        only a defensive fallback).

        pre_process (optional column): when non-blank, the filtered
        SELECT above becomes a CTE named `input`, and the pre_process
        query (a full standalone query, may start with its own WITH)
        runs on top of it. Its output is re-selected by explicit column
        name — afs_uid followed by the src view's columns in schema
        order — so it always lines up with the other sub_indicators in
        the UNION ALL and with the stg_tbl, and a missing column fails
        with a clear "Unrecognized name" error instead of shifting
        columns silently.
        """
        empty_cols = [
            "afs_uid", "afs_source_code", "stg_view", "stg_tbl",
            "indicator_src_query", "has_pre_process",
        ]
        if df_cfg.empty:
            return pd.DataFrame(columns=empty_cols)

        results = []

        for rec in df_cfg.to_dict("records"):
            uid, afs_source_code = rec["afs_uid"], rec["afs_source_code"]
            filter_string = rec["filter_string"]
            condition = "" if self._is_blank(filter_string) else str(filter_string).strip()
            pre_process = self._clean_pre_process(rec.get(PRE_PROCESS_COLUMN))

            stg_view = self._stg_view_name(afs_source_code)
            stg_tbl = self._stg_tbl_name(afs_source_code)

            formatted_uid = self._format_value(uid)
            select_clause = f"{formatted_uid} AS afs_uid, *"

            if not pre_process:
                where_clause = f"\n    WHERE {condition}" if condition else ""
                sql_query = f"""(
    SELECT {select_clause}
    FROM `{self._table_fqn(stg_view)}`{where_clause}
)"""
            else:
                where_clause = f"\n        WHERE {condition}" if condition else ""
                columns = ",\n        ".join(
                    f"`{c}`" for c in ["afs_uid"] + self._view_columns(stg_view)
                )
                sql_query = f"""(
    WITH input AS (
        SELECT {select_clause}
        FROM `{self._table_fqn(stg_view)}`{where_clause}
    )
    SELECT
        {columns}
    FROM (
{pre_process}
    )
)"""
            results.append({
                "afs_uid": uid,
                "afs_source_code": afs_source_code,
                "stg_view": stg_view,
                "stg_tbl": stg_tbl,
                "indicator_src_query": sql_query,
                "has_pre_process": bool(pre_process),
            })

        return pd.DataFrame(results, columns=empty_cols) if not results else pd.DataFrame(results)

    def _build_query_plan(self, df_cfg: pd.DataFrame) -> pd.DataFrame:
        """Group per-indicator queries into one UNION ALL query per
        (stg_view, stg_tbl) — this is the execution granularity for the
        whole pipeline. Carries the list of afs_uid each group covers,
        for status write-back and logging.
        """
        empty_cols = ["stg_view", "stg_tbl", "indicator_src_query", "afs_uid_list", "has_pre_process"]
        df_indicator_queries = self._build_indicator_queries(df_cfg)
        if df_indicator_queries.empty:
            return pd.DataFrame(columns=empty_cols)

        plan = (
            df_indicator_queries.groupby(["stg_view", "stg_tbl"])
            .agg(
                indicator_src_query=("indicator_src_query", " UNION ALL ".join),
                afs_uid_list=("afs_uid", lambda s: sorted(set(s))),
                has_pre_process=("has_pre_process", "any"),
            )
            .reset_index()
        )
        return plan

    def _preview(self, plan: pd.DataFrame) -> pd.DataFrame:
        """Dry-run preview: dry-runs each group's SELECT in BigQuery (no
        cost, nothing written) so SQL errors — typically in a
        pre_process cell — show up before confirm_apply=True."""
        preview = plan.copy()
        preview["dry_run_error"] = preview["indicator_src_query"].apply(self._dry_run_error)
        n_failed = int(preview["dry_run_error"].notna().sum())
        if n_failed:
            print(f"WARNING: {n_failed} group(s) failed the BigQuery dry run — see dry_run_error.")
        return preview[[
            "stg_view", "stg_tbl", "write_mode", "afs_uid_list",
            "has_pre_process", "dry_run_error", "indicator_src_query",
        ]]

    # ------------------------------------------------------------------
    # Step 3 — execute the plan: one BQ job per (stg_view, stg_tbl) group,
    # several running at the same time
    # ------------------------------------------------------------------

    def _group_sql(
        self,
        stg_tbl: str,
        src_query: str,
        write_mode: WriteMode,
        afs_uid_list: List[Any],
    ) -> str:
        """The statement that writes one group into its stg_tbl.

        'delete_insert' deletes the group's afs_uid from the stg_tbl and
        inserts them again, inside one transaction (rolled back on any
        error, so the table is never left half-written). Running it twice
        for the same afs_uid gives the same result as running it once —
        e.g. a row that was put back to DRAFT, or whose status write-back
        failed, is rewritten rather than duplicated.
        """
        full_table = f"`{self._table_fqn(stg_tbl)}`"

        if write_mode == "delete_insert":
            uids = ", ".join(self._format_value(u) for u in afs_uid_list)
            return f"""BEGIN
  BEGIN TRANSACTION;
  DELETE FROM {full_table} WHERE afs_uid IN ({uids});
  INSERT INTO {full_table}
{src_query};
  COMMIT TRANSACTION;
EXCEPTION WHEN ERROR THEN
  ROLLBACK TRANSACTION;
  RAISE USING MESSAGE = @@error.message;
END;"""
        if write_mode == "create":
            return f"CREATE TABLE {full_table}\nAS\n{src_query}"
        if write_mode == "create_or_replace":
            return f"CREATE OR REPLACE TABLE {full_table}\nAS\n{src_query}"
        raise ValueError(f"Unknown write_mode: {write_mode}")

    def _collect_group(self, job: bigquery.QueryJob, stg_tbl: str, write_mode: WriteMode) -> Dict[str, Any]:
        """Wait for one submitted group job (returns at once if it has
        already finished) and turn it into a result dict. Never raises —
        failures are captured so the other groups keep going.

        rows_affected: for 'delete_insert' it's the INSERT statement's
        num_dml_affected_rows, read from the script's child job. For
        'create' / 'create_or_replace' that field is always None — CREATE
        TABLE AS SELECT is DDL, not DML, so BigQuery doesn't populate it —
        so we make one extra get_table() call after the job succeeds and
        use the table's current num_rows instead.
        """
        result: Dict[str, Any] = {
            "job_status": "FAILED",
            "error_message": None,
            "bq_job_id": job.job_id,
            "rows_affected": None,
        }
        try:
            job.result()  # raises on job error (and may retry the job itself)
            result["bq_job_id"] = job.job_id  # can change if result() retried the job
            result["job_status"] = "SUCCESS"

            if write_mode == "delete_insert":
                for child in self.bq_client.list_jobs(parent_job=job.job_id):
                    if getattr(child, "statement_type", None) == "INSERT":
                        result["rows_affected"] = child.num_dml_affected_rows
            else:
                table = self.bq_client.get_table(self._table_fqn(stg_tbl))
                result["rows_affected"] = table.num_rows
        except (GoogleAPIError, Exception) as exc:  # noqa: BLE001 - broad on purpose, see docstring
            result["bq_job_id"] = job.job_id
            result["error_message"] = self._format_error(exc)
        return result

    @staticmethod
    def _job_done(job: bigquery.QueryJob) -> bool:
        """job.done() reloads the job state from BigQuery. If that status
        call itself fails, report the job as done: _collect_group then
        calls job.result(), which waits for it and records any error."""
        try:
            return job.done()
        except Exception:  # noqa: BLE001
            return True

    def _execute_plan(
        self,
        plan: pd.DataFrame,
        run_id: str,
        run_type: str,
        max_concurrency: int,
    ) -> List[Dict[str, Any]]:
        """Run every group of the plan (needs a write_mode column), with up
        to max_concurrency BigQuery jobs running at the same time.

        Groups never share a stg_tbl (stg_tbl is derived 1:1 from
        afs_source_code), so they can run in any order and at the same
        time. client.query() only submits a job and returns; the jobs then
        run on BigQuery's side while this loop polls job.done() and submits
        the next group as soon as a slot frees up.

        One failing group doesn't affect the others. Results come back in
        plan order, whatever order the jobs finish in.

        Ctrl+C / notebook interrupt: cancellation is requested for every
        running job, groups not yet submitted are skipped, and all of them
        are returned as FAILED, so the run is still logged and the groups
        that did finish are still promoted. Every write is atomic (CREATE
        [OR REPLACE] TABLE AS / a transaction), so a cancelled group leaves
        its stg_tbl as it was — or, if the cancel came too late, fully
        written; either way re-running is safe.
        """
        if max_concurrency < 1:
            raise ValueError(f"max_concurrency must be >= 1, got {max_concurrency}")

        rows = list(plan.itertuples(index=False))
        total = len(rows)
        results: Dict[int, Dict[str, Any]] = {}
        pending = deque(range(total))
        running: Dict[int, bigquery.QueryJob] = {}
        job_config = bigquery.QueryJobConfig(labels={
            "afs_pipeline": "stage",
            "afs_run_type": run_type.lower(),
            "afs_run_id": run_id,
        })
        started = time.monotonic()

        def finish(i: int, res: Dict[str, Any]) -> None:
            row = rows[i]
            res.update(stg_view=row.stg_view, stg_tbl=row.stg_tbl, afs_uid_list=row.afs_uid_list)
            results[i] = res
            status = res["job_status"]
            print(f"[{run_id}] ({len(results)}/{total}) {row.stg_tbl} -> {status}"
                  + (f": {res['error_message']}" if status == "FAILED" else ""))

        print(f"[{run_id}] {run_type}: {total} group(s), up to {max_concurrency} at a time.")
        try:
            while pending or running:
                # Fill free slots.
                while pending and len(running) < max_concurrency:
                    i = pending.popleft()
                    row = rows[i]
                    try:
                        sql = self._group_sql(row.stg_tbl, row.indicator_src_query,
                                              row.write_mode, row.afs_uid_list)
                        running[i] = self.bq_client.query(sql, job_config=job_config)
                        print(f"[{run_id}] submitted {row.stg_view} -> {row.stg_tbl} ({row.write_mode})")
                    except Exception as exc:  # noqa: BLE001 - one bad group mustn't stop the rest
                        finish(i, {"job_status": "FAILED", "error_message": self._format_error(exc),
                                   "bq_job_id": None, "rows_affected": None})

                # Collect whatever has finished.
                done = [i for i, job in running.items() if self._job_done(job)]
                for i in done:
                    finish(i, self._collect_group(running.pop(i), rows[i].stg_tbl, rows[i].write_mode))
                if running and not done:
                    time.sleep(POLL_INTERVAL_SECONDS)
        except KeyboardInterrupt:
            print(f"[{run_id}] Interrupted: requesting cancellation of {len(running)} running "
                  f"job(s), skipping {len(pending)} not yet submitted.")
            for i, job in running.items():
                try:
                    job.cancel()
                except Exception:  # noqa: BLE001
                    pass
                finish(i, {"job_status": "FAILED",
                           "error_message": "Cancelled by user (cancel requested; the job may still "
                                            "have completed — safe to re-run)",
                           "bq_job_id": job.job_id, "rows_affected": None})
            for i in pending:
                finish(i, {"job_status": "FAILED", "error_message": "Not submitted (run interrupted)",
                           "bq_job_id": None, "rows_affected": None})

        n_ok = sum(r["job_status"] == "SUCCESS" for r in results.values())
        print(f"[{run_id}] {run_type} finished in {time.monotonic() - started:.0f}s: "
              f"{n_ok} succeeded, {total - n_ok} failed.")
        return [results[i] for i in range(total)]

    # ------------------------------------------------------------------
    # Step 4 — logging (success and failure, always)
    # ------------------------------------------------------------------

    def _write_log(self, run_id: str, run_type: str, results: List[Dict[str, Any]]) -> None:
        """Write one log table row per group (update() / reconstruct()) or
        per step that ran (build_long()), success or failure, so the table
        doubles as a full execution history, not just an error log.
        Results without a `step` are update() / reconstruct() groups."""
        if not results:
            return

        now = self._now_iso()
        rows = [
            {
                "run_id": run_id,
                "run_type": run_type,
                "step": r.get("step") or STEP_BUILD_STG_TBL,
                "stg_view": r.get("stg_view"),
                "stg_tbl": r["stg_tbl"],
                "afs_uid_list": [str(u) for u in (r.get("afs_uid_list") or [])],
                "job_status": r["job_status"],
                "error_message": r.get("error_message"),
                "bq_job_id": r.get("bq_job_id"),
                "rows_affected": r.get("rows_affected"),
                "created_at": now,
            }
            for r in results
        ]

        errors = self.bq_client.insert_rows_json(self.log_table_id, rows)
        if errors:
            # A logging failure shouldn't take down the pipeline run
            # itself (the stg_tbl writes already happened), but it must
            # not fail silently either.
            print(f"WARNING: failed to write {len(errors)} row(s) to {self.log_table_id}: {errors}")

    # ------------------------------------------------------------------
    # Step 5 — status write-back (UPDATE flow only)
    # ------------------------------------------------------------------

    def _mark_reviewed(self, successful_uids: List[str]) -> int:
        """DRAFT -> REVIEW for the afs_uid that succeeded this update()
        run. Anything not in this list (including uids from failed groups)
        is left as DRAFT and retried the next time update() runs.
        reconstruct() / build_long() never call this.

        The validated cfg cache is updated first, then cfg_stage_tbl
        only for the uids that were actually DRAFT in the cache (ACTIVE /
        REVIEW uids in the list are ignored, and no UPDATE runs if none
        were DRAFT).

        A failed BigQuery UPDATE is printed, not raised: the stg_tbl
        writes already happened, and since update() replaces each
        afs_uid's rows instead of appending, a later run that sees them as
        DRAFT again just rewrites the same data. Returns the number of cfg
        rows promoted in BigQuery (0 if the UPDATE failed)."""
        if self._cfg.empty or not successful_uids:
            return 0

        promoted = (self._cfg["status"] == "DRAFT") & self._cfg["afs_uid"].isin(successful_uids)
        uids = self._cfg.loc[promoted, "afs_uid"].tolist()
        if not uids:
            return 0
        self._cfg.loc[promoted, "status"] = "REVIEW"

        sql = f"""
        UPDATE `{self.cfg_table_id}`
        SET status = 'REVIEW'
        WHERE status = 'DRAFT' AND afs_uid IN UNNEST(@uids)
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ArrayQueryParameter("uids", "STRING", uids)]
        )
        try:
            job = self.bq_client.query(sql, job_config=job_config)
            job.result()
        except Exception as exc:  # noqa: BLE001 - data is already written, don't fail the run
            print(f"WARNING: {len(uids)} afs_uid marked REVIEW in the local cfg cache, but the "
                  f"UPDATE on {self.cfg_table_id} failed, so they are still DRAFT in "
                  f"BigQuery (safe to re-run later): {self._format_error(exc)}")
            return 0
        return job.num_dml_affected_rows or 0

    # ------------------------------------------------------------------
    # Public entry point — UPDATE
    # ------------------------------------------------------------------

    def update(
        self,
        confirm_apply: bool = False,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    ) -> pd.DataFrame:
        """DRAFT rows only. For an existing stg_tbl, replaces each DRAFT
        afs_uid's rows (DELETE + INSERT in one transaction, see
        _group_sql); creates the stg_tbl (CREATE TABLE AS) if it
        doesn't exist yet. Safe to re-run: nothing is ever duplicated.

        Groups run in parallel, up to max_concurrency BigQuery jobs at a
        time (1 = one after another); see _execute_plan.

        On success, promotes the affected afs_uid from DRAFT to REVIEW
        (in cfg_stage_tbl and in the cached cfg, so a later reconstruct() /
        build_long() on the same instance includes them); DRAFT rows in
        failed groups stay DRAFT and are retried next run. This is the
        only method that changes a status. It doesn't rebuild
        stg_long_tbl: run build_long() afterwards for that.

        Runs on the rows validate() cached at instantiation; nothing is
        re-validated here. Nothing is executed until confirm_apply=True;
        calling this with the default returns a preview of the groups
        that would run.
        """
        df_cfg = self._runnable_cfg(["DRAFT"])
        if df_cfg.empty:
            print("No validated DRAFT rows. Nothing to update.")
            return pd.DataFrame()

        plan = self._build_query_plan(df_cfg)
        if plan.empty:
            print("No valid (stg_view, stg_tbl) groups could be built from the DRAFT rows.")
            return pd.DataFrame()

        existing_tables = self._existing_tables()
        plan = plan.copy()
        plan["write_mode"] = plan["stg_tbl"].apply(
            lambda t: "delete_insert" if t in existing_tables else "create"
        )

        if not confirm_apply:
            print(f"[DRY RUN] update(): {len(plan)} stg_tbl group(s) would be processed. "
                  f"Set confirm_apply=True to execute.")
            return self._preview(plan)

        run_id = self._new_run_id()
        results = self._execute_plan(plan, run_id, "UPDATE", max_concurrency)

        self._write_log(run_id, "UPDATE", results)

        successful_uids = [
            uid
            for r in results if r["job_status"] == "SUCCESS"
            for uid in r["afs_uid_list"]
        ]
        n_updated = self._mark_reviewed(successful_uids)
        print(f"[{run_id}] Marked {n_updated} row(s) DRAFT -> REVIEW.")

        return pd.DataFrame(results)

    # ------------------------------------------------------------------
    # Public entry point — RECONSTRUCT
    # ------------------------------------------------------------------

    def reconstruct(
        self,
        afs_source_codes: Union[None, str, Iterable[str]] = None,
        confirm_apply: bool = False,
        max_concurrency: int = DEFAULT_MAX_CONCURRENCY,
    ) -> pd.DataFrame:
        """ACTIVE / REVIEW rows only. Always CREATE OR REPLACE — the full
        stg_tbl is rebuilt from current source data, no appending. DRAFT
        and INACTIVE rows are excluded, so their data is dropped from the
        rebuilt stg_tbl (a DRAFT row's data comes back once update() has
        promoted it to REVIEW).

        Never changes any status. Only rebuilds the stg_{code}_tbl tables:
        stg_long_tbl is built by build_long(), which should only run when
        every group here succeeded.

        Groups run in parallel, up to max_concurrency BigQuery jobs at a
        time (1 = one after another); see _execute_plan.

        afs_source_codes=None rebuilds every (stg_view, stg_tbl) group
        found; pass one afs_source_code or a list of them to rebuild only
        the stg_tbl they feed, without affecting any other stg_tbl. All
        selected groups run as one run (one run_id). A requested code
        with no validated cfg row is reported and skipped.

        Runs on the rows validate() cached at instantiation; nothing is
        re-validated here. Nothing is executed until confirm_apply=True;
        calling this with the default returns a preview of the groups
        that would run.
        """
        codes = self._normalize_codes(afs_source_codes)
        df_cfg = self._runnable_cfg(RECONSTRUCT_STATUSES, afs_source_codes=codes)
        if codes is not None:
            found = set(df_cfg["afs_source_code"]) if not df_cfg.empty else set()
            unknown = [c for c in codes if c not in found]
            if unknown:
                print(f"WARNING: no validated ACTIVE / REVIEW cfg rows for {len(unknown)} "
                      f"afs_source_code(s), skipped: {unknown}")
        if df_cfg.empty:
            print("No validated ACTIVE / REVIEW cfg rows selected. Nothing to reconstruct.")
            return pd.DataFrame()

        plan = self._build_query_plan(df_cfg)
        if plan.empty:
            print("No valid (stg_view, stg_tbl) groups could be built from the selected rows.")
            return pd.DataFrame()

        plan = plan.copy()
        plan["write_mode"] = "create_or_replace"

        if not confirm_apply:
            print(f"[DRY RUN] reconstruct(): {len(plan)} stg_tbl group(s) would be rebuilt. "
                  f"Set confirm_apply=True to execute.")
            return self._preview(plan)

        run_id = self._new_run_id()
        results = self._execute_plan(plan, run_id, "RECONSTRUCT", max_concurrency)

        self._write_log(run_id, "RECONSTRUCT", results)

        n_failed = sum(r["job_status"] != "SUCCESS" for r in results)
        if n_failed:
            print(f"[{run_id}] {n_failed} group(s) failed: don't run build_long() until they succeed.")
        return pd.DataFrame(results)

    # ------------------------------------------------------------------
    # Public entry point — BUILD_LONG (every stg_{code}_tbl -> stg_long_tbl)
    # ------------------------------------------------------------------

    def _long_inputs(self) -> Dict[str, Any]:
        """What build_long() is built from: the validated ACTIVE / REVIEW
        rows cached by validate(). Raises if anything is missing, before
        any step runs:

        - no scope_table_id, or the scope table doesn't exist;
        - no validated ACTIVE / REVIEW rows;
        - a source with ACTIVE / REVIEW rows has no stg_{code}_tbl (it has
          never been built, or was dropped) — run reconstruct() for it.

        Returns {"uids": [...], "uids_by_code": {afs_source_code: [...]}}.
        """
        if not self.scope_table_id:
            raise RuntimeError("build_long() needs scope_table_id: pass it to StagePipeline(...).")
        if not self._table_exists(self.scope_table_id):
            raise RuntimeError(f"Scope table '{self.scope_table_id}' not found.")

        df_cfg = self._runnable_cfg(RECONSTRUCT_STATUSES)
        if df_cfg.empty:
            raise RuntimeError("No validated ACTIVE / REVIEW cfg rows: nothing to build stg_long_tbl from.")

        uids_by_code = {
            code: sorted({str(u) for u in group["afs_uid"]})
            for code, group in df_cfg.groupby("afs_source_code")
        }
        existing = self._existing_tables()
        missing = sorted(
            self._stg_tbl_name(code) for code in uids_by_code
            if self._stg_tbl_name(code) not in existing
        )
        if missing:
            raise RuntimeError(
                f"{len(missing)} stg_tbl fed by ACTIVE / REVIEW cfg rows don't exist; "
                f"run reconstruct() for them first: {missing}"
            )
        return {
            "uids": sorted({u for uids in uids_by_code.values() for u in uids}),
            "uids_by_code": uids_by_code,
        }

    def _uid_array(self, uids: List[str]) -> str:
        """SQL array literal of afs_uid, for `afs_uid IN UNNEST(...)`.
        Views can't take query parameters, so the validated uid list is
        written into the view SQL itself."""
        return "[" + ", ".join(self._format_value(u) for u in uids) + "]"

    def _ref_view_query(self, uids: List[str]) -> str:
        """Every scope area x every validated ACTIVE / REVIEW afs_uid x
        every year from start_year to the current year (computed when the
        view is read, so it follows the calendar without a rebuild)."""
        return f"""WITH years AS (
  SELECT year AS afs_year
  FROM UNNEST(GENERATE_ARRAY({self.start_year}, EXTRACT(YEAR FROM CURRENT_DATE()))) AS year
),
areas AS (
  SELECT
    m49_code AS afs_m49_code,
    area_name AS afs_area_name
  FROM `{self.scope_table_id}`
),
indicators AS (
  SELECT afs_uid
  FROM UNNEST({self._uid_array(uids)}) AS afs_uid
)
SELECT
  areas.*,
  indicators.afs_uid,
  years.afs_year
FROM indicators
CROSS JOIN areas
CROSS JOIN years"""

    def _union_view_query(self, uids_by_code: Dict[str, List[str]]) -> str:
        """UNION ALL of every stg_{code}_tbl fed by ACTIVE / REVIEW rows,
        keeping only afs_year >= start_year and that source's validated
        ACTIVE / REVIEW afs_uid (so rows of a uid that has since become
        DRAFT / INACTIVE, still sitting in a stg_tbl that wasn't rebuilt,
        are left out). UNION ALL is positional: every stg_tbl must have the
        same columns in the same order."""
        selects = [
            f"SELECT * FROM `{self._table_fqn(self._stg_tbl_name(code))}`\n"
            f"WHERE afs_year >= {self.start_year} AND afs_uid IN UNNEST({self._uid_array(uids)})"
            for code, uids in sorted(uids_by_code.items())
        ]
        return "\nUNION ALL\n".join(selects)

    def _long_view_query(self, uids: List[str], ref_source: str, union_source: str) -> str:
        """The gap-filled long table: ref grid LEFT JOIN union on
        (afs_m49_code, afs_uid, afs_year), UNION ALL the union rows that
        match no grid row, then LEFT JOIN the indicator taxonomy from
        cfg_stage_tbl on afs_uid.

        `matched` is the gap-filled grid: one row per grid combination,
        with the stg columns NULL where there's no data. `unmatched` holds
        the stg rows with no grid combination (afs_m49_code not in scope,
        or a year after the current one), so they still surface instead
        of being dropped; afs_year is the null check since it's never NULL
        in the grid. Both halves select the same column list (keys, then
        grid columns, then stg columns), so the UNION ALL lines up.

        ref_source / union_source are what to read the grid and the union
        from: the two views (`...`), or their SELECTs in parentheses, so
        the whole query can be dry-run before the views exist. Column
        names must not overlap between grid, stg and taxonomy columns
        beyond the join keys.
        """
        statuses = ", ".join(self._format_value(s) for s in RECONSTRUCT_STATUSES)
        taxonomy = ",\n    ".join(TAXONOMY_COLUMNS[:1] + ["afs_uid"] + TAXONOMY_COLUMNS[1:])
        return f"""WITH matched AS (
  SELECT
    ref.afs_m49_code,
    ref.afs_uid,
    ref.afs_year,
    ref.* EXCEPT (afs_m49_code, afs_uid, afs_year),
    stg.* EXCEPT (afs_m49_code, afs_uid, afs_year)
  FROM {ref_source} AS ref
  LEFT JOIN {union_source} AS stg
    ON ref.afs_m49_code = stg.afs_m49_code
    AND ref.afs_uid = stg.afs_uid
    AND ref.afs_year = stg.afs_year
),
unmatched AS (
  SELECT
    stg.afs_m49_code,
    stg.afs_uid,
    stg.afs_year,
    ref.* EXCEPT (afs_m49_code, afs_uid, afs_year),
    stg.* EXCEPT (afs_m49_code, afs_uid, afs_year)
  FROM {union_source} AS stg
  LEFT JOIN {ref_source} AS ref
    ON ref.afs_m49_code = stg.afs_m49_code
    AND ref.afs_uid = stg.afs_uid
    AND ref.afs_year = stg.afs_year
  WHERE ref.afs_year IS NULL
),
joined AS (
  SELECT * FROM matched
  UNION ALL
  SELECT * FROM unmatched
),
indicators AS (
  SELECT DISTINCT
    {taxonomy}
  FROM `{self.cfg_table_id}`
  WHERE status IN ({statuses})
    AND afs_uid IN UNNEST({self._uid_array(uids)})
)
SELECT
  joined.*,
  indicators.* EXCEPT (afs_uid)
FROM joined
LEFT JOIN indicators
  ON joined.afs_uid = indicators.afs_uid"""

    def _long_plan(self) -> List[Dict[str, Any]]:
        """The four build_long() steps, in order. Each item has the log
        fields (step, stg_view = input, stg_tbl = output, afs_uid_list),
        the statement to run (`sql`), a standalone SELECT to dry-run
        (`dry_run_sql`; None for MATERIALIZE_LONG, whose SELECT is the
        BUILD_LONG_VW one) and whether to count the output's rows."""
        inputs = self._long_inputs()
        uids = inputs["uids"]

        ref_select = self._ref_view_query(uids)
        union_select = self._union_view_query(inputs["uids_by_code"])
        long_select = self._long_view_query(
            uids, f"`{self._table_fqn(REF_VIEW_NAME)}`", f"`{self._table_fqn(UNION_VIEW_NAME)}`"
        )
        long_select_standalone = self._long_view_query(
            uids, f"(\n{ref_select}\n)", f"(\n{union_select}\n)"
        )

        def view_sql(name: str, select: str) -> str:
            return f"CREATE OR REPLACE VIEW `{self._table_fqn(name)}` AS\n{select}"

        return [
            {"step": STEP_BUILD_REF_VW, "stg_view": self.scope_table_id, "stg_tbl": REF_VIEW_NAME,
             "afs_uid_list": uids, "sql": view_sql(REF_VIEW_NAME, ref_select),
             "dry_run_sql": ref_select, "count_rows": False},
            {"step": STEP_BUILD_UNION_VW, "stg_view": None, "stg_tbl": UNION_VIEW_NAME,
             "afs_uid_list": [], "sql": view_sql(UNION_VIEW_NAME, union_select),
             "dry_run_sql": union_select, "count_rows": False},
            {"step": STEP_BUILD_LONG_VW, "stg_view": None, "stg_tbl": LONG_VIEW_NAME,
             "afs_uid_list": [], "sql": view_sql(LONG_VIEW_NAME, long_select),
             "dry_run_sql": long_select_standalone, "count_rows": False},
            {"step": STEP_MATERIALIZE_LONG, "stg_view": LONG_VIEW_NAME, "stg_tbl": LONG_TABLE_NAME,
             "afs_uid_list": [],
             # No ORDER BY: BigQuery doesn't keep or use a table's row
             # order (only partitioning / clustering prune data), so sorting
             # here would only cost time. The Parquet export sorts instead.
             "sql": (f"CREATE OR REPLACE TABLE `{self._table_fqn(LONG_TABLE_NAME)}` AS\n"
                     f"SELECT * FROM `{self._table_fqn(LONG_VIEW_NAME)}`"),
             "dry_run_sql": None, "count_rows": True},
        ]

    def _run_long_step(self, item: Dict[str, Any], run_id: Optional[str] = None) -> Dict[str, Any]:
        """Run one _long_plan() item. Never raises: a failure is returned
        as a FAILED result, like _collect_group."""
        result: Dict[str, Any] = {
            "step": item["step"],
            "stg_view": item["stg_view"],
            "stg_tbl": item["stg_tbl"],
            "afs_uid_list": item["afs_uid_list"],
            "job_status": "FAILED",
            "error_message": None,
            "bq_job_id": None,
            "rows_affected": None,
        }
        labels = {"afs_pipeline": "stage", "afs_run_type": RUN_TYPE_BUILD_LONG.lower()}
        if run_id:
            labels["afs_run_id"] = run_id
        job = None
        try:
            job = self.bq_client.query(item["sql"], job_config=bigquery.QueryJobConfig(labels=labels))
            job.result()
            result["bq_job_id"] = job.job_id
            result["job_status"] = "SUCCESS"
            if item["count_rows"]:
                result["rows_affected"] = self.bq_client.get_table(self._table_fqn(item["stg_tbl"])).num_rows
        except Exception as exc:  # noqa: BLE001 - one failed step is a FAILED result, see docstring
            if job is not None:
                result["bq_job_id"] = job.job_id
            result["error_message"] = self._format_error(exc)
        return result

    def _long_step(self, step: str, confirm_apply: bool) -> Dict[str, Any]:
        """Shared body of the four public step methods: preview (the SQL)
        or run one step on its own. Single steps are not logged; only
        build_long() writes to the log table."""
        item = next(i for i in self._long_plan() if i["step"] == step)
        if not confirm_apply:
            print(f"[DRY RUN] {step}: would create or replace `{item['stg_tbl']}`. "
                  f"Set confirm_apply=True to execute.")
            return {"stg_tbl": item["stg_tbl"], "sql": item["sql"]}
        result = self._run_long_step(item)
        print(f"{step} -> {result['job_status']}"
              + (f": {result['error_message']}" if result["job_status"] != "SUCCESS" else ""))
        return result

    def build_ref_view(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Step 1 of build_long(): VIEW stg_ref_m49_uid_year_vw."""
        return self._long_step(STEP_BUILD_REF_VW, confirm_apply)

    def build_union_view(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Step 2 of build_long(): VIEW stg_union_vw."""
        return self._long_step(STEP_BUILD_UNION_VW, confirm_apply)

    def build_long_view(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Step 3 of build_long(): VIEW stg_long_vw. Needs steps 1-2."""
        return self._long_step(STEP_BUILD_LONG_VW, confirm_apply)

    def materialize_long(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Step 4 of build_long(): TABLE stg_long_tbl from stg_long_vw.
        Needs steps 1-3. The only step that reads (and bills) data."""
        return self._long_step(STEP_MATERIALIZE_LONG, confirm_apply)

    def build_long(self, confirm_apply: bool = False) -> pd.DataFrame:
        """Build stg_long_tbl from every stg_{code}_tbl, always in full:
        build_ref_view -> build_union_view -> build_long_view ->
        materialize_long, stopping at the first failure. See the module
        docstring for what each object holds.

        Reads the validated ACTIVE / REVIEW rows; never changes any
        status. Raises before anything runs if the scope table, the
        validated rows or any stg_{code}_tbl they need is missing (see
        _long_inputs). Run it only after a reconstruct() in which every
        group succeeded — it doesn't check that itself.

        Without confirm_apply=True, returns a preview: one row per step
        with its SQL and a free BigQuery dry run (steps 1-3; step 3 is
        dry-run with steps 1-2 inlined, so it works before the views
        exist). With it, every step that ran is logged (run_type
        BUILD_LONG) and returned.
        """
        plan = self._long_plan()  # raises on missing inputs, before anything runs

        if not confirm_apply:
            preview = pd.DataFrame(plan)
            preview["dry_run_error"] = [
                self._dry_run_error(i["dry_run_sql"]) if i["dry_run_sql"] else None for i in plan
            ]
            n_failed = int(preview["dry_run_error"].notna().sum())
            print(f"[DRY RUN] build_long(): {len(plan)} step(s) -> `{LONG_TABLE_NAME}`, "
                  f"{len(plan[0]['afs_uid_list'])} afs_uid. Set confirm_apply=True to execute.")
            if n_failed:
                print(f"WARNING: {n_failed} step(s) failed the BigQuery dry run — see dry_run_error.")
            return preview[["step", "stg_tbl", "dry_run_error", "sql"]]

        run_id = self._new_run_id()
        results: List[Dict[str, Any]] = []
        for n, item in enumerate(plan, start=1):
            print(f"[{run_id}] {RUN_TYPE_BUILD_LONG} {n}/{len(plan)}: {item['step']} -> {item['stg_tbl']}...")
            result = self._run_long_step(item, run_id)
            results.append(result)
            print(f"  -> {result['job_status']}"
                  + (f": {result['error_message']}" if result["job_status"] != "SUCCESS" else ""))
            if result["job_status"] != "SUCCESS":
                print(f"[{run_id}] Stopped at step {n}/{len(plan)}; `{LONG_TABLE_NAME}` was not rebuilt.")
                break

        self._write_log(run_id, RUN_TYPE_BUILD_LONG, results)
        return pd.DataFrame(results)

    # ------------------------------------------------------------------
    # Public helper — stg_tbl no longer fed by the cfg
    # ------------------------------------------------------------------

    def find_unused_stg_tables(self) -> pd.DataFrame:
        """Read-only. Lists stg_{afs_source_code}_tbl tables that exist in
        the dataset but that no validated cfg row (DRAFT / REVIEW /
        ACTIVE) feeds — e.g. every row of that source is now INACTIVE /
        DELETED, or was skipped by validate(). update() / reconstruct()
        never touch these tables, so their data stays as of their last
        write (build_long() doesn't read them either). Nothing is dropped;
        this only reports. stg_long_tbl is not a per-source table and is
        never listed.

        Based on the cfg cache from the last validate().
        """
        used = set(self._cfg["afs_source_code"].map(self._stg_tbl_name)) if not self._cfg.empty else set()

        rows = []
        for item in self.bq_client.list_tables(self.dataset_id):
            name = item.table_id
            if (item.table_type != "TABLE"
                    or not (name.startswith("stg_") and name.endswith("_tbl"))
                    or name in used
                    or name in LONG_OBJECT_NAMES
                    or self._table_fqn(name) in (self.cfg_table_id, self.log_table_id)):
                continue
            table = self.bq_client.get_table(self._table_fqn(name))
            rows.append({
                "stg_tbl": name,
                "afs_source_code": name[len("stg_"):-len("_tbl")],
                "num_rows": table.num_rows,
                "modified": table.modified,
            })

        df = pd.DataFrame(rows, columns=["stg_tbl", "afs_source_code", "num_rows", "modified"])
        df = df.sort_values("stg_tbl").reset_index(drop=True)
        print(f"Found {len(df)} stg_tbl not fed by any validated cfg row.")
        return df
