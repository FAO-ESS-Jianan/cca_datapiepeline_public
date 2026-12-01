# -*- coding: utf-8 -*-
"""check_pipeline.py

CheckPipeline — Phase Check Changes. Compares the freshly built
`stg_long_tbl` (StagePipeline.build_long()) with `exp_stg_long_tbl`, the
copy the last STG export made (ExportPipeline.build_stg_table()), before
the next export replaces that copy. Report only: it never blocks an export
and never writes to a `stg_*` / `exp_*` object; it owns only its two
`chk_*` tables and its own log table.

    NEW  = stg_long_tbl                (this run)
    OLD  = exp_stg_long_tbl            (last export = the baseline)
    REF  = stg_ref_m49_uid_year_vw     (current scope area x afs_uid x year grid)

Definitions

- Key: (afs_m49_code, afs_uid, afs_year), unique in both tables.
- A row "has data" when afs_value and value are not both NULL
  (`data_columns`; empty means NULL only). Rows without data are left out
  of DIM and DIFF.
- Compared columns: the `afs_` columns present in both tables with the same
  type, except the key, `compare_exclude` (afs_area_name, afs_iso3c) and
  time columns (TIMESTAMP / DATETIME / DATE / TIME, or a name ending in
  `_at`, e.g. afs_source_updated_at, which is a STRING). FLOAT columns are
  compared after ROUND(x, round_digits); JSON / STRUCT / ARRAY ones as
  TO_JSON_STRING. NULLs compare equal (IS DISTINCT FROM).
- Shown columns: the other `afs_` columns (excluded + time columns): kept
  in chk_stg_long_tbl for context, never compared. Non-`afs_` columns
  (value, GEO, DIMS, ...) are neither compared nor kept.

Workflow — `run_stg()` (each step logged; a WARNING doesn't stop the run,
a FAILED does):
  1. CHECK_STG_SCHEMA  Column names / types of OLD vs NEW. Any difference
                       -> WARNING; the next steps use the common columns.
  2. CHECK_STG_DIM     The keys of OLD and NEW rows that have data, and the
                       keys of REF, flagged chk_in_ref / chk_in_old /
                       chk_in_new -> chk_stg_long_dim_tbl. Kept: every key
                       with in_old != in_new (ADDED / REMOVED) and every key
                       outside REF (UNCHANGED if in both tables). Any row
                       -> WARNING. REF keys with no data on either side
                       (gaps) are not stored: the coverage report counts
                       them per afs_uid.
  3. CHECK_STG_DIFF    OLD and NEW restricted to REF keys and to rows with
                       data, FULL OUTER JOIN on the key, compared column by
                       column -> chk_stg_long_tbl (ADDED / REMOVED /
                       CHANGED + chk_changed_columns + chk_old). Its ADDED /
                       REMOVED keys are exactly the chk_in_ref rows of
                       chk_stg_long_dim_tbl.

Both chk_* tables are replaced on every run (latest check only). Details of
the last run are also in `self.reports` (DataFrames). Nothing is executed
until `confirm_apply=True`; without it every method returns a preview.

Environment-free: dataset, log table id and object names are passed in by
the caller. Table ids are full ids (`project.dataset.table`), dataset ids
are `project.dataset`.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pandas as pd
from google.cloud import bigquery
from google.api_core.exceptions import GoogleAPIError, NotFound


MAX_ERROR_MESSAGE_LEN = 2000

STEP_CHECK_STG_SCHEMA = "CHECK_STG_SCHEMA"
STEP_CHECK_STG_DIM = "CHECK_STG_DIM"
STEP_CHECK_STG_DIFF = "CHECK_STG_DIFF"

STATUS_SUCCESS = "SUCCESS"
STATUS_WARNING = "WARNING"
STATUS_FAILED = "FAILED"

# Unique key of stg_long_tbl / exp_stg_long_tbl, in the order of the grid.
KEY_COLUMNS = ["afs_m49_code", "afs_uid", "afs_year"]
# Key order of chk_stg_long_dim_tbl.
DIM_KEY_COLUMNS = ["afs_m49_code", "afs_year", "afs_uid"]
# A row has data when these are not all NULL.
DEFAULT_DATA_COLUMNS = ["afs_value", "value"]
# afs_ columns kept in chk_stg_long_tbl but not compared.
DEFAULT_COMPARE_EXCLUDE = ["afs_area_name", "afs_iso3c"]
COLUMN_PREFIX = "afs_"

_TIME_TYPES = {"TIMESTAMP", "DATETIME", "DATE", "TIME"}
_FLOAT_TYPES = {"FLOAT", "FLOAT64"}
_STRUCT_TYPES = {"RECORD", "STRUCT"}
_BANNER = "!" * 70


def _full_id(value: str, n_parts: int, label: str) -> str:
    """Strip backticks/whitespace and check that `value` is a full id."""
    value = (value or "").strip().strip("`")
    if len(value.split(".")) < n_parts:
        shape = "project.dataset" if n_parts == 2 else "project.dataset.table"
        raise ValueError(f"{label} must be a full id ({shape}), got {value!r}")
    return value


def _q(name: str) -> str:
    return f"`{name}`"


class CheckPipeline:
    """Phase Check Changes: stg_long_tbl vs exp_stg_long_tbl, report only.
    See the module docstring.

    Usage:
        chk_pipeline = CheckPipeline(
            bq_client=bq_client,
            dataset_id="my-project.my_dataset",
            log_table_id="my-project.my_dataset.log_check_tbl",
        )
        chk_pipeline.run_stg(confirm_apply=True)
        chk_pipeline.reports["dim_summary"]
    """

    def __init__(
        self,
        bq_client: bigquery.Client,
        dataset_id: str,
        log_table_id: str,
        ref_view_name: str = "stg_ref_m49_uid_year_vw",
        new_table_name: str = "stg_long_tbl",
        old_table_name: str = "exp_stg_long_tbl",
        diff_table_name: str = "chk_stg_long_tbl",
        dim_table_name: str = "chk_stg_long_dim_tbl",
        data_columns: Optional[List[str]] = None,
        compare_exclude: Optional[List[str]] = None,
        round_digits: int = 4,
    ):
        """
        dataset_id: full dataset id (`project.dataset`) every object below
            lives in.
        log_table_id: full table id of this pipeline's log table (created
            if it doesn't exist).
        ref_view_name: the grid view (StagePipeline.build_long() step 1).
        new_table_name / old_table_name: the table being checked / the
            baseline (the copy made by the last STG export).
        diff_table_name / dim_table_name: the two result tables (replaced
            on every run).
        data_columns: a row has data when these are not all NULL.
        compare_exclude: afs_ columns kept in the diff table but not
            compared (time columns are never compared either).
        round_digits: FLOAT columns are compared after ROUND(x, round_digits).
        """
        self.bq_client = bq_client
        self.dataset_id = _full_id(dataset_id, 2, "dataset_id")
        self.log_table_id = _full_id(log_table_id, 3, "log_table_id")
        self.ref_view_name = ref_view_name
        self.new_table_name = new_table_name
        self.old_table_name = old_table_name
        self.diff_table_name = diff_table_name
        self.dim_table_name = dim_table_name
        self.data_columns = list(data_columns or DEFAULT_DATA_COLUMNS)
        self.compare_exclude = set(compare_exclude if compare_exclude is not None else DEFAULT_COMPARE_EXCLUDE)
        self.round_digits = int(round_digits)
        self.reports: Dict[str, pd.DataFrame] = {}
        self._run_id: Optional[str] = None

    # ------------------------------------------------------------------
    # Small helpers
    # ------------------------------------------------------------------

    def _table_fqn(self, table_name: str) -> str:
        return f"{self.dataset_id}.{table_name}"

    def _table_exists(self, table_id: str) -> bool:
        try:
            self.bq_client.get_table(table_id)
            return True
        except NotFound:
            return False

    @property
    def _ref_fqn(self) -> str:
        return self._table_fqn(self.ref_view_name)

    @property
    def _new_fqn(self) -> str:
        return self._table_fqn(self.new_table_name)

    @property
    def _old_fqn(self) -> str:
        return self._table_fqn(self.old_table_name)

    @property
    def _diff_fqn(self) -> str:
        return self._table_fqn(self.diff_table_name)

    @property
    def _dim_fqn(self) -> str:
        return self._table_fqn(self.dim_table_name)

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
            "job_status": STATUS_FAILED,
            "error_message": None,
            "bq_job_id": None,
            "rows_affected": None,
            "summary": None,
        }

    @property
    def _current_run_id(self) -> str:
        return self._run_id or self._new_run_id()

    def _has_data(self, alias: str) -> str:
        """SQL condition: the row has data (data_columns not all NULL)."""
        return "(" + " OR ".join(f"{alias}.{_q(c)} IS NOT NULL" for c in self.data_columns) + ")"

    @staticmethod
    def _print_banner(title: str, body: str = "") -> None:
        print(f"\n{_BANNER}\n{title}\n{_BANNER}")
        if body:
            print(body)

    def _query_df(self, sql: str) -> pd.DataFrame:
        return self.bq_client.query(sql, job_config=self._job_config()).to_dataframe()

    def _job_config(self) -> bigquery.QueryJobConfig:
        return bigquery.QueryJobConfig(labels={"afs_pipeline": "check", "afs_run_id": self._current_run_id})

    def _run_job(self, sql: str, count_table: Optional[str] = None) -> Dict[str, Any]:
        """Runs one BQ query job. Never raises."""
        result: Dict[str, Any] = {"job_status": STATUS_FAILED, "error_message": None,
                                  "bq_job_id": None, "rows_affected": None}
        job = None
        try:
            job = self.bq_client.query(sql, job_config=self._job_config())
            job.result()
            result["bq_job_id"] = job.job_id
            result["job_status"] = STATUS_SUCCESS
            if count_table:
                result["rows_affected"] = self.bq_client.get_table(self._table_fqn(count_table)).num_rows
        except (GoogleAPIError, Exception) as exc:  # noqa: BLE001 - broad on purpose
            if job is not None:
                result["bq_job_id"] = job.job_id
            result["error_message"] = self._format_error(exc)
        return result

    # ------------------------------------------------------------------
    # Log table
    # ------------------------------------------------------------------

    @staticmethod
    def _log_table_schema() -> List[bigquery.SchemaField]:
        return [
            bigquery.SchemaField("run_id", "STRING"),
            bigquery.SchemaField("step", "STRING"),           # CHECK_STG_SCHEMA / _DIM / _DIFF
            bigquery.SchemaField("object_name", "STRING"),
            bigquery.SchemaField("job_status", "STRING"),     # SUCCESS / WARNING / FAILED
            bigquery.SchemaField("error_message", "STRING"),
            bigquery.SchemaField("bq_job_id", "STRING"),
            bigquery.SchemaField("rows_affected", "INTEGER"),
            bigquery.SchemaField("summary", "STRING"),        # counts of the step, one line
            bigquery.SchemaField("created_at", "TIMESTAMP"),
        ]

    def _check_base_tables(self) -> None:
        """NEW, OLD and REF must exist (this class never creates them); the
        log table is created if it doesn't exist."""
        required = {
            "Checked table": self._new_fqn,
            "Baseline table": self._old_fqn,
            "Grid view": self._ref_fqn,
        }
        for label, table_id in required.items():
            if not self._table_exists(table_id):
                hint = ""
                if table_id == self._old_fqn:
                    hint = (f" Create the baseline once with: CREATE TABLE `{self._old_fqn}` "
                            f"CLONE `{self._new_fqn}`")
                raise RuntimeError(f"{label} '{table_id}' not found. CheckPipeline does not create it.{hint}")
            print(f"{label} '{table_id}' found.")

        if not self._table_exists(self.log_table_id):
            print(f"Log table '{self.log_table_id}' not found — creating it.")
            self.bq_client.create_table(bigquery.Table(self.log_table_id, schema=self._log_table_schema()))
        else:
            print(f"Log table '{self.log_table_id}' found.")

    def _write_log(self, run_id: str, results: List[Dict[str, Any]]) -> None:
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
                "summary": r.get("summary"),
                "created_at": now,
            }
            for r in results
        ]
        errors = self.bq_client.insert_rows_json(self.log_table_id, rows)
        if errors:
            print(f"WARNING: failed to write {len(errors)} row(s) to {self.log_table_id}: {errors}")

    # ------------------------------------------------------------------
    # Columns
    # ------------------------------------------------------------------

    @classmethod
    def _type_label(cls, field: bigquery.SchemaField) -> str:
        label = field.field_type
        if field.field_type in _STRUCT_TYPES:
            label += "<" + ", ".join(f"{f.name} {cls._type_label(f)}" for f in field.fields) + ">"
        return f"ARRAY<{label}>" if field.mode == "REPEATED" else label

    @staticmethod
    def _is_time_column(field: bigquery.SchemaField) -> bool:
        return field.field_type in _TIME_TYPES or field.name.lower().endswith("_at")

    def _column_plan(self) -> Dict[str, Any]:
        """Reads both schemas (metadata only). Returns the schema
        differences and the compared / shown columns (NEW's column order).
        Raises if a key or data column is missing on either side."""
        old_schema = {f.name: f for f in self.bq_client.get_table(self._old_fqn).schema}
        new_schema = {f.name: f for f in self.bq_client.get_table(self._new_fqn).schema}

        issues = []
        for name in list(new_schema) + [n for n in old_schema if n not in new_schema]:
            old_f, new_f = old_schema.get(name), new_schema.get(name)
            old_t = self._type_label(old_f) if old_f else None
            new_t = self._type_label(new_f) if new_f else None
            if old_f is None:
                issues.append((name, "ONLY_IN_NEW", old_t, new_t))
            elif new_f is None:
                issues.append((name, "ONLY_IN_OLD", old_t, new_t))
            elif old_t != new_t:
                issues.append((name, "TYPE_CHANGED", old_t, new_t))

        missing = [c for c in KEY_COLUMNS + self.data_columns
                   if c not in old_schema or c not in new_schema]
        if missing:
            raise RuntimeError(f"Key / data column(s) missing in {self.old_table_name} or "
                               f"{self.new_table_name}: {missing}")

        compare, show = [], []
        for name, field in new_schema.items():
            if name in KEY_COLUMNS or not name.startswith(COLUMN_PREFIX):
                continue
            old_f = old_schema.get(name)
            if old_f is None or self._type_label(old_f) != self._type_label(field):
                continue  # reported as a schema issue, left out of the comparison
            if name in self.compare_exclude or self._is_time_column(field):
                show.append(field)
            else:
                compare.append(field)
        if not compare:
            raise RuntimeError("No column left to compare (no common afs_ column with the same type).")

        return {
            "issues": pd.DataFrame(issues, columns=["column", "issue", "old_type", "new_type"]),
            "compare": compare,
            "show": show,
        }

    def _cmp_expr(self, alias: str, field: bigquery.SchemaField) -> str:
        """The value a column is compared on."""
        col = f"{alias}.{_q(field.name)}"
        if field.mode == "REPEATED" or field.field_type in _STRUCT_TYPES or field.field_type == "JSON":
            return f"TO_JSON_STRING({col})"
        if field.field_type in _FLOAT_TYPES:
            return f"ROUND({col}, {self.round_digits})"
        return col

    # ------------------------------------------------------------------
    # SQL
    # ------------------------------------------------------------------

    def _dim_keys_sql(self) -> str:
        """Every key of REF, OLD (with data) and NEW (with data), with the
        three membership flags."""
        keys = ", ".join(_q(k) for k in DIM_KEY_COLUMNS)
        return f"""WITH triples AS (
  SELECT {keys}, 'ref' AS chk_src FROM `{self._ref_fqn}` AS t
  UNION ALL
  SELECT {keys}, 'old' AS chk_src FROM `{self._old_fqn}` AS t WHERE {self._has_data('t')}
  UNION ALL
  SELECT {keys}, 'new' AS chk_src FROM `{self._new_fqn}` AS t WHERE {self._has_data('t')}
),
flags AS (
  -- GROUP BY treats NULL keys as equal, so unmatched rows with a NULL key
  -- still line up between OLD and NEW.
  SELECT
    {keys},
    LOGICAL_OR(chk_src = 'ref') AS chk_in_ref,
    LOGICAL_OR(chk_src = 'old') AS chk_in_old,
    LOGICAL_OR(chk_src = 'new') AS chk_in_new
  FROM triples
  GROUP BY {keys}
)"""

    def _dim_sql(self, run_id: str) -> str:
        keys = ", ".join(_q(k) for k in DIM_KEY_COLUMNS)
        return f"""CREATE OR REPLACE TABLE `{self._dim_fqn}` AS
{self._dim_keys_sql()}
SELECT
  {keys},
  chk_in_ref,
  chk_in_old,
  chk_in_new,
  CASE
    WHEN chk_in_new AND NOT chk_in_old THEN 'ADDED'
    WHEN chk_in_old AND NOT chk_in_new THEN 'REMOVED'
    ELSE 'UNCHANGED'
  END AS chk_change_type,
  '{run_id}' AS chk_run_id,
  CURRENT_TIMESTAMP() AS chk_checked_at
FROM flags
WHERE chk_in_old != chk_in_new OR NOT chk_in_ref"""

    def _dim_summary_sql(self) -> str:
        by_dim = "\n  UNION ALL\n  ".join(
            f"SELECT '{k}' AS chk_dimension, CAST({_q(k)} AS STRING) AS chk_value, "
            f"chk_in_ref, chk_change_type FROM `{self._dim_fqn}`"
            for k in DIM_KEY_COLUMNS
        )
        return f"""WITH by_dim AS (
  {by_dim}
)
SELECT
  chk_dimension,
  chk_value,
  COUNTIF(chk_in_ref AND chk_change_type = 'ADDED') AS ref_added,
  COUNTIF(chk_in_ref AND chk_change_type = 'REMOVED') AS ref_removed,
  COUNTIF(NOT chk_in_ref AND chk_change_type = 'ADDED') AS out_added,
  COUNTIF(NOT chk_in_ref AND chk_change_type = 'REMOVED') AS out_removed,
  COUNTIF(NOT chk_in_ref AND chk_change_type = 'UNCHANGED') AS out_unchanged
FROM by_dim
GROUP BY chk_dimension, chk_value
ORDER BY chk_dimension, chk_value"""

    def _coverage_sql(self) -> str:
        """Per afs_uid: grid keys, and how many of them have data in OLD /
        NEW."""
        keys = ", ".join(_q(k) for k in KEY_COLUMNS)
        on = lambda a, b: " AND ".join(f"{a}.{_q(k)} = {b}.{_q(k)}" for k in KEY_COLUMNS)  # noqa: E731
        return f"""WITH ref AS (
  SELECT DISTINCT {keys} FROM `{self._ref_fqn}`
),
old_keys AS (
  SELECT DISTINCT {keys}, TRUE AS has_old FROM `{self._old_fqn}` AS t WHERE {self._has_data('t')}
),
new_keys AS (
  SELECT DISTINCT {keys}, TRUE AS has_new FROM `{self._new_fqn}` AS t WHERE {self._has_data('t')}
)
SELECT
  r.afs_uid,
  COUNT(*) AS ref_cells,
  COUNTIF(o.has_old IS NOT NULL) AS old_cells,
  COUNTIF(n.has_new IS NOT NULL) AS new_cells
FROM ref AS r
LEFT JOIN old_keys AS o ON {on('r', 'o')}
LEFT JOIN new_keys AS n ON {on('r', 'n')}
GROUP BY r.afs_uid
ORDER BY r.afs_uid"""

    def _diff_sql(self, run_id: str, compare: list, show: list) -> str:
        keys = ", ".join(_q(k) for k in KEY_COLUMNS)
        on = lambda a, b: " AND ".join(f"{a}.{_q(k)} = {b}.{_q(k)}" for k in KEY_COLUMNS)  # noqa: E731
        columns = compare + show
        hash_struct = ", ".join(f"{self._cmp_expr('t', f)} AS {_q(f.name)}" for f in compare)

        def side(table_fqn: str) -> str:
            cols = ",\n    ".join(
                [f"t.{_q(k)}" for k in KEY_COLUMNS]
                + [f"t.{_q(f.name)}" for f in columns]
                + [f"FARM_FINGERPRINT(TO_JSON_STRING(STRUCT({hash_struct}))) AS chk_hash"]
            )
            return f"""SELECT
    {cols}
  FROM `{table_fqn}` AS t
  JOIN ref AS r ON {on('t', 'r')}
  WHERE {self._has_data('t')}"""

        both = "n.chk_hash IS NOT NULL AND o.chk_hash IS NOT NULL"
        changed = ",\n      ".join(
            f"IF({self._cmp_expr('n', f)} IS DISTINCT FROM {self._cmp_expr('o', f)}, '{f.name}', NULL)"
            for f in compare
        )
        key_out = ",\n  ".join(f"COALESCE(n.{_q(k)}, o.{_q(k)}) AS {_q(k)}" for k in KEY_COLUMNS)
        col_out = ",\n  ".join(
            f"IF(n.chk_hash IS NOT NULL, n.{_q(f.name)}, o.{_q(f.name)}) AS {_q(f.name)}" for f in columns
        )
        old_struct = ", ".join(f"o.{_q(f.name)} AS {_q(f.name)}" for f in columns)
        return f"""CREATE OR REPLACE TABLE `{self._diff_fqn}` AS
WITH ref AS (
  SELECT DISTINCT {keys} FROM `{self._ref_fqn}`
),
old_rows AS (
  {side(self._old_fqn)}
),
new_rows AS (
  {side(self._new_fqn)}
)
SELECT
  {key_out},
  CASE
    WHEN o.chk_hash IS NULL THEN 'ADDED'
    WHEN n.chk_hash IS NULL THEN 'REMOVED'
    ELSE 'CHANGED'
  END AS chk_change_type,
  IF({both},
    ARRAY(SELECT c FROM UNNEST([
      {changed}
    ]) AS c WHERE c IS NOT NULL),
    ARRAY<STRING>[]) AS chk_changed_columns,
  {col_out},
  IF({both}, STRUCT({old_struct}), NULL) AS chk_old,
  '{run_id}' AS chk_run_id,
  CURRENT_TIMESTAMP() AS chk_checked_at
FROM new_rows AS n
FULL OUTER JOIN old_rows AS o ON {on('n', 'o')}
WHERE n.chk_hash IS DISTINCT FROM o.chk_hash"""

    # ------------------------------------------------------------------
    # Steps
    # ------------------------------------------------------------------

    def validate_stg(self) -> None:
        """Table-name checks only: NEW, OLD and REF exist; the log table
        exists (created if not)."""
        self._check_base_tables()

    def check_stg_schema(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Step 1: column names / types of OLD vs NEW (metadata only, so it
        also runs without confirm_apply). Any difference -> WARNING. Never
        raises."""
        result = self._new_result(STEP_CHECK_STG_SCHEMA, self.new_table_name)
        try:
            plan = self._column_plan()
            issues = plan["issues"]
            self.reports["schema"] = issues
            print(f"Compared columns ({len(plan['compare'])}): {', '.join(f.name for f in plan['compare'])}")
            print(f"Shown, not compared ({len(plan['show'])}): {', '.join(f.name for f in plan['show'])}")
            result["rows_affected"] = len(issues)
            if issues.empty:
                result.update(job_status=STATUS_SUCCESS, summary="schemas match")
            else:
                counts = issues["issue"].value_counts().to_dict()
                result.update(job_status=STATUS_WARNING,
                              summary=", ".join(f"{k} {v}" for k, v in sorted(counts.items())))
                self._print_banner(
                    f"SCHEMA CHANGED: {self.old_table_name} vs {self.new_table_name} — "
                    f"{len(issues)} column(s); only the common columns are compared",
                    issues.to_string(index=False),
                )
        except Exception as exc:  # noqa: BLE001 - a failed step is a FAILED result
            result["error_message"] = self._format_error(exc)
        return result

    def check_stg_dim(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Step 2: keys with data in OLD / NEW vs the REF grid ->
        dim_table_name, plus the coverage of the grid per afs_uid. Any row
        in the table -> WARNING. Never raises."""
        run_id = self._current_run_id
        sql = self._dim_sql(run_id)
        if not confirm_apply:
            print(f"[DRY RUN] check_stg_dim(): would (re)build `{self.dim_table_name}` from the keys of "
                  f"`{self.ref_view_name}`, `{self.old_table_name}` and `{self.new_table_name}`. "
                  "Set confirm_apply=True to execute.")
            return {"sql": sql}

        result = self._new_result(STEP_CHECK_STG_DIM, self.dim_table_name)
        result.update(self._run_job(sql, count_table=self.dim_table_name))
        if result["job_status"] != STATUS_SUCCESS:
            return result
        try:
            summary = self._query_df(self._dim_summary_sql())
            coverage = self._query_df(self._coverage_sql())
            for col in ("old", "new"):
                coverage[f"{col}_pct"] = (100.0 * coverage[f"{col}_cells"] / coverage["ref_cells"]).round(1)
            coverage["delta_pct"] = (coverage["new_pct"] - coverage["old_pct"]).round(1)
            coverage = coverage.sort_values("delta_pct", key=lambda s: s.abs(), ascending=False,
                                            kind="stable").reset_index(drop=True)
            self.reports["dim_summary"] = summary
            self.reports["coverage"] = coverage

            totals = summary[summary["chk_dimension"] == "afs_uid"].sum(numeric_only=True)
            text = (f"in ref: +{int(totals.get('ref_added', 0))} -{int(totals.get('ref_removed', 0))}; "
                    f"out of ref: +{int(totals.get('out_added', 0))} -{int(totals.get('out_removed', 0))} "
                    f"={int(totals.get('out_unchanged', 0))}")
            result["summary"] = text
            print(f"Keys: {text}")
            if result["rows_affected"]:
                result["job_status"] = STATUS_WARNING
                self._print_banner(
                    f"KEYS CHANGED ({text}) — details in `{self.dim_table_name}`",
                    self._dim_summary_text(summary),
                )
            changed_cov = coverage[coverage["delta_pct"] != 0]
            if not changed_cov.empty:
                print(f"\nGrid coverage changed for {len(changed_cov)} afs_uid (largest first):")
                print(changed_cov.head(20).to_string(index=False))
        except Exception as exc:  # noqa: BLE001
            result.update(job_status=STATUS_FAILED, error_message=self._format_error(exc))
        return result

    @staticmethod
    def _dim_summary_text(summary: pd.DataFrame, max_rows: int = 20) -> str:
        """Non-zero rows of the per-dimension summary, per dimension."""
        count_cols = ["ref_added", "ref_removed", "out_added", "out_removed", "out_unchanged"]
        parts = []
        for dim, df in summary.groupby("chk_dimension", sort=False):
            df = df[df[count_cols].sum(axis=1) > 0]
            if df.empty:
                continue
            parts.append(f"-- by {dim} ({len(df)} value(s)) --")
            parts.append(df.drop(columns="chk_dimension").head(max_rows).to_string(index=False))
            if len(df) > max_rows:
                parts.append(f"... {len(df) - max_rows} more (see reports['dim_summary'])")
        return "\n".join(parts)

    def check_stg_diff(self, confirm_apply: bool = False) -> Dict[str, Any]:
        """Step 3: OLD vs NEW inside the REF grid, rows with data only,
        column by column -> diff_table_name. Never raises."""
        run_id = self._current_run_id
        try:
            plan = self._column_plan()
            sql = self._diff_sql(run_id, plan["compare"], plan["show"])
        except Exception as exc:  # noqa: BLE001
            if not confirm_apply:
                raise
            result = self._new_result(STEP_CHECK_STG_DIFF, self.diff_table_name)
            result["error_message"] = self._format_error(exc)
            return result
        if not confirm_apply:
            print(f"[DRY RUN] check_stg_diff(): would (re)build `{self.diff_table_name}`: "
                  f"`{self.old_table_name}` vs `{self.new_table_name}` inside `{self.ref_view_name}`, "
                  "rows with data only. Set confirm_apply=True to execute.")
            return {"sql": sql}

        result = self._new_result(STEP_CHECK_STG_DIFF, self.diff_table_name)
        result.update(self._run_job(sql, count_table=self.diff_table_name))
        if result["job_status"] != STATUS_SUCCESS:
            return result
        try:
            by_type = self._query_df(f"""SELECT chk_change_type, COUNT(*) AS n_rows
FROM `{self._diff_fqn}` GROUP BY chk_change_type ORDER BY chk_change_type""")
            by_column = self._query_df(f"""SELECT c AS chk_column, COUNT(*) AS n_rows
FROM `{self._diff_fqn}`, UNNEST(chk_changed_columns) AS c GROUP BY c ORDER BY n_rows DESC""")
            by_uid = self._query_df(f"""SELECT
  afs_uid,
  COUNTIF(chk_change_type = 'ADDED') AS added,
  COUNTIF(chk_change_type = 'REMOVED') AS removed,
  COUNTIF(chk_change_type = 'CHANGED') AS changed
FROM `{self._diff_fqn}` GROUP BY afs_uid ORDER BY added + removed + changed DESC""")
            self.reports["diff_by_type"] = by_type
            self.reports["diff_by_column"] = by_column
            self.reports["diff_by_uid"] = by_uid
            counts = dict(zip(by_type["chk_change_type"], by_type["n_rows"]))
            result["summary"] = " / ".join(f"{t} {int(counts.get(t, 0))}" for t in ("ADDED", "REMOVED", "CHANGED"))
            print(f"Rows: {result['summary']} — details in `{self.diff_table_name}`")
            if not by_column.empty:
                print("Changed columns:\n" + by_column.to_string(index=False))
        except Exception as exc:  # noqa: BLE001
            result.update(job_status=STATUS_FAILED, error_message=self._format_error(exc))
        return result

    # ------------------------------------------------------------------
    # Workflow
    # ------------------------------------------------------------------

    def run_stg(self, confirm_apply: bool = False) -> pd.DataFrame:
        """check_stg_schema -> check_stg_dim -> check_stg_diff. A WARNING
        doesn't stop the run, a FAILED does. One log row per step run.
        Calls validate_stg() first."""
        self.validate_stg()
        if not confirm_apply:
            print(f"[DRY RUN] run_stg(): would compare `{self.new_table_name}` with `{self.old_table_name}` "
                  f"(grid `{self.ref_view_name}`) -> `{self.dim_table_name}`, `{self.diff_table_name}`. "
                  "Set confirm_apply=True to execute.")
            return pd.DataFrame()

        self._run_id = self._new_run_id()
        self.reports = {}
        steps = [
            ("check_stg_schema", self.check_stg_schema),
            ("check_stg_dim", self.check_stg_dim),
            ("check_stg_diff", self.check_stg_diff),
        ]
        results: List[Dict[str, Any]] = []
        try:
            for n, (name, fn) in enumerate(steps, start=1):
                print(f"\n[{self._run_id}] STEP {n}/{len(steps)}: {name}...")
                r = fn(confirm_apply=True)
                results.append(r)
                print(f"  -> {r['job_status']}" + (f": {r['error_message']}" if r["error_message"] else ""))
                if r["job_status"] == STATUS_FAILED:
                    print(f"[{self._run_id}] Stopped after STEP {n}/{len(steps)} ({name}) failure.")
                    break
            self._write_log(self._run_id, results)
        finally:
            self._run_id = None

        warned = [r["step"] for r in results if r["job_status"] == STATUS_WARNING]
        if warned:
            self._print_banner(f"CHECK FINISHED WITH WARNINGS: {', '.join(warned)} — review before exporting STG.")
        return pd.DataFrame(results)
