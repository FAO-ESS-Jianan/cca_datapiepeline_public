# -*- coding: utf-8 -*-
"""view_manager.py

ViewManager — builds the per-source views `src_{afs_source_code}_vw` from
the external tables `src_{afs_source_code}_exttbl` by rendering each
source's SQL template `{afs_source_code}.sql`, then builds `src_long_vw`,
the UNION ALL of those views. Everything lives in `dataset_id`.

`cfg_source_tbl` is the list of sources: a code that isn't in it is never
built. `run(afs_source_codes=None)`:

    1. Read every non-null afs_source_code of cfg_source_tbl and record,
       per code: src_tbl_existed (src_{code}_exttbl exists),
       template_existed ({code}.sql exists), src_vw_existed.
    2. Select the codes to build: the given ones (raises ValueError right
       away, before anything is written, if one isn't in cfg_source_tbl),
       or every cfg code. For each selected code:
         - no template            -> SKIPPED (not an error; the source
                                     just isn't part of src_long_vw yet)
         - template, no exttbl    -> FAILED
         - invalid / reserved code -> FAILED
         - otherwise              -> render + CREATE OR REPLACE VIEW
                                     (SUCCESS / FAILED)
    3. src_long_vw. Every cfg code that has a template must end up in it,
       so it must have both its exttbl and its src_vw. If any selected code
       FAILED, or any of those is missing, src_long_vw is DROPPED and
       ViewBuildError is raised: an export would otherwise silently read
       an incomplete union. Otherwise src_long_vw is created or replaced
       (filtered to afs_year >= start_year); if BigQuery rejects it (e.g.
       the views' columns don't line up — UNION ALL is positional), it is
       dropped and ViewBuildError is raised too.

Nothing asks for confirmation. `check()` runs step 1 only (read-only) for
a preview; `render_sql()` fills a template string without touching
BigQuery.

Template placeholders: {{ target_view }}, {{ source_table }}, {{ ref_m49_table }}

Environment-free: the dataset, the m49 reference table, the source config
table and the template folder are passed in by the caller. Table ids are
always full ids (`project.dataset.table`), dataset ids are
`project.dataset`.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Dict, Iterable, List, NamedTuple, Optional, Union

import pandas as pd
from google.cloud import bigquery


# afs_source_code is used inside table names: lowercase letters, digits and underscores only.
_CODE_RE = re.compile(r"^[a-z0-9_]+$")
_PLACEHOLDER_RE = re.compile(r"\{\{\s*(\w+)\s*\}\}")

# Naming rules — change them here only.
SOURCE_TABLE_PATTERN = "src_{code}_exttbl"
TARGET_VIEW_PATTERN = "src_{code}_vw"
TEMPLATE_PATTERN = "{code}.sql"

# The union view of every src_{code}_vw. The code that would render to the
# same name ("long") is reserved.
LONG_VIEW_NAME = "src_long_vw"
RESERVED_CODES = {"long"}

# First afs_year kept in src_long_vw.
DEFAULT_START_YEAR = 2010

# One row per cfg_source_tbl code, returned by check() / run().
RESULT_COLUMNS = [
    "afs_source_code",
    "src_tbl_existed",     # src_{code}_exttbl exists
    "template_existed",    # {code}.sql exists
    "src_vw_existed",      # src_{code}_vw exists (after building, for run())
    "in_long_vw",          # has a template, so it must be in src_long_vw
    "selected",            # in this run's afs_source_codes
    "action",              # CREATE / REPLACE (only for views actually built)
    "status",              # SUCCESS / FAILED / SKIPPED / NOT_SELECTED ('' in check())
    "message",
]


def _full_id(value: str, n_parts: int, label: str) -> str:
    """Strip backticks/whitespace and check that `value` is a full id:
    `project.dataset` (n_parts=2) or `project.dataset.table` (n_parts=3)."""
    value = (value or "").strip().strip("`")
    if len(value.split(".")) < n_parts:
        shape = "project.dataset" if n_parts == 2 else "project.dataset.table"
        raise ValueError(f"{label} must be a full id ({shape}), got {value!r}")
    return value


class ViewRunResult(NamedTuple):
    """What run() returns: one row per cfg code, and the src_long_vw outcome."""
    views: pd.DataFrame
    long_view: Dict[str, Any]


class ViewBuildError(RuntimeError):
    """run() found an error: src_long_vw has been dropped. The full results
    are attached, so a caller that catches this still gets them."""

    def __init__(self, message: str, views: pd.DataFrame, long_view: Dict[str, Any]):
        super().__init__(message)
        self.views = views
        self.long_view = long_view


class ViewManager:
    """Builds the src_*_vw views of the sources in cfg_source_tbl, then
    src_long_vw. See the module docstring for the rules.

    Usage:
        vm = ViewManager(
            bq_client=bq_client,
            dataset_id="my-project.my_dataset",
            ref_m49_table_id="my-project.my_dataset.dim_ref_scope_m49_tbl",
            template_dir="/path/to/src2stg_view_templates",
            source_cfg_table_id="my-project.my_dataset.cfg_source_tbl",
        )
        vm.check()                          # read-only status of every cfg code
        result = vm.run()                   # every cfg code, then src_long_vw
        result = vm.run(["faostat_qcl"])    # only that view, then src_long_vw
    """

    def __init__(
        self,
        bq_client: bigquery.Client,
        dataset_id: str,
        ref_m49_table_id: str,
        template_dir: str,
        source_cfg_table_id: str,
        start_year: int = DEFAULT_START_YEAR,
    ):
        """
        dataset_id: full dataset id (`project.dataset`) holding the
            `src_*_exttbl` external tables, the `src_*_vw` views and
            `src_long_vw`.
        ref_m49_table_id: full table id of the m49 reference table.
        template_dir: folder holding the `{afs_source_code}.sql` templates.
        source_cfg_table_id: full table id of `cfg_source_tbl`, the list
            of sources.
        start_year: first afs_year kept in src_long_vw.
        """
        self.bq_client = bq_client
        self.dataset_id = _full_id(dataset_id, 2, "dataset_id")
        self.ref_m49_table_id = _full_id(ref_m49_table_id, 3, "ref_m49_table_id")
        self.source_cfg_table_id = _full_id(source_cfg_table_id, 3, "source_cfg_table_id")
        self.start_year = int(start_year)
        self.template_dir = Path(template_dir)
        if not self.template_dir.is_dir():
            raise FileNotFoundError(f"Template directory not found: {self.template_dir}")

    # ------------------------------------------------------------------
    # Small helpers
    # ------------------------------------------------------------------

    @property
    def long_view_id(self) -> str:
        return f"{self.dataset_id}.{LONG_VIEW_NAME}"

    def list_templates(self) -> List[str]:
        """afs_source_code of every template in the template folder."""
        return sorted(p.stem for p in self.template_dir.glob("*.sql"))

    @staticmethod
    def _code_problem(code: str) -> str:
        """Why a code can't be used in table names ('' if it can)."""
        if not _CODE_RE.match(code or ""):
            return f"Invalid afs_source_code {code!r}: lowercase letters, digits and underscores only"
        if code in RESERVED_CODES:
            return f"Reserved afs_source_code {code!r}: its view would be {LONG_VIEW_NAME}"
        return ""

    def _resolve(self, code: str) -> Dict[str, Any]:
        """External table, target view (full ids) and template path of a
        code. Raises on an invalid / reserved code."""
        problem = self._code_problem(code)
        if problem:
            raise ValueError(problem)
        return {
            "source_table": f"{self.dataset_id}.{SOURCE_TABLE_PATTERN.format(code=code)}",
            "target_view": f"{self.dataset_id}.{TARGET_VIEW_PATTERN.format(code=code)}",
            "ref_m49_table": self.ref_m49_table_id,
            "template_path": self.template_dir / TEMPLATE_PATTERN.format(code=code),
        }

    def _existing_tables(self) -> set:
        """Short names of every table / view in dataset_id."""
        return {t.table_id for t in self.bq_client.list_tables(self.dataset_id)}

    def _load_cfg_codes(self) -> List[str]:
        """Every non-null, non-blank afs_source_code of cfg_source_tbl."""
        df = self.bq_client.query(f"""
        SELECT DISTINCT afs_source_code
        FROM `{self.source_cfg_table_id}`
        WHERE afs_source_code IS NOT NULL
        """).to_dataframe()
        return sorted({str(c).strip() for c in df["afs_source_code"] if str(c).strip()})

    @staticmethod
    def _select(afs_source_codes: Union[None, str, Iterable[str]], cfg_codes: List[str]) -> List[str]:
        """None -> every cfg code; a code or a list -> those codes
        (de-duplicated, in order). Raises ValueError if any isn't in
        cfg_source_tbl."""
        if afs_source_codes is None:
            return list(cfg_codes)
        if isinstance(afs_source_codes, str):
            afs_source_codes = [afs_source_codes]
        codes = list(dict.fromkeys(str(c).strip() for c in afs_source_codes))
        unknown = [c for c in codes if c not in set(cfg_codes)]
        if unknown:
            raise ValueError(f"afs_source_code not in cfg_source_tbl: {unknown}")
        return codes

    def _render(self, code: str) -> str:
        """Read the code's template file and return the filled SQL."""
        text = self._resolve(code)["template_path"].read_text(encoding="utf-8")
        return self.render_sql(text, code)

    def _execute(self, sql: str) -> None:
        self.bq_client.query(sql).result()

    # ------------------------------------------------------------------
    # Step 1 — status of every cfg code (read-only)
    # ------------------------------------------------------------------

    def _check_rows(self, afs_source_codes: Union[None, str, Iterable[str]]) -> List[Dict[str, Any]]:
        cfg_codes = self._load_cfg_codes()
        selected = set(self._select(afs_source_codes, cfg_codes))  # raises before anything else
        existing = self._existing_tables()

        rows = []
        for code in cfg_codes:
            problem = self._code_problem(code)
            template_existed = (
                not problem
                and (self.template_dir / TEMPLATE_PATTERN.format(code=code)).is_file()
            )
            rows.append({
                "afs_source_code": code,
                "src_tbl_existed": SOURCE_TABLE_PATTERN.format(code=code) in existing,
                "template_existed": bool(template_existed),
                "src_vw_existed": TARGET_VIEW_PATTERN.format(code=code) in existing,
                "in_long_vw": bool(template_existed),
                "selected": code in selected,
                "action": "",
                "status": "",
                "message": problem,
            })
        return rows

    def check(self, afs_source_codes: Union[None, str, Iterable[str]] = None) -> pd.DataFrame:
        """Read-only: one row per cfg_source_tbl code with what exists
        (exttbl, template, view), whether it belongs in src_long_vw and
        whether it's selected. Raises ValueError if a given code isn't in
        cfg_source_tbl. Nothing is written."""
        df = pd.DataFrame(self._check_rows(afs_source_codes), columns=RESULT_COLUMNS)
        print(f"{len(df)} source(s) in cfg_source_tbl: "
              f"{int(df['src_tbl_existed'].sum())} with exttbl, "
              f"{int(df['template_existed'].sum())} with template (= in {LONG_VIEW_NAME}), "
              f"{int(df['src_vw_existed'].sum())} with view; {int(df['selected'].sum())} selected.")
        return df

    # ------------------------------------------------------------------
    # Steps 2-3 — build the selected views, then src_long_vw
    # ------------------------------------------------------------------

    def _build_view(self, row: Dict[str, Any]) -> None:
        """Build one selected code's view, filling row's action / status /
        message. Never raises."""
        code = row["afs_source_code"]
        if row["message"]:  # invalid / reserved code
            row["status"] = "FAILED"
        elif not row["template_existed"]:
            row["status"] = "SKIPPED"
            row["message"] = f"No template: not built, not in {LONG_VIEW_NAME}"
        elif not row["src_tbl_existed"]:
            row["status"] = "FAILED"
            row["message"] = f"External table not found: {SOURCE_TABLE_PATTERN.format(code=code)}"
        else:
            row["action"] = "REPLACE" if row["src_vw_existed"] else "CREATE"
            try:
                self._execute(self._render(code))
                row["status"] = "SUCCESS"
            except Exception as exc:  # noqa: BLE001 - one view failing doesn't stop the others
                row["status"], row["message"] = "FAILED", f"{type(exc).__name__}: {exc}"
        print(f"{code} -> {(row['action'] + ' ') if row['action'] else ''}{row['status']}"
              + (f": {row['message']}" if row["status"] in ("FAILED", "SKIPPED") else ""))

    def long_view_sql(self, codes: Optional[List[str]] = None) -> str:
        """The CREATE OR REPLACE VIEW statement of src_long_vw over the
        src_vw of `codes` (default: every cfg code with a template).
        Nothing is executed. UNION ALL is positional: every src_vw must
        have the same columns in the same order."""
        if codes is None:
            codes = [r["afs_source_code"] for r in self._check_rows(None) if r["in_long_vw"]]
        if not codes:
            raise ValueError(f"No source to put in {LONG_VIEW_NAME}.")
        selects = [
            f"SELECT * FROM `{self.dataset_id}.{TARGET_VIEW_PATTERN.format(code=c)}` "
            f"WHERE afs_year >= {self.start_year}"
            for c in sorted(codes)
        ]
        return f"CREATE OR REPLACE VIEW `{self.long_view_id}` AS\n" + "\nUNION ALL\n".join(selects)

    def _drop_long_view(self) -> str:
        """Drop src_long_vw (if it exists). Returns '' or the drop error."""
        try:
            self.bq_client.delete_table(self.long_view_id, not_found_ok=True)
            return ""
        except Exception as exc:  # noqa: BLE001 - reported with the original error
            return f"; dropping {LONG_VIEW_NAME} also failed: {type(exc).__name__}: {exc}"

    def _fail(self, rows: List[Dict[str, Any]], long_view: Dict[str, Any], problems: List[str]):
        """Drop src_long_vw, record why, raise ViewBuildError."""
        drop_error = self._drop_long_view()
        long_view["status"] = "DROPPED"
        long_view["message"] = "; ".join(problems) + drop_error
        print(f"ERROR: {LONG_VIEW_NAME} dropped: {long_view['message']}")
        raise ViewBuildError(
            f"{LONG_VIEW_NAME} dropped: {long_view['message']}",
            pd.DataFrame(rows, columns=RESULT_COLUMNS),
            long_view,
        )

    def run(self, afs_source_codes: Union[None, str, Iterable[str]] = None) -> ViewRunResult:
        """Build the views of afs_source_codes (None = every cfg code),
        then src_long_vw — see the module docstring. No confirmation.

        Raises ValueError (nothing written) if a given code isn't in
        cfg_source_tbl. Raises ViewBuildError (src_long_vw dropped, full
        results attached) on any error; otherwise returns
        ViewRunResult(views, long_view).
        """
        rows = self._check_rows(afs_source_codes)

        # Step 2 — the selected views
        for row in rows:
            if row["selected"]:
                self._build_view(row)
            else:
                row["status"] = "NOT_SELECTED"

        existing = self._existing_tables()
        for row in rows:
            row["src_vw_existed"] = TARGET_VIEW_PATTERN.format(code=row["afs_source_code"]) in existing

        counts = pd.Series([r["status"] for r in rows if r["selected"]]).value_counts().to_dict()
        print(f"\nViews: {sum(r['selected'] for r in rows)} selected — "
              + ", ".join(f"{s}: {counts.get(s, 0)}" for s in ("SUCCESS", "SKIPPED", "FAILED")))

        no_template = [r["afs_source_code"] for r in rows if not r["template_existed"] and not r["message"]]
        if no_template:
            print(f"WARNING: {len(no_template)} source(s) have no template and are not in "
                  f"{LONG_VIEW_NAME}: {no_template}")

        # Step 3 — src_long_vw
        required = [r for r in rows if r["in_long_vw"]]
        long_view: Dict[str, Any] = {
            "target_view": self.long_view_id,
            "n_views": len(required),
            "status": "",
            "message": "",
        }

        problems = []
        failed = [r["afs_source_code"] for r in rows if r["status"] == "FAILED"]
        if failed:
            problems.append(f"{len(failed)} source(s) FAILED: {failed}")
        no_tbl = [r["afs_source_code"] for r in required if not r["src_tbl_existed"]]
        if no_tbl:
            problems.append(f"no exttbl for {no_tbl}")
        no_vw = [r["afs_source_code"] for r in required if not r["src_vw_existed"]]
        if no_vw:
            problems.append(f"no src_vw for {no_vw}")
        if not required:
            problems.append("no source in cfg_source_tbl has a template")
        if problems:
            self._fail(rows, long_view, problems)

        try:
            self._execute(self.long_view_sql([r["afs_source_code"] for r in required]))
        except Exception as exc:  # noqa: BLE001 - turned into ViewBuildError below
            self._fail(rows, long_view, [f"creating it failed: {type(exc).__name__}: {exc}"])

        long_view["status"] = "SUCCESS"
        long_view["message"] = f"{len(required)} src_vw"
        print(f"{LONG_VIEW_NAME} -> SUCCESS ({len(required)} src_vw)")
        return ViewRunResult(pd.DataFrame(rows, columns=RESULT_COLUMNS), long_view)

    # ------------------------------------------------------------------
    # Render a template string (for manual testing in the BigQuery console)
    # ------------------------------------------------------------------

    def render_sql(self, template: str, afs_source_code: str) -> str:
        """Fill the placeholders of a SQL template string for the given
        afs_source_code and return the full SQL (including CREATE OR
        REPLACE VIEW). Pure string processing: no file is read and
        BigQuery is not contacted."""
        names = self._resolve(afs_source_code)
        values = {
            "target_view": f"`{names['target_view']}`",
            "source_table": f"`{names['source_table']}`",
            "ref_m49_table": f"`{names['ref_m49_table']}`",
        }

        def _sub(m: re.Match) -> str:
            key = m.group(1)
            if key not in values:
                raise KeyError(f"Unknown placeholder in template: {{{{ {key} }}}}")
            return values[key]

        return _PLACEHOLDER_RE.sub(_sub, template)
