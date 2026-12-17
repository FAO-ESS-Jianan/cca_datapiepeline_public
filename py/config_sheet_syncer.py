# -*- coding: utf-8 -*-
"""config_sheet_syncer.py

ConfigSheetSyncer — shared class for syncing a Google Sheet <-> BigQuery
config table pair.

Used by multiple Colab notebooks (e.g. the source-config sync notebook
and the stage-config notebook) — each notebook does its own auth/client
bootstrapping and env config, then instantiates `ConfigSheetSyncer` with
the constructor arguments that fit its use case. Both follow the same
"edit main directly" workflow:

    pull (cfg_table -> Sheet) -> manual edit in Sheet -> push (Sheet -> cfg_table)

    - row_key_column: which column uniquely identifies a row, used when
      comparing Sheet vs. cfg_table rows in validate(). Defaults to
      "code"; pass a different column (e.g. "afs_source_code",
      "afs_uid") if that's not the right key for a given sheet.

Backup / restore of the whole workbook (both configs share one Google
workbook, so these work on the workbook, not on one worksheet):

    ConfigSheetSyncer.backup_workbook(spreadsheet, backup_dir)
        every worksheet -> one local Excel file (one tab per worksheet)
    ConfigSheetSyncer.restore_workbook(gs_client, spreadsheet_url, xlsx_path)
        that Excel file -> the Google workbook at spreadsheet_url

Environment-free: the spreadsheet, worksheet names and both BigQuery
table ids are passed in by the caller. Table ids are always full ids
(`project.dataset.table`), like the pipeline modules.

See the class and method docstrings below for full details.
"""

from __future__ import annotations

import os
import re
from datetime import datetime
from typing import Any, Dict, List, Optional

import gspread
import pandas as pd
from google.cloud import bigquery
from google.api_core.exceptions import NotFound


def _full_id(value: str, n_parts: int, label: str) -> str:
    """Strip backticks/whitespace and check that `value` is a full id:
    `project.dataset` (n_parts=2) or `project.dataset.table` (n_parts=3)."""
    value = (value or "").strip().strip("`")
    if len(value.split(".")) < n_parts:
        shape = "project.dataset" if n_parts == 2 else "project.dataset.table"
        raise ValueError(f"{label} must be a full id ({shape}), got {value!r}")
    return value


# Backup file: tab with information about the backup itself. It is skipped
# on restore. Starts with "_" so it can't clash with a config worksheet.
BACKUP_INFO_SHEET = "_backup_info"

# Characters Excel doesn't allow in a sheet name, and its length limit.
_EXCEL_BAD_SHEET_CHARS = re.compile(r"[\[\]:*?/\\]")
_EXCEL_MAX_SHEET_NAME = 31


class ConfigSheetSyncer:
    """Manages the data flow between a Google Sheet (human-edited config)
    and a BigQuery config table, including pre-sync validation and a
    sync log.

    This is the SAME class used for both the "source" config sync and the
    "stage" config sync — the two use cases differ only in the
    constructor arguments (sheet/table names, and row_key_column, the
    column that uniquely identifies a row when comparing Sheet vs.
    cfg_table row-by-row).

    Each instance is bound to:
        - one worksheet (where a human edits config)
        - one log worksheet (records this instance's pull/push history)
        - one BigQuery native table (the landed config table)

    Create multiple instances to manage different configs (source cfg,
    stage cfg, ...) independently.

    Usage:
        syncer = ConfigSheetSyncer(
            bq_client=bq_client,
            cfg_table_id="my-project.my_dataset.cfg_source_tbl",
            external_cfg_table_id="my-project.my_dataset.cfg_source_gstbl",
            spreadsheet=gs_workbook,
            main_sheet_name="1.source_main",
            log_sheet_name="1.source_log",
            row_key_column="afs_source_code",
        )
        syncer.pull()   # cfg_table -> Sheet
        syncer.push()   # Sheet -> external table -> cfg_table
    """

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------
    def __init__(
        self,
        bq_client: bigquery.Client,
        cfg_table_id: str,
        external_cfg_table_id: str,
        spreadsheet: gspread.Spreadsheet,
        main_sheet_name: str,
        log_sheet_name: str,
        row_key_column: str = "code",
    ):
        """
        Args:
            bq_client: BigQuery Client.
            cfg_table_id: full id of the internal cfg table (the frozen
                snapshot the pipelines read), e.g.
                "my-project.my_dataset.cfg_source_tbl".
            external_cfg_table_id: full id of the external table that
                points at the Sheet, e.g.
                "my-project.my_dataset.cfg_source_gstbl".
            spreadsheet: a gspread Spreadsheet object (multiple instances
                can share the same Spreadsheet and just point at different
                worksheets).
            main_sheet_name: worksheet name this instance edits, e.g. "main".
            log_sheet_name: this instance's dedicated log worksheet name.
            row_key_column: the column used as a unique row key when
                comparing Sheet vs. cfg_table rows in validate(). Defaults
                to "code"; pass something like "afs_source_code" or
                "afs_uid" for configs that use a different key.
        """
        self.bq_client = bq_client
        self.cfg_table_id = _full_id(cfg_table_id, 3, "cfg_table_id")
        self.external_cfg_table_id = _full_id(external_cfg_table_id, 3, "external_cfg_table_id")
        self.sh = spreadsheet
        self.row_key_column = row_key_column

        self.main_sheet_name = main_sheet_name
        self.log_sheet_name = log_sheet_name

        # 1. Main worksheet handle. Intentionally NOT auto-created: if the
        #    name is wrong or the sheet doesn't exist, we want a loud error
        #    instead of silently creating an empty sheet that could be
        #    mistaken for real config data.
        self.main_ws = self.sh.worksheet(self.main_sheet_name)

        # 2. Log worksheet handle.
        self.log_ws = self._init_or_get_log_worksheet()

    # ------------------------------------------------------------------
    # Small internal helpers
    # ------------------------------------------------------------------
    def _table_exists(self, table_id: str) -> bool:
        try:
            self.bq_client.get_table(table_id)
            return True
        except NotFound:
            return False

    def _init_or_get_log_worksheet(self) -> gspread.Worksheet:
        """[Internal] Get the log worksheet, creating it with headers if missing.

        Log schema (only records the sync action itself, no business data):
            execution_time | direction | sheet_name | cfg_table | status | detail
        """
        try:
            return self.sh.worksheet(self.log_sheet_name)
        except gspread.exceptions.WorksheetNotFound:
            print(f"Creating new log worksheet: '{self.log_sheet_name}'...")
            log_ws = self.sh.add_worksheet(
                title=self.log_sheet_name, rows=1000, cols=10
            )
            headers = [
                "execution_time",
                "direction",     # "pull" (tbl->Sheet) or "push" (Sheet->tbl)
                "sheet_name",
                "cfg_table",
                "status",        # SUCCESS / FAILED / SKIPPED
                "detail",        # row count, error message, etc.
            ]
            log_ws.append_row(headers)
            return log_ws

    def _log_sync(self, direction: str, status: str, detail: str = ""):
        """Record one pull / push log entry."""
        execution_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        log_row = [
            execution_time,
            direction,
            self.main_sheet_name,
            self.cfg_table_id,
            status,
            detail,
        ]
        self.log_ws.append_row(log_row)
        print(f"[Log] Recorded a '{direction}' entry in '{self.log_sheet_name}'")

    # ------------------------------------------------------------------
    # Raw reads (no cleaning / indexing / filtering)
    # ------------------------------------------------------------------
    def get_cfg_dataframe(self, raw_strings: bool = True) -> pd.DataFrame:
        """Read the main worksheet into a DataFrame, with no processing.

        Args:
            raw_strings: if True (default), read every cell as a plain
                string via get_all_values() (header = first row). This
                avoids gspread's get_all_records(), which auto-casts
                numeric-looking cells to int/float and would silently turn
                a value like "007" into the integer 7, dropping the
                leading zeros. Set raw_strings=False to use
                get_all_records() instead and let gspread infer types.

        Returns:
            The DataFrame as read from the Sheet.
        """
        if raw_strings:
            values = self.main_ws.get_all_values()
            df = pd.DataFrame(values[1:], columns=values[0]) if values else pd.DataFrame()
        else:
            records = self.main_ws.get_all_records()
            df = pd.DataFrame(records)
        return df

    def get_cfg_dataframe_from_bq(self) -> pd.DataFrame:
        """Query the full cfg_table (BQ) into a DataFrame, with no processing."""
        return self.bq_client.query(f"SELECT * FROM `{self.cfg_table_id}`").result().to_dataframe()

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------
    def _validate_dataframe(self, df: pd.DataFrame, source_name: str) -> list:
        """Basic checks: not empty, no blank column names, no duplicate column names.

        Returns:
            A list of issue strings; an empty list means the check passed.
        """
        issues = []

        if df.empty:
            issues.append(f"{source_name} is empty (no data rows)")
            return issues

        cols = list(df.columns)

        empty_cols = [i for i, c in enumerate(cols) if str(c).strip() == ""]
        if empty_cols:
            issues.append(f"{source_name} has blank column name(s) at position(s) (0-based): {empty_cols}")

        seen: Dict[str, int] = {}
        dup_cols = set()
        for c in cols:
            seen[c] = seen.get(c, 0) + 1
            if seen[c] > 1:
                dup_cols.add(c)
        if dup_cols:
            issues.append(f"{source_name} has duplicate column name(s): {sorted(dup_cols)}")

        return issues

    def _compare_schema_and_rows(
        self, sheet_df: pd.DataFrame, bq_df: pd.DataFrame
    ) -> list:
        """Compare Sheet vs. cfg_table column structure, and row-level
        differences keyed on self.row_key_column.

        Returns:
            A list of informational notes. These differences aren't
            necessarily "errors", but are worth surfacing before a sync.
        """
        notes = []

        # --- Column structure ---
        sheet_cols = set(sheet_df.columns)
        bq_cols = set(bq_df.columns)

        only_in_sheet_cols = sheet_cols - bq_cols
        only_in_bq_cols = bq_cols - sheet_cols

        if only_in_sheet_cols or only_in_bq_cols:
            notes.append("Column structure differs:")
            if only_in_sheet_cols:
                notes.append(f"    Columns only in Sheet: {sorted(only_in_sheet_cols)}")
            if only_in_bq_cols:
                notes.append(f"    Columns only in cfg_table: {sorted(only_in_bq_cols)}")
        else:
            notes.append("Column structure matches")

        # --- Row differences (keyed on row_key_column) ---
        key_col = self.row_key_column
        if key_col not in sheet_df.columns or key_col not in bq_df.columns:
            notes.append(f"Cannot compare rows: '{key_col}' column is missing from Sheet or cfg_table")
            return notes

        sheet_keys = set(sheet_df[key_col].astype(str))
        bq_keys = set(bq_df[key_col].astype(str))

        only_in_sheet_rows = sheet_keys - bq_keys
        only_in_bq_rows = bq_keys - sheet_keys

        if only_in_sheet_rows or only_in_bq_rows:
            notes.append(f"Row content differs (compared on '{key_col}'):")
            if only_in_sheet_rows:
                notes.append(f"    '{key_col}' values only in Sheet: {sorted(only_in_sheet_rows)}")
            if only_in_bq_rows:
                notes.append(f"    '{key_col}' values only in cfg_table: {sorted(only_in_bq_rows)}")
        else:
            notes.append(f"Row content matches (same set of '{key_col}' values on both sides)")

        return notes

    def validate(self) -> dict:
        """Standalone pre-sync validation — can be called any time on its
        own. Performs no sync action.

        Checks:
            - hard_issues: is Sheet / cfg_table empty, blank/duplicate column names
            - notes: Sheet vs. cfg_table column structure and row-level differences

        Returns:
            {
                "sheet_df": DataFrame,
                "bq_df": DataFrame,
                "hard_issues": list[str],   # non-empty means there's a hard problem
                "notes": list[str],         # informational only, doesn't block syncing
            }
        """
        print("[Validate] Starting validation ...")

        sheet_df = self.get_cfg_dataframe()
        bq_df = self.get_cfg_dataframe_from_bq()

        hard_issues = []
        hard_issues += self._validate_dataframe(sheet_df, "Sheet")
        hard_issues += self._validate_dataframe(bq_df, "cfg_table")

        if hard_issues:
            print("[Validate] Found the following problem(s), please fix first:")
            for issue in hard_issues:
                print(f"    - {issue}")
            return {
                "sheet_df": sheet_df,
                "bq_df": bq_df,
                "hard_issues": hard_issues,
                "notes": [],
            }

        notes = self._compare_schema_and_rows(sheet_df, bq_df)
        print("[Validate] Sheet vs. cfg_table diff report:")
        for note in notes:
            print(f"    {note}")

        print("[Validate] Basic validation passed (not empty, valid column names)")
        return {
            "sheet_df": sheet_df,
            "bq_df": bq_df,
            "hard_issues": hard_issues,
            "notes": notes,
        }

    # ------------------------------------------------------------------
    # pull: cfg_table (BQ) -> Sheet
    # ------------------------------------------------------------------
    def pull(self, force: bool = False):
        """cfg_table -> Sheet (read everything, overwrite the worksheet).

        Workflow stage: before a human starts editing the Sheet, pull down
        the latest state from cfg_table (e.g. after a pipeline run updated
        it), so the Sheet reflects the current state.

        Args:
            force: True skips validation entirely and syncs directly.
                False (default) calls validate() first, and aborts if
                hard_issues are found.
        """
        if force:
            bq_df = self.get_cfg_dataframe_from_bq()
        else:
            result = self.validate()
            if result["hard_issues"]:
                self._log_sync("pull", "FAILED", detail="; ".join(result["hard_issues"]))
                raise ValueError(f"pull() validation failed: {result['hard_issues']}")
            bq_df = result["bq_df"]

        print(
            f"[Pull] Syncing {self.cfg_table_id} -> '{self.main_sheet_name}' ..."
            + (" (force=True, validation skipped)" if force else "")
        )
        try:
            df = bq_df.astype(object).where(pd.notnull(bq_df), "")
            # DataFrame.map (pandas >= 2.1) replaces the deprecated applymap.
            df = df.map(lambda v: str(v) if not isinstance(v, (str, int, float, bool)) else v)

            values = [df.columns.tolist()] + df.values.tolist()
            self.main_ws.clear()
            self.main_ws.update(values, value_input_option="USER_ENTERED")

            print(f"[Pull] Done. Wrote {len(df)} rows back to '{self.main_sheet_name}'")
            self._log_sync("pull", "SUCCESS", detail=f"{len(df)} rows" + (" (forced)" if force else ""))

        except Exception as e:
            print(f"[Pull] Failed: {e}")
            self._log_sync("pull", "FAILED", detail=str(e))
            raise

    # ------------------------------------------------------------------
    # External table: Sheet -> BQ external table (schema pointer only)
    # ------------------------------------------------------------------
    def create_external_table(self, external_cfg_table_id: Optional[str] = None):
        """Create/replace the BQ external table (GOOGLE_SHEETS source)
        pointing at this worksheet.

        This is a standalone, public method — push() does NOT call it
        automatically. Call it by hand the first time you set things up,
        or whenever the Sheet's URL/worksheet/column structure changes.

        No autodetect: autodetect would drop any column that's entirely
        empty from the inferred schema, silently making that column
        "disappear" from BQ. Instead, this reads the Sheet's header row
        explicitly and builds the schema column by column, all as STRING,
        so every column (even an entirely empty one) is preserved.

        Args:
            external_cfg_table_id: overrides the external table's full id
                (defaults to the one given to the constructor). If passed,
                also updates self.external_cfg_table_id, so subsequent
                push() calls use it too.
        """
        if external_cfg_table_id:
            self.external_cfg_table_id = _full_id(external_cfg_table_id, 3, "external_cfg_table_id")

        sheet_url = self.sh.url

        # Read the Sheet's header row (not autodetect) and build a STRING
        # schema column by column.
        header_row = self.main_ws.row_values(1)
        schema = []
        name_counts: Dict[str, int] = {}
        for i, raw_name in enumerate(header_row):
            name = str(raw_name).strip()
            if not name:
                # Blank header — give it a placeholder name so this
                # column's position isn't lost.
                name = f"col_{i + 1}"
            if name in name_counts:
                name_counts[name] += 1
                name = f"{name}_{name_counts[name]}"
            else:
                name_counts[name] = 0
            schema.append(bigquery.SchemaField(name, "STRING"))

        external_config = bigquery.ExternalConfig("GOOGLE_SHEETS")
        external_config.source_uris = [sheet_url]
        external_config.options.skip_leading_rows = 1
        # range selects which worksheet (tab) to read
        external_config.options.range = self.main_sheet_name
        external_config.autodetect = False

        table = bigquery.Table(self.external_cfg_table_id, schema=schema)
        table.external_data_configuration = external_config

        self.bq_client.delete_table(self.external_cfg_table_id, not_found_ok=True)
        created = self.bq_client.create_table(table)
        print(f"External table ready: {created.full_table_id} -> {sheet_url} ({self.main_sheet_name})")
        print(f"   Schema ({len(schema)} columns, all STRING): {[f.name for f in schema]}")
        return created

    # ------------------------------------------------------------------
    # push: Sheet -> external table -> cfg_table (BQ)
    # ------------------------------------------------------------------
    def push(self, force: bool = False):
        """Sheet -> external table -> cfg_table (CREATE OR REPLACE; schema
        fully follows the Sheet).

        Requires the external table to already exist (set up ahead of
        time via create_external_table()). push() itself does NOT
        create/refresh the external table — it only runs:
            CREATE OR REPLACE TABLE cfg_table AS SELECT * FROM ext_table

        This means cfg_table's column structure is fully aligned with the
        external table (i.e. whatever it looked like the last time
        create_external_table() ran). If you've added/removed Sheet
        columns, call create_external_table() again first to refresh the
        external table, then push() — otherwise the structural change
        won't take effect. Editing cell values only (no structural
        change) is unaffected, since the external table reads the Sheet
        live.

        Workflow stage: after a human finishes editing the Sheet, push
        it to cfg_table.

        Args:
            force: True skips validation entirely and syncs directly.
                False (default) calls validate() first, and aborts if
                hard_issues are found.
        """
        if not force:
            result = self.validate()
            if result["hard_issues"]:
                self._log_sync("push", "FAILED", detail="; ".join(result["hard_issues"]))
                raise ValueError(f"push() validation failed: {result['hard_issues']}")

        print(
            f"[Push] Syncing '{self.main_sheet_name}' -> {self.cfg_table_id} ..."
            + (" (force=True, validation skipped)" if force else "")
        )
        try:
            query = f"""
                CREATE OR REPLACE TABLE `{self.cfg_table_id}` AS
                SELECT * FROM `{self.external_cfg_table_id}`
            """
            job = self.bq_client.query(query)
            job.result()  # wait for completion

            row_count = self.bq_client.get_table(self.cfg_table_id).num_rows
            print(f"[Push] Done. '{self.cfg_table_id}' now matches the external table ({row_count} rows)")
            self._log_sync("push", "SUCCESS", detail=f"{row_count} rows" + (" (forced)" if force else ""))

        except Exception as e:
            print(f"[Push] Failed: {e}")
            self._log_sync("push", "FAILED", detail=str(e))
            raise

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------
    def check_tables_exist(self) -> Dict[str, bool]:
        """Read-only sanity check: do the external and internal cfg
        tables exist yet?"""
        result = {
            table_id: self._table_exists(table_id)
            for table_id in (self.external_cfg_table_id, self.cfg_table_id)
        }
        for table_id, exists in result.items():
            print(f"Table '{table_id}' {'exists' if exists else 'does NOT exist'}.")
        return result

    # ------------------------------------------------------------------
    # Backup / restore of the whole workbook (local Excel file)
    # ------------------------------------------------------------------
    @staticmethod
    def backup_workbook(
        spreadsheet: gspread.Spreadsheet,
        backup_dir: str = "back_up",
        file_prefix: Optional[str] = None,
    ) -> str:
        """Read-only on the Google side. Saves every worksheet of
        `spreadsheet` into one local Excel file, one tab per worksheet,
        in the same order, plus a `_backup_info` tab (source URL, time,
        worksheet list).

        Cells are saved as the text the Sheet shows (get_all_values()),
        every cell as a string, so leading zeros and codes are kept as
        they are. Formulas, formatting, colors, filters and data
        validation are NOT saved: only the values.

        Args:
            spreadsheet: the gspread Spreadsheet to back up.
            backup_dir: local folder for the file; created if missing.
            file_prefix: start of the file name. Defaults to the
                spreadsheet title.

        Returns:
            The path of the file written:
            `{backup_dir}/{file_prefix}_YYYYMMDD_HHMMSS.xlsx`.
        """
        from openpyxl import Workbook  # only needed here

        worksheets = spreadsheet.worksheets()
        for ws in worksheets:
            ConfigSheetSyncer._check_excel_sheet_name(ws.title)

        now = datetime.now()
        prefix = file_prefix or spreadsheet.title
        prefix = re.sub(r"[^\w.-]+", "_", prefix).strip("_") or "workbook"
        os.makedirs(backup_dir, exist_ok=True)
        path = os.path.join(backup_dir, f"{prefix}_{now:%Y%m%d_%H%M%S}.xlsx")

        wb = Workbook()
        wb.remove(wb.active)
        summary = []
        for ws in worksheets:
            values = ws.get_all_values()
            xl = wb.create_sheet(ws.title)
            ConfigSheetSyncer._write_text_rows(xl, values)
            n_cols = max((len(r) for r in values), default=0)
            summary.append((ws.title, len(values), n_cols))
            print(f"[Backup] '{ws.title}': {len(values)} rows x {n_cols} cols")

        info = wb.create_sheet(BACKUP_INFO_SHEET)
        ConfigSheetSyncer._write_text_rows(info, [
            ["key", "value"],
            ["spreadsheet_title", spreadsheet.title],
            ["spreadsheet_url", spreadsheet.url],
            ["backup_time", now.strftime("%Y-%m-%d %H:%M:%S")],
            ["note", "Values only (as shown in the Sheet). No formulas or formatting."],
            [],
            ["worksheet", "rows", "cols"],
        ] + [[t, str(r), str(c)] for t, r, c in summary])

        wb.save(path)
        print(f"[Backup] Done: {len(worksheets)} worksheet(s) -> {path}")
        return path

    @staticmethod
    def restore_workbook(
        gs_client: gspread.Client,
        spreadsheet_url: str,
        xlsx_path: str,
        sheet_names: Optional[List[str]] = None,
        value_input_option: str = "RAW",
        confirm_apply: bool = False,
    ) -> pd.DataFrame:
        """Rebuild the worksheets of a Google workbook from a file made
        by backup_workbook().

        For each tab of the Excel file (except `_backup_info`), or only
        the tabs in `sheet_names`: the worksheet of the same name in the
        target workbook is created if missing, otherwise cleared, then
        filled with the saved values. Worksheets of the target that are
        not in the file are left alone. Nothing else is changed (no
        BigQuery table, no log row).

        Args:
            gs_client: an authorized gspread Client.
            spreadsheet_url: URL of the target Google workbook. It must
                exist already (an empty new workbook is fine) and be
                editable by the signed-in account.
            xlsx_path: the backup file.
            sheet_names: restore only these tabs. None = every tab.
            value_input_option: "RAW" (default) writes every cell as the
                saved text, so "007" stays "007". "USER_ENTERED" lets
                Google parse numbers, dates and formulas, like a person
                typing.
            confirm_apply: False (default) only prints and returns the
                plan. True writes to the Google workbook.

        Returns:
            One row per tab: sheet_name, rows, cols, action
            (CREATE / REPLACE), and status after a real run.
        """
        from openpyxl import load_workbook  # only needed here

        wb = load_workbook(xlsx_path, read_only=True, data_only=False)
        tabs = [n for n in wb.sheetnames if n != BACKUP_INFO_SHEET]
        if sheet_names is not None:
            missing = sorted(set(sheet_names) - set(tabs))
            if missing:
                raise ValueError(f"Not in the backup file: {missing}. Tabs in the file: {tabs}")
            tabs = [n for n in tabs if n in sheet_names]

        data = {name: ConfigSheetSyncer._read_text_rows(wb[name]) for name in tabs}
        wb.close()

        target = gs_client.open_by_url(spreadsheet_url)
        existing = {ws.title: ws for ws in target.worksheets()}

        plan = pd.DataFrame([
            {
                "sheet_name": name,
                "rows": len(rows),
                "cols": max((len(r) for r in rows), default=0),
                "action": "REPLACE" if name in existing else "CREATE",
                "status": None,
            }
            for name, rows in data.items()
        ])
        untouched = [t for t in existing if t not in data]

        if not confirm_apply:
            print(f"[DRY RUN] restore_workbook(): {len(plan)} worksheet(s) of '{target.title}' "
                  f"would be written from {xlsx_path}. Set confirm_apply=True to execute.")
            if untouched:
                print(f"    Left alone (not in the file): {untouched}")
            return plan

        for i, row in plan.iterrows():
            name, values = row["sheet_name"], data[row["sheet_name"]]
            n_rows, n_cols = max(row["rows"], 1), max(row["cols"], 1)
            try:
                ws = existing.get(name)
                if ws is None:
                    ws = target.add_worksheet(title=name, rows=n_rows, cols=n_cols)
                else:
                    ws.clear()
                    ws.resize(rows=n_rows, cols=n_cols)
                if values:
                    width = row["cols"]
                    padded = [r + [""] * (width - len(r)) for r in values]
                    ws.update(padded, value_input_option=value_input_option)
                plan.at[i, "status"] = "SUCCESS"
                print(f"[Restore] '{name}': {row['action']} {row['rows']} rows x {row['cols']} cols")
            except Exception as e:  # noqa: BLE001 - keep going, report per tab
                plan.at[i, "status"] = f"FAILED: {e}"
                print(f"[Restore] '{name}' FAILED: {e}")

        n_ok = int((plan["status"] == "SUCCESS").sum())
        print(f"[Restore] Done: {n_ok}/{len(plan)} worksheet(s) restored into '{target.title}' ({target.url})")
        if untouched:
            print(f"    Left alone (not in the file): {untouched}")
        return plan

    @staticmethod
    def _check_excel_sheet_name(title: str) -> None:
        """Excel refuses some sheet names that Google allows: stop before
        writing anything instead of saving a renamed tab."""
        if len(title) > _EXCEL_MAX_SHEET_NAME or _EXCEL_BAD_SHEET_CHARS.search(title) or title == BACKUP_INFO_SHEET:
            raise ValueError(
                f"Worksheet name {title!r} can't be a tab name in the Excel backup "
                f"(max {_EXCEL_MAX_SHEET_NAME} chars, none of [ ] : * ? / \\, not {BACKUP_INFO_SHEET!r}). "
                "Rename it in the Sheet first."
            )

    @staticmethod
    def _write_text_rows(xl_ws: Any, rows: List[List[str]]) -> None:
        """Write rows to an openpyxl worksheet, every cell as text. A value
        that starts with "=" is kept as text too (openpyxl would otherwise
        save it as a formula)."""
        for r, row in enumerate(rows, start=1):
            for c, value in enumerate(row, start=1):
                if value == "":
                    continue
                cell = xl_ws.cell(row=r, column=c, value=str(value))
                cell.data_type = "s"

    @staticmethod
    def _read_text_rows(xl_ws: Any) -> List[List[str]]:
        """Read an openpyxl worksheet back as rows of strings. Empty cells
        become "", trailing empty cells and rows are dropped. Values that
        are not text (e.g. a number typed into the file by hand) are
        turned into their text form."""
        rows: List[List[str]] = []
        for raw in xl_ws.iter_rows(values_only=True):
            row = ["" if v is None else ConfigSheetSyncer._cell_text(v) for v in raw]
            while row and row[-1] == "":
                row.pop()
            rows.append(row)
        while rows and not rows[-1]:
            rows.pop()
        return rows

    @staticmethod
    def _cell_text(value: Any) -> str:
        if isinstance(value, float) and value.is_integer():
            return str(int(value))
        return str(value)
