"""
elevata - Metadata-driven Data Platform Framework
Copyright © 2025-2026 Ilona Tag

This file is part of elevata.

elevata is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of
the License, or (at your option) any later version.

elevata is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with elevata. If not, see <https://www.gnu.org/licenses/>.

Contact: <https://github.com/elevata-labs/elevata>.
"""

from __future__ import annotations

import os
import json
import base64
import logging
import time
from typing import Any, Sequence
from datetime import date, datetime, time as dt_time, timezone
import time as time_module
from decimal import Decimal

try:
  from google.cloud import bigquery
  from google.api_core.exceptions import NotFound
except ImportError as exc:
  bigquery = None

from .base import SqlDialect

from metadata.rendering.expr import Expr, FuncCall
from metadata.rendering.logical_plan import LogicalUnion
from metadata.ingestion.types_map import (
  STRING, INTEGER, BIGINT, DECIMAL, FLOAT, BOOLEAN, DATE, TIME, TIMESTAMP, BINARY, UUID, JSON,
)
from metadata.materialization.logging import LOAD_RUN_LOG_REGISTRY
from metadata.rendering.dialects.keywords.bigquery import RESERVED_KEYWORDS as BIGQUERY_RESERVED_KEYWORDS


logger = logging.getLogger(__name__)
_MERGE_CLEANUP_WARNING_COLUMN = "elevata_merge_cleanup_warning"


class BigQueryExecutionEngine:
  """
  Native execution adapter for BigQuery.

  Supports query jobs, streaming inserts and grouped Parquet load jobs
  for qualified relational RAW datasets.
  """

  supports_scripted_merge = True

  def __init__(self, client: bigquery.Client, *, location: str = "EU"):
    self.client = client
    self.location = location
    # Default project used by insert_rows_json when table_id is not fully qualified.
    self.project_id = getattr(client, "project", None)

  def execute(self, sql: str) -> int | None:
    job = self.client.query(sql, location=self.location)
    result = job.result()

    # A merge cleanup error occurs after COMMIT and must not turn a committed
    # merge into a failed load. The script handles the error and returns a
    # diagnostic as its final result; report it on a best-effort basis.
    if f"AS {_MERGE_CLEANUP_WARNING_COLUMN}" in sql:
      try:
        schema = getattr(result, "schema", None)
        if isinstance(schema, (list, tuple)) and len(schema) == 1 and (
          schema[0].name == _MERGE_CLEANUP_WARNING_COLUMN
        ):
          row = next(iter(result), None)
          if row is not None:
            logger.warning("BigQuery merge committed, but snapshot cleanup failed: %s", row[0])
      except Exception:
        logger.warning("Could not read the BigQuery merge cleanup diagnostic.", exc_info=True)

    # BigQuery often does not provide an affected-row count consistently.
    try:
      return result.total_rows
    except Exception:
      return None

  def _jsonify_value(self, v: Any) -> Any:
    # google-cloud-bigquery's insert_rows_json uses json.dumps internally
    # and will fail on datetime objects unless we convert them.
    if v is None:
      return None

    if isinstance(v, datetime):
      if v.tzinfo is None:
        v = v.replace(tzinfo=timezone.utc)
      return v.isoformat()

    if isinstance(v, date):
      return v.isoformat()

    if isinstance(v, dt_time):
      return v.isoformat()

    if isinstance(v, Decimal):
      # Keep precision as string for NUMERIC
      return str(v)

    if isinstance(v, (bytes, bytearray, memoryview)):
      # The JSON streaming API expects base64 text for physical BYTES.
      # Do not decode arbitrary binary as Unicode or stringify Python bytes.
      return base64.b64encode(bytes(v)).decode("ascii")

    return v

  def _qualify_table_id(self, table_id: str) -> str:
    """
    Ensure table_id is project-qualified for insert_rows_json().
    Accepts:
      - dataset.table
      - project.dataset.table
    Returns project.dataset.table.
    """
    tid = (table_id or "").strip()
    if not tid:
      return tid

    parts = [p for p in tid.split(".") if p]

    # Already fully qualified
    if len(parts) == 3:
      return tid

    # dataset.table → qualify
    if len(parts) == 2:
      pid = getattr(self, "project_id", None) or getattr(self.client, "project", None)
      if not pid:
        raise RuntimeError(
          "BigQueryExecutionEngine requires a default project "
          "to qualify table_id "
          f"(got table_id={tid!r})"
        )
      return f"{pid}.{parts[0]}.{parts[1]}"

    # Anything else is invalid
    raise ValueError(f"Invalid BigQuery table_id: {tid!r}")

  def insert_batches(self, batch, chunks):
    """Select one native transport for a complete relational RAW load."""
    from .bigquery_raw import insert_relational_batches
    yield from insert_relational_batches(self, batch, chunks)

  def execute_many(self, insert_sql: str, params: list[tuple]) -> int:
    """
    Convert INSERT INTO ... VALUES (?, ?, ...) into BigQuery streaming insert.

    Assumption: insert_sql is of the form:
      INSERT INTO `dataset`.`table` (`c1`, `c2`, ...) VALUES (?, ?, ...);
    """
    s = insert_sql.strip().rstrip(";")

    prefix = "INSERT INTO"
    idx = s.upper().find(prefix)
    if idx == -1:
      raise ValueError(f"BigQuery execute_many could not parse INSERT statement:\n{insert_sql}")

    after_into = s[idx + len(prefix):].lstrip()

    paren = after_into.find("(")
    if paren == -1:
      raise ValueError(f"BigQuery execute_many could not find column list in:\n{insert_sql}")

    table_part = after_into[:paren].strip()
    rest = after_into[paren + 1:]

    close = rest.find(")")
    if close == -1:
      raise ValueError(f"BigQuery execute_many could not parse column list in:\n{insert_sql}")

    cols_raw = rest[:close]

    # Normalize: `raw`.`raw_aw1_product` -> raw.raw_aw1_product
    table_id = (
      table_part
        .replace("`", "")
        .replace('"', "")
        .replace("[", "")
        .replace("]", "")
        .replace(" ", "")
    )
    table_id = self._qualify_table_id(table_id)

    cols = [c.strip().strip("`\"[]") for c in cols_raw.split(",")]

    rows = []
    for tup in params:
      row = {}
      for i, col in enumerate(cols):
        row[col] = self._jsonify_value(tup[i])
      rows.append(row)

    # BigQuery can be briefly eventually-consistent between CREATE TABLE (query job)
    # and streaming inserts (insertAll). If we just created the table, insertAll may
    # return 404 for a short window. Retry a few times.
    attempts = 8
    for i in range(attempts):
      try:
        # Extra guard: if table was just dropped/recreated, wait until get_table sees it.
        # (insertAll can 404 even though CREATE TABLE job finished)
        if i > 0:
          try:
            self.client.get_table(table_id)
          except Exception:
            # still not visible -> continue retry/backoff
            pass

        errors = self.client.insert_rows_json(table_id, rows)
        if errors:
          raise RuntimeError(f"BigQuery insert_rows_json failed: {errors}")
        return len(rows)
      except NotFound as exc:

        if i == attempts - 1:
          raise
        time_module.sleep(0.5 * (2 ** i))
      except Exception as exc:
        # Some wrappers surface 404 without raising NotFound directly.
        msg = str(exc).lower()
        if "not found" in msg and i < attempts - 1:
          time_module.sleep(0.5 * (2 ** i))
          continue
        raise

    return len(rows)

  def execute_scalar(self, sql: str):
    """
    Execute a SELECT returning a single value (first column of first row).
    Returns None if no row is returned.
    """
    job = self.client.query(sql, location=self.location)
    result = job.result()
    row = next(iter(result), None)
    if row is None:
      return None
    return row[0]

  def fetch_all(self, sql: str) -> list[tuple]:
    """
    Execute a SELECT and return all rows as tuples.
    """
    job = self.client.query(sql, location=self.location)
    result = job.result()
    return [tuple(r) for r in result]


class BigQueryDialect(SqlDialect):
  """
  BigQuery SQL dialect with native query execution, scripted atomic merge,
  dataset/table provisioning, physical contract discovery and RAW ingestion.
  """

  # ---------------------------------------------------------------------------
  # 1. Class meta / capabilities
  # ---------------------------------------------------------------------------
  DIALECT_NAME = "bigquery"
  RESERVED_KEYWORDS = BIGQUERY_RESERVED_KEYWORDS

  # Each INSERT is a separate BigQuery query job. Larger batches reduce job
  # overhead; keep the rendered SQL well below the 1 MB unresolved query limit.
  CALENDAR_INSERT_BATCH_SIZE = 1000
  CALENDAR_INSERT_MAX_ROWS = 1000
  CALENDAR_INSERT_MAX_SQL_BYTES = 512 * 1024

  @property
  def supports_merge(self) -> bool:
    """BigQuery supports a native MERGE statement."""
    return True

  @property
  def supports_alter_column_type(self) -> bool:
    return True

  @property
  def supports_delete_detection(self) -> bool:
    """BigQuery supports delete detection via DELETE + NOT EXISTS."""
    return True

  def get_execution_engine(self, system) -> BigQueryExecutionEngine:
    """
    Create a BigQuery execution engine.

    The target system may optionally define a project.
    """
    if bigquery is None:
      raise RuntimeError(
        "BigQuery support requires the 'google-cloud-bigquery' package. "
        "Install it via: pip install -r requirements/bigquery.txt"
      )

    project = (
      getattr(system, "project", None)
      or os.getenv("GOOGLE_CLOUD_PROJECT")
      or os.getenv("GCLOUD_PROJECT")
    )

    if not project:
      raise EnvironmentError(
        "BigQuery project is missing. Set GOOGLE_CLOUD_PROJECT (or GCLOUD_PROJECT) "
        "or configure a project on the TargetSystem."
      )
      
    location = os.getenv("GOOGLE_BIGQUERY_LOCATION", "EU").strip() or "EU"
    client = bigquery.Client(project=project)
    return self._bind_execution_engine(BigQueryExecutionEngine(client, location=location))

  # ---------------------------------------------------------------------------
  # 2. Identifier & quoting
  # ---------------------------------------------------------------------------
  def quote_ident(self, name: str) -> str:
    """
    Quote an identifier using BigQuery backtick style.
    Internal backticks are escaped by doubling them.
    """
    escaped = name.replace("`", "``")
    return f"`{escaped}`"
  
  
  def render_table_identifier(self, schema: str | None, table: str) -> str:
    """
    Render a table identifier for BigQuery.

    BigQuery allows quoting each segment with backticks:
      `<project>`.`<dataset_or_special_schema>`.`<table_or_view>`

    We support special dotted table names like:
      schema=<project>, table="INFORMATION_SCHEMA.KEYWORDS"
    """
    if schema and table and "." in table:
      parts = [p for p in table.split(".") if p]
      rendered_parts = [self.render_identifier(p) for p in parts]
      return f"{self.render_identifier(schema)}." + ".".join(rendered_parts)

    # Fallback to base behavior for normal schema/table rendering.
    return super().render_table_identifier(schema, table)

  # ---------------------------------------------------------------------------
  # 3. Types
  # ---------------------------------------------------------------------------
  def render_physical_type(
    self,
    *,
    canonical: str,
    max_length=None,
    precision=None,
    scale=None,
    strict: bool = True,
  ) -> str:
    return self._render_canonical_type_bigquery(
      datatype=canonical,
      max_length=max_length,
      decimal_precision=precision,
      decimal_scale=scale,
    )

  def _render_canonical_type_bigquery(
    self,
    *,
    datatype: str,
    max_length: int | None = None,
    decimal_precision: int | None = None,
    decimal_scale: int | None = None,
  ) -> str:
    t = (datatype or "").upper()

    if t == STRING:
      return "STRING"

    if t in (INTEGER, BIGINT):
      return "INT64"

    if t == DECIMAL:
      # BigQuery NUMERIC supports precision <= 38 and scale <= 9.
      # Wider exact decimals use BIGNUMERIC so the physical type preserves
      # the canonical elevata DECIMAL contract.
      precision = decimal_precision if isinstance(decimal_precision, int) and decimal_precision > 0 else None
      scale = decimal_scale if isinstance(decimal_scale, int) and decimal_scale >= 0 else None

      use_bignumeric = bool(
        (precision is not None and precision > 38)
        or (scale is not None and scale > 9)
      )
      base = "BIGNUMERIC" if use_bignumeric else "NUMERIC"

      if precision is not None and scale is not None:
        return f"{base}({precision},{scale})"
      if precision is not None:
        return f"{base}({precision})"
      return base

    if t == FLOAT:
      return "FLOAT64"

    if t == BOOLEAN:
      return "BOOL"

    if t == DATE:
      return "DATE"

    if t == TIME:
      return "TIME"

    if t == TIMESTAMP:
      return "TIMESTAMP"

    if t == BINARY:
      return "BYTES"

    if t in (UUID, JSON):
      # BigQuery has native JSON, but STRING is the safest choice
      return "STRING"

    raise ValueError(
      f"Unsupported canonical datatype for BigQuery: {datatype!r}. "
      "Please extend the BigQuery dialect type mapping."
    )

  # ---------------------------------------------------------------------------
  # 4. DDL helpers
  # ---------------------------------------------------------------------------
  def render_create_schema_if_not_exists(self, schema: str) -> str:
    return f"CREATE SCHEMA IF NOT EXISTS `{schema}`"

  def render_create_table_if_not_exists_from_columns(
    self,
    *,
    schema: str,
    table: str,
    columns: list[dict[str, object]],
  ) -> str:
    """Honor the same column nullability contract on initial creation and rebuild."""
    return self.render_create_table_from_columns(
      schema=schema,
      table=table,
      columns=columns,
    )


  def render_create_table_from_columns(
    self,
    *,
    schema: str,
    table: str,
    columns: list[dict[str, object]],
  ) -> str:
    """
    BigQuery DDL: column nullability is implicit.
    - Use NOT NULL for required columns
    - Do NOT emit "NULL" for nullable columns (BQ rejects it in column defs)
    """
    target = self.render_table_identifier(schema, table)
    col_defs: list[str] = []
    for c in (columns or []):
      name = self.render_identifier(str(c["name"]))
      ctype = str(c["type"])
      nullable = bool(c.get("nullable", True))
      null_sql = " NOT NULL" if not nullable else ""
      col_defs.append(f"{name} {ctype}{null_sql}")
    cols_sql = ",\n  ".join(col_defs)
    return f"CREATE TABLE IF NOT EXISTS {target} (\n  {cols_sql}\n)"
  

  def render_add_column(self, schema: str, table: str, column: str, column_type: str | None) -> str:
    """
    Render BigQuery ADD COLUMN DDL idempotently.

    BigQuery metadata can be briefly stale after a table was created or altered
    earlier in the same execution run. The central MigrationPlan executor still
    performs physical-column idempotency checks, but the dialect can make the
    DDL itself safe as well.
    """
    if not column_type:
      return ""

    tbl = self.render_table_identifier(schema, table)
    col = self.render_identifier(column)
    return f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS {col} {column_type}"


  @staticmethod
  def _normalize_bigquery_physical_type(type_name: str | None) -> str:
    """
    Normalize a BigQuery physical type string for conservative DDL decisions.
    """
    t = str(type_name or "").strip().upper()
    if not t:
      return ""
    t = t.split("(", 1)[0].strip()
    aliases = {
      "INTEGER": "INT64",
      "BIGINT": "INT64",
      "BOOL": "BOOL",
      "BOOLEAN": "BOOL",
      "FLOAT": "FLOAT64",
      "DOUBLE": "FLOAT64",
      "DECIMAL": "NUMERIC",
    }
    return aliases.get(t, t)


  @classmethod
  def _can_alter_column_type_in_place(cls, *, old_type: str | None, new_type: str | None) -> bool:
    """
    Return True only for BigQuery type changes that are supported by
    ALTER COLUMN SET DATA TYPE.

    BigQuery supports only a small set of in-place type widenings. Other
    castable changes, such as DATE -> TIMESTAMP or DATE -> STRING, must use
    deterministic rebuild/backfill instead.
    """
    old_base = cls._normalize_bigquery_physical_type(old_type)
    new_base = cls._normalize_bigquery_physical_type(new_type)

    if not old_base or not new_base:
      return False

    if old_base == new_base:
      # Covers same-family changes such as STRING(5) -> STRING(7) or
      # NUMERIC precision/scale widening. The planner is still responsible for
      # deciding whether the change itself is safe.
      return True

    supported_widenings = {
      "INT64": {"NUMERIC", "BIGNUMERIC", "FLOAT64"},
      "NUMERIC": {"BIGNUMERIC", "FLOAT64"},
    }
    return new_base in supported_widenings.get(old_base, set())


  def render_alter_column_type(
    self,
    *,
    schema: str,
    table: str,
    column: str,
    new_type: str,
    old_type: str | None = None,
  ) -> str:
    """
    Render BigQuery DDL for changing a column's physical type.

    Return an empty string for changes BigQuery cannot safely apply in-place.
    The materialization planner treats an empty SQL string as a signal to use
    deterministic rebuild instead.
    """
    if not self._can_alter_column_type_in_place(old_type=old_type, new_type=new_type):
      return ""

    tbl = self.render_table_identifier(schema, table)
    col = self.render_identifier(column)
    return f"ALTER TABLE {tbl} ALTER COLUMN {col} SET DATA TYPE {new_type}"


  def render_insert_select_for_rebuild(
    self,
    *,
    schema: str,
    src_table: str,
    dst_table: str,
    columns: list[dict[str, object]],
    lossy_casts: bool = False,
    truncate_strings: bool = False,
  ) -> str:
    """
    Backfill a BigQuery rebuild table using explicit casts.

    BigQuery may reject implicit assignment even when an explicit CAST is valid
    (for example DATE -> TIMESTAMP). Rebuilds therefore cast every existing
    source column to the desired physical type.
    """
    src = self.render_table_identifier(schema, src_table)
    dst = self.render_table_identifier(schema, dst_table)

    col_names: list[str] = []
    select_exprs: list[str] = []
    for c in (columns or []):
      name = str((c or {}).get("name") or "").strip()
      ctype = str((c or {}).get("type") or "").strip()
      if not name or not ctype:
        continue

      dst_col = self.render_identifier(name)
      src_name = (c or {}).get("source_name", "__missing__")
      if src_name is None:
        expr = self.cast_expression("NULL", ctype)
      else:
        src_name = str((src_name if src_name != "__missing__" else name) or "").strip() or name
        src_col = self.render_identifier(src_name)
        expr = self.cast_expression(src_col, ctype)

      if truncate_strings:
        ml = (c or {}).get("truncate_to_length")
        if ml is not None:
          try:
            if self._normalize_bigquery_physical_type(ctype) == "STRING":
              expr = self.truncate_string_expression(expr, int(ml))
          except Exception:
            pass

      col_names.append(dst_col)
      select_exprs.append(f"{expr} AS {dst_col}")

    cols_sql = ", ".join(col_names)
    sel_sql = ", ".join(select_exprs)
    return f"INSERT INTO {dst} ({cols_sql}) SELECT {sel_sql} FROM {src};"

   
  def render_truncate_table(self, schema: str, table: str) -> str:
    return f"TRUNCATE TABLE {self.render_table_identifier(schema, table)}"

  # ---------------------------------------------------------------------------
  # 5. DML / load SQL primitives
  # ---------------------------------------------------------------------------
  def render_single_row_select(
    self,
    *,
    select_exprs: Sequence[str],
    where_sql: str | None = None,
  ) -> str:
    """
    Render a single-row SELECT for BigQuery.

    BigQuery accepts SELECT without FROM, but not SELECT without FROM followed
    by a WHERE clause. When an idempotency predicate is needed, use a synthetic
    one-row subquery as the FROM source.
    """
    select_sql = "SELECT\n  " + ",\n  ".join(select_exprs)
    if where_sql:
      select_sql += "\nFROM (SELECT 1) AS _elevata_single_row\nWHERE " + where_sql
    return select_sql


  def render_atomic_merge_snapshot(
    self, *, target_sql: str, snapshot_name: str, source_select_sql: str,
    columns: tuple[str, ...], snapshot_guard_column: str | None = None,
  ) -> tuple[str, tuple[str, ...], str]:
    """Prepare a transaction-local source with the target's column types."""
    q = self.render_identifier
    snapshot = f"_SESSION.{q(snapshot_name)}"
    projected, target_cols, _ = self.render_merge_snapshot_columns(
      columns=columns, snapshot_guard_column=snapshot_guard_column,
    )
    # BigQuery documents a no-op DELETE as a mutating transaction lock.
    # Standalone append operations are not excluded by this lock.
    lock = f"DELETE FROM {target_sql} WHERE FALSE"
    create = f"CREATE TEMP TABLE {snapshot} AS SELECT {target_cols} FROM {target_sql} WHERE FALSE"
    populate = f"INSERT INTO {snapshot} ({projected})\n{source_select_sql}"
    return snapshot, (lock, create, populate), f"DROP TABLE IF EXISTS {snapshot}"

  def render_atomic_merge_script(
    self, *, setup_sql: tuple[str, ...], validation_checks: tuple[tuple[str, str], ...],
    merge_sql: str, cleanup_sql: str,
  ) -> str:
    """Keep the populated snapshot until commit, then clean it up best-effort."""
    statements = ["BEGIN TRANSACTION", *setup_sql]
    for sql, message in validation_checks:
      diagnostic = json.dumps(message, ensure_ascii=False)
      statements.append(f"ASSERT (\n{sql.strip().rstrip(';')}\n) = 0 AS {diagnostic}")
    # The INSERT into the temporary snapshot is part of the transaction's
    # write set. Dropping that table before COMMIT can make BigQuery fail the
    # commit even when every assertion and the MERGE itself succeeded.
    statements.extend((merge_sql, "COMMIT TRANSACTION"))
    # Cleanup is deliberately outside the transaction and its exception
    # handler cannot catch validation, DML or commit failures. If DROP fails,
    # BigQuery expires the query-local temporary table automatically.
    statements.append(
      "BEGIN\n"
      f"  {cleanup_sql.strip().rstrip(';')};\n"
      "EXCEPTION WHEN ERROR THEN\n"
      f"  SELECT @@error.message AS {_MERGE_CLEANUP_WARNING_COLUMN};\n"
      "END"
    )
    return "\n\n".join(sql.strip().rstrip(";") + ";" for sql in statements)

  def render_merge_statement(
    self,
    *,
    target_fqn: str,
    source_select_sql: str,
    key_columns: list[str],
    update_columns: list[str],
    insert_columns: list[str],
    target_alias: str = "t",
    source_alias: str = "s",
  ) -> str:
    """
    Render a BigQuery MERGE statement.

    BigQuery supports a native MERGE statement. We render an idiomatic shape:

      MERGE `dataset`.`table` AS t
      USING (<source_select_sql>) AS s
      ON t.k1 = s.k1 AND ...
      WHEN MATCHED THEN UPDATE SET col = s.col, ...
      WHEN NOT MATCHED THEN INSERT (c1, c2, ...) VALUES (s.c1, s.c2, ...);

    Notes:
      - BigQuery requires the source to be a table or a subquery; we always wrap
        `source_select_sql` in parentheses and alias it.
      - Identifiers use backticks via quote_ident().
    """
    q = self.render_identifier
    target = str(target_fqn).strip()

    keys = [c for c in (key_columns or []) if c]
    if not keys:
      raise ValueError("BigQueryDialect.render_merge_statement requires non-empty key_columns")

    insert_cols = [c for c in (insert_columns or []) if c]
    if not insert_cols:
      seen = set()
      insert_cols = []
      for c in keys + list(update_columns or []):
        if c and c not in seen:
          seen.add(c)
          insert_cols.append(c)

    updates = [c for c in (update_columns or []) if c and c not in set(keys)]

    on_pred = " AND ".join(
      [f"{q(target_alias)}.{q(k)} = {q(source_alias)}.{q(k)}" for k in keys]
    )

    src = f"(\n{source_select_sql.strip()}\n) AS {q(source_alias)}"

    parts: list[str] = []
    parts.append(
      f"MERGE {target} AS {q(target_alias)}\n"
      f"USING {src}\n"
      f"ON {on_pred}"
    )

    if updates:
      update_assignments = ", ".join(
        [f"{q(c)} = {q(source_alias)}.{q(c)}" for c in updates]
      )
      parts.append(f"WHEN MATCHED THEN UPDATE SET {update_assignments}")

    insert_cols_sql = ", ".join([q(c) for c in insert_cols])
    insert_vals_sql = ", ".join([f"{q(source_alias)}.{q(c)}" for c in insert_cols])
    parts.append(
      f"WHEN NOT MATCHED THEN INSERT ({insert_cols_sql}) VALUES ({insert_vals_sql});"
    )

    return "\n".join(parts).strip()


  LOAD_RUN_LOG_TYPE_MAP = {
    "string": "STRING",
    "bool": "BOOL",
    "int": "INT64",
    "timestamp": "TIMESTAMP",
  }

  def render_insert_load_run_log(self, *, meta_schema: str, values: dict[str, Any]) -> str | None:
    table = self.render_table_identifier(meta_schema, "load_run_log")

    def s(val: Any) -> str:
      if val is None:
        return "NULL"
      txt = str(val)
      # BigQuery SQL string literal escaping:
      # - single quotes must be doubled
      # - normalize Windows newlines to avoid weird formatting issues in logs
      txt = txt.replace("'", "''")
      txt = txt.replace("\r\n", "\n")
      return f"'{txt}'"

    def lit(col: str, v: Any) -> str:
      if v is None:
        return "NULL"
      if col in ("started_at", "finished_at"):
        iso = v.isoformat() if hasattr(v, "isoformat") else str(v)
        return f"TIMESTAMP({s(iso)})"
      if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
      if isinstance(v, (int, float)):
        # Registry expects ints for *_ms, sql_length, rows_affected
        return str(int(v))
      return s(v)

    # Canonical registry order; ignore unknown keys, NULL for missing.
    cols = list(LOAD_RUN_LOG_REGISTRY.keys())

    col_sql = ",\n        ".join(cols)
    val_sql = ",\n        ".join([lit(c, values.get(c)) for c in cols])

    return f"""
      INSERT INTO {table} (
        {col_sql}
      )
      VALUES (
        {val_sql}
      )
      """.strip()
  
  def _literal_for_meta_insert(self, *, table: str, column: str, value: object) -> str:
    if value is None:
      return "NULL"
    if column in ("created_at", "started_at", "finished_at"):
      iso = value.isoformat() if hasattr(value, "isoformat") else str(value)
      s = str(iso).replace("'", "''").replace("\r\n", "\n")
      return f"TIMESTAMP('{s}')"
    if isinstance(value, bool):
      return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
      return str(int(value))
    s = str(value)
    # BigQuery: for large multiline JSON payloads use triple-quoted strings to avoid
    # parser issues with very long single-quoted literals and escape sequences.
    if table == "load_run_snapshot" and column == "snapshot_json":
      s = s.replace("\r\n", "\n").replace("\r", "\n")
      # Escape triple quotes inside content (rare but safe).
      s = s.replace('"""', '\\"""')
      return f'"""{s}"""'

    # Default string literal
    s = s.replace("'", "''").replace("\r\n", "\n")
    return f"'{s}'"

  # ---------------------------------------------------------------------------
  # 6. Expression / Select renderer
  # ---------------------------------------------------------------------------
  def render_arithmetic_expression(self, expr) -> str:
    operator = str(expr.operator or "").strip()
    if operator == "%":
      left_sql = self.render_expr(expr.left)
      right_sql = self.render_expr(expr.right)
      return f"MOD({left_sql}, {right_sql})"
    return super().render_arithmetic_expression(expr)


  def render_expr(self, expr: Expr) -> str:
    """
    Intercept vendor-neutral DSL function calls that DuckDBDialect doesn't map correctly for BigQuery.
    """
    if isinstance(expr, FuncCall):
      name = (expr.name or "").upper()

      if name in {"HASH256", "HASH"}:
        # BigQuery SHA256 returns BYTES → wrap in TO_HEX for 64-char hex parity
        if not expr.args or len(expr.args) != 1:
          raise ValueError(f"{name} expects exactly one argument.")
        inner = self.render_expr(expr.args[0])
        return self.hash_expression(inner, algo="sha256")
      
      if name == "CONCAT_WS":
        # CONCAT_WS(sep, a, b, c) -> ARRAY_TO_STRING([a,b,c], sep)
        if not expr.args or len(expr.args) < 2:
          raise ValueError("CONCAT_WS expects at least (sep, a).")

        sep_sql = self.render_expr(expr.args[0])
        parts = []
        for a in expr.args[1:]:
          parts.append(f"CAST({self.render_expr(a)} AS STRING)")
        return f"ARRAY_TO_STRING([{', '.join(parts)}], {sep_sql})"

    return super().render_expr(expr)


  def render_string_agg(self, args) -> str:
    if len(args) < 2:
      raise ValueError("STRING_AGG requires at least 2 arguments: value, delimiter.")
    value_sql = self.render_expr(args[0])
    delim_sql = self.render_expr(args[1])
    if len(args) >= 3 and args[2] is not None:
      order_by_sql = self.render_expr(args[2])
      return f"STRING_AGG({value_sql}, {delim_sql} ORDER BY {order_by_sql})"
    return f"STRING_AGG({value_sql}, {delim_sql})"
  

  def render_plan(self, plan) -> str:
    if isinstance(plan, LogicalUnion):
      rendered_parts = [self.render_select(sel) for sel in plan.selects]

      ut = (plan.union_type or "").strip().upper()

      if ut == "ALL":
        sep = "UNION ALL"
      elif ut in ("DISTINCT", ""):
        # BigQuery requires explicit keyword
        sep = "UNION DISTINCT"
      else:
        raise ValueError(f"Unsupported union_type: {plan.union_type!r}")

      separator = f"\n{sep}\n"
      return separator.join(rendered_parts)

    return super().render_plan(plan)


  def cast_expression(self, expr: Expr | str, target_type: str) -> str:
    """
    Cast an expression or already-rendered SQL string to a BigQuery physical type.
    """
    expr_sql = expr if isinstance(expr, str) else self.render_expr(expr)
    expr_sql = str(expr_sql or "").strip()
    target = str(target_type or "").strip()
    if not expr_sql or not target:
      return expr_sql

    base = self._normalize_bigquery_physical_type(target)
    if base == "STRING":
      return f"CAST({expr_sql} AS STRING)"
    if base == "DATE":
      return f"CAST({expr_sql} AS DATE)"
    if base == "TIMESTAMP":
      return f"CAST({expr_sql} AS TIMESTAMP)"
    if base == "TIME":
      return f"CAST({expr_sql} AS TIME)"
    if base == "INT64":
      return f"CAST({expr_sql} AS INT64)"
    if base == "NUMERIC":
      # BigQuery does not allow parameterized exact numeric types in CAST
      # expressions. Precision/scale still select the correct physical family
      # during logical type mapping and remain part of DDL contracts.
      return f"CAST({expr_sql} AS NUMERIC)"
    if base == "BIGNUMERIC":
      return f"CAST({expr_sql} AS BIGNUMERIC)"
    if base == "FLOAT64":
      return f"CAST({expr_sql} AS FLOAT64)"
    if base == "BOOL":
      return f"CAST({expr_sql} AS BOOL)"
    if base == "BYTES":
      return f"CAST({expr_sql} AS BYTES)"
    return f"CAST({expr_sql} AS {target})"


  def hash_expression(self, expr_sql: str, algo: str = "sha256") -> str:
    """
    Build a BigQuery hashing expression returning hex.

    BigQuery SHA256/MD5 return BYTES. We wrap with TO_HEX(...) for a stable
    string digest output. For typical elevata usage, the input is a string
    expression (e.g. CONCAT/ARRAY_TO_STRING output), so we normalize via
    CAST(<expr> AS BYTES).
    """
    a = (algo or "sha256").strip().lower()
    if a in ("sha256", "sha-256", "hash256", "hash"):
      return f"TO_HEX(SHA256(CAST({expr_sql} AS BYTES)))"
    if a in ("md5",):
      return f"TO_HEX(MD5(CAST({expr_sql} AS BYTES)))"
    raise ValueError(f"Unsupported hash algo for BigQuery: {algo!r}")


  # ---------------------------------------------------------------------------
  # 7. Introspection hooks
  # ---------------------------------------------------------------------------
  def probe_view_exists(self, *, schema_name, view_name, exec_engine=None):
    client = getattr(exec_engine, "client", None)
    project = getattr(exec_engine, "project_id", None) or getattr(client, "project", None)
    if client is None or not project or not schema_name or not view_name:
      return None
    try:
      relation = client.get_table(f"{project}.{schema_name}.{view_name}")
    except Exception as exc:
      # Only a native NotFound is evidence of absence; access and transport
      # errors must not authorize a rebuild.
      not_found = globals().get("NotFound")
      return False if not_found is not None and isinstance(exc, not_found) else None
    return True if str(getattr(relation, "table_type", "")).upper() == "VIEW" else None


  def external_landing_column_name_matches(self, *, expected, actual):
    return isinstance(actual, str) and expected.lower() == actual.lower()

  def _external_landing_type_signature(self, physical_type):
    value = " ".join(str(physical_type or "").upper().split())
    base, sep, params = value.partition("(")
    base = self._normalize_bigquery_physical_type(base)
    value = super()._external_landing_type_signature(base + sep + params)
    if value.startswith("DECIMAL("):
      value = "NUMERIC" + value[len("DECIMAL"):]
    if value == "DECIMAL":
      value = "NUMERIC"
    if value in {"NUMERIC(38,9)", "NUMERIC"}:
      return "NUMERIC"
    # Keep parameterized BIGNUMERIC distinct from its unparameterized form.
    if value.startswith("BIGNUMERIC(") and value.endswith(")") and value[11:-1].isdigit():
      return value[:-1] + ",0)"
    return value


  def introspect_table(
    self,
    *,
    schema_name: str,
    table_name: str,
    introspection_engine,
    exec_engine=None,
    debug_plan: bool = False,
  ):
    """
    BigQuery introspection via API (client.get_table), not INFORMATION_SCHEMA.

    Returns:
      {
        "table_exists": bool,
        "physical_table": str,
        "actual_cols_by_norm_name": {lower_name: {"name": ..., "type": ...}}
      }
    """
    # BigQuery API introspection is more reliable than INFORMATION_SCHEMA.
    client = getattr(exec_engine, "client", None) if exec_engine is not None else None
    if client is None:
      # The generic SQLAlchemy fallback can collapse reflection errors into
      # absence. BigQuery physical discovery requires authoritative API evidence.
      raise RuntimeError("BigQuery physical introspection requires a native client.")

    ds = (schema_name or "").strip()
    tbl = (table_name or "").strip()
    if not ds or not tbl:
      raise ValueError("BigQuery physical introspection requires a dataset and table name.")

    pid = (
      getattr(exec_engine, "project_id", None)
      or getattr(client, "project", None)
      or os.getenv("GOOGLE_CLOUD_PROJECT")
      or os.getenv("GCLOUD_PROJECT")
    )
    if not pid:
      raise RuntimeError("BigQuery physical introspection requires a project.")

    table_ref = f"{pid}.{ds}.{tbl}"
    try:
      t = client.get_table(table_ref)
    except Exception as exc:
      # Only a native NotFound is evidence of absence. Authentication,
      # permission, quota and transport failures leave existence unverified.
      # Propagate them so Architecture Control cannot certify an empty target.
      not_found = globals().get("NotFound")
      if not_found is None or not isinstance(exc, not_found):
        raise
      return {
        "table_exists": False,
        "physical_table": table_name,
        "actual_cols_by_norm_name": {},
      }

    cols = {}
    for f in (getattr(t, "schema", None) or []):
      nm = (getattr(f, "name", "") or "").strip()
      if not nm:
        continue
      # BigQuery field_type is e.g. "STRING", "INT64", ...
      ft = (getattr(f, "field_type", None) or getattr(f, "field_type", "") or "").strip()
      # BigQuery exposes precision/scale for NUMERIC/BIGNUMERIC fields
      p = getattr(f, "precision", None)
      s = getattr(f, "scale", None)
      if ft.upper() in ("NUMERIC", "BIGNUMERIC") and p is not None and s is not None:
        ft = f"{ft.upper()}({int(p)},{int(s)})"

      length = getattr(f, "max_length", None)
      if ft.upper() in ("STRING", "BYTES") and length is not None:
        ft = f"{ft}({int(length)})"
      mode = str(getattr(f, "mode", "") or "").upper()
      cols[nm.lower()] = {"name": nm, "type": ft}
      if mode in {"REQUIRED", "NULLABLE"}:
        cols[nm.lower()]["nullable"] = mode == "NULLABLE"

    return {
      "table_exists": True,
      "physical_table": table_name,
      "physical_object_type": str(getattr(t, "table_type", "") or "").lower(),
      "actual_cols_by_norm_name": cols,
    }
