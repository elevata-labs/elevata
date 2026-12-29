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

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Sequence, Any, Dict, Optional

import re
import datetime
from decimal import Decimal

from ..expr import (
  Arithmetic,
  Between,
  BooleanOp,
  CaseWhen,
  Cast,
  Concat,
  Coalesce,
  ColumnRef,
  Comparison,
  Expr,
  FuncCall,
  InList,
  IsNull,
  Literal,
  Not,
  OrderByExpr,
  OrderByClause,
  RawSql,
  UnaryArithmetic,
  WindowFrame,
  WindowFrameBoundary,
  WindowFunction,
  WindowSpec,
)
from ..logical_plan import Join, LogicalSelect, LogicalUnion, SelectItem, SourceTable, SubquerySource

from metadata.system.introspection import read_table_metadata
from metadata.materialization.logging import LOAD_RUN_SNAPSHOT_REGISTRY


class BaseExecutionEngine:
  # An engine must explicitly opt in when it provides a native transaction
  # and the strongest available target-write coordination for this path.
  supports_atomic_merge = False
  # Single-statement atomic DML with separately validated source snapshot.
  supports_native_merge = False
  # Server-side transaction script with validation and target DML.
  supports_scripted_merge = False
  dialect_name: str | None = None

  def atomic_merge_transaction(self, *, target_sql: str | None = None):
    raise NotImplementedError("Atomic merge transactions are not supported by this engine.")

  def atomic_merge_rowcount(self, cursor) -> int | None:
    """Return total DML count only if the engine can guarantee it."""
    return None

  def execute(self, sql: str) -> int | None:
    raise NotImplementedError
  
  def execute_many(self, sql: str, params_seq) -> int | None:
    """
    Optional bulk execution for parameterized statements.
    Dialects/engines should override if they support executemany().
    """
    raise NotImplementedError

  def insert_batch(self, batch, rows) -> int | None:
    """Insert a structured RAW batch; default to the established parameter path."""
    if not rows:
      return 0
    return self.execute_many(batch.parameterized_sql, rows)

  def execute_scalar(self, sql: str):
    """
    Optional: execute a SELECT returning a single scalar value (first column of first row).
    Engines should override if they support fetching results.
    """
    raise NotImplementedError

  def fetch_all(self, sql: str) -> list[tuple]:
    """
    Optional: execute a SELECT and return all rows as tuples.
    Engines should override if they support fetching results.
    """
    raise NotImplementedError
  

class SqlDialect(ABC):
  """
  Base interface for SQL dialects.
  Implementations translate Expr / LogicalSelect into final SQL strings.
  """

  # ---------------------------------------------------------------------------
  # 1. Class meta / capabilities
  # ---------------------------------------------------------------------------
  DIALECT_NAME = "base"

  @classmethod
  def tmdl_binding(cls):
    """Return the platform-owned Power BI binding, if supported."""
    return None

  # Dialect-specific reserved keywords (UPPERCASE tokens).
  # Dialects must override this. Base stays empty by design (no implicit fallback).
  RESERVED_KEYWORDS: set[str] = set()

  @dataclass(frozen=True)
  class FunctionSpec:
    name: str
    kind: str  # "scalar" | "aggregate" | "window"

  FUNCTION_NAME_OVERRIDES: dict[str, str] = {}

  BASE_FUNCTION_REGISTRY = {
    # Aggregates
    "SUM": FunctionSpec("SUM", "aggregate"),
    "COUNT": FunctionSpec("COUNT", "aggregate"),
    "COUNT_DISTINCT": FunctionSpec("COUNT_DISTINCT", "aggregate"),
    "MIN": FunctionSpec("MIN", "aggregate"),
    "MAX": FunctionSpec("MAX", "aggregate"),
    "AVG": FunctionSpec("AVG", "aggregate"),
    "STRING_AGG": FunctionSpec("STRING_AGG", "aggregate"),

    # Windows (already in AST: WindowFunction, but FuncCall can still appear)
    "ROW_NUMBER": FunctionSpec("ROW_NUMBER", "window"),
  }

  @property
  def supports_merge(self) -> bool:
    """Whether this dialect supports a native MERGE statement."""
    # Dialects must explicitly opt in by overriding this property.
    return False
  

  @property
  def supports_alter_column_type(self) -> bool:
    """
    Whether this dialect supports altering an existing column's physical type
    without rebuilding the table.
    Default: False (fail closed).
    """
    return False


  @property
  def supports_delete_detection(self) -> bool:
    """
    Whether delete detection is supported as a first-class operation
    (either via DELETE ... NOT EXISTS, DELETE USING, etc.).
    """
    # Dialects must explicitly opt in by overriding this property.
    return False

  def _bind_execution_engine(self, engine):
    """Bind execution identity to the dialect that constructed the engine."""
    engine.dialect_name = self.DIALECT_NAME
    return engine

  def get_execution_engine(self, system) -> "BaseExecutionEngine":
    raise NotImplementedError(
      f"{self.__class__.__name__} does not provide an execution engine."
    )

  # ---------------------------------------------------------------------------
  # 2. Identifier & quoting
  # ---------------------------------------------------------------------------
  @abstractmethod
  def quote_ident(self, name: str) -> str:
    """
    Quote an identifier (schema, table, column) according to the dialect.
    """
    raise NotImplementedError


  def should_quote(self, name: str) -> bool:
    """
    Decide whether an identifier must be quoted.

    Rules (conservative):
      - empty →  quote
      - starts with digit →  quote
      - contains characters outside [A-Za-z0-9_] →  quote
      - collides with a reserved keyword for this dialect →  quote
    """
    if not name:
      return True
    if name[0].isdigit():
      return True
    if not name.replace("_", "").isalnum():
      return True
    # Reserved keywords (dialect-specific)
    if self.is_reserved_keyword(name):
      return True
  

  def is_reserved_keyword(self, name: str) -> bool:
    """
    Return True if the given identifier collides with a reserved keyword
    for this dialect.
    """
    n = (name or "").strip()
    if not n:
      return False
    kw = getattr(self, "RESERVED_KEYWORDS", None) or set()
    return n.upper() in kw


  def render_identifier(self, name: str) -> str:
    """
    Apply quoting only when necessary.
    """
    if self.should_quote(name):
      return self.quote_ident(name)
    return name
  

  def _is_table_function_ref(self, name: str) -> bool:
    """
    Return True if `name` looks like a table function reference such as:
      sql_keywords()
      duckdb_keywords()

    We intentionally keep this conservative: a single identifier followed by ().
    """
    if not name:
      return False
    return re.match(r"^[A-Za-z_][A-Za-z0-9_]*\\(\\)$", name) is not None


  def render_table_identifier(self, schema: str | None, name: str) -> str:
    """
    Render a table identifier with optional schema.

      render_table_identifier("rawcore", "customer") -> rawcore.customer (quoted as needed)
      render_table_identifier(None, "customer")      -> customer (quoted as needed)
    """
    # Table function refs must not be rendered as identifiers (quoting breaks the call).
    # Example: Databricks expects `FROM sql_keywords()` (not FROM `sql_keywords`).
    if self._is_table_function_ref(name):
      if schema:
        schema_sql = self.render_identifier(schema)
        return f"{schema_sql}.{name}"
      return name

    name_sql = self.render_identifier(name)

    if schema:
      schema_sql = self.render_identifier(schema)
      return f"{schema_sql}.{name_sql}"
    return name_sql

  # ---------------------------------------------------------------------------
  # 3. Types
  # ---------------------------------------------------------------------------
  # Dialects may extend/override via TYPE_ALIASES on the class.
  TYPE_ALIASES: dict[str, str] = {}

  # Canonical type tokens used across dialects (string constants, intentionally simple).
  # NOTE: Dialect renderers typically compare via .upper(), so returning these tokens works.
  _DEFAULT_TYPE_ALIASES: dict[str, str] = {
    # String
    "STRING": "STRING",
    "TEXT": "STRING",
    "VARCHAR": "STRING",
    "CHAR": "STRING",
    "NVARCHAR": "STRING",
    "NCHAR": "STRING",

    # Int
    "INT": "INTEGER",
    "INTEGER": "INTEGER",
    "INT32": "INTEGER",
    "SMALLINT": "INTEGER",

    # Big int
    "BIGINT": "BIGINT",
    "INT64": "BIGINT",
    "LONG": "BIGINT",

    # Decimal / numeric
    "DECIMAL": "DECIMAL",
    "NUMERIC": "DECIMAL",

    # Float
    "FLOAT": "FLOAT",
    "DOUBLE": "FLOAT",
    "FLOAT64": "FLOAT",

    # Bool
    "BOOL": "BOOLEAN",
    "BOOLEAN": "BOOLEAN",

    # Date/time
    "DATE": "DATE",
    "TIME": "TIME",
    "TIMESTAMP": "TIMESTAMP",
    "DATETIME": "TIMESTAMP",
    "TIMESTAMPTZ": "TIMESTAMP",

    # Binary
    "BINARY": "BINARY",
    "BYTES": "BINARY",

    # Others
    "UUID": "UUID",
    "JSON": "JSON",
  }

  def canonicalize_logical_type(self, logical_type, *, strict: bool = True) -> str:
    """
    Convert an input logical type (TargetColumn.datatype or user-specified alias)
    into a canonical type token (e.g. STRING, INTEGER, BIGINT, DECIMAL, FLOAT...).

    - Does NOT apply dialect-specific physical naming.
    - Uses a shared default alias map and allows dialect-specific extensions.
    """
    lt = (logical_type or "").strip().upper()
    alias_map = dict(self._DEFAULT_TYPE_ALIASES)
    alias_map.update(getattr(self, "TYPE_ALIASES", None) or {})

    canonical = alias_map.get(lt)
    if canonical is None:
      if strict:
        raise ValueError(f"Unsupported logical type: {logical_type!r}")
      return lt
    return canonical

  def map_logical_type(
    self,
    *,
    datatype: str,
    max_length=None,
    precision=None,
    scale=None,
    strict: bool = True,
  ) -> str:
    canonical = self.canonicalize_logical_type(datatype, strict=strict)
    return self.render_physical_type(
      canonical=canonical,
      max_length=max_length,
      precision=precision,
      scale=scale,
      strict=strict,
    )

  @abstractmethod
  def render_physical_type(
    self,
    *,
    canonical: str,
    max_length=None,
    precision=None,
    scale=None,
    strict: bool = True,
  ) -> str:
    """
    Render a dialect-specific physical SQL type string from a canonical token.
    Example:
      canonical=STRING, max_length=50 -> VARCHAR(50) / STRING / NVARCHAR(50)
    """
    raise NotImplementedError

  # ---------------------------------------------------------------------------
  # 4. DDL helpers
  # ---------------------------------------------------------------------------
  @abstractmethod
  def render_create_schema_if_not_exists(self, schema: str) -> str:
    """
    Return DDL that creates the given schema if it does not exist.
    Must be idempotent and safe to run multiple times.
    """
    raise NotImplementedError(
      f"{self.__class__.__name__} does not implement render_create_schema_if_not_exists()"
    )
  
  def render_consumer_key_mapping_table_preview(
    self, *, schema: str, table: str, columns: list[dict[str, object]],
  ) -> tuple[str, tuple[str, ...]]:
    """Render the structural Consumer Key DDL preview for this dialect.

    The default deliberately claims no native uniqueness/range enforcement.
    A physical executor must establish the logical one-to-one invariant and
    safe serialized allocation before using any of these previews.
    """
    return self.render_create_table_if_not_exists_from_columns(
      schema=schema, table=table, columns=columns), ()

  def _render_standard_consumer_key_mapping_table_preview(
    self, *, schema: str, table: str, columns: list[dict[str, object]],
  ) -> tuple[str, tuple[str, ...]]:
    """Standard constrained table DDL, explicitly selected by a dialect."""
    q = self.render_identifier
    definitions = [
      f"{q(str(column['name']))} {column['type']} NOT NULL" for column in columns
    ]
    hash_key, consumer_key = (q(str(column["name"])) for column in columns)
    definitions.extend((
      f"PRIMARY KEY ({hash_key})",
      f"UNIQUE ({consumer_key})",
      f"CHECK ({consumer_key} > 0)",
    ))
    ddl = ",\n  ".join(definitions)
    return (
      f"CREATE TABLE IF NOT EXISTS {self.render_table_identifier(schema, table)} (\n  {ddl}\n)",
      ("hash_key_unique", "consumer_key_unique", "consumer_key_positive"),
    )

  def render_consumer_key_lookup_predicate(self, *, mapping_hash: str, source_hash: str) -> str:
    """The dialect owns the equality semantics of published hash lookups."""
    return f"{mapping_hash} = {source_hash}"

  def render_consumer_key_serving_projection(self, *, select_sql: str, bindings) -> str:
    """Append technical lookup fields outside the complete logical SELECT.

    The caller must establish the mapping identity and source field contract.
    Physical uniqueness and coverage are separate runtime preconditions.
    """
    if not bindings:
      return select_sql
    q = self.quote_ident
    source = q("ck_source")
    projections = [f"{source}.*"]
    joins = []
    for index, binding in enumerate(bindings, start=1):
      mapping = q(f"ck_map_{index}")
      table = self.render_table_identifier(binding["mapping_schema"], binding["mapping_table"])
      field = q(binding["source_field"]["column_name"])
      projections.append(f"{mapping}.{q('consumer_key')} AS {q(binding['proposed_field'])}")
      predicate = self.render_consumer_key_lookup_predicate(
        mapping_hash=f"{mapping}.{q('hash_key')}", source_hash=f"{source}.{field}")
      joins.append(f"LEFT JOIN {table} AS {mapping} ON {predicate}")
    base = select_sql.strip().removesuffix(";").rstrip()
    if not base:
      raise ValueError("Consumer Key projection requires a base SELECT.")
    return (
      "SELECT\n  " + ",\n  ".join(projections)
      + f"\nFROM (\n{base}\n) AS {source}\n" + "\n".join(joins)
    )

  def render_create_table_if_not_exists(self, td) -> str:
    """
    Default implementation: TargetDataset/TargetColumn -> column list
    and delegate to render_create_table_if_not_exists_from_columns().
    Dialects override render_create_table_if_not_exists_from_columns() if needed.
    """
    schema_name = td.target_schema.schema_name
    table_name = td.target_dataset_name

    columns: list[dict[str, object]] = []
    seen_column_names: set[str] = set()
    duplicate_column_names: list[str] = []
    for c in self.get_effective_target_columns(td):
      column_name = str(getattr(c, "target_column_name", "") or "").strip()
      if not column_name:
        continue
      column_name_norm = column_name.lower()
      if column_name_norm in seen_column_names:
        duplicate_column_names.append(column_name)
        continue
      seen_column_names.add(column_name_norm)

      max_length = getattr(c, "max_length", None)
      precision = getattr(c, "precision", None)
      if precision is None:
        precision = getattr(c, "decimal_precision", None)
      scale = getattr(c, "scale", None)
      if scale is None:
        scale = getattr(c, "decimal_scale", None)

      col_type = self.map_logical_type(
        datatype=c.datatype,
        max_length=max_length,
        precision=precision,
        scale=scale,
        strict=True,
      )
      columns.append({
        "name": column_name,
        "type": col_type,
        "nullable": bool(getattr(c, "nullable", True)),
      })

    if duplicate_column_names:
      raise ValueError(
        f"Duplicate active target columns for {schema_name}.{table_name}: "
        f"{', '.join(sorted(set(duplicate_column_names)))}"
      )

    return self.render_create_table_if_not_exists_from_columns(
      schema=schema_name,
      table=table_name,
      columns=columns,
    )

  def get_effective_target_columns(self, td) -> list[Any]:
    """Return the active physical output columns for a target dataset."""
    return self._iter_target_columns(td)

  def _iter_target_columns(self, td) -> list[Any]:
    cols_obj = getattr(td, "target_columns", None)
    if cols_obj is None:
      return []
    if hasattr(cols_obj, "all"):
      try:
        qs = cols_obj.all()
        if hasattr(qs, "filter"):
          qs = qs.filter(active=True)
        if hasattr(qs, "order_by"):
          return list(qs.order_by("ordinal_position", "id"))
        return [c for c in list(qs) if getattr(c, "active", True)]
      except Exception:
        pass
    try:
      cols = [c for c in list(cols_obj) if getattr(c, "active", True)]
      cols.sort(key=lambda c: (getattr(c, "ordinal_position", 0) or 0, getattr(c, "id", 0) or 0))
      return cols
    except Exception:
      return []

  def render_create_table_if_not_exists_from_columns(
    self,
    *,
    schema: str,
    table: str,
    columns: list[dict[str, object]],
  ) -> str:
    """
    Render CREATE TABLE IF NOT EXISTS <schema>.<table> ( ... ) from a simple column list.
    Dialects may override if they don't support CREATE TABLE IF NOT EXISTS.
    """
    target = self.render_table_identifier(schema, table)
    col_defs: list[str] = []
    for c in columns:
      name = self.render_identifier(str(c["name"]))
      ctype = str(c["type"])
      nullable = bool(c.get("nullable", True))
      null_sql = "NULL" if nullable else "NOT NULL"
      col_defs.append(f"{name} {ctype} {null_sql}")
    cols_sql = ",\n  ".join(col_defs)
    return f"CREATE TABLE IF NOT EXISTS {target} (\n  {cols_sql}\n)"
  

  def render_create_table_from_columns(
    self,
    *,
    schema: str,
    table: str,
    columns: list[dict[str, object]],
  ) -> str:
    """
    Render CREATE TABLE <schema>.<table> (...) without IF NOT EXISTS.
    Used for deterministic rebuild flows (temp tables).
    """
    target = self.render_table_identifier(schema, table)
    col_defs: list[str] = []
    for c in columns:
      name = self.render_identifier(str(c["name"]))
      ctype = str(c["type"])
      nullable = bool(c.get("nullable", True))
      null_sql = "NULL" if nullable else "NOT NULL"
      col_defs.append(f"{name} {ctype} {null_sql}")
    cols_sql = ",\n  ".join(col_defs)
    return f"CREATE TABLE {target} (\n  {cols_sql}\n)"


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
    Backfill dst_table from src_table using CAST to the desired physical type.
    Default should work for most ANSI-ish engines.
    """
    src = self.render_table_identifier(schema, src_table)
    dst = self.render_table_identifier(schema, dst_table)

    col_names: list[str] = []
    select_exprs: list[str] = []
    for c in (columns or []):
      # Defensive guards: planner should always provide these, but don't crash with KeyError.
      name = str((c or {}).get("name") or "").strip()
      ctype = str((c or {}).get("type") or "").strip()
      if not name or not ctype:
        # Skip invalid column payload entries deterministically.
        continue

      # "name" is the desired column name (destination),
      # "source_name" is the physical source column name in the existing table (optional).
      col = self.render_identifier(name)
      # If source_name is explicitly None, this is a new column -> fill with NULL.
      src_col_name = c.get("source_name", "__missing__")
      if src_col_name is None:
        expr = "NULL"
      else:
        src_col_name = str((src_col_name if src_col_name != "__missing__" else (c.get("name") or "")) or "").strip()
        if not src_col_name:
          src_col_name = str(c["name"])
        src_col = self.render_identifier(src_col_name)
        expr = self.cast_expression(src_col, ctype) if lossy_casts else src_col

      # Optional lossy string shrink support (only when explicitly enabled)
      if truncate_strings:
        # Only truncate when planner explicitly marked this column as shrinking.
        ml = (c or {}).get("truncate_to_length")

        if ml is not None:
          try:
            # Only apply truncation to string-ish physical types (extra safety).
            ctype_u = ctype.upper()
            is_stringish = any(tok in ctype_u for tok in ("CHAR", "STRING", "TEXT", "VARCHAR"))
            if is_stringish:
              expr = self.truncate_string_expression(expr, int(ml))
          except Exception:
            pass

      col_names.append(col)
      select_exprs.append(f"{expr} AS {col}")

    cols_sql = ", ".join(col_names)
    sel_sql = ", ".join(select_exprs)
    return f"INSERT INTO {dst} ({cols_sql}) SELECT {sel_sql} FROM {src};"


  def render_create_or_replace_view(
    self,
    *,
    schema: str,
    view: str,
    select_sql: str,
  ) -> str:
    target = self.render_table_identifier(schema, view)
    return f"CREATE OR REPLACE VIEW {target} AS\n{select_sql}"
  

  def render_add_column(self, schema: str, table: str, column: str, column_type: str | None) -> str:
    """
    Default ADD COLUMN DDL. Dialects can override if needed.
    """
    if not column_type:
      # Fail closed: planner should block if type is missing.
      return ""

    # Use dialect-safe identifier rendering.
    tbl = self.render_table_identifier(schema, table)
    col = self.render_identifier(column)
    return f"ALTER TABLE {tbl} ADD COLUMN {col} {column_type}"
  

  def render_drop_column(self, schema: str, table: str, column: str) -> str:
    """
    Default DROP COLUMN DDL. Dialects can override if needed.
    WARNING: destructive; caller must gate via policy/env.
    """
    tbl = self.render_table_identifier(schema, table)
    col = self.render_identifier(column)
    return f"ALTER TABLE {tbl} DROP COLUMN {col}"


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
    Render DDL to change a column's physical type.
    Default: unsupported -> return empty string (planner must rebuild instead).

    old_type:
      Optional physical type string from introspection. Dialects may use this to decide
      whether an in-place ALTER is safe/supported or whether the planner should rebuild.
    """
    return ""


  def render_landing_column_widening(self, *, schema, table, column, new_type, old_type, nullable):
    """In-place type widening, retaining the existing NULL constraint."""
    if not self.supports_alter_column_type:
      return ""
    return self.render_alter_column_type(
      schema=schema, table=table, column=column, new_type=new_type, old_type=old_type,
    )

  def render_landing_nullable_column(self, *, schema, table, column, physical_type):
    """Add a nullable field without backfilling existing landing rows."""
    return self.render_add_column(schema, table, column, physical_type)


  def render_drop_table(self, *, schema: str, table: str, cascade: bool = False) -> str:
    """
    Drop a table (no IF EXISTS).
    Used for rebuild workflows where the planner has already proven existence.
    Default ignores cascade unless overridden by dialects that support it.
    """
    target = self.render_table_identifier(schema, table)
    return f"DROP TABLE {target}"


  def render_drop_table_if_exists(self, *, schema: str, table: str, cascade: bool = False) -> str:
    """
    Drop a table if it exists.

    - Default: no CASCADE (dialects may override).
    - cascade flag is supported for engines like Postgres.
    """
    # Default ignores cascade unless overridden by a dialect.
    target = self.render_table_identifier(schema, table)
    return f"DROP TABLE IF EXISTS {target}"


  def render_drop_view_if_exists(
    self,
    *,
    schema: str,
    view: str,
    materialized: bool = False,
    cascade: bool = False,
  ) -> str:
    """
    Drop a view if it exists.

    Dialects may override for platform-specific object types or cascade syntax.
    The default intentionally does not cascade unless a dialect chooses to honor it.
    """
    target = self.render_table_identifier(schema, view)
    obj = "MATERIALIZED VIEW" if materialized else "VIEW"
    return f"DROP {obj} IF EXISTS {target}"


  def render_truncate_table(self, *, schema: str, table: str) -> str:
    """
    Default implementation: DELETE FROM (safe, widely supported).
    Dialects can override with TRUNCATE TABLE for performance.
    """
    full = self.render_table_identifier(schema, table)
    return f"DELETE FROM {full};"
  
  def render_rename_table(self, schema: str, old_table: str, new_table: str) -> str:
    """
    Default table rename (works for DuckDB/Postgres/BigQuery-style dialects):
      ALTER TABLE <schema>.<old> RENAME TO <new>

    Note: new_table is intentionally unqualified (no schema prefix).
    """
    old_full = self.render_table_identifier(schema, old_table)
    new_name = self.render_identifier(new_table)
    return f"ALTER TABLE {old_full} RENAME TO {new_name}"

  def render_rename_column(self, schema: str, table: str, old: str, new: str) -> str:
    # Default ANSI-ish
    return (
      f"ALTER TABLE {self.render_table_identifier(schema, table)} "
      f"RENAME COLUMN {self.render_identifier(old)} TO {self.render_identifier(new)}"
    )

  # ---------------------------------------------------------------------------
  # 5. DML / load SQL primitives
  # ---------------------------------------------------------------------------
  def render_insert_into_table(
    self,
    schema_name: str,
    table_name: str,
    select_sql: str,
    *,
    target_columns: list[str] | None = None,
  ) -> str:
    """
    Default: INSERT INTO <schema>.<table> [(col, ...)] <select>.
    """
    table = self.render_table_identifier(schema_name, table_name)
    if target_columns:
      cols = ", ".join(self.render_identifier(c) for c in target_columns)
      return f"INSERT INTO {table} ({cols})\n{select_sql}"
    return f"INSERT INTO {table}\n{select_sql}"


  def render_single_row_select(
    self,
    *,
    select_exprs: Sequence[str],
    where_sql: str | None = None,
  ) -> str:
    """
    Render a SELECT that produces one synthetic row.

    This is used for idempotent artificial-member INSERT statements where the
    projected values are constants or runtime placeholders and no physical
    source table is needed.
    """
    select_sql = "SELECT\n  " + ",\n  ".join(select_exprs)
    if where_sql:
      select_sql += "\nWHERE " + where_sql
    return select_sql
  

  def render_calendar_bounds(self, *, schema: str, table: str) -> str:
    """Inspect generated Calendar completeness using canonical date identity."""
    tbl = self.render_table_identifier(schema, table)
    day = self.render_identifier('calendar_date')
    return (
      f'SELECT COUNT(*), COUNT(DISTINCT {day}), MIN({day}), MAX({day}) '
      f'FROM {tbl}'
    )

  def render_calendar_existing_rows(self, *, schema: str, table: str,
      columns: list[str]) -> str:
    """Return every stored Calendar attribute for deterministic integrity review."""
    tbl = self.render_table_identifier(schema, table)
    cols = ', '.join(self.render_identifier(col) for col in columns)
    day = self.render_identifier('calendar_date')
    return f'SELECT {cols} FROM {tbl} ORDER BY {day}'

  # Preserve the established conservative policy unless a dialect opts in.
  CALENDAR_INSERT_BATCH_SIZE = 50
  CALENDAR_INSERT_MAX_ROWS = 100
  CALENDAR_INSERT_MAX_SQL_BYTES: int | None = None

  def render_calendar_insert_rows(self, *, schema: str, table: str,
      columns: list[str], rows) -> str:
    """Dialect-owned literals and quoted identifiers for generated Calendar rows."""
    tbl = self.render_table_identifier(schema, table)
    cols = ', '.join(self.render_identifier(col) for col in columns)
    values = ',\n'.join(
      '(' + ', '.join(self.render_literal(row[col]) for col in columns) + ')'
      for row in rows
    )
    if not values:
      raise ValueError('Cannot render empty Calendar insert batch.')
    return f'INSERT INTO {tbl} ({cols}) VALUES\n{values}'

  def render_calendar_prune(self, *, schema: str, table: str,
      start: datetime.date, end: datetime.date) -> str:
    tbl = self.render_table_identifier(schema, table)
    day = self.render_identifier('calendar_date')
    return (
      f'DELETE FROM {tbl} WHERE {day} < {self.render_literal(start)} '
      f'OR {day} > {self.render_literal(end)}'
    )

  def render_insert_values_statement(
    self,
    schema_name: str,
    table_name: str,
    *,
    target_columns: list[str],
    values_sql: str,
  ) -> str:
    """
    Render an INSERT ... VALUES statement.

    This is used by ingestion/landing code paths that bulk insert rows via
    execute_many() (parameterized VALUES).

    values_sql must be a single VALUES clause payload, e.g.:
      "(%s, %s, %s)"
      "(?, ?, ?)"
    Dialects can override to support special syntaxes.
    """
    table = self.render_table_identifier(schema_name, table_name)
    cols = ", ".join(self.render_identifier(c) for c in (target_columns or []))
    return f"INSERT INTO {table} ({cols}) VALUES {values_sql};"

  
  # ---------------------------------------------------------------------------
  # Historization (SCD Type 2) SQL rendering
  # ---------------------------------------------------------------------------
  def render_hist_changed_update_sql(
    self,
    *,
    schema_name: str,
    hist_table: str,
    rawcore_table: str,
  ) -> str:
    """
    Close changed rows in the history table (SCD2):
    - match on business key (rawcore surrogate key)
    - detect changes via row_hash
    - set version_ended_at/version_state/load_run_id

    Default implementation assumes ANSI-ish UPDATE ... FROM syntax.
    Dialects that require T-SQL style UPDATE <alias> ... FROM ... should override.
    """
    hist_tbl = self.render_table_identifier(schema_name, hist_table)
    rc_tbl = self.render_table_identifier(schema_name, rawcore_table)

    sk_name = self.render_identifier(f"{rawcore_table}_key")
    row_hash = self.render_identifier("row_hash")

    return (
      f"UPDATE {hist_tbl} AS h\n"
      "SET\n"
      "  version_ended_at = {{ load_timestamp }},\n"
      "  version_state    = 'changed',\n"
      "  load_run_id      = {{ load_run_id }}\n"
      "WHERE h.version_ended_at IS NULL\n"
      "  AND EXISTS (\n"
      "    SELECT 1\n"
      f"    FROM {rc_tbl} AS r\n"
      f"    WHERE r.{sk_name} = h.{sk_name}\n"
      f"      AND r.{row_hash} <> h.{row_hash}\n"
      "  );"
    )

  def render_hist_delete_sql(
    self,
    *,
    schema_name: str,
    hist_table: str,
    rawcore_table: str,
  ) -> str:
    """
    Mark deleted business keys in the history table (SCD2):

    If a key is present in history (active row), but no longer exists in rawcore,
    we close the active version and mark it as deleted.

    Default implementation assumes ANSI-ish UPDATE ... FROM syntax.
    Dialects that require T-SQL style UPDATE <alias> ... FROM ... should override.
    """
    hist_tbl = self.render_table_identifier(schema_name, hist_table)
    rc_tbl = self.render_table_identifier(schema_name, rawcore_table)

    sk_name = self.render_identifier(f"{rawcore_table}_key")

    return (
      f"UPDATE {hist_tbl} AS h\n"
      "SET\n"
      "  version_ended_at = {{ load_timestamp }},\n"
      "  version_state    = 'deleted',\n"
      "  load_run_id      = {{ load_run_id }}\n"
      "WHERE h.version_ended_at IS NULL\n"
      "  AND NOT EXISTS (\n"
      "    SELECT 1\n"
      f"    FROM {rc_tbl} AS r\n"
      f"    WHERE r.{sk_name} = h.{sk_name}\n"
      "  );"
    )


  def render_hist_insert_statement(
    self,
    *,
    hist_schema: str,
    hist_table: str,
    hist_columns_sql: list[str],
    source_schema: str,
    source_table: str,
    source_alias: str,
    select_exprs_sql: list[str],
    exists_schema: str,
    exists_table: str,
    exists_alias: str,
    exists_predicates: list[str],
    exists_negated: bool,
  ) -> str:
    """Render an INSERT ... SELECT guarded by (NOT) EXISTS.

    elevata convention:
      - load_sql supplies semantic ingredients (already-rendered identifiers and predicates)
      - dialect owns the SQL shape (and can override this method if needed)
    """
    hist_fqn = self.render_table_identifier(hist_schema, hist_table)
    src_fqn = self.render_table_identifier(source_schema, source_table)
    ex_fqn = self.render_table_identifier(exists_schema, exists_table)

    exists_kw = "NOT EXISTS" if exists_negated else "EXISTS"
    preds = [p for p in (exists_predicates or []) if (p or "").strip()]
    pred_sql = "\n    AND ".join(preds) if preds else "1=1"

    cols_sql = ",\n  ".join(hist_columns_sql)
    exprs_sql = ",\n  ".join(select_exprs_sql)

    return (
      f"INSERT INTO {hist_fqn} (\n"
      f"  {cols_sql}\n"
      f")\n"
      "SELECT\n"
      f"  {exprs_sql}\n"
      f"FROM {src_fqn} AS {source_alias}\n"
      f"WHERE {exists_kw} (\n"
      "  SELECT 1\n"
      f"  FROM {ex_fqn} AS {exists_alias}\n"
      f"  WHERE {pred_sql}\n"
      ");"
    )


  def render_hist_incremental_statement(
    self,
    *,
    schema_name: str,
    hist_table: str,
    rawcore_table: str,
    include_comment: bool,
    include_inserts: bool,
    changed_insert_kwargs: dict | None,
    new_insert_kwargs: dict | None,
  ) -> str:
    """Render the full SCD2 incremental pipeline for a *_hist dataset.

    The default orchestration is:
      1) close changed versions (UPDATE)
      2) mark deleted business keys (UPDATE)
      3) insert new versions for changed keys (INSERT..SELECT..EXISTS) [optional]
      4) insert first versions for new keys (INSERT..SELECT..NOT EXISTS) [optional]
    """
    parts: list[str] = []

    if include_comment:
      parts.append(
        f"-- History load for {schema_name}.{hist_table} (SCD Type 2).\n"
        f"-- Real SQL for new, changed and deleted business keys follows below.\n"
      )

    parts.append(
      self.render_hist_changed_update_sql(
        schema_name=schema_name,
        hist_table=hist_table,
        rawcore_table=rawcore_table,
      )
    )
    parts.append("")
    parts.append(
      self.render_hist_delete_sql(
        schema_name=schema_name,
        hist_table=hist_table,
        rawcore_table=rawcore_table,
      )
    )

    if include_inserts:
      if changed_insert_kwargs:
        parts.append("")
        parts.append(self.render_hist_insert_statement(**changed_insert_kwargs))
      if new_insert_kwargs:
        parts.append("")
        parts.append(self.render_hist_insert_statement(**new_insert_kwargs))

    sql = "\n".join([p for p in parts if p is not None]).rstrip()
    return sql + "\n"


  def render_reference_component_populated_predicate(
    self,
    *,
    table_alias: str,
    column_name: str,
    datatype: str | None = None,
  ) -> str:
    """
    Render a predicate that checks whether a child reference component is
    usable for inferred-member creation.

    NULL values are never usable. For text-like columns, empty or blank values
    are treated as incomplete reference components as well.
    """
    alias_sql = self.render_identifier(table_alias)
    column_sql = self.render_identifier(column_name)
    ref_sql = f"{alias_sql}.{column_sql}"

    dtype = str(datatype or "").strip().upper()
    text_like = dtype in {
      "CHAR",
      "NCHAR",
      "NVARCHAR",
      "STRING",
      "TEXT",
      "VARCHAR",
    }

    if text_like:
      return (
        f"{ref_sql} IS NOT NULL "
        f"AND TRIM({ref_sql}) <> {self.render_literal('')}"
      )

    return f"{ref_sql} IS NOT NULL"


  def render_default_member_fallback_statement(
    self,
    *,
    child_schema: str | None,
    child_table: str,
    parent_schema: str | None,
    parent_table: str,
    child_reference_key_column: str,
    parent_surrogate_key_column: str,
    default_member_key_sql: str,
    child_alias: str = "c",
    parent_alias: str = "p",
  ) -> str:
    """
    Render an idempotent update that maps unresolved child reference keys to
    the referenced dataset's default member key.

    The semantic service decides whether a modeled reference allows fallback.
    The dialect owns the final DML shape.
    """
    child_table_sql = self.render_table_identifier(child_schema, child_table)
    parent_table_sql = self.render_table_identifier(parent_schema, parent_table)

    child_alias_sql = self.render_identifier(child_alias)
    parent_alias_sql = self.render_identifier(parent_alias)
    child_key_sql = self.render_identifier(child_reference_key_column)
    parent_key_sql = self.render_identifier(parent_surrogate_key_column)

    return "\n".join([
      f"UPDATE {child_table_sql} AS {child_alias_sql}",
      f"SET {child_key_sql} = {default_member_key_sql}",
      "WHERE NOT EXISTS (",
      "  SELECT 1",
      f"  FROM {parent_table_sql} AS {parent_alias_sql}",
      f"  WHERE {parent_alias_sql}.{parent_key_sql} = {child_alias_sql}.{child_key_sql}",
      ")",
    ])


  def render_reference_integrity_missing_examples_statement(
    self,
    *,
    child_schema: str | None,
    child_table: str,
    parent_schema: str | None,
    parent_table: str,
    key_pairs: list[tuple[str, str]],
    example_limit: int = 20,
    child_alias: str = "c",
    parent_alias: str = "p",
  ) -> str:
    """
    Render a read-only anti-join that returns missing parent key examples.

    This is a dialect responsibility primitive: the reference integrity service
    supplies only semantic ingredients (child/parent tables and key pairs), while
    the dialect decides the SQL shape and pagination syntax.

    key_pairs contains tuples in the form:
      (child_column, parent_column)

    Returned rows are not statistical samples. Every returned row is a proven
    child key combination that currently does not resolve to a parent row. The
    limit only caps how many examples are returned for review.
    """
    return self._render_reference_integrity_missing_examples_statement(
      child_schema=child_schema,
      child_table=child_table,
      parent_schema=parent_schema,
      parent_table=parent_table,
      key_pairs=key_pairs,
      example_limit=example_limit,
      child_alias=child_alias,
      parent_alias=parent_alias,
      limit_style="limit",
    )


  def _render_reference_integrity_missing_examples_statement(
    self,
    *,
    child_schema: str | None,
    child_table: str,
    parent_schema: str | None,
    parent_table: str,
    key_pairs: list[tuple[str, str]],
    example_limit: int,
    child_alias: str,
    parent_alias: str,
    limit_style: str,
  ) -> str:
    """
    Render the shared reference-integrity anti-join shape for this dialect.

    limit_style:
      - "limit": append LIMIT after ORDER BY
      - "top": render TOP in the SELECT head (T-SQL family)
    """
    pairs = [
      (str(child_col or "").strip(), str(parent_col or "").strip())
      for child_col, parent_col in (key_pairs or [])
    ]
    pairs = [
      (child_col, parent_col)
      for child_col, parent_col in pairs
      if child_col and parent_col
    ]
    if not pairs:
      raise ValueError(
        "render_reference_integrity_missing_examples_statement requires non-empty key_pairs"
      )

    limit = max(1, int(example_limit or 20))
    q = self.render_identifier
    child_alias_sql = q(child_alias)
    parent_alias_sql = q(parent_alias)
    child_fqn = self.render_table_identifier(child_schema, child_table)
    parent_fqn = self.render_table_identifier(parent_schema, parent_table)

    def col(alias_sql: str, column_name: str) -> str:
      return f"{alias_sql}.{q(column_name)}"

    select_head = "SELECT DISTINCT"
    if limit_style == "top":
      select_head = f"SELECT DISTINCT TOP ({limit})"

    select_items = [
      f"{col(child_alias_sql, child_col)} AS {q(child_col)}"
      for child_col, _parent_col in pairs
    ]
    join_predicates = [
      f"{col(child_alias_sql, child_col)} = {col(parent_alias_sql, parent_col)}"
      for child_col, parent_col in pairs
    ]
    parent_missing_predicates = [
      f"{col(parent_alias_sql, parent_col)} IS NULL"
      for _child_col, parent_col in pairs
    ]
    child_populated_predicates = [
      f"{col(child_alias_sql, child_col)} IS NOT NULL"
      for child_col, _parent_col in pairs
    ]
    order_items = [
      col(child_alias_sql, child_col)
      for child_col, _parent_col in pairs
    ]

    sql = "\n".join([
      select_head,
      "  " + ",\n  ".join(select_items),
      f"FROM {child_fqn} AS {child_alias_sql}",
      f"LEFT JOIN {parent_fqn} AS {parent_alias_sql}",
      "  ON " + "\n AND ".join(join_predicates),
      "WHERE " + "\n  AND ".join(parent_missing_predicates),
      "  AND " + "\n  AND ".join(child_populated_predicates),
      "ORDER BY " + ", ".join(order_items),
    ])

    if limit_style == "limit":
      sql = f"{sql}\nLIMIT {limit}"

    return sql.rstrip()


  def render_quality_not_null_examples_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    column_name: str,
    context_columns: list[str] | None = None,
    example_limit: int = 20,
    table_alias: str = "q",
  ) -> str:
    """
    Render a bounded read-only query for NOT NULL quality violations.

    The quality review service supplies only semantic ingredients: target table,
    checked column and optional context columns. The dialect owns identifier
    rendering, pagination syntax and final SQL shape.
    """
    return self._render_quality_not_null_examples_statement(
      schema_name=schema_name,
      table_name=table_name,
      column_name=column_name,
      context_columns=context_columns,
      example_limit=example_limit,
      table_alias=table_alias,
      limit_style="limit",
    )


  def _render_quality_not_null_examples_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    column_name: str,
    context_columns: list[str] | None,
    example_limit: int,
    table_alias: str,
    limit_style: str,
  ) -> str:
    """Render the shared NOT NULL violation example query shape."""
    checked_column = str(column_name or "").strip()
    if not checked_column:
      raise ValueError(
        "render_quality_not_null_examples_statement requires column_name"
      )

    limit = max(1, int(example_limit or 20))
    q = self.render_identifier
    alias_sql = q(table_alias)
    table_sql = self.render_table_identifier(schema_name, table_name)

    selected_columns: list[str] = []
    for raw_column in list(context_columns or []) + [checked_column]:
      col = str(raw_column or "").strip()
      if col and col not in selected_columns:
        selected_columns.append(col)

    select_head = "SELECT"
    if limit_style == "top":
      select_head = f"SELECT TOP ({limit})"

    def col_sql(col: str) -> str:
      return f"{alias_sql}.{q(col)}"

    select_items = [
      f"{col_sql(col)} AS {q(col)}"
      for col in selected_columns
    ]
    order_items = [
      col_sql(col)
      for col in selected_columns
      if col != checked_column
    ]

    lines = [
      select_head,
      "  " + ",\n  ".join(select_items),
      f"FROM {table_sql} AS {alias_sql}",
      f"WHERE {col_sql(checked_column)} IS NULL",
    ]
    if order_items:
      lines.append("ORDER BY " + ", ".join(order_items))

    sql = "\n".join(lines)
    if limit_style == "limit":
      sql = f"{sql}\nLIMIT {limit}"

    return sql.rstrip()


  def render_quality_duplicate_key_examples_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    key_columns: list[str],
    example_limit: int = 20,
    table_alias: str = "q",
  ) -> str:
    """
    Render a bounded read-only query for duplicate key examples.

    The quality review service decides which metadata-defined key columns form
    the check. The dialect owns the SQL shape and pagination syntax.
    """
    return self._render_quality_duplicate_key_examples_statement(
      schema_name=schema_name,
      table_name=table_name,
      key_columns=key_columns,
      example_limit=example_limit,
      table_alias=table_alias,
      limit_style="limit",
    )


  def _render_quality_duplicate_key_examples_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    key_columns: list[str],
    example_limit: int,
    table_alias: str,
    limit_style: str,
  ) -> str:
    """Render the shared duplicate-key example query shape."""
    keys: list[str] = []
    for raw_column in key_columns or []:
      col = str(raw_column or "").strip()
      if col and col not in keys:
        keys.append(col)

    if not keys:
      raise ValueError(
        "render_quality_duplicate_key_examples_statement requires key_columns"
      )

    limit = max(1, int(example_limit or 20))
    q = self.render_identifier
    alias_sql = q(table_alias)
    table_sql = self.render_table_identifier(schema_name, table_name)

    def col_sql(col: str) -> str:
      return f"{alias_sql}.{q(col)}"

    select_head = "SELECT"
    if limit_style == "top":
      select_head = f"SELECT TOP ({limit})"

    select_items = [
      f"{col_sql(col)} AS {q(col)}"
      for col in keys
    ] + [
      "COUNT(*) AS duplicate_count",
    ]
    populated_predicates = [
      f"{col_sql(col)} IS NOT NULL"
      for col in keys
    ]
    group_items = [col_sql(col) for col in keys]
    order_items = ["duplicate_count DESC"] + group_items

    sql = "\n".join([
      select_head,
      "  " + ",\n  ".join(select_items),
      f"FROM {table_sql} AS {alias_sql}",
      "WHERE " + "\n  AND ".join(populated_predicates),
      "GROUP BY " + ", ".join(group_items),
      "HAVING COUNT(*) > 1",
      "ORDER BY " + ", ".join(order_items),
    ])

    if limit_style == "limit":
      sql = f"{sql}\nLIMIT {limit}"

    return sql.rstrip()


  def render_quality_blank_string_examples_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    column_name: str,
    context_columns: list[str] | None = None,
    example_limit: int = 20,
    table_alias: str = "q",
  ) -> str:
    """
    Render a bounded read-only query for blank string quality warnings.

    The quality review service decides which metadata-defined text column should
    be checked. The dialect owns identifier rendering, trimming expression and
    pagination syntax.
    """
    return self._render_quality_blank_string_examples_statement(
      schema_name=schema_name,
      table_name=table_name,
      column_name=column_name,
      context_columns=context_columns,
      example_limit=example_limit,
      table_alias=table_alias,
      limit_style="limit",
    )


  def _render_quality_blank_string_examples_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    column_name: str,
    context_columns: list[str] | None,
    example_limit: int,
    table_alias: str,
    limit_style: str,
  ) -> str:
    """Render the shared blank-string example query shape."""
    checked_column = str(column_name or "").strip()
    if not checked_column:
      raise ValueError(
        "render_quality_blank_string_examples_statement requires column_name"
      )

    limit = max(1, int(example_limit or 20))
    q = self.render_identifier
    alias_sql = q(table_alias)
    table_sql = self.render_table_identifier(schema_name, table_name)

    selected_columns: list[str] = []
    for raw_column in list(context_columns or []) + [checked_column]:
      col = str(raw_column or "").strip()
      if col and col not in selected_columns:
        selected_columns.append(col)

    select_head = "SELECT"
    if limit_style == "top":
      select_head = f"SELECT TOP ({limit})"

    def col_sql(col: str) -> str:
      return f"{alias_sql}.{q(col)}"

    select_items = [
      f"{col_sql(col)} AS {q(col)}"
      for col in selected_columns
    ]
    order_items = [
      col_sql(col)
      for col in selected_columns
      if col != checked_column
    ]
    checked_sql = col_sql(checked_column)

    lines = [
      select_head,
      "  " + ",\n  ".join(select_items),
      f"FROM {table_sql} AS {alias_sql}",
      f"WHERE {checked_sql} IS NOT NULL",
      f"  AND TRIM({checked_sql}) = ''",
    ]
    if order_items:
      lines.append("ORDER BY " + ", ".join(order_items))

    sql = "\n".join(lines)
    if limit_style == "limit":
      sql = f"{sql}\nLIMIT {limit}"

    return sql.rstrip()


  def render_quality_row_presence_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    probe_column: str | None = None,
  ) -> str:
    """
    Render a bounded read-only row-presence statement for dataset-level quality checks.

    The quality review service only needs to know whether at least one row
    exists. The dialect owns the concrete table identifier and pagination shape.

    probe_column is optional and allows callers to select a real target column
    instead of a literal. This avoids connector-specific metadata issues for
    constant-only result sets on some backends while keeping the check bounded.
    """
    table_sql = self.render_table_identifier(schema_name, table_name)
    probe = str(probe_column or "").strip()
    if probe:
      probe_sql = self.render_identifier(probe)
      return f"SELECT {probe_sql} AS row_exists\nFROM {table_sql}\nLIMIT 1"
    return f"SELECT 1 AS row_exists\nFROM {table_sql}\nLIMIT 1"


  def render_quality_row_count_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
  ) -> str:
    """
    Render a read-only row-count statement for callers that need an exact count.

    Architecture Quality Review uses row presence instead of exact counts so
    dataset-level checks remain bounded and lightweight.
    """
    table_sql = self.render_table_identifier(schema_name, table_name)
    return f"SELECT COUNT(*) AS row_count\nFROM {table_sql}"


  RAW_COVERAGE_COUNT_FUNCTION = "COUNT"

  def render_raw_coverage_counts(self, *, schema_name: str, table_name: str, load_run_id: str) -> str:
    """Count all RAW rows and those produced by the exact completed ingestion."""
    table = self.render_table_identifier(schema_name, table_name)
    run_column = self.render_identifier("load_run_id")
    run_value = self.render_literal(load_run_id)
    count = self.RAW_COVERAGE_COUNT_FUNCTION
    return (f"SELECT {count}(*), {count}(CASE WHEN {run_column} = {run_value} THEN 1 ELSE NULL END) "
            f"FROM {table}")

  def render_atomic_merge_script(
    self, *, setup_sql: tuple[str, ...], validation_checks: tuple[tuple[str, str], ...],
    merge_sql: str, cleanup_sql: str,
  ) -> str:
    """Render a single server-side transaction including fail-closed checks."""
    raise NotImplementedError(f"Scripted merge is not supported by {self.DIALECT_NAME}.")

  def render_atomic_merge_snapshot(
    self, *, target_sql: str, snapshot_name: str, source_select_sql: str,
    columns: tuple[str, ...], snapshot_guard_column: str | None = None,
  ) -> tuple[str, tuple[str, ...], str]:
    """Return snapshot relation, ordered lock/create/populate SQL and cleanup SQL.

    The dialect and engine coordinate target writes until commit using native
    or runtime mechanisms and create a typed snapshot. Source
    projection is evaluated exactly once. No target DML is allowed here.
    Unsupported dialects must fail closed.
    """
    raise NotImplementedError(f"Atomic merge snapshots are not supported by {self.DIALECT_NAME}.")

  def render_merge_snapshot_columns(self, *, columns, snapshot_guard_column=None,
                                    target_alias=None, source_alias=None):
    """Render typed target projections and optional snapshot-only integer status."""
    q = self.render_identifier
    def qualified(name, alias):
      return f"{alias}.{q(name)}" if alias else q(name)
    names = list(columns)
    target = [qualified(c, target_alias) for c in names]
    if snapshot_guard_column:
      names.append(snapshot_guard_column)
      target.append(f"0 AS {q(snapshot_guard_column)}")
    return (", ".join(q(c) for c in names), ", ".join(target),
            ", ".join(qualified(c, source_alias) for c in names))

  def render_merge_default_status_violation(self, *, source_sql: str, guard_column: str) -> str:
    """Reject a snapshot known to contain only default members (or no rows).

    Unknown marker values do not establish an all-default snapshot. The
    independent empty-source guard and identity checks remain mandatory.
    """
    flag = self.render_identifier(guard_column)
    return (
      "SELECT CASE WHEN EXISTS "
      f"(SELECT 1 FROM {source_sql} WHERE {flag} IS NULL OR {flag} <> 1) "
      "THEN 0 ELSE 1 END"
    )

  def render_merge_key_violation(self, *, relation_sql: str, keys: tuple[str, ...]) -> str:
    """Return one scalar flag for NULL or duplicate identity tuples."""
    if not keys:
      raise ValueError("Merge key validation requires key columns.")
    columns = [self.render_identifier(key) for key in keys]
    nulls = " OR ".join(f"{col} IS NULL" for col in columns)
    group = ", ".join(columns)
    return (
      "SELECT CASE WHEN EXISTS (\n"
      f"  SELECT 1 FROM {relation_sql} WHERE {nulls}\n"
      ") OR EXISTS (\n"
      f"  SELECT 1 FROM {relation_sql} GROUP BY {group} HAVING COUNT(*) > 1\n"
      ") THEN 1 ELSE 0 END"
    )


  def render_merge_matched_target_key_violation(
    self, *, source_sql: str, target_sql: str, keys: tuple[str, ...],
  ) -> str:
    """Detect duplicate target tuples among identities present in the source.

    Source keys must already be non-null. Unmatched target rows are outside
    this check; it does not establish global target integrity.
    """
    if not keys:
      raise ValueError("Merge key validation requires key columns.")
    q = self.render_identifier
    def col(alias, name):
      return f"{q(alias)}.{q(name)}"
    matches = " AND ".join(f"{col('s', k)} = {col('t', k)}" for k in keys)
    group = ", ".join(col('t', k) for k in keys)
    return (
      "SELECT CASE WHEN EXISTS (\n"
      f"  SELECT 1 FROM {target_sql} AS {q('t')}\n"
      f"  WHERE EXISTS (SELECT 1 FROM {source_sql} AS {q('s')} WHERE {matches})\n"
      f"  GROUP BY {group} HAVING COUNT(*) > 1\n"
      ") THEN 1 ELSE 0 END"
    )


  def render_merge_full_identity_violation(
    self, *, source_sql: str, target_sql: str,
    match_keys: tuple[str, ...], immutable_columns: tuple[str, ...],
  ) -> str:
    """Detect conflicting identity tuples after full key uniqueness checks.

    Each relation has at most one row per match key and no NULL match keys.
    Deduplicate identical tuples across both relations, then detect keys with
    multiple distinct tuples. GROUP BY also treats equal NULL attributes as
    identical. No cross-relation join or per-row target lookup is needed.
    """
    if not match_keys or not set(match_keys).issubset(immutable_columns) or not set(immutable_columns).difference(match_keys):
      raise ValueError("Full merge identity validation requires match and non-match identity columns.")
    q = self.render_identifier
    cols = ", ".join(q(c) for c in immutable_columns)
    keys = ", ".join(q(c) for c in match_keys)
    return (
      "SELECT CASE WHEN EXISTS (\n"
      f"  SELECT 1 FROM (\n"
      f"    SELECT {cols} FROM (\n"
      f"      SELECT {cols} FROM {source_sql}\n"
      f"      UNION ALL\n"
      f"      SELECT {cols} FROM {target_sql}\n"
      f"    ) AS {q('identity_rows')} GROUP BY {cols}\n"
      f"  ) AS {q('identity_pairs')} GROUP BY {keys} HAVING COUNT(*) > 1\n"
      ") THEN 1 ELSE 0 END"
    )


  def render_merge_identity_violation(
    self, *, source_sql: str, target_sql: str,
    match_keys: tuple[str, ...], immutable_columns: tuple[str, ...],
  ) -> str:
    """Detect changes to immutable identity columns on matching rows."""
    if not match_keys or not immutable_columns:
      raise ValueError("Merge identity validation requires key columns.")
    q = self.render_identifier
    def col(alias, name):
      return f"{q(alias)}.{q(name)}"
    matches = " AND ".join(f"{col('s', k)} = {col('t', k)}" for k in match_keys)
    differences = []
    for name in immutable_columns:
      if name in match_keys:
        continue
      a, b = col("s", name), col("t", name)
      differences.append(
        f"({a} <> {b} OR ({a} IS NULL AND {b} IS NOT NULL) "
        f"OR ({a} IS NOT NULL AND {b} IS NULL))"
      )
    if not differences:
      raise ValueError("Merge identity validation requires non-match identity columns.")
    return (
      "SELECT CASE WHEN EXISTS (\n"
      f"  SELECT 1 FROM {source_sql} AS {q('s')}\n"
      f"  JOIN {target_sql} AS {q('t')} ON {matches}\n"
      f"  WHERE {' OR '.join(differences)}\n"
      ") THEN 1 ELSE 0 END"
    )


  def render_merge_delete_eligibility(self, *, protected_flags: tuple[str, ...], target_alias: str = "t") -> str:
    """Only explicitly false member flags permit deletion; NULL is protected."""
    q = self.render_identifier
    return " AND ".join(
      f"{q(target_alias)}.{q(c)} = {self.render_literal(False)}" for c in protected_flags
    ) or "1 = 1"

  def render_merge_empty_source_violation(self, *, source_sql: str) -> str:
    return f"SELECT CASE WHEN EXISTS (SELECT 1 FROM {source_sql}) THEN 0 ELSE 1 END"

  def render_merge_no_ordinary_source_violation(self, *, source_sql: str,
                                                protected_flags: tuple[str, ...]) -> str:
    """A source containing only protected/unknown members cannot authorize deletion."""
    eligible = self.render_merge_delete_eligibility(protected_flags=protected_flags, target_alias="s")
    return (f"SELECT CASE WHEN EXISTS (SELECT 1 FROM {source_sql} AS {self.render_identifier('s')} "
            f"WHERE {eligible}) THEN 0 ELSE 1 END")

  def render_full_source_merge(self, *, target_fqn: str, source_select_sql: str,
                               key_columns: list[str], update_columns: list[str],
                               insert_columns: list[str], protected_flags: tuple[str, ...]) -> str:
    """Render a complete-source synchronization using one native MERGE."""
    sql = self.render_merge_statement(
      target_fqn=target_fqn, source_select_sql=source_select_sql,
      key_columns=key_columns, update_columns=update_columns, insert_columns=insert_columns,
    )
    eligible = self.render_merge_delete_eligibility(protected_flags=protected_flags)
    return sql.rstrip().rstrip(";") + f"\nWHEN NOT MATCHED BY SOURCE AND ({eligible}) THEN DELETE;"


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
    Render an UPSERT / merge statement for this dialect.

    This is a *dialect responsibility* primitive: elevata's load layer supplies
    only the semantic ingredients (source SELECT + column lists), while the
    dialect decides the SQL shape (native MERGE, INSERT..ON CONFLICT, or a
    performance-oriented fallback like UPDATE+INSERT).

    Parameters:
      target_fqn:
        Fully-qualified target table identifier, already rendered (quoted) for
        this dialect (e.g. schema.table, or project.dataset.table).
      source_select_sql:
        A SELECT statement that yields columns whose names match `insert_columns`
        (or a superset). It must not end with a trailing semicolon.
      key_columns:
        Non-empty list of target column names used for matching (business key).
      update_columns:
        Target column names to update on match (typically non-key columns).
      insert_columns:
        Target column names to insert for new rows (stable order).
      target_alias / source_alias:
        Aliases used in the rendered statement.

    Semantics:
      - Updates existing rows matched on key_columns.
      - Inserts missing rows.
      - Deterministic output for deterministic inputs.

    Default behavior:
      - If supports_merge is True: render an ANSI-ish MERGE statement.
      - Otherwise: render an UPDATE ... FROM + INSERT ... WHERE NOT EXISTS fallback.
      - Dialects should override for idiomatic/performance-optimized SQL.
    """
    keys = [c for c in (key_columns or []) if c]
    if not keys:
      raise ValueError("render_merge_statement requires non-empty key_columns")

    insert_cols = [c for c in (insert_columns or []) if c]
    if not insert_cols:
      # Minimal insert set: keys + update columns, stable order.
      seen = set()
      insert_cols = []
      for c in keys + list(update_columns or []):
        if c and c not in seen:
          seen.add(c)
          insert_cols.append(c)

    updates = [c for c in (update_columns or []) if c and c not in set(keys)]

    q = self.render_identifier
    tgt = str(target_fqn).strip()
    src = f"(\n{source_select_sql.strip()}\n) AS {q(source_alias)}"

    on_pred = " AND ".join(
      [f"{q(target_alias)}.{q(k)} = {q(source_alias)}.{q(k)}" for k in keys]
    )

    if self.supports_merge:
      parts: list[str] = []
      parts.append(
        f"MERGE INTO {tgt} AS {q(target_alias)}\n"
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

    # Fallback: UPDATE then INSERT (anti-join)
    update_sql = ""
    if updates:
      set_sql = ", ".join(
        [f"{q(target_alias)}.{q(c)} = {q(source_alias)}.{q(c)}" for c in updates]
      )
      update_sql = (
        f"UPDATE {tgt} AS {q(target_alias)}\n"
        f"SET {set_sql}\n"
        f"FROM {src}\n"
        f"WHERE {on_pred};"
      )

    insert_cols_sql = ", ".join([q(c) for c in insert_cols])
    select_cols_sql = ", ".join([f"{q(source_alias)}.{q(c)}" for c in insert_cols])
    insert_sql = (
      f"INSERT INTO {tgt} ({insert_cols_sql})\n"
      f"SELECT {select_cols_sql}\n"
      f"FROM {src}\n"
      f"WHERE NOT EXISTS (\n"
      f"  SELECT 1\n"
      f"  FROM {tgt} AS {q(target_alias)}\n"
      f"  WHERE {on_pred}\n"
      f");"
    )

    if update_sql:
      return f"{update_sql}\n\n{insert_sql}".strip()
    return insert_sql.strip()


  def render_delete_detection_statement(
    self,
    target_schema,
    target_table,
    stage_schema,
    stage_table,
    join_predicates,
    scope_filter=None,
  ):
    """
    Default delete-detection implementation using DELETE + NOT EXISTS.

    join_predicates are strings like: "t.key = s.key"
    scope_filter (optional) is a full boolean expression string.
    """
    target = self.render_table_identifier(target_schema, target_table)
    stage = self.render_table_identifier(stage_schema, stage_table)

    join_sql = " AND ".join(join_predicates) if join_predicates else "1=1"

    conditions: list[str] = []
    if scope_filter:
      # scope_filter is already a boolean expression
      conditions.append(f"({scope_filter})")

    conditions.append(
      "NOT EXISTS (\n"
      "  SELECT 1\n"
      f"  FROM {stage} AS s\n"
      f"  WHERE {join_sql}\n"
      ")"
    )

    where_sql = "\n  AND ".join(conditions)

    sql = (
      f"DELETE FROM {target} AS t\n"
      f"WHERE {where_sql}"
    )

    # Always terminate for safe multi-statement execution (e.g., DELETE + MERGE).
    return sql.rstrip() + ";"
  
  
  def render_insert_load_run_log(self, *, meta_schema: str, values: dict[str, object]) -> str | None:
    """
    Render an INSERT INTO meta.load_run_log (...) VALUES (...) statement.

    v0.8.0: schema is canonical via LOAD_RUN_LOG_REGISTRY and the caller passes
    a fully normalized `values` dict (same keys/order as the canonical schema).
    Dialects must only render identifiers and literals safely.
    """
    raise NotImplementedError(f"{self.__class__.__name__} does not implement render_insert_load_run_log()")

  def _literal_for_meta_insert(self, *, table: str, column: str, value: object) -> str:
    """
    Hook for meta-table inserts.
    Default delegates to dialect.literal(); override in dialects if needed.
    """
    return self.literal(value)

  def render_insert_load_run_snapshot(self, *, meta_schema: str, values: dict[str, object]) -> str:
    """
    Generic INSERT for meta.load_run_snapshot using registry-order columns.
    """
    tbl = self.render_table_identifier(meta_schema, "load_run_snapshot")
    cols = list(LOAD_RUN_SNAPSHOT_REGISTRY.keys())

    col_sql = ",\n        ".join(self.render_identifier(c) for c in cols)
    val_sql = ",\n        ".join(
      self._literal_for_meta_insert(table="load_run_snapshot", column=c, value=values.get(c))
      for c in cols
    )

    sql = f"""
      INSERT INTO {tbl} (
        {col_sql}
      )
      VALUES (
        {val_sql}
      );
    """.strip()

    return sql

  def param_placeholder(self) -> str:
    """
    Placeholder for parameterized SQL statements used by the dialect's execution engine.
    Default matches DB-API qmark style (DuckDB, pyodbc).
    """
    return "?"

  # ---------------------------------------------------------------------------
  # 6. Expression / Select renderer
  # ---------------------------------------------------------------------------
  def literal(self, value: Any) -> str:
    """
    Render a Python value as a SQL literal in a dialect-agnostic way.
    Dialects may override this if they need special handling.
    """
    if value is None:
      return "NULL"

    if isinstance(value, bool):
      return "TRUE" if value else "FALSE"

    if isinstance(value, (int, float)):
      # For now we rely on the default string representation.
      return str(value)

    # Fallback for strings and other objects: use str() and escape single quotes.
    s = str(value)
    s = s.replace("'", "''")
    return f"'{s}'"

  def render_literal(self, value) -> str:
    """
    ANSI-ish default literals. Dialects override where necessary.
    """
    if value is None:
      return "NULL"
    if isinstance(value, bool):
      return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float, Decimal)):
      return str(value)
    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
      return f"DATE '{value.isoformat()}'"
    if isinstance(value, datetime.datetime):
      # ISO without timezone normalization (dialects can override)
      return f"TIMESTAMP '{value.isoformat(sep=' ', timespec='microseconds')}'"
    # strings
    s = str(value).replace("'", "''")
    return f"'{s}'"

  def render_expr(self, expr: Expr) -> str:
    """
    Default "ANSI-ish" expression renderer.
    Dialects may override for engine-specific functions or syntax.
    """
    if isinstance(expr, Literal):
      return self.render_literal(expr.value)

    if isinstance(expr, ColumnRef):
      if expr.table_alias:
        return f"{self.render_identifier(expr.table_alias)}.{self.render_identifier(expr.column_name)}"
      return self.render_identifier(expr.column_name)

    if isinstance(expr, Arithmetic):
      return self.render_arithmetic_expression(expr)

    if isinstance(expr, UnaryArithmetic):
      operator = str(expr.operator or "").strip()
      if operator not in {"+", "-"}:
        raise ValueError(f"Unsupported unary arithmetic operator: {operator!r}")
      return f"({operator}{self.render_expr(expr.expr)})"

    if isinstance(expr, Comparison):
      operator = str(expr.operator or "").strip()
      normalized = operator.upper() if operator.upper() == "LIKE" else operator
      if normalized not in {"=", "!=", "<", "<=", ">", ">=", "LIKE"}:
        raise ValueError(f"Unsupported comparison operator: {operator!r}")
      left_sql = self.render_expr(expr.left)
      right_sql = self.render_expr(expr.right)
      return f"({left_sql} {normalized} {right_sql})"

    if isinstance(expr, BooleanOp):
      operator = str(expr.operator or "").strip().upper()
      if operator not in {"AND", "OR"}:
        raise ValueError(f"Unsupported boolean operator: {operator!r}")
      if len(expr.parts or []) < 2:
        raise ValueError("Boolean expression requires at least two parts.")
      rendered = [self.render_expr(part) for part in expr.parts]
      return "(" + f" {operator} ".join(rendered) + ")"

    if isinstance(expr, Not):
      return f"(NOT {self.render_expr(expr.expr)})"

    if isinstance(expr, IsNull):
      negated = " NOT" if expr.negated else ""
      return f"({self.render_expr(expr.expr)} IS{negated} NULL)"

    if isinstance(expr, Between):
      negated = " NOT" if expr.negated else ""
      expr_sql = self.render_expr(expr.expr)
      lower_sql = self.render_expr(expr.lower)
      upper_sql = self.render_expr(expr.upper)
      return f"({expr_sql}{negated} BETWEEN {lower_sql} AND {upper_sql})"

    if isinstance(expr, InList):
      if not expr.values:
        raise ValueError("IN expression requires at least one value.")
      negated = " NOT" if expr.negated else ""
      expr_sql = self.render_expr(expr.expr)
      values_sql = ", ".join(self.render_expr(value) for value in expr.values)
      return f"({expr_sql}{negated} IN ({values_sql}))"

    if isinstance(expr, CaseWhen):
      if not expr.branches:
        raise ValueError("CASE expression requires at least one branch.")
      parts = ["CASE"]
      for branch in expr.branches:
        condition_sql = self.render_expr(branch.condition)
        result_sql = self.render_expr(branch.result)
        parts.append(f"WHEN {condition_sql} THEN {result_sql}")
      if expr.else_expr is not None:
        parts.append(f"ELSE {self.render_expr(expr.else_expr)}")
      parts.append("END")
      return " ".join(parts)

    if isinstance(expr, RawSql):
      # ------------------------------------------------------------
      # RawSql supports two "modes" seen in the codebase:
      #
      # 1) Structured template: expr.template = [str | Expr, ...]
      # 2) DuckDB-style string template:
      #    - replace "{alias}" via default_table_alias
      #    - replace "{expr:<name>}" via is_template + expr_bindings
      # ------------------------------------------------------------
      if getattr(expr, "template", None):
        parts: list[str] = []
        for p in expr.template:
          if isinstance(p, str):
            parts.append(p)
          else:
            parts.append(self.render_expr(p))
        return "".join(parts)

      sql = str(getattr(expr, "sql", ""))

      # DuckDB-style: replace {alias}
      default_alias = getattr(expr, "default_table_alias", None)
      if default_alias:
        sql = sql.replace("{alias}", str(default_alias))

      # DuckDB-style: replace {expr:<name>} via expr_bindings
      if getattr(expr, "is_template", False) and getattr(expr, "expr_bindings", None):
        import re

        def repl_expr(match: re.Match) -> str:
          key = match.group(1)
          bound = expr.expr_bindings.get(key)
          if bound is None:
            raise ValueError(
              f"Missing expr_binding for {key} in RawSql template: {getattr(expr, 'sql', '')}"
            )
          return self.render_expr(bound)

        sql = re.sub(r"\{expr:([A-Za-z0-9_]+)\}", repl_expr, sql)

      return sql

    if isinstance(expr, Cast):
      inner = self.render_expr(expr.expr)
      tt = getattr(expr, "target_type", None)
      if tt is None:
        # fail-safe
        return self.cast_expression(inner, "varchar")

      # Map the logical type contract, including optional parameters, to the
      # physical type for this dialect.
      db_type = self.map_logical_type(
        datatype=str(tt),
        max_length=getattr(expr, "max_length", None),
        precision=getattr(expr, "precision", None),
        scale=getattr(expr, "scale", None),
        strict=False,
      )
      if not db_type:
        # DuckDB behavior: if we can't map, do not emit a CAST.
        return inner
      return self.cast_expression(inner, db_type)

    if isinstance(expr, Coalesce):
      args_sql = ", ".join(self.render_expr(p) for p in expr.parts)
      return f"COALESCE({args_sql})"

    if isinstance(expr, Concat):
      rendered_parts = [self.render_expr(p) for p in expr.parts]
      return self.concat_expression(rendered_parts)
    
    if isinstance(expr, OrderByExpr):
      dir_sql = (expr.direction or "ASC").strip().upper()
      if dir_sql not in ("ASC", "DESC"):
        raise ValueError(f"Invalid ORDER BY direction: {dir_sql}")
      inner_sql = self.render_expr(expr.expr)
      return f"{inner_sql} {dir_sql}"

    if isinstance(expr, OrderByClause):
      if not expr.items:
        raise ValueError("ORDER BY clause requires at least one item.")
      return ", ".join(self.render_expr(i) for i in expr.items)

    if isinstance(expr, FuncCall):
      fn = (expr.name or "").strip()
      fn_lc = fn.lower()
      args = list(expr.args or [])

      # Special-case: hash256(...) must use dialect hash implementation
      # so tests see digest(...) / HASHBYTES(...) etc.
      if fn_lc in ("hash256", "sha256") and len(args) == 1:
        return self.hash_expression(self.render_expr(args[0]), algo="sha256")

      # Aggregate DISTINCT is represented logically as <FUNCTION>_DISTINCT.
      if fn.endswith("_DISTINCT"):
        aggregate_fn = fn[:-9]
        if aggregate_fn not in {"COUNT", "SUM", "AVG", "MIN", "MAX"}:
          raise ValueError(f"DISTINCT is not supported for aggregate function {aggregate_fn!r}.")
        if len(args) != 1:
          raise ValueError(f"{fn} requires exactly one argument.")
        return f"{aggregate_fn}(DISTINCT {self.render_expr(args[0])})"

      # STRING_AGG(value, delimiter[, order_by]) -> dialect-specific rendering
      if fn == "STRING_AGG":
        return self.render_string_agg(args)

      return self.render_function_call(fn, args)

    if isinstance(expr, WindowFunction):
      func_name = expr.name.upper()
      args_sql = ", ".join(self.render_expr(a) for a in (expr.args or []))
      func_sql = "COUNT(*)" if func_name == "COUNT" and not args_sql else f"{func_name}({args_sql})"
      win = expr.window or WindowSpec()
      parts = []
      if win.partition_by:
        part_sql = ", ".join(self.render_expr(e) for e in win.partition_by)
        parts.append(f"PARTITION BY {part_sql}")
      if win.order_by:
        order_sql = ", ".join(self.render_expr(e) for e in win.order_by)
        parts.append(f"ORDER BY {order_sql}")
      if win.frame is not None:
        parts.append(self.render_window_frame(win.frame))
      over_sql = " ".join(parts)
      return f"{func_sql} OVER ({over_sql})" if over_sql else f"{func_sql} OVER ()"

    # Fallback: attempt stringification (kept permissive for DSL growth)
    return str(expr)


  def render_window_frame(self, frame: WindowFrame) -> str:
    """Render a validated vendor-neutral ROWS/RANGE frame."""
    frame_type = str(frame.frame_type or "").strip().upper()
    if frame_type not in {"ROWS", "RANGE"}:
      raise ValueError(f"Unsupported window frame type: {frame_type!r}")
    start_sql = self.render_window_frame_boundary(frame.start)
    end_sql = self.render_window_frame_boundary(frame.end)
    return f"{frame_type} BETWEEN {start_sql} AND {end_sql}"


  def render_window_frame_boundary(self, boundary: WindowFrameBoundary) -> str:
    """Render one explicit window frame boundary."""
    kind = str(boundary.kind or "").strip().upper()
    if kind == "UNBOUNDED_PRECEDING":
      return "UNBOUNDED PRECEDING"
    if kind == "CURRENT_ROW":
      return "CURRENT ROW"
    if kind == "UNBOUNDED_FOLLOWING":
      return "UNBOUNDED FOLLOWING"
    if kind in {"PRECEDING", "FOLLOWING"}:
      offset = boundary.offset
      if not isinstance(offset, int) or isinstance(offset, bool) or offset < 0:
        raise ValueError(f"Window frame boundary {kind} requires a non-negative integer offset.")
      return f"{offset} {kind}"
    raise ValueError(f"Unsupported window frame boundary: {kind!r}")


  def render_arithmetic_expression(self, expr: Arithmetic) -> str:
    """Render portable arithmetic with ANSI-style operators by default."""
    operator = str(expr.operator or "").strip()
    if operator not in {"+", "-", "*", "/", "%"}:
      raise ValueError(f"Unsupported arithmetic operator: {operator!r}")
    left_sql = self.render_expr(expr.left)
    right_sql = self.render_expr(expr.right)
    return f"({left_sql} {operator} {right_sql})"


  def render_function_call(self, name: str, args: Sequence[Expr]) -> str:
    """Render a scalar function call, allowing dialects to override real syntax differences."""
    rendered_fn = self.render_function_name(name)
    args_sql = ", ".join(self.render_expr(arg) for arg in args)
    return f"{rendered_fn}({args_sql})"


  def render_function_name(self, name: str) -> str:
    """Return the physical function name for a logical scalar function."""
    original = str(name or "").strip()
    if not original:
      raise ValueError("Function name must not be empty.")
    return self.FUNCTION_NAME_OVERRIDES.get(original.upper(), original)


  def render_string_agg(self, args) -> str:
    """
    Render STRING_AGG in a dialect-friendly way.
    Signature: STRING_AGG(value, delimiter, order_by_expr?)
    Default: STRING_AGG(value, delimiter) (no ORDER BY support).
    Dialects may override to support ORDER BY.
    """
    if len(args) < 2:
      raise ValueError("STRING_AGG requires at least 2 arguments: value, delimiter.")
    value_sql = self.render_expr(args[0])
    delim_sql = self.render_expr(args[1])
    # optional order_by expr
    if len(args) >= 3 and args[2] is not None:
      # Base dialect does not implement order-by inside aggregation
      order_by_sql = self.render_expr(args[2])
      raise ValueError("STRING_AGG with ORDER BY is not supported by this dialect.")
    return f"STRING_AGG({value_sql}, {delim_sql})"


  def render_select(self, select: LogicalSelect) -> str:
    items_sql: list[str] = []

    # DSL compatibility: prefer select.select_list / select.from_
    select_list_obj = getattr(select, "select_list", None)
    if select_list_obj is None:
      select_list_obj = getattr(select, "items", None)
    select_list_obj = select_list_obj or []

    for it in select_list_obj:
      if isinstance(it, SelectItem):
        expr_sql = self.render_expr(it.expr)
        if it.alias:
          items_sql.append(f"{expr_sql} AS {self.render_identifier(it.alias)}")
        else:
          items_sql.append(expr_sql)
      else:
        items_sql.append(self.render_expr(it))

    select_list = ",\n  ".join(items_sql) if items_sql else "*"

    distinct = bool(getattr(select, "distinct", False))
    sql: list[str] = ["SELECT DISTINCT" if distinct else "SELECT", f"  {select_list}"]

    from_item = getattr(select, "from_", None)
    if from_item is None:
      from_item = getattr(select, "from_item", None)

    if from_item is not None:
      from_sql = self._render_from_item(from_item)

      sql.append("FROM")
      sql.append(f"  {from_sql}")

    for j in (getattr(select, "joins", None) or []):
      sql.append(self._render_join(j))

    where_expr = getattr(select, "where", None)
    if where_expr is not None:
      sql.append("WHERE")
      sql.append(f"  {self.render_expr(select.where)}")

    group_by = getattr(select, "group_by", None) or []
    if group_by:
      gb = ", ".join(self.render_expr(e) for e in group_by)
      sql.append(f"GROUP BY {gb}")

    having_expr = getattr(select, "having", None)
    if having_expr is not None:
      sql.append(f"HAVING {self.render_expr(having_expr)}")

    order_by = getattr(select, "order_by", None) or []
    if order_by:
      ob = ", ".join(self.render_expr(e) for e in order_by)
      sql.append(f"ORDER BY {ob}")

    limit_val = getattr(select, "limit", None)
    if limit_val is not None:
      sql.append(f"LIMIT {int(limit_val)}")

    offset_val = getattr(select, "offset", None)
    if offset_val is not None:
      sql.append(f"OFFSET {int(offset_val)}")

    return "\n".join(sql)
  

  def render_reserved_keywords_query(self) -> str:
    """
    Return a dialect-specific SQL query that yields one column with reserved keywords.

    The result must be a single-column recordset (keyword strings).
    """
    raise NotImplementedError("Dialect must implement render_reserved_keywords_query().")


  def render_plan(self, plan) -> str:
    """
    Render a logical plan into SQL.
    Needed for subqueries that may contain a LogicalUnion.
    """
    if isinstance(plan, LogicalSelect):
      return self.render_select(plan)
    if isinstance(plan, LogicalUnion):
      rendered_parts = [self.render_select(sel) for sel in plan.selects]
      ut = (plan.union_type or "").strip().upper()
      if ut == "ALL":
        sep = "UNION ALL"
      elif ut in ("DISTINCT", ""):
        sep = "UNION"
      else:
        raise ValueError(f"Unsupported union_type: {plan.union_type!r}")
      separator = f"\n{sep}\n"
      return separator.join(rendered_parts)
    raise TypeError(f"Unsupported logical plan type: {type(plan).__name__}")


  def _render_from_item(self, item: SourceTable | SubquerySource) -> str:
    if isinstance(item, SourceTable):
      schema = getattr(item, "schema_name", None)
      if schema is None:
        schema = getattr(item, "schema", None)
      table = getattr(item, "table_name", None)
      if table is None:
        table = getattr(item, "name", None)
      tbl = self.render_table_identifier(schema, table)
      if item.alias:
        return f"{tbl} AS {self.render_identifier(item.alias)}"
      return tbl
    if isinstance(item, SubquerySource):
      inner = self.render_plan(item.select)
      if item.alias:
        alias = self.render_identifier(item.alias)
        return f"(\n{inner}\n) AS {alias}"
      return f"(\n{inner}\n)"

    return str(item)

  def _render_join(self, j: Join) -> str:
    jt = j.join_type.upper()
    right = self._render_from_item(j.right)
    on_sql = self.render_expr(j.on) if j.on is not None else ""
    if on_sql:
      return f"{jt} JOIN {right} ON {on_sql}"
    return f"{jt} JOIN {right}"

  def render_column_list(self, columns: list[str] | None) -> str:
    """
    Render a comma-separated list of column identifiers, with proper quoting.
    If columns is None or empty, '*' is returned.
    """
    if not columns:
      return "*"
    return ", ".join(self.quote_ident(c) for c in columns)
  
  def cast_expression(self, expr: str, target_type: str) -> str:
    """
    Wrap the given SQL expression in a dialect-specific CAST expression.
    """
    return f"CAST({expr} AS {target_type})"
  

  def truncate_string_expression(self, expr: str, max_length: int) -> str:
    """
    Truncate a string expression to max_length (lossy).
    Default uses LEFT(...), which works in many engines.
    Dialects can override (e.g., Databricks uses SUBSTRING).
    """
    return f"LEFT({expr}, {int(max_length)})"


  def concat_expression(self, rendered_parts: Sequence[str]) -> str:
    """
    Build a dialect-specific concatenation expression from already-rendered
    parts (each element is a SQL expression string).

    Example DuckDB:  (part1 || part2 || part3)
    Example Snowflake:  CONCAT(part1, part2, part3)
    """
    return " || ".join(rendered_parts)

  def hash_expression(self, expr: str, algo: str = "sha256") -> str:
    """
    Build a dialect-specific hashing expression around `expr`.

    Default implementation raises; dialects that support hashing should
    override this method.
    """
    raise NotImplementedError(
      f"{self.__class__.__name__} does not implement hash_expression()"
    )

  # ---------------------------------------------------------------------------
  # 7. Introspection hooks
  # ---------------------------------------------------------------------------
  def introspect_dependent_views(
    self,
    *,
    schema_name: str,
    table_name: str,
    exec_engine: Optional["BaseExecutionEngine"] = None,
  ) -> list[dict[str, str]]:
    """
    Return physical views that depend on the given table.

    Default: unsupported/no-op. Dialects with reliable dependency metadata
    should override this hook. Execution code must treat this as a physical
    preflight signal, not as lineage metadata.
    """
    return []


  def probe_view_exists(
    self,
    *,
    schema_name: str,
    view_name: str,
    exec_engine: Optional["BaseExecutionEngine"] = None,
  ) -> bool | None:
    """Probe a managed view in the target catalog without reading its data.

    True means a visible view of the expected name, False means no visible
    relation, and None means unknown or a conflicting relation kind. A
    failed catalog query is never evidence of absence.
    """
    return self._probe_information_schema_view(
      schema_name=schema_name, view_name=view_name, exec_engine=exec_engine,
    )

  def _view_catalog_literal(self, value: str) -> str:
    return self.render_literal(value)

  def _probe_information_schema_view(
    self,
    *,
    schema_name: str,
    view_name: str,
    exec_engine: Optional["BaseExecutionEngine"],
    case_insensitive: bool = False,
    current_catalog_only: bool = False,
  ) -> bool | None:
    """Use a single read-only catalog query for ordinary SQL views."""
    if not schema_name or not view_name or exec_engine is None:
      return None
    fetch = getattr(exec_engine, "fetch_all", None)
    if not callable(fetch):
      return None
    schema_expr = "TABLE_SCHEMA"
    name_expr = "TABLE_NAME"
    if case_insensitive:
      schema_expr = "LOWER(TABLE_SCHEMA)"
      name_expr = "LOWER(TABLE_NAME)"
      schema_name = schema_name.lower()
      view_name = view_name.lower()
    sql = (
      "SELECT TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES "
      f"WHERE {schema_expr} = {self._view_catalog_literal(schema_name)} "
      f"AND {name_expr} = {self._view_catalog_literal(view_name)}"
    )
    if current_catalog_only:
      sql += " AND TABLE_CATALOG = current_database()"
    try:
      rows = fetch(sql)
      if rows is None:
        return None
      if not rows:
        return False
      if len(rows) == 1 and str(rows[0][0]).strip().upper() == "VIEW":
        return True
    except Exception:
      return None
    return None


  def introspect_external_landing(self, *, schema_name, table_name, exec_engine):
    """Read physical evidence for an external RAW table, never provision it."""
    return self.introspect_table(
      schema_name=schema_name, table_name=table_name,
      introspection_engine=None, exec_engine=exec_engine, debug_plan=True,
    )

  def _introspect_information_schema_landing(
    self, *, schema_name, table_name, exec_engine,
    case_insensitive=False, current_catalog_only=False, full_data_type=False,
  ):
    """Read relation kind, column types and NULL guarantees from one catalog query."""
    if exec_engine is None:
      raise ValueError("Landing contract discovery requires an execution engine.")
    schema_expr, name_expr = "t.TABLE_SCHEMA", "t.TABLE_NAME"
    if case_insensitive:
      schema_expr, name_expr = "LOWER(t.TABLE_SCHEMA)", "LOWER(t.TABLE_NAME)"
      schema_name, table_name = schema_name.lower(), table_name.lower()
    type_expr = "c.FULL_DATA_TYPE" if full_data_type else "c.DATA_TYPE"
    sql = (
      f"SELECT t.TABLE_TYPE, c.COLUMN_NAME, {type_expr}, "
      "c.CHARACTER_MAXIMUM_LENGTH, c.NUMERIC_PRECISION, c.NUMERIC_SCALE, c.IS_NULLABLE "
      "FROM INFORMATION_SCHEMA.TABLES t JOIN INFORMATION_SCHEMA.COLUMNS c "
      "ON t.TABLE_CATALOG = c.TABLE_CATALOG AND t.TABLE_SCHEMA = c.TABLE_SCHEMA "
      "AND t.TABLE_NAME = c.TABLE_NAME "
      f"WHERE {schema_expr} = {self._view_catalog_literal(schema_name)} "
      f"AND {name_expr} = {self._view_catalog_literal(table_name)}"
    )
    if current_catalog_only:
      sql += " AND t.TABLE_CATALOG = current_database()"
    rows = exec_engine.fetch_all(sql)
    if rows is None:
      raise ValueError("Landing catalog query returned no usable result.")
    kinds, cols = set(), {}
    for kind, name, dtype, length, precision, scale, nullable in rows:
      kinds.add(str(kind or "").strip().lower())
      if not name or not dtype:
        raise ValueError("Incomplete landing column catalog metadata.")
      name = str(name)
      key = name.lower()
      if key in cols:
        raise ValueError(f"Ambiguous landing column name: {name}.")
      dtype = str(dtype).strip()
      if dtype.lower() in {"varchar", "character varying", "char", "character", "text", "binary", "varbinary"} and length is not None:
        dtype += f"({int(length)})"
      elif dtype.lower() in {"decimal", "numeric", "number"} and precision is not None and scale is not None:
        dtype += f"({int(precision)},{int(scale)})"
      flag = str(nullable or "").strip().upper()
      cols[key] = {"name": name, "type": dtype,
                   "nullable": {"YES": True, "NO": False}.get(flag)}
    if len(kinds) > 1:
      raise ValueError("Ambiguous landing relation kind.")
    return {"table_exists": bool(rows), "physical_object_type": next(iter(kinds), None),
            "actual_cols_by_norm_name": cols}

  def external_landing_is_table(self, relation_kind):
    """Only a catalog-confirmed table may establish a RAW landing contract."""
    return str(relation_kind or "").strip().lower() in {"table", "base table"}

  def external_landing_column_name_matches(self, *, expected, actual):
    return isinstance(actual, str) and actual == expected

  def _external_landing_type_signature(self, physical_type):
    """Normalize native type spelling, preserving capacity and precision.

    This is stricter than the logical ingestion type mapper, which intentionally
    collapses source types (e.g. SMALLINT and INT) to a common logical family.
    Only known native aliases are treated as identical evidence.
    """
    value = " ".join(str(physical_type or "").upper().split())
    value = re.sub(r"\s*([(),])\s*", r"\1", value)
    base, sep, params = value.partition("(")
    aliases = {"INTEGER": "INT", "NUMERIC": "DECIMAL",
               "CHARACTER VARYING": "VARCHAR", "CHARACTER": "CHAR"}
    base = aliases.get(base, base)
    if base == "DECIMAL" and sep and params.endswith(")") and params[:-1].isdigit():
      params = params[:-1] + ",0)"
    return base + sep + params

  def external_landing_types_match(self, *, expected, actual):
    return bool(expected and actual) and (
      self._external_landing_type_signature(expected)
      == self._external_landing_type_signature(actual)
    )


  def table_exists(
    self,
    *,
    schema_name: str,
    table_name: str,
    introspection_engine: Any = None,
    exec_engine: Optional["BaseExecutionEngine"] = None,
  ) -> bool | None:
    """
    Return whether a physical table exists when the dialect has a cheap path.

    Default: unsupported. Callers should fall back to full introspection or
    conservative provisioning behavior. Dialects may override this to avoid
    expensive column-level introspection when only existence is needed.
    """
    return None


  def introspect_table(
    self,
    *,
    schema_name: str,
    table_name: str,
    introspection_engine: Any,
    exec_engine: Optional["BaseExecutionEngine"] = None,
    debug_plan: bool = False,
  ) -> Dict[str, Any]:
    """
    Default introspection via SQLAlchemy/read_table_metadata.

    Returns:
      {
        "table_exists": bool,
        "physical_table": str,
        "actual_cols_by_norm_name": {norm_name: column_meta_dict}
      }
    """
    # Default path uses SQLAlchemy-based metadata reading.
    try:
      meta = read_table_metadata(introspection_engine, schema_name, table_name)
    except Exception:
      if debug_plan:
        return {
          "table_exists": False,
          "physical_table": table_name,
          "actual_cols_by_norm_name": {},
          "debug": f"read_table_metadata failed for {schema_name}.{table_name}",
        }
      return {
        "table_exists": False,
        "physical_table": table_name,
        "actual_cols_by_norm_name": {},
      }

    cols = {}
    for c in (meta.get("columns") or []):
      nm = (c.get("name") or c.get("column_name") or "").strip().lower()
      if nm:
        cols[nm] = c

    return {
      # Do not assume "exists" just because reflection returned without raising.
      # MSSQL/Fabric may return empty columns for missing objects.
      "table_exists": bool(meta.get("table_exists", True)),
      "physical_table": table_name,
      "actual_cols_by_norm_name": cols,
    }
