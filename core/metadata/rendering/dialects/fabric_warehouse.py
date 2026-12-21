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

import datetime
from contextlib import contextmanager, suppress
import re
from decimal import Decimal
from typing import Sequence, Any, Dict, Optional

from .base import BaseExecutionEngine, SqlDialect
from metadata.ingestion.types_map import (
  STRING, INTEGER, BIGINT, DECIMAL, FLOAT, BOOLEAN, DATE, TIME, TIMESTAMP, BINARY, UUID, JSON
)
from metadata.materialization.logging import LOAD_RUN_LOG_REGISTRY
from metadata.rendering.dialects.keywords.fabric_warehouse import RESERVED_KEYWORDS as FABRIC_RESERVED_KEYWORDS


class FabricWarehouseExecutionEngine(BaseExecutionEngine):
  """
  Fabric Warehouse uses T-SQL over TDS; pyodbc connection strings work well.

  Expected system.security:
    {"connection_string": "..."}
  """

  def __init__(self, system):
    try:
      import pyodbc  # local import to avoid hard dependency at import time
    except Exception as exc:
      raise ImportError(
        "Missing dependency for Fabric Warehouse execution. Install 'pyodbc' and an ODBC driver."
      ) from exc

    self._pyodbc = pyodbc

    conn_str = None
    if system.security and isinstance(system.security, dict):
      conn_str = system.security.get("connection_string")
    if not conn_str:
      raise ValueError(
        f"Fabric Warehouse system '{system.short_name}' has no usable connection string in security."
      )
    self.conn_str = conn_str

  supports_atomic_merge = True

  @contextmanager
  def atomic_merge_transaction(self, *, target_sql: str | None = None):
    """Use one Fabric snapshot transaction for validation and target DML.

    Fabric detects write conflicts at table level; this does not guarantee
    exclusion of independent append-only writers.
    """
    conn = self._pyodbc.connect(self.conn_str, autocommit=False)
    cursor = None
    try:
      cursor = conn.cursor()
      yield cursor
      conn.commit()
    except BaseException:
      with suppress(Exception):
        conn.rollback()
      raise
    finally:
      if cursor is not None:
        with suppress(Exception):
          cursor.close()
      with suppress(Exception):
        conn.close()

  def execute(self, sql: str) -> int | None:
    conn = self._pyodbc.connect(self.conn_str, autocommit=False)
    try:
      cursor = conn.cursor()
      cursor.execute(sql)
      conn.commit()
      try:
        return cursor.rowcount
      except Exception:
        return None
    except Exception:
      conn.rollback()
      raise
    finally:
      conn.close()

  def execute_many(self, sql: str, params_seq) -> int | None:
    conn = self._pyodbc.connect(self.conn_str, autocommit=False)
    try:
      cursor = conn.cursor()
      cursor.executemany(sql, params_seq)
      conn.commit()
      try:
        return cursor.rowcount
      except Exception:
        return None
    except Exception:
      conn.rollback()
      raise
    finally:
      conn.close()

  def execute_scalar(self, sql: str):
    conn = self._pyodbc.connect(self.conn_str, autocommit=False)
    try:
      cursor = conn.cursor()
      cursor.execute(sql)
      row = cursor.fetchone()
      if not row:
        return None
      return row[0]
    finally:
      conn.close()

  def fetch_all(self, sql: str) -> list[tuple]:
    conn = self._pyodbc.connect(self.conn_str, autocommit=False)
    try:
      cursor = conn.cursor()
      cursor.execute(sql)
      rows = cursor.fetchall()
      return [tuple(r) for r in (rows or [])]
    finally:
      conn.close()


class FabricWarehouseDialect(SqlDialect):
  """
  Microsoft Fabric Warehouse dialect (T-SQL compatible).

  Notes:
  - Fabric Warehouse does not support NVARCHAR; use VARCHAR.
  - Avoid MAX to keep DDL deterministic and aligned with governance expectations.
  """

  # ---------------------------------------------------------------------------
  # 1. Class meta / capabilities
  # ---------------------------------------------------------------------------
  DIALECT_NAME = "fabric_warehouse"
  RAW_COVERAGE_COUNT_FUNCTION = "COUNT_BIG"

  @classmethod
  def tmdl_binding(cls):
    from metadata.services.semantic_tmdl_binding import FabricWarehouseTMDLBinding
    return FabricWarehouseTMDLBinding()

  RESERVED_KEYWORDS = FABRIC_RESERVED_KEYWORDS

  FUNCTION_NAME_OVERRIDES = {
    "CEIL": "CEILING",
    "LENGTH": "LEN",
  }

  # Default lengths (Fabric supports VARCHAR(MAX); keep deterministic defaults but allow MAX where required)
  DEFAULT_VARCHAR_LEN = 4000
  # Keep conservative, deterministic lengths to avoid platform-specific limits.
  LARGE_VARCHAR_LEN = 4000
  DEFAULT_VARBINARY_LEN = 4000


  @classmethod
  def _ensure_length_spec(cls, physical_type: str) -> str:
    """Ensure explicit length for types that default to length 1.

    In Fabric Warehouse (T-SQL endpoint), `VARCHAR`/`VARBINARY`/`CHAR` without an
    explicit length can be created as length 1, which is almost never intended.
    This helper makes DDL deterministic and safe.
    """
    t = (physical_type or "").strip()
    if not t:
      return t

    upper = t.upper()
    if "(" in upper:
      return t

    if upper in ("VARCHAR", "CHAR"):
      return f"{t}({cls.DEFAULT_VARCHAR_LEN})"
    if upper == "VARBINARY":
      return f"{t}({cls.DEFAULT_VARBINARY_LEN})"

    return t


  @property
  def supports_merge(self) -> bool:
    return True
  
  @property
  def supports_alter_column_type(self) -> bool:
    # Fabric Warehouse: treat ALTER COLUMN TYPE as unsupported; planner must rebuild.
    return False

  @property
  def supports_delete_detection(self) -> bool:
    return True

  def get_execution_engine(self, system) -> BaseExecutionEngine:
    return self._bind_execution_engine(FabricWarehouseExecutionEngine(system))

  # ---------------------------------------------------------------------------
  # 2. Identifier rendering
  # ---------------------------------------------------------------------------
  def quote_ident(self, name: str) -> str:
    # Prefer T-SQL native bracket quoting to avoid dependency on QUOTED_IDENTIFIER.
    # Escape closing bracket by doubling: ] -> ]]
    s = str(name or "")
    s = s.replace("]", "]]")
    return f"[{s}]"

  # ---------------------------------------------------------------------------
  # 3. Type mapping / DDL helpers
  # ---------------------------------------------------------------------------
  @staticmethod
  def _strip_nullability_from_physical_type(physical_type: str) -> str:
    """
    Guard against types that already include NULL/NOT NULL, since this dialect
    appends nullability explicitly in CREATE TABLE rendering.
    """
    t = str(physical_type or "").strip()
    t = re.sub(r"\s+NOT\s+NULL\s*$", "", t, flags=re.IGNORECASE)
    t = re.sub(r"\s+NULL\s*$", "", t, flags=re.IGNORECASE)
    return t.strip()


  def render_physical_type(
    self,
    *,
    canonical: str,
    max_length=None,
    precision=None,
    scale=None,
    strict: bool = True,
  ) -> str:
    return self._render_canonical_type_fabric_warehouse(
      datatype=canonical,
      max_length=max_length,
      decimal_precision=precision,
      decimal_scale=scale,
      strict=strict,
    )

  def _render_canonical_type_fabric_warehouse(
    self,
    *,
    datatype: str,
    max_length=None,
    decimal_precision=None,
    decimal_scale=None,
    strict: bool = True,
  ) -> str:
    """
    Map elevata canonical types to Fabric Warehouse SQL types.

    Modeled after MSSQL mapping rules but:
      - VARCHAR only (no NVARCHAR)
      - prefer deterministic default lengths, but allow VARCHAR(MAX) for unbounded/large text
    """
    t = (datatype or "").upper()

    if t == STRING:
      if max_length is not None:
        try:
          n = int(max_length)
        except Exception:
          n = None
        if n is not None and n > 0:
          if strict:
            # If requested length exceeds our conservative threshold, switch to MAX to avoid truncation.
            if n > int(self.LARGE_VARCHAR_LEN):
              return "VARCHAR(MAX)"
            return f"VARCHAR({n})"
          # Non-strict: honor requested length; if it's very large, MAX is safer than hard-capping.
          if n > int(self.LARGE_VARCHAR_LEN):
            return "VARCHAR(MAX)"
          return f"VARCHAR({n})"
      # Unspecified length: treat as unbounded text to keep ingestion predictable (e.g., XML payloads).
      return "VARCHAR(MAX)"    

    if t == INTEGER:
      return "INT"
    
    if t == BIGINT:
      return "BIGINT"

    if t == DECIMAL:
      if decimal_precision and decimal_scale is not None:
        return f"DECIMAL({int(decimal_precision)},{int(decimal_scale)})"
      if decimal_precision:
        return f"DECIMAL({int(decimal_precision)})"
      # Keep same default spirit as MSSQL: wide enough & stable
      return "DECIMAL(38,10)"

    if t == FLOAT:
      return "FLOAT"

    if t == BOOLEAN:
      return "BIT"

    if t == DATE:
      return "DATE"
    if t == TIME:
      return "TIME"
    if t == TIMESTAMP:
      return "DATETIME2"

    if t == BINARY:
      n = int(self.DEFAULT_VARBINARY_LEN)
      if strict:
        n = min(n, int(self.DEFAULT_VARBINARY_LEN))
      return f"VARBINARY({n})"    

    if t == UUID:
      # Avoid UNIQUEIDENTIFIER due to cross-endpoint semantics:
      # Fabric stores it as binary in Delta Parquet, which can break reading/join semantics
      # across Warehouse vs SQL analytics endpoint. Use a portable string representation.
      return "VARCHAR(36)"    

    if t == JSON:
      # No native JSON type; JSON payloads can be large -> avoid truncation.
      return "VARCHAR(MAX)"

    raise ValueError(
      f"Unsupported canonical datatype for Fabric Warehouse: {datatype!r}. "
      "Please fix ingestion type mapping or extend the dialect mapping."
    )

  def render_create_schema_if_not_exists(self, schema_name: str) -> str:
    sch = str(schema_name or "").replace("'", "''")
    return f"""
      IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = '{sch}')
      BEGIN
        EXEC('CREATE SCHEMA {self.quote_ident(schema_name)}');
      END;
      """.strip()


  def render_create_or_replace_view(
    self,
    *,
    schema: str,
    view: str,
    select_sql: str,
  ) -> str:
    target = self.render_table_identifier(schema, view)
    return f"CREATE OR ALTER VIEW {target} AS\n{select_sql}"
  

  def render_landing_nullable_column(self, *, schema, table, column, physical_type):
    sql = super().render_landing_nullable_column(
      schema=schema, table=table, column=column, physical_type=physical_type,
    )
    return sql.rstrip().rstrip(";") + " NULL;" if sql else ""

  def render_add_column(self, schema: str, table: str, col_name: str, physical_type: str) -> str:
    """
    T-SQL family (MSSQL/Fabric Warehouse) does NOT use 'ADD COLUMN'.
    MSSQL overrides this as well. :contentReference[oaicite:1]{index=1}
    """
    target = self.render_table_identifier(schema, table)
    col = self.render_identifier(col_name)
    typ = self._ensure_length_spec(str(physical_type or "").strip())

    if not typ:
      raise ValueError("render_add_column requires a non-empty physical_type")
    return f"ALTER TABLE {target} ADD {col} {typ};"


  def render_rename_column(self, schema: str, table: str, old: str, new: str) -> str:
    """
    Fabric Warehouse (T-SQL endpoint):
    Column rename via sp_rename.
    """
    full = f"{schema}.{table}.{old}"
    return f"EXEC sp_rename '{full}', '{new}', 'COLUMN';"


  def render_rename_table(self, schema: str, old: str, new: str) -> str:
    """
    Fabric Warehouse table rename via sp_rename.
    """
    full = f"{schema}.{old}"
    return f"EXEC sp_rename '{full}', '{new}';"
  

  def render_create_table_if_not_exists_from_columns(self, *, schema: str, table: str, columns: list[dict[str, object]]) -> str:
    """
    Important: columns already contain a mapped physical type in c["type"]
    (see base.py render_create_table_if_not_exists). :contentReference[oaicite:2]{index=2}
    """
    target = self.render_table_identifier(schema, table)

    col_defs: list[str] = []
    for c in (columns or []):
      name = self.render_identifier(str(c["name"]))
      ctype = self._strip_nullability_from_physical_type(self._ensure_length_spec(str(c["type"])))
      nullable = bool(c.get("nullable", True))
      null_sql = "NULL" if nullable else "NOT NULL"
      col_defs.append(f"{name} {ctype} {null_sql}")

    cols_sql = ",\n  ".join(col_defs)
    full_name = f"{schema}.{table}".replace("'", "''")

    return f"""
IF OBJECT_ID('{full_name}', 'U') IS NULL
BEGIN
  CREATE TABLE {target} (
    {cols_sql}
  );
END;
""".strip()
  
  # ---------------------------------------------------------------------------
  # Schema evolution helpers (type drift rebuild path)
  # ---------------------------------------------------------------------------
  def render_drop_table_if_exists(self, *, schema: str, table: str, cascade: bool = False) -> str:
    target = self.render_table_identifier(schema, table)
    full_name = f"{schema}.{table}".replace("'", "''")
    return f"""
IF OBJECT_ID('{full_name}', 'U') IS NOT NULL
BEGIN
  DROP TABLE {target};
END;
""".strip()

  def render_drop_table(self, *, schema: str, table: str, cascade: bool = False) -> str:
    # Fabric Warehouse / T-SQL does not support DROP TABLE CASCADE.
    # Keep the cascade keyword in the dialect contract for rebuild callers;
    # callers pass cascade=False for deterministic rebuilds.
    target = self.render_table_identifier(schema, table)
    return f"DROP TABLE {target};"

  def render_create_table_from_columns(self, *, schema: str, table: str, columns: list[dict[str, object]]) -> str:
    """
    Create table unconditionally. Intended to be used together with render_drop_table_if_exists.
    """
    target = self.render_table_identifier(schema, table)

    col_defs: list[str] = []
    for c in (columns or []):
      name = self.render_identifier(str(c["name"]))
      ctype = self._ensure_length_spec(str(c["type"]))
      nullable = bool(c.get("nullable", True))
      null_sql = "NULL" if nullable else "NOT NULL"
      col_defs.append(f"{name} {ctype} {null_sql}")

    cols_sql = ",\n  ".join(col_defs)
    return f"""
CREATE TABLE {target} (
  {cols_sql}
);
""".strip()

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
        continue

      dst_col = self.render_identifier(name)
      ctype = self._ensure_length_spec(ctype)

      # Use source_name when present (rename-safe rebuild).
      # source_name=None means the column is newly added and has no source
      # column in the old table. Backfill it with NULL instead of reading the
      # destination column name from the source table.
      src_name_marker = (c or {}).get("source_name", "__missing__")
      if src_name_marker is None:
        expr = self.cast_expression("NULL", ctype) if lossy_casts else "NULL"
      else:
        src_name = str((src_name_marker if src_name_marker != "__missing__" else name) or "").strip() or name
        src_col = self.render_identifier(src_name)
        expr = self.cast_expression(src_col, ctype) if lossy_casts else src_col

      if truncate_strings:
        # Only truncate when planner explicitly marked this column as shrinking.
        ml = (c or {}).get("truncate_to_length")
        if ml is not None:
          try:
            ctype_u = ctype.upper()
            is_stringish = any(tok in ctype_u for tok in ("CHAR", "STRING", "TEXT", "VARCHAR"))
            if is_stringish:
              expr = self.truncate_string_expression(expr, int(ml))
          except Exception:
            pass

      col_names.append(dst_col)
      select_exprs.append(f"{expr} AS {dst_col}")

    cols_sql = ", ".join(col_names)
    sel_sql = ", ".join(select_exprs)
    return f"INSERT INTO {dst} ({cols_sql}) SELECT {sel_sql} FROM {src};"


  # ---------------------------------------------------------------------------
  # 5. DML / load SQL primitives
  # ---------------------------------------------------------------------------
 
  # ---------------------------------------------------------------------------
  # Historization (SCD Type 2) rendering overrides
  #
  # Fabric Warehouse uses a T-SQL compatible surface and requires
  # UPDATE <alias> ... FROM <table> <alias> ... syntax.
  # ---------------------------------------------------------------------------
  def render_hist_changed_update_sql(
    self,
    *,
    schema_name: str,
    hist_table: str,
    rawcore_table: str,
  ) -> str:
    hist_tbl = self.render_table_identifier(schema_name, hist_table)
    rc_tbl = self.render_table_identifier(schema_name, rawcore_table)

    sk_name = self.render_identifier(f"{rawcore_table}_key")
    row_hash = self.render_identifier("row_hash")

    return (
      "UPDATE h\n"
      "SET\n"
      "  version_ended_at = {{ load_timestamp }},\n"
      "  version_state    = 'changed',\n"
      "  load_run_id      = {{ load_run_id }}\n"
      f"FROM {hist_tbl} h\n"
      "WHERE h.version_ended_at IS NULL\n"
      "  AND EXISTS (\n"
      "    SELECT 1\n"
      f"    FROM {rc_tbl} r\n"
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
    hist_tbl = self.render_table_identifier(schema_name, hist_table)
    rc_tbl = self.render_table_identifier(schema_name, rawcore_table)

    sk_name = self.render_identifier(f"{rawcore_table}_key")

    return (
      "UPDATE h\n"
      "SET\n"
      "  version_ended_at = {{ load_timestamp }},\n"
      "  version_state    = 'deleted',\n"
      "  load_run_id      = {{ load_run_id }}\n"
      f"FROM {hist_tbl} h\n"
      "WHERE h.version_ended_at IS NULL\n"
      "  AND NOT EXISTS (\n"
      "    SELECT 1\n"
      f"    FROM {rc_tbl} r\n"
      f"    WHERE r.{sk_name} = h.{sk_name}\n"
      "  );"
    )


  def _view_catalog_literal(self, value: str) -> str:
    return self._string_literal(value)


  def _string_literal(self, value: str) -> str:
    """
    Return a T-SQL string literal for read-only metadata queries.
    """
    return "'" + str(value or "").replace("'", "''") + "'"


  def _format_information_schema_type(
    self,
    *,
    data_type: Any,
    character_maximum_length: Any = None,
    numeric_precision: Any = None,
    numeric_scale: Any = None,
  ) -> str:
    """
    Return a compact physical type string from INFORMATION_SCHEMA metadata.
    """
    dtype = str(data_type or "").strip().lower()
    if not dtype:
      return ""

    if dtype in {"char", "varchar", "nchar", "nvarchar", "binary", "varbinary"}:
      if character_maximum_length in (-1, "-1"):
        return f"{dtype}(max)"
      if character_maximum_length not in (None, ""):
        return f"{dtype}({int(character_maximum_length)})"
      return dtype

    if dtype in {"decimal", "numeric"}:
      if numeric_precision not in (None, "") and numeric_scale not in (None, ""):
        return f"{dtype}({int(numeric_precision)},{int(numeric_scale)})"
      if numeric_precision not in (None, ""):
        return f"{dtype}({int(numeric_precision)})"
      return dtype

    if dtype in {"datetime2", "datetimeoffset", "time"}:
      if numeric_scale not in (None, ""):
        return f"{dtype}({int(numeric_scale)})"
      return dtype

    return dtype


  def _introspect_relation_with_information_schema(
    self,
    *,
    schema_name: str,
    table_name: str,
    exec_engine: Optional["BaseExecutionEngine"],
  ) -> Dict[str, Any] | None:
    """
    Discover Fabric Warehouse tables and views through INFORMATION_SCHEMA.

    Fabric uses a T-SQL compatible endpoint; use exec_engine-backed discovery
    so Architecture Control and load preflight see the same physical target.
    """
    if exec_engine is None or not hasattr(exec_engine, "fetch_all"):
      return None

    sql = f"""
      SELECT
        c.COLUMN_NAME,
        c.DATA_TYPE,
        c.CHARACTER_MAXIMUM_LENGTH,
        c.NUMERIC_PRECISION,
        c.NUMERIC_SCALE,
        c.IS_NULLABLE,
        t.TABLE_TYPE
      FROM INFORMATION_SCHEMA.COLUMNS c
      INNER JOIN INFORMATION_SCHEMA.TABLES t
        ON t.TABLE_SCHEMA = c.TABLE_SCHEMA
       AND t.TABLE_NAME = c.TABLE_NAME
      WHERE c.TABLE_SCHEMA = {self._string_literal(schema_name)}
        AND c.TABLE_NAME = {self._string_literal(table_name)}
        AND t.TABLE_TYPE IN ('BASE TABLE', 'VIEW')
      ORDER BY c.ORDINAL_POSITION
    """.strip()

    rows = exec_engine.fetch_all(sql)
    if not rows:
      return {
        "table_exists": False,
        "physical_table": table_name,
        "physical_object_type": None,
        "actual_cols_by_norm_name": {},
      }

    cols: dict[str, dict[str, Any]] = {}
    relation_type = "table"
    for row in rows:
      (
        column_name,
        data_type,
        char_len,
        numeric_precision,
        numeric_scale,
        is_nullable,
        table_type,
      ) = row

      name = str(column_name or "").strip()
      if not name:
        continue

      if str(table_type or "").strip().upper() == "VIEW":
        relation_type = "view"

      cols[name.lower()] = {
        "name": name,
        "type": self._format_information_schema_type(
          data_type=data_type,
          character_maximum_length=char_len,
          numeric_precision=numeric_precision,
          numeric_scale=numeric_scale,
        ),
        "nullable": {"YES": True, "NO": False}.get(str(is_nullable or "").strip().upper()),
        "physical_object_type": relation_type,
      }

    return {
      "table_exists": bool(cols),
      "physical_table": table_name,
      "physical_object_type": relation_type,
      "actual_cols_by_norm_name": cols,
    }


  def _external_landing_type_signature(self, physical_type):
    value = super()._external_landing_type_signature(physical_type)
    return {"FLOAT(53)": "FLOAT"}.get(value, value)


  def introspect_table(
    self,
    *,
    schema_name: str,
    table_name: str,
    introspection_engine: Any,
    exec_engine: Optional["BaseExecutionEngine"] = None,
    debug_plan: bool = False,
  ) -> Dict[str, Any]:
    try:
      relation_meta = self._introspect_relation_with_information_schema(
        schema_name=schema_name,
        table_name=table_name,
        exec_engine=exec_engine,
      )
      if relation_meta is not None:
        return relation_meta
    except Exception as exc:
      if debug_plan:
        return {
          "table_exists": False,
          "physical_table": table_name,
          "actual_cols_by_norm_name": {},
          "debug": f"INFORMATION_SCHEMA discovery failed for {schema_name}.{table_name}: {exc}",
        }

    return SqlDialect.introspect_table(
      self,
      schema_name=schema_name,
      table_name=table_name,
      introspection_engine=introspection_engine,
      exec_engine=exec_engine,
      debug_plan=debug_plan,
    )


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
    child_table_sql = self.render_table_identifier(child_schema, child_table)
    parent_table_sql = self.render_table_identifier(parent_schema, parent_table)

    child_alias_sql = self.render_identifier(child_alias)
    parent_alias_sql = self.render_identifier(parent_alias)
    child_key_sql = self.render_identifier(child_reference_key_column)
    parent_key_sql = self.render_identifier(parent_surrogate_key_column)

    return "\n".join([
      f"UPDATE {child_alias_sql}",
      f"SET {child_key_sql} = {default_member_key_sql}",
      f"FROM {child_table_sql} AS {child_alias_sql}",
      "WHERE NOT EXISTS (",
      "  SELECT 1",
      f"  FROM {parent_table_sql} AS {parent_alias_sql}",
      f"  WHERE {parent_alias_sql}.{parent_key_sql} = {child_alias_sql}.{child_key_sql}",
      ");",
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
    """Render Reference Integrity Review SQL using T-SQL TOP syntax."""
    return self._render_reference_integrity_missing_examples_statement(
      child_schema=child_schema,
      child_table=child_table,
      parent_schema=parent_schema,
      parent_table=parent_table,
      key_pairs=key_pairs,
      example_limit=example_limit,
      child_alias=child_alias,
      parent_alias=parent_alias,
      limit_style="top",
    )


  def render_quality_row_presence_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    probe_column: str | None = None,
  ) -> str:
    """Render a bounded row-presence query using T-SQL TOP syntax."""
    table_sql = self.render_table_identifier(schema_name, table_name)
    probe = str(probe_column or "").strip()
    if probe:
      probe_sql = self.render_identifier(probe)
      return f"SELECT TOP (1) {probe_sql} AS row_exists\nFROM {table_sql}"
    return f"SELECT TOP (1) 1 AS row_exists\nFROM {table_sql}"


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
    """Render NOT NULL quality examples using T-SQL TOP syntax."""
    return self._render_quality_not_null_examples_statement(
      schema_name=schema_name,
      table_name=table_name,
      column_name=column_name,
      context_columns=context_columns,
      example_limit=example_limit,
      table_alias=table_alias,
      limit_style="top",
    )


  def render_quality_duplicate_key_examples_statement(
    self,
    *,
    schema_name: str | None,
    table_name: str,
    key_columns: list[str],
    example_limit: int = 20,
    table_alias: str = "q",
  ) -> str:
    """Render duplicate-key quality examples using T-SQL TOP syntax."""
    return self._render_quality_duplicate_key_examples_statement(
      schema_name=schema_name,
      table_name=table_name,
      key_columns=key_columns,
      example_limit=example_limit,
      table_alias=table_alias,
      limit_style="top",
    )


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
    """Render blank-string quality examples using T-SQL TOP syntax."""
    return self._render_quality_blank_string_examples_statement(
      schema_name=schema_name,
      table_name=table_name,
      column_name=column_name,
      context_columns=context_columns,
      example_limit=example_limit,
      table_alias=table_alias,
      limit_style="top",
    )


  def render_atomic_merge_snapshot(
    self, *, target_sql, snapshot_name, source_select_sql, columns, snapshot_guard_column=None,
  ):
    """Create a session-local snapshot from the physical target column types."""
    q = self.render_identifier
    snapshot = q("#" + snapshot_name)
    names, target_cols, source_cols = self.render_merge_snapshot_columns(
      columns=columns, snapshot_guard_column=snapshot_guard_column,
      target_alias="t", source_alias="s",
    )
    # Avoid SQL Server lock hints: Fabric uses native snapshot isolation.
    # A join prevents SELECT INTO from inheriting an identity property.
    create = (
      f"SELECT TOP (0) {target_cols} INTO {snapshot} FROM {target_sql} AS t "
      "CROSS JOIN (SELECT 1 AS marker) AS x"
    )
    populate = (
      f"INSERT INTO {snapshot} ({names})\n"
      f"SELECT {source_cols} FROM (\n{source_select_sql}\n) AS s"
    )
    return snapshot, (create, populate), f"DROP TABLE {snapshot}"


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
    Render a dialect-native MERGE / UPSERT statement.

    This method is a core dialect primitive: elevata's load layer supplies only the
    semantic ingredients (source SELECT + key/update/insert column lists), while the
    dialect decides the optimal SQL shape.

    Parameters:
      target_fqn: Fully qualified target table identifier (already rendered/quoted).
      source_select_sql: SELECT statement used as merge source (no trailing ';').
      key_columns: Non-empty list of target key columns used for matching.
      update_columns: Target columns to update on match.
      insert_columns: Target columns to insert for new rows.

    Fabric Warehouse (T-SQL) renders a MERGE statement.
    """
    q = self.render_identifier
    target = str(target_fqn).strip()

    keys = [c for c in (key_columns or []) if c]
    if not keys:
      raise ValueError("FabricWarehouseDialect.render_merge_statement requires non-empty key_columns")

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
        [f"{q(target_alias)}.{q(c)} = {q(source_alias)}.{q(c)}" for c in updates]
      )
      parts.append("WHEN MATCHED THEN\n  UPDATE SET " + update_assignments)

    insert_cols_sql = ", ".join([q(c) for c in insert_cols])
    insert_vals_sql = ", ".join([f"{q(source_alias)}.{q(c)}" for c in insert_cols])
    parts.append(
      "WHEN NOT MATCHED THEN\n  INSERT (" + insert_cols_sql + ") VALUES (" + insert_vals_sql + ");"
    )

    return "\n".join(parts).strip()


  def render_delete_detection_statement(
    self,
    *,
    target_schema: str,
    target_table: str,
    stage_schema: str,
    stage_table: str,
    join_predicates: list[str],
    scope_filter: str | None = None,
  ) -> str:
    tgt = self.render_table_identifier(target_schema, target_table)
    stg = self.render_table_identifier(stage_schema, stage_table)
    on_pred = " AND ".join(join_predicates or [])

    where_parts = []
    if scope_filter:
      where_parts.append(f"({scope_filter})")
    where_parts.append(
      "NOT EXISTS (\n"
      "  SELECT 1\n"
      f"  FROM {stg} AS s\n"
      f"  WHERE {on_pred}\n"
      ")"
    )
    where_sql = "\n  AND ".join(where_parts)
    return f"""
      DELETE t
      FROM {tgt} AS t
      WHERE {where_sql};
      """.strip()  


  LOAD_RUN_LOG_TYPE_MAP = {
    "string": "VARCHAR(500)",
    "bool": "BIT",
    "int": "INT",
    "timestamp": "DATETIME2",
  }

  def map_load_run_log_type(self, col_name: str, canonical_type: str) -> str | None:
    # Mirror MSSQL behavior but without NVARCHAR/MAX. 
    if col_name == "error_message":
      return "VARCHAR(2000)"
    if col_name == "snapshot_json":
      return f"VARCHAR({self.LARGE_VARCHAR_LEN})"
    return self.LOAD_RUN_LOG_TYPE_MAP.get(canonical_type)

  def render_insert_load_run_log(self, *, meta_schema: str, values: dict[str, object]) -> str:
    qtbl = self.render_table_identifier
    lit = self.render_literal

    table = qtbl(meta_schema, "load_run_log")
    cols = list(LOAD_RUN_LOG_REGISTRY.keys())

    col_sql = ",\n        ".join(cols)
    val_sql = ",\n        ".join([lit(values.get(c)) for c in cols])

    return f"""
      INSERT INTO {table} (
        {col_sql}
      )
      VALUES (
        {val_sql}
      );
    """.strip()

  def param_placeholder(self) -> str:
    return "?"

  # ---------------------------------------------------------------------------
  # 6. Expression / Select renderer
  # ---------------------------------------------------------------------------
  def render_function_call(self, name: str, args) -> str:
    normalized = str(name or "").strip().upper()

    if normalized == "CONCAT_WS" and len(args) == 2:
      # T-SQL needs two values; NULL adds neither content nor a separator.
      sep_sql = self.render_expr(args[0])
      value_sql = self.render_expr(args[1])
      return f"CONCAT_WS({sep_sql}, {value_sql}, NULL)"

    if normalized == "LENGTH":
      if len(args) != 1:
        raise ValueError("LENGTH requires exactly one argument.")
      value_sql = self.render_expr(args[0])
      sentinel_sql = self.render_literal("#")
      return (
        f"(CASE WHEN {value_sql} IS NULL THEN NULL "
        f"ELSE LEN({value_sql} + {sentinel_sql}) - 1 END)"
      )

    if normalized == "ROUND" and len(args) == 1:
      return f"ROUND({self.render_expr(args[0])}, 0)"

    return super().render_function_call(name, args)


  def render_literal(self, value):
    if value is None:
      return "NULL"
    if isinstance(value, bool):
      return "1" if value else "0"
    if isinstance(value, int):
      return str(value)
    if isinstance(value, float):
      return repr(value)
    if isinstance(value, Decimal):
      return str(value)
    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
      return f"CAST('{value.isoformat()}' AS DATE)"
    if isinstance(value, datetime.datetime):
      ts = value.replace(microsecond=0).isoformat(sep=" ")
      return f"CAST('{ts}' AS DATETIME2)"
    s = str(value).replace("'", "''")
    return f"'{s}'"

  def render_string_agg(self, args) -> str:
    if len(args) < 2:
      raise ValueError("STRING_AGG requires at least 2 arguments: value, delimiter.")

    value_sql = self.render_expr(args[0])
    string_lob_type = self.render_physical_type(canonical=STRING, max_length=None)
    value_sql = self.cast_expression(value_sql, string_lob_type)
    delim_sql = self.render_expr(args[1])

    if len(args) >= 3 and args[2] is not None:
      order_by_sql = self.render_expr(args[2])
      return f"STRING_AGG({value_sql}, {delim_sql}) WITHIN GROUP (ORDER BY {order_by_sql})"
    return f"STRING_AGG({value_sql}, {delim_sql})"


  def concat_expression(self, parts: Sequence[str]) -> str:
    if not parts:
      return "''"
    return "(" + " + ".join(parts) + ")"

  def hash_expression(self, expr: str, algo: str = "sha256") -> str:
    # Return a 64-char hex string (style 2), aligned with MSSQL semantics. 
    algo_lower = (algo or "").lower()
    if algo_lower in ("sha256", "hash256"):
      return (
        "CONVERT(VARCHAR(64), "
        f"HASHBYTES('SHA2_256', CAST(({expr}) AS VARCHAR({self.LARGE_VARCHAR_LEN}))), 2)"
      )
    return (
      "CONVERT(VARCHAR(64), "
      f"HASHBYTES('SHA2_256', CAST(({expr}) AS VARCHAR({self.LARGE_VARCHAR_LEN}))), 2)"
    )
