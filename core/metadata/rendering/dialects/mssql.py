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

from contextlib import contextmanager, suppress

import pyodbc

import hashlib
import json

import re
import datetime
import logging
import math
from decimal import Decimal, localcontext
from typing import Sequence, Dict, Any, Optional

from .base import BaseExecutionEngine, SqlDialect
from metadata.ingestion.types_map import (
  STRING, INTEGER, BIGINT, DECIMAL, FLOAT, BOOLEAN, DATE, TIME, TIMESTAMP, BINARY, UUID, JSON
)
from metadata.materialization.logging import LOAD_RUN_LOG_REGISTRY
from metadata.rendering.dialects.keywords.mssql import RESERVED_KEYWORDS as MSSQL_RESERVED_KEYWORDS


_logger = logging.getLogger(__name__)
_FAST_DECIMAL_TEXT_SIZE = 128
_FAST_DECIMAL_PRECISION = 50
_FAST_TYPES = frozenset((STRING, INTEGER, BIGINT, DECIMAL, FLOAT, BOOLEAN,
                         DATE, TIME, TIMESTAMP, BINARY, UUID, JSON))
_FAST_INT_MIN = -(2 ** 63)
_FAST_INT_MAX = 2 ** 63 - 1
CONSUMER_KEY_HASH_COLLATION = "Latin1_General_100_BIN2"


def _supports_fast_batch(conn) -> bool:
  """Only use ODBC parameter arrays with supported Microsoft drivers."""
  try:
    driver = conn.getinfo(pyodbc.SQL_DRIVER_NAME)
  except pyodbc.Error:
    return False
  if not isinstance(driver, str):
    return False
  # The driver reports a DLL/shared-library name, not the DSN display name.
  name = driver.replace("\\", "/").rsplit("/", 1)[-1].lower()
  return re.match(r"^(?:lib)?msodbcsql[.-]?(?:17|18)(?:[.-]|$)", name) is not None


def _fast_decimal_text(value: Decimal) -> str | None:
  """Lossless bounded fixed-point text; never round or expand huge exponents."""
  if not value.is_finite():
    return None
  sign, digits, exponent = value.as_tuple()
  if exponent >= 0:
    length = sign + len(digits) + exponent
  else:
    length = sign + max(len(digits) + 1, 2 - exponent)
  if length > _FAST_DECIMAL_TEXT_SIZE:
    return None
  return format(value, "f")


def _prepare_fast_batch(batch, rows):
  """Qualify canonical inputs and prepare DECIMAL parameters before any DML.

  SQL Server owns numeric conversion, rounding and overflow. Bind Decimal
  values as fixed-point Unicode text to avoid driver numeric normalization
  and target-scale limitations of the fast array binder. Other implicit
  conversions remain with the established parameter path.
  """
  if any(len(row) != len(batch.column_names) for row in rows):
    raise ValueError("Row width does not match native batch column contract.")
  types = tuple((kind or "").upper() for kind in batch.column_types)
  if any(kind not in _FAST_TYPES for kind in types):
    return None

  decimal_columns = tuple(i for i, kind in enumerate(types) if kind == DECIMAL)
  prepared = []
  for row in rows:
    values = list(row) if decimal_columns else None
    for i, (canonical, value) in enumerate(zip(types, row, strict=True)):
      if value is None:
        continue
      kind = type(value)
      if canonical == DECIMAL:
        if kind is Decimal:
          text = _fast_decimal_text(value)
          if text is None:
            return None
          values[i] = text
        elif kind is str:
          # Preserve the source's text and avoid truncation of the bound
          # Unicode parameter, whose capacity is measured in UTF-16 units.
          if len(value) > _FAST_DECIMAL_TEXT_SIZE or "\x00" in value:
            return None
          try:
            if len(value.encode("utf-16-le")) > 2 * _FAST_DECIMAL_TEXT_SIZE:
              return None
          except UnicodeError:
            return None
        elif kind is int and _FAST_INT_MIN <= value <= _FAST_INT_MAX:
          values[i] = str(value)
        else:
          # In particular, arbitrary float-to-DECIMAL conversions must not
          # acquire an intermediate string representation in the driver.
          return None
      elif canonical in (STRING, JSON, UUID) and kind is str:
        pass
      elif canonical in (INTEGER, BIGINT) and kind is int and _FAST_INT_MIN <= value <= _FAST_INT_MAX:
        pass
      elif canonical == FLOAT and kind is float and math.isfinite(value):
        pass
      elif canonical == BOOLEAN and kind is bool:
        pass
      elif canonical == DATE and kind is datetime.date:
        pass
      elif canonical == TIME and kind is datetime.time and value.tzinfo is None:
        pass
      elif canonical == TIMESTAMP and kind is datetime.datetime:
        pass
      elif canonical == BINARY and kind is bytes:
        pass
      else:
        return None
    if decimal_columns:
      prepared.append(tuple(values))

  return (prepared if decimal_columns else rows), decimal_columns


class MssqlExecutionEngine(BaseExecutionEngine):
  supports_atomic_merge = True

  def atomic_merge_rowcount(self, cursor) -> int | None:
    count = getattr(cursor, "rowcount", None)
    return count if isinstance(count, int) and count >= 0 else None

  @contextmanager
  def atomic_merge_transaction(self, *, target_sql: str | None = None):
    """One connection and cursor; commit only after the entire merge succeeds."""
    conn = pyodbc.connect(self.conn_str, autocommit=False)
    cursor = None
    try:
      cursor = conn.cursor()
      cursor.execute("SET XACT_ABORT ON; SET ANSI_WARNINGS ON;")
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

  @staticmethod
  def _consumer_key_binding(cursor):
    row = cursor.execute("""
      SELECT CONVERT(nvarchar(128), SERVERPROPERTY('ServerName')), name, database_id
      FROM sys.databases WHERE database_id = DB_ID()
    """).fetchone()
    if not row or not all(value is not None and str(value) for value in row):
      raise ValueError("SQL Server did not identify the concrete Consumer Key warehouse.")
    # Use the connected server/database rather than a connection string or
    # profile alias. Do not expose credentials or connection properties.
    identity = json.dumps(["mssql", str(row[0]), str(row[1]), int(row[2])],
      ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()

  def consumer_key_target_binding(self):
    conn = pyodbc.connect(self.conn_str, autocommit=True)
    cursor = None
    try:
      cursor = conn.cursor()
      return self._consumer_key_binding(cursor)
    finally:
      if cursor is not None:
        with suppress(Exception):
          cursor.close()
      with suppress(Exception):
        conn.close()

  @contextmanager
  def consumer_key_allocation_transaction(self, *, expected_target_binding=None):
    # ODBC manual commit owns the transaction. Do not mix explicit T-SQL
    # BEGIN/COMMIT with SQLEndTran. The database-scoped, transaction-owned
    # application lock coordinates all elevata Consumer Key writers, including
    # schema creation. SERIALIZABLE and held native table locks protect the
    # reviewed owner/mapping rows against conflicting ordinary DML.
    with self.atomic_merge_transaction() as cursor:
      cursor.execute("""
        SET NOCOUNT ON;
        SET LOCK_TIMEOUT 30000;
        SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;
      """)
      binding = self._consumer_key_binding(cursor)
      if expected_target_binding is not None and binding != expected_target_binding:
        raise ValueError("The SQL Server warehouse changed between target binding and allocation.")
      # SQL Server's ODBC manual-commit mode starts the native transaction.
      # A negative return code (including timeout or deadlock) is not success.
      row = cursor.execute("""
        DECLARE @result int;
        EXEC @result = sys.sp_getapplock
          @Resource = N'elevata.consumer_keys.v1', @LockMode = 'Exclusive',
          @LockOwner = 'Transaction', @LockTimeout = 30000, @DbPrincipal = 'public';
        SELECT @result, XACT_STATE(), @@TRANCOUNT;
      """).fetchone()
      if not row or row[0] not in (0, 1) or row[1] != 1 or row[2] < 1:
        raise ValueError("SQL Server Consumer Key writer lock could not be acquired in a committable transaction.")
      yield cursor
      # Do not let an externally aborted or doomed transaction appear applied.
      row = cursor.execute("SELECT XACT_STATE(), @@TRANCOUNT").fetchone()
      if not row or row[0] != 1 or row[1] < 1:
        raise ValueError("The SQL Server Consumer Key transaction is no longer committable.")

  def __init__(self, system):
    conn_str = None
    if system.security:
      conn_str = system.security.get("connection_string")

    if not conn_str:
      raise ValueError(
        f"MSSQL system '{system.short_name}' has no usable connection string in security."
      )

    self.conn_str = conn_str

  def close(self) -> None:
    """SQL Server connections are scoped to individual engine operations."""

  def execute(self, sql: str) -> int | None:
    conn = pyodbc.connect(self.conn_str, autocommit=False)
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
    conn = pyodbc.connect(self.conn_str, autocommit=False)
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


  def insert_batch(self, batch, rows) -> int | None:
    """Insert a qualified RAW batch with native ODBC parameter arrays.

    One connection and transaction per batch, as in the parameter writer.
    Fallback is selected before DML; an execution or commit failure is never
    retried through another writer.
    """
    if not rows:
      return 0
    qualified = _prepare_fast_batch(batch, rows)
    if qualified is None:
      _logger.debug("MSSQL parameter batch (input): %s.%s", batch.schema_name, batch.table_name)
      return self.execute_many(batch.parameterized_sql, rows)

    prepared, decimal_columns = qualified
    conn = pyodbc.connect(self.conn_str, autocommit=False)
    cursor = None
    try:
      cursor = conn.cursor()
      if _supports_fast_batch(conn):
        _logger.debug("MSSQL fast parameter batch: %s.%s", batch.schema_name, batch.table_name)
        cursor.fast_executemany = True
        if decimal_columns:
          cursor.setinputsizes([
            (pyodbc.SQL_WVARCHAR, _FAST_DECIMAL_TEXT_SIZE, 0) if i in decimal_columns else None
            for i in range(len(batch.column_names))
          ])
        with localcontext() as ctx:
          ctx.prec = max(ctx.prec, _FAST_DECIMAL_PRECISION)
          cursor.executemany(batch.parameterized_sql, prepared)
      else:
        _logger.debug("MSSQL parameter batch (driver): %s.%s", batch.schema_name, batch.table_name)
        cursor.executemany(batch.parameterized_sql, rows)
      conn.commit()
      try:
        count = cursor.rowcount
      except Exception:
        return None
      return count if isinstance(count, int) and count >= 0 else None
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

  def execute_scalar(self, sql: str):
    """
    Execute a SELECT returning a single value (first column of first row).
    Returns None if no row is returned.
    """
    conn = pyodbc.connect(self.conn_str, autocommit=False)
    try:
      cursor = conn.cursor()
      cursor.execute(sql)
      row = cursor.fetchone()
      if not row:
        return None
      # pyodbc rows are tuple-like
      return row[0]
    finally:
      conn.close()

  def fetch_all(self, sql: str) -> list[tuple]:
    """
    Execute a SELECT and return all rows as tuples.
    """
    conn = pyodbc.connect(self.conn_str, autocommit=False)
    try:
      cursor = conn.cursor()
      cursor.execute(sql)
      rows = cursor.fetchall()
      return [tuple(r) for r in (rows or [])]
    finally:
      conn.close()      


class MssqlDialect(SqlDialect):
  """
  SQL Server / T-SQL dialect.

  We subclass DuckDBDialect to reuse:
    - expression rendering (ColumnRef, WindowFunction, RawSql, ...)
    - LogicalSelect rendering
    - MERGE / delete detection skeletons

  MSSQL-specific behaviour:
    - Different type mapping
    - String concatenation with +
    - HASHBYTES for hashing
    - Booleans as 1 / 0
    - DATE / DATETIME2 literals via CAST(...)
    - CREATE OR REPLACE emulated via DROP + SELECT INTO
  """

  # ---------------------------------------------------------------------------
  # 1. Class meta / capabilities
  # ---------------------------------------------------------------------------
  DIALECT_NAME = "mssql"
  RAW_COVERAGE_COUNT_FUNCTION = "COUNT_BIG"

  @classmethod
  def tmdl_binding(cls):
    from metadata.services.semantic_tmdl_binding import SqlServerTMDLBinding
    return SqlServerTMDLBinding()

  RESERVED_KEYWORDS = MSSQL_RESERVED_KEYWORDS

  FUNCTION_NAME_OVERRIDES = {
    "CEIL": "CEILING",
    "LENGTH": "LEN",
  }

  @property
  def supports_merge(self) -> bool:
    """SQL Server supports native MERGE statements."""
    return True
  
  @property
  def supports_alter_column_type(self) -> bool:
    return True

  @property
  def supports_delete_detection(self) -> bool:
    """Delete detection is implemented via DELETE + NOT EXISTS."""
    return True

  def get_execution_engine(self, system):
    return self._bind_execution_engine(MssqlExecutionEngine(system))

  # ---------------------------------------------------------------------------
  # 2. Identifier & quoting
  # ---------------------------------------------------------------------------
  def quote_ident(self, name: str) -> str:
    """
    Quote identifiers with square brackets.
    Note:
      SQL Server supports delimited identifiers and accepts [name] style quoting.
    """
    # Prefer T-SQL native bracket quoting to avoid dependency on QUOTED_IDENTIFIER.
    # Escape closing bracket by doubling: ] -> ]]
    s = str(name or "")
    s = s.replace("]", "]]")
    return f"[{s}]"


  # ---------------------------------------------------------------------------
  # 3. Types
  # ---------------------------------------------------------------------------
  @staticmethod
  def _strip_nullability_from_physical_type(physical_type: str) -> str:
    """
    Guard against types that already include NULL/NOT NULL, since this dialect
    appends nullability explicitly in CREATE TABLE rendering.
    """
    t = str(physical_type or "").strip()
    # Strip a trailing NULL / NOT NULL (case-insensitive)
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
    return self._render_canonical_type_mssql(
      datatype=canonical,
      max_length=max_length,
      decimal_precision=precision,
      decimal_scale=scale,
    )

  def _render_canonical_type_mssql(
    self,
    *,
    datatype: str,
    max_length=None,
    decimal_precision=None,
    decimal_scale=None,
  ) -> str:
    """
    Map elevata canonical types (TargetColumn.datatype) to SQL Server SQL types.
    """
    t = (datatype or "").upper()

    if t == STRING:
      if max_length:
        return f"NVARCHAR({int(max_length)})"
      return "NVARCHAR(MAX)"

    if t == INTEGER:
      return "INT"
    if t == BIGINT:
      return "BIGINT"

    if t == DECIMAL:
      if decimal_precision and decimal_scale is not None:
        return f"DECIMAL({int(decimal_precision)},{int(decimal_scale)})"
      if decimal_precision:
        return f"DECIMAL({int(decimal_precision)})"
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
      return "VARBINARY(MAX)"

    if t == UUID:
      return "UNIQUEIDENTIFIER"

    if t == JSON:
      return "NVARCHAR(MAX)"

    raise ValueError(
      f"Unsupported canonical datatype for MSSQL: {datatype!r}. "
      "Please fix ingestion type mapping or extend the dialect mapping."
    )

  # ---------------------------------------------------------------------------
  # 4. DDL helpers
  # ---------------------------------------------------------------------------
  def render_create_schema_if_not_exists(self, schema: str) -> str:
    """
    SQL Server uses IF NOT EXISTS on sys.schemas.
    """
    return f"""
      IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = '{schema}')
      BEGIN
        EXEC('CREATE SCHEMA {schema}');
      END;
    """.strip()

  def render_consumer_key_mapping_table_preview(self, *, schema, table, columns):
    # Keep the index layout of the Consumer Key benchmark: exact hash
    # lookup via a unique nonclustered PK, sequential consumer IDs clustered.
    q = self.render_identifier
    definitions = []
    for column in columns:
      name = str(column["name"])
      physical_type = self._strip_nullability_from_physical_type(str(column["type"]))
      collation = f" COLLATE {CONSUMER_KEY_HASH_COLLATION}" if name == "hash_key" else ""
      definitions.append(f"{q(name)} {physical_type}{collation} NOT NULL")
    hash_key, consumer_key = (q(str(column["name"])) for column in columns)
    definitions.extend((
      f"PRIMARY KEY NONCLUSTERED ({hash_key})",
      f"UNIQUE CLUSTERED ({consumer_key})",
      f"CHECK ({consumer_key} > 0)",
    ))
    ddl = ",\n  ".join(definitions)
    # First initialization is explicitly reviewed; an occupied name must
    # raise rather than silently adopt an externally created empty table.
    return (
      f"CREATE TABLE {self.render_table_identifier(schema, table)} (\n  {ddl}\n);",
      ("hash_key_unique", "consumer_key_unique", "consumer_key_positive"),
    )

  def render_consumer_key_lookup_predicate(self, *, mapping_hash: str, source_hash: str) -> str:
    # Compare only the exact 64-character representation. SQL Server pads
    # string comparisons, even under BIN2, so guard byte length explicitly.
    return (f"{mapping_hash} = CONVERT(nvarchar(64), {source_hash}) COLLATE {CONSUMER_KEY_HASH_COLLATION}"
      f" AND DATALENGTH(CONVERT(nvarchar(max), {source_hash})) = 128")

  def get_consumer_key_serving_inspector(self, connection):
    from .consumer_keys.mssql import MssqlConsumerKeyServingInspector
    return MssqlConsumerKeyServingInspector(self, connection)

  def get_consumer_key_allocator(self, connection):
    from .consumer_keys.mssql import MssqlConsumerKeyAllocator
    return MssqlConsumerKeyAllocator(self, connection)

  def render_create_table_if_not_exists_from_columns(
    self,
    *,
    schema: str,
    table: str,
    columns: list[dict[str, object]],
  ) -> str:
    q = self.render_identifier
    qtbl = self.render_table_identifier
    col_defs: list[str] = []
    for c in columns:
      name = q(str(c["name"]))
      ctype = self._strip_nullability_from_physical_type(str(c["type"]))
      nullable = bool(c.get("nullable", True))
      null_sql = "NULL" if nullable else "NOT NULL"
      col_defs.append(f"{name} {ctype} {null_sql}")
    cols_sql = ",\n  ".join(col_defs)
    full_name = f"{schema}.{table}"
    return f"""
      IF OBJECT_ID(N'{full_name}', N'U') IS NULL
      BEGIN
        CREATE TABLE {qtbl(schema=schema, name=table)} (
          {cols_sql}
        );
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


  def render_add_column(self, schema: str, table: str, column: str, column_type: str | None) -> str:
    """
    SQL Server syntax: ALTER TABLE <tbl> ADD <col> <type>
    (no COLUMN keyword).
    """
    if not column_type:
      return ""
    tbl = self.render_table_identifier(schema, table)
    col = self.render_identifier(column)
    return f"ALTER TABLE {tbl} ADD {col} {column_type}"
  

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
    Render SQL Server DDL for changing a column's physical type.

    old_type is accepted to match the base dialect contract. SQL Server does
    not need it for this SQL shape.
    """
    tbl = self.render_table_identifier(schema, table)
    col = self.render_identifier(column)
    return f"ALTER TABLE {tbl} ALTER COLUMN {col} {new_type}"


  def render_landing_column_widening(self, *, schema, table, column, new_type, old_type, nullable):
    sql = super().render_landing_column_widening(
      schema=schema, table=table, column=column, new_type=new_type,
      old_type=old_type, nullable=nullable,
    )
    return f"{sql} {'NULL' if nullable else 'NOT NULL'}" if sql else ""

  def render_landing_nullable_column(self, *, schema, table, column, physical_type):
    sql = super().render_landing_nullable_column(
      schema=schema, table=table, column=column, physical_type=physical_type,
    )
    return f"{sql} NULL" if sql else ""


  def render_truncate_table(self, schema: str, table: str) -> str:
    qtbl = self.render_table_identifier
    return f"TRUNCATE TABLE {qtbl(schema, table)};"


  def _sp_rename_literal(self, value: str) -> str:
    """
    Return a safe SQL Server sp_rename string literal payload.
    """
    return str(value or "").replace("'", "''")


  def render_rename_table(self, schema: str, old_table: str, new_table: str) -> str:
    old_qualified = f"{self.render_identifier(schema)}.{self.render_identifier(old_table)}"
    # sp_rename expects the new object name as a one-part name, not as a quoted
    # multipart identifier. Keep the target name unquoted inside the string
    # literal and let sp_rename apply SQL Server identifier semantics.
    new_name = str(new_table or "").strip()
    if not new_name:
      return ""
    return (
      f"EXEC sp_rename "
      f"N'{self._sp_rename_literal(old_qualified)}', "
      f"N'{self._sp_rename_literal(new_name)}', "
      f"N'OBJECT';"
    )

  
  def render_rename_column(self, schema: str, table: str, old: str, new: str) -> str:
    obj = (
      f"{self.render_identifier(schema)}."
      f"{self.render_identifier(table)}."
      f"{self.render_identifier(old)}"
    )
    # sp_rename expects the new column name as a one-part name.
    new_name = str(new or "").strip()
    if not new_name:
      return ""
    return (
      f"EXEC sp_rename "
      f"N'{self._sp_rename_literal(obj)}', "
      f"N'{self._sp_rename_literal(new_name)}', "
      f"N'COLUMN';"
    )

  # ---------------------------------------------------------------------------
  # 5. DML / load SQL primitives
  # ---------------------------------------------------------------------------
 
  # ---------------------------------------------------------------------------
  # Historization (SCD Type 2) rendering overrides
  #
  # MSSQL / T-SQL requires UPDATE <alias> ... FROM <table> <alias> ...
  # and does not support "UPDATE <table> AS <alias>".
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
    # A table-scoped X lock protects even an empty target from concurrent
    # inserts; HOLDLOCK retains the lock through transaction completion.
    # SELECT INTO with a join intentionally does not copy an IDENTITY property.
    q = self.render_identifier
    snapshot = q("#" + snapshot_name)
    names, target_cols, source_cols = self.render_merge_snapshot_columns(
      columns=columns, snapshot_guard_column=snapshot_guard_column,
      target_alias="t", source_alias="s",
    )
    lock = f"SELECT TOP (1) 1 FROM {target_sql} WITH (TABLOCKX, HOLDLOCK)"
    create = (
      f"SELECT TOP (0) {target_cols} INTO {snapshot} FROM {target_sql} AS t "
      "CROSS JOIN (SELECT 1 AS marker) AS x"
    )
    populate = (
      f"INSERT INTO {snapshot} ({names})\n"
      f"SELECT {source_cols} FROM (\n{source_select_sql}\n) AS s"
    )
    return snapshot, (lock, create, populate), f"DROP TABLE {snapshot}"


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
    Render an MS SQL Server MERGE statement.

    SQL Server supports a native MERGE statement. We render a standard T-SQL MERGE
    using a subquery source:

      MERGE <target> AS t
      USING (<source_select_sql>) AS s
      ON t.k1 = s.k1 AND ...
      WHEN MATCHED THEN UPDATE SET t.col = s.col, ...
      WHEN NOT MATCHED THEN INSERT (c1, c2, ...) VALUES (s.c1, s.c2, ...);

    Notes:
      - T-SQL requires a statement terminator ';' for MERGE.
      - If update_columns is empty (keys only), we omit the WHEN MATCHED clause.
    """
    q = self.render_identifier
    target = str(target_fqn).strip()

    keys = [c for c in (key_columns or []) if c]
    if not keys:
      raise ValueError("MssqlDialect.render_merge_statement requires non-empty key_columns")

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
      parts.append(f"WHEN MATCHED THEN UPDATE SET {update_assignments}")

    insert_cols_sql = ", ".join([q(c) for c in insert_cols])
    insert_vals_sql = ", ".join([f"{q(source_alias)}.{q(c)}" for c in insert_cols])
    parts.append(
      f"WHEN NOT MATCHED THEN INSERT ({insert_cols_sql}) VALUES ({insert_vals_sql});"
    )

    return "\n".join(parts).strip()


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
    SQL Server delete detection.

    SQL Server does not allow:
      DELETE FROM tbl AS t ...
    Correct form:
      DELETE t
      FROM tbl AS t
      WHERE ...
    """
    q = self.render_identifier

    target_qualified = f'{q(target_schema)}.{q(target_table)}'
    stage_qualified = f'{q(stage_schema)}.{q(stage_table)}'

    join_sql = " AND ".join(join_predicates)

    conditions = []
    if scope_filter:
      conditions.append(scope_filter)

    conditions.append(
      f"NOT EXISTS (\n"
      f"    SELECT 1\n"
      f"    FROM {stage_qualified} AS s\n"
      f"    WHERE {join_sql}\n"
      f")"
    )

    where_sql = "\n  AND ".join(conditions)

    return (
      f"DELETE t\n"
      f"FROM {target_qualified} AS t\n"
      f"WHERE {where_sql};"
    )

  LOAD_RUN_LOG_TYPE_MAP = {
    "string": "NVARCHAR(255)",
    "bool": "BIT",
    "int": "INT",
    "timestamp": "DATETIME2",
  }

  def map_load_run_log_type(self, col_name: str, canonical_type: str) -> str | None:
    if col_name == "error_message":
      return "NVARCHAR(2000)"
    if col_name == "snapshot_json":
      return "NVARCHAR(MAX)"
    return self.LOAD_RUN_LOG_TYPE_MAP.get(canonical_type)

  def render_insert_load_run_log(self, *, meta_schema: str, values: dict[str, object]) -> str:
    qtbl = self.render_table_identifier
    lit = self.render_literal

    table = qtbl(meta_schema, "load_run_log")

    # Canonical registry order; ignore unknown keys, NULL for missing.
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
  
  def _literal_for_meta_insert(self, *, table: str, column: str, value: object) -> str:
    """
    SQL Server does not support TRUE/FALSE literals. Use 1/0 for BIT.
    Reuse MSSQL literal rendering to keep behavior consistent with load_run_log inserts.
    """
    # If the value is a bool, force BIT-compatible literal.
    if isinstance(value, bool):
      return "1" if value else "0"
    return self.render_literal(value)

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
      # SQL Server has BIT, but no TRUE/FALSE literals
      return "1" if value else "0"

    if isinstance(value, (int, float, Decimal)):
      return str(value)

    if isinstance(value, str):
      escaped = value.replace("'", "''")
      return f"'{escaped}'"

    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
      iso = value.isoformat()
      return f"CAST('{iso}' AS DATE)"

    if isinstance(value, datetime.datetime):
      # Meta timestamps are stored as UTC in DATETIME2. DATETIME2 has no
      # timezone component, so normalize aware values to UTC before removing
      # tzinfo while preserving microsecond precision.
      dt = value
      if dt.tzinfo is not None:
        dt = dt.astimezone(datetime.timezone.utc).replace(tzinfo=None)
      iso = dt.isoformat(sep=" ", timespec="microseconds")
      return f"CAST('{iso}' AS DATETIME2)"

    raise TypeError(f"Unsupported literal type for MssqlDialect: {type(value)}")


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


  def cast_expression(self, expr: str, target_type: str) -> str:
    return f"CAST({expr} AS {target_type})"

  def concat_expression(self, parts: Sequence[str]) -> str:
    """
    SQL Server uses + for string concatenation.

    We keep it simple and assume the inputs are already string-like.    
    """
    if not parts:
      return "''"
    return "(" + " + ".join(parts) + ")"

  def hash_expression(self, expr: str, algo: str = "sha256") -> str:
    """
    SQL Server: map HASH256 to HASHBYTES('SHA2_256', ...),
    and convert to a hex string.
    """
    algo_lower = algo.lower()
    if algo_lower in ("sha256", "hash256"):
      return f"CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', {expr}), 2)"
    # Fallback: still SHA2_256
    return f"CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', {expr}), 2)"

  # ---------------------------------------------------------------------------
  # 7. Introspection hooks
  # ---------------------------------------------------------------------------
  def _view_catalog_literal(self, value: str) -> str:
    return self._string_literal(value)


  def _string_literal(self, value: str) -> str:
    """
    Return a T-SQL string literal for read-only metadata queries.
    """
    return "N'" + str(value or "").replace("'", "''") + "'"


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
    Discover MSSQL tables and views through INFORMATION_SCHEMA.

    SQLAlchemy table reflection may miss views depending on driver/settings.
    Architecture baseline discovery needs managed relations, not only base
    tables, so MSSQL performs a small read-only relation introspection here.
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
    return {"FLOAT(53)": "FLOAT", "DATETIME2(7)": "DATETIME2", "TIME(7)": "TIME"}.get(value, value)

  def introspect_consumer_key_view(self, *, schema_name, table_name, exec_engine):
    """Strict physical generated-field evidence; catalog failure is not absence."""
    rows = exec_engine.fetch_all(f"""
      SELECT o.type, c.name, TYPE_NAME(c.system_type_id), c.is_nullable,
        c.user_type_id, c.system_type_id
      FROM sys.objects AS o JOIN sys.schemas AS s ON s.schema_id = o.schema_id
      LEFT JOIN sys.columns AS c ON c.object_id = o.object_id
      WHERE s.name = {self._string_literal(schema_name)} AND o.name = {self._string_literal(table_name)}
    """)
    if rows is None:
      raise ValueError("SQL Server Serving projection catalog evidence is unavailable.")
    if not rows:
      return {"table_exists": False}
    kinds = {str(row[0]).strip() for row in rows}
    if kinds != {"V"}:
      raise ValueError("The SQL Server Serving relation is not an ordinary view.")
    columns = {}
    for _, name, datatype, nullable, user_type_id, system_type_id in rows:
      if not name or not datatype or nullable is None or name.casefold() in columns:
        raise ValueError("SQL Server Serving projection column evidence is incomplete or ambiguous.")
      columns[name.casefold()] = {"name": name, "type": datatype, "nullable": bool(nullable),
        "native_type": user_type_id == system_type_id}
    return {"table_exists": True, "physical_object_type": "view", "actual_cols_by_norm_name": columns}


  def introspect_table(
    self,
    *,
    schema_name: str,
    table_name: str,
    introspection_engine: Any,
    exec_engine: Optional["BaseExecutionEngine"] = None,
    debug_plan: bool = False,
  ) -> Dict[str, Any]:
    # Prefer MSSQL relation introspection so views are discovered as managed
    # physical baselines, then fall back to the default SQLAlchemy table path.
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
