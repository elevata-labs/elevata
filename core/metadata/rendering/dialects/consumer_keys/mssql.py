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

import re

from .base import NativeConsumerKeyAllocator, NativeConsumerKeyAllocationError, NativeConsumerKeyServingError
from ..mssql import CONSUMER_KEY_HASH_COLLATION


# Validated ASCII hexadecimal strings are compared exactly, independently of
# the warehouse's default collation. The mapping index uses this collation too.
_DIGEST_CHUNK = 8192
_DIGEST_VERSION = "mssql_sha256_ascii_chunk8192_v1"


class MssqlConsumerKeyAllocationError(NativeConsumerKeyAllocationError):
  """SQL Server allocation cannot prove its physical contract."""


class MssqlConsumerKeyAllocator(NativeConsumerKeyAllocator):
  """Set-based T-SQL on the caller's single locked native transaction.

  Only scalar counts/digests and catalog metadata cross the ODBC connection.
  Neither the owner hash set nor the existing mapping rows leave the warehouse.
  """

  error_class = MssqlConsumerKeyAllocationError

  def __init__(self, dialect, connection):
    self.dialect = dialect
    self.conn = connection  # pyodbc cursor, transaction owned by the engine

  def _table(self, schema, table):
    q = self.dialect.quote_ident
    return f"{q(schema)}.{q(table)}"

  def _one(self, sql, params=()):
    return self.conn.execute(sql, *params).fetchone()

  def _rows(self, sql, params=()):
    return self.conn.execute(sql, *params).fetchall()

  def _object_type(self, schema, table):
    rows = self._rows("""
      SELECT o.type FROM sys.objects AS o
      JOIN sys.schemas AS s ON s.schema_id = o.schema_id
      WHERE s.name = ? AND o.name = ?
    """, (schema, table))
    if len(rows) > 1:
      raise self.error_class("The warehouse object name is ambiguous.")
    return str(rows[0][0]).strip() if rows else None

  def _columns(self, schema, table):
    return [tuple(row) for row in self._rows("""
      SELECT c.name, TYPE_NAME(c.system_type_id), c.max_length, c.is_nullable,
        c.collation_name, c.is_computed, c.is_identity, c.user_type_id, c.system_type_id
      FROM sys.columns AS c
      JOIN sys.objects AS o ON o.object_id = c.object_id
      JOIN sys.schemas AS s ON s.schema_id = o.schema_id
      WHERE s.name = ? AND o.name = ?
      ORDER BY c.column_id
    """, (schema, table))]

  @staticmethod
  def _invalid_hash_sql(expr):
    # LEN ignores trailing spaces; DATALENGTH on Unicode does not. BIN2 and
    # native style-2 conversion reject non-hex characters, including values
    # such as NUL that cannot be safely assessed by LIKE alone. The Unicode
    # round-trip also rejects lossy code-page conversion of non-ASCII text.
    unicode = f"CONVERT(nvarchar(max), {expr})"
    ascii_text = f"CONVERT(varchar(max), {expr})"
    return (f"({expr} IS NULL OR DATALENGTH({unicode}) <> 128 "
      f"OR {unicode} COLLATE {CONSUMER_KEY_HASH_COLLATION} LIKE N'%[^0-9A-Fa-f]%' "
      f"OR TRY_CONVERT(varbinary(32), {ascii_text}, 2) IS NULL "
      f"OR CONVERT(varbinary(max), {unicode}) <> "
      f"CONVERT(varbinary(max), CONVERT(nvarchar(max), {ascii_text})))")

  def _lock_table(self, table):
    # Force access to the actual object, including an empty table. The shared
    # table lock is held to transaction end; conflicting DML/DDL must wait.
    self._one(f"SELECT TOP (1) 1 FROM {table} WITH (TABLOCK, HOLDLOCK)")

  def mapping_exists(self, mapping):
    kind = self._object_type(mapping["schema_name"], mapping["table_name"])
    if kind is not None and kind != "U":
      raise self.error_class("The reserved mapping name is occupied by a non-table warehouse object.")
    return kind is not None

  def validate_owner(self, mapping):
    owner = mapping["owner"]
    schema, table = mapping["owner_schema_name"], owner["dataset_name"]
    if self._object_type(schema, table) != "U":
      raise self.error_class(f"Bizcore owner {schema}.{table} is not a materialized SQL Server table. Complete the ordinary controlled load first.")
    source = self._table(schema, table)
    self._lock_table(source)
    if self._object_type(schema, table) != "U":
      raise self.error_class("The Bizcore owner object changed during review.")
    columns = [row for row in self._columns(schema, table) if row[0] == owner["column_name"]]
    if (len(columns) != 1 or columns[0][1] not in {"varchar", "nvarchar"}
        or columns[0][5] or columns[0][7] != columns[0][8]):
      raise self.error_class(f"The materialized Bizcore owner field {owner['column_name']} is missing or not a native VARCHAR/NVARCHAR column.")
    key = self.dialect.quote_ident(owner["column_name"])
    total, distinct_exact, distinct_native, invalid = self._one(f"""
      SELECT COUNT_BIG(*),
        COUNT_BIG(DISTINCT {key} COLLATE {CONSUMER_KEY_HASH_COLLATION}), COUNT_BIG(DISTINCT {key}),
        COUNT_BIG(CASE WHEN {self._invalid_hash_sql(key)} THEN 1 END)
      FROM {source} WITH (TABLOCK, HOLDLOCK)
    """)
    if invalid:
      raise self.error_class(f"The Bizcore Surrogate Key contains {invalid} null or invalid SHA-256 values.")
    if total != distinct_exact or total != distinct_native:
      raise self.error_class("The materialized Bizcore Surrogate Key is not unique under exact and native comparison semantics.")
    return int(total)

  def validate_mapping_shape(self, mapping):
    schema, table = mapping["schema_name"], mapping["table_name"]
    if not self.mapping_exists(mapping):
      raise self.error_class("The registered physical mapping table is absent.")
    self._lock_table(self._table(schema, table))
    if not self.mapping_exists(mapping):
      raise self.error_class("The physical mapping object changed during review.")
    cols = self._columns(schema, table)
    if (len(cols) != 2 or cols[0][:5] != ("hash_key", "nvarchar", 128, False, CONSUMER_KEY_HASH_COLLATION)
        or cols[1][:5] != ("consumer_key", "bigint", 8, False, None)
        or any(row[5] or row[6] or row[7] != row[8] for row in cols)):
      raise self.error_class("The existing mapping has an incompatible physical column or binary-collation contract.")
    keys = self._rows("""
      SELECT k.type, i.type, c.name, ic.key_ordinal
      FROM sys.key_constraints AS k
      JOIN sys.tables AS t ON t.object_id = k.parent_object_id
      JOIN sys.schemas AS s ON s.schema_id = t.schema_id
      JOIN sys.indexes AS i ON i.object_id = t.object_id AND i.index_id = k.unique_index_id
      JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
      JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
      WHERE s.name = ? AND t.name = ? AND ic.key_ordinal > 0
        AND i.is_unique = 1 AND i.is_disabled = 0 AND i.is_hypothetical = 0
        AND i.has_filter = 0 AND i.ignore_dup_key = 0
    """, (schema, table))
    constraints = {(str(row[0]).strip(), int(row[1]), str(row[2]), int(row[3])) for row in keys}
    # Only the single-column nonclustered PK and clustered unique constraint
    # qualify; a composite index does not prove either one-to-one invariant.
    expected = {("PK", 2, "hash_key", 1), ("UQ", 1, "consumer_key", 1)}
    checks = self._rows("""
      SELECT cc.definition FROM sys.check_constraints AS cc
      JOIN sys.tables AS t ON t.object_id = cc.parent_object_id
      JOIN sys.schemas AS s ON s.schema_id = t.schema_id
      WHERE s.name = ? AND t.name = ? AND cc.is_disabled = 0
        AND cc.is_not_trusted = 0 AND cc.is_not_for_replication = 0
    """, (schema, table))
    positive = any(re.sub(r'[\s()\[\]"]', "", str(row[0]).lower()) == "consumer_key>0" for row in checks)
    if constraints != expected or not positive:
      raise self.error_class("The existing mapping is missing the required native key or trusted positive-value constraints.")
    triggers = self._one("""
      SELECT COUNT_BIG(*) FROM sys.triggers AS tr
      JOIN sys.tables AS t ON t.object_id = tr.parent_id
      JOIN sys.schemas AS s ON s.schema_id = t.schema_id
      WHERE s.name = ? AND t.name = ? AND tr.is_disabled = 0
    """, (schema, table))[0]
    if triggers:
      raise self.error_class("The managed mapping table has an enabled DML trigger.")

  @staticmethod
  def _digest_aggregate(expression, *, order, separator):
    # VARCHAR(MAX) gives STRING_AGG a large-value input type. Validated keys,
    # decimal IDs, delimiters and lower-case digests are all ASCII.
    return ("LOWER(CONVERT(varchar(64), HASHBYTES('SHA2_256', "
      f"COALESCE(STRING_AGG(CONVERT(varchar(max), {expression}), '{separator}') "
      f"WITHIN GROUP (ORDER BY {order}), CONVERT(varchar(max), ''))), 2))")

  def empty_mapping_evidence(self):
    digest = self._one("SELECT LOWER(CONVERT(varchar(64), HASHBYTES('SHA2_256', CONVERT(varchar(max), '')), 2))")[0]
    return self._evidence(0, 0, digest)

  @staticmethod
  def _evidence(total, high, digest):
    if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
      raise MssqlConsumerKeyAllocationError("SQL Server did not produce valid mapping digest evidence.")
    return {"row_count": int(total), "max_consumer_key": str(high),
      "content_fingerprint": digest, "digest_version": _DIGEST_VERSION}

  def mapping_evidence(self, mapping, *, through_key=None):
    table = self._table(mapping["schema_name"], mapping["table_name"])
    where = "" if through_key is None else " WHERE consumer_key <= CAST(? AS bigint)"
    params = () if through_key is None else (through_key,)
    total, unique_hashes, unique_ids, high, invalid = self._one(f"""
      SELECT COUNT_BIG(*), COUNT_BIG(DISTINCT hash_key), COUNT_BIG(DISTINCT consumer_key),
        COALESCE(MAX(consumer_key), CAST(0 AS bigint)),
        COUNT_BIG(CASE WHEN consumer_key IS NULL OR consumer_key <= 0
          OR {self._invalid_hash_sql('hash_key')} THEN 1 END)
      FROM {table} WITH (TABLOCK, HOLDLOCK){where}
    """, params)
    if total != unique_hashes or total != unique_ids or invalid:
      raise self.error_class("The existing mapping violates its one-to-one, non-null, SHA-256 or positive-key contract.")
    chunk_digest = self._digest_aggregate("CONVERT(varchar(max), hash_key) + ':' + CONVERT(varchar(20), consumer_key)",
      order="consumer_key", separator=",")
    digest = self._digest_aggregate("digest", order="bucket", separator="")
    result = self._one(f"""
      WITH chunks AS (
        SELECT consumer_key - ((consumer_key - 1) % {_DIGEST_CHUNK}) AS bucket,
          {chunk_digest} AS digest
        FROM {table} WITH (TABLOCK, HOLDLOCK){where}
        GROUP BY consumer_key - ((consumer_key - 1) % {_DIGEST_CHUNK})
      )
      SELECT {digest} FROM chunks
    """, params)[0]
    return self._evidence(total, high, result)

  def _candidates_sql(self, mapping, *, table_exists):
    owner = mapping["owner"]
    source = self._table(mapping["owner_schema_name"], owner["dataset_name"])
    key = self.dialect.quote_ident(owner["column_name"])
    target = self._table(mapping["schema_name"], mapping["table_name"])
    # Owner validation has established the exact 64-ASCII-character domain
    # and acquired a held table lock. Conversion is therefore lossless.
    exact = f"CONVERT(nvarchar(64), s.{key}) COLLATE {CONSUMER_KEY_HASH_COLLATION}"
    where = (f" WHERE NOT EXISTS (SELECT 1 FROM {target} AS m WITH (TABLOCK, HOLDLOCK) "
      f"WHERE m.hash_key = {exact})" if table_exists else "")
    return f"SELECT {exact} AS hash_key FROM {source} AS s WITH (TABLOCK, HOLDLOCK){where}"

  def _hash_set_evidence(self, hash_sql, params=()):
    chunk_digest = self._digest_aggregate("hash_key", order="ordinal", separator="")
    digest = self._digest_aggregate("digest", order="bucket", separator="")
    total, fingerprint = self._one(f"""
      WITH candidates AS ({hash_sql}), ranked AS (
        SELECT hash_key, ROW_NUMBER() OVER (ORDER BY hash_key COLLATE {CONSUMER_KEY_HASH_COLLATION}) AS ordinal
        FROM candidates
      ), chunks AS (
        SELECT ordinal - ((ordinal - 1) % {_DIGEST_CHUNK}) AS bucket,
          COUNT_BIG(*) AS amount, {chunk_digest} AS digest
        FROM ranked GROUP BY ordinal - ((ordinal - 1) % {_DIGEST_CHUNK})
      )
      SELECT COALESCE(SUM(amount), CAST(0 AS bigint)), {digest} FROM chunks
    """, params)
    if not isinstance(fingerprint, str) or not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
      raise self.error_class("SQL Server did not produce valid candidate digest evidence.")
    return {"new_hash_count": int(total), "new_hash_fingerprint": fingerprint}

  def create_mapping(self, mapping, *, schema_creation_ddl):
    self.conn.execute(schema_creation_ddl)
    self.conn.execute(mapping["table_creation_ddl"])

  def append_missing(self, mapping, *, old_max):
    table = self._table(mapping["schema_name"], mapping["table_name"])
    source = self._candidates_sql(mapping, table_exists=True)
    self.conn.execute(f"""
      INSERT INTO {table} (hash_key, consumer_key)
      SELECT hash_key, CAST(? AS bigint) + ROW_NUMBER() OVER (ORDER BY hash_key COLLATE {CONSUMER_KEY_HASH_COLLATION})
      FROM ({source}) AS new_hashes
    """, old_max)

  def appended_hash_evidence(self, mapping, *, old_max):
    table = self._table(mapping["schema_name"], mapping["table_name"])
    return self._hash_set_evidence(
      f"SELECT hash_key FROM {table} WITH (TABLOCK, HOLDLOCK) WHERE consumer_key > CAST(? AS bigint)", (old_max,))


class MssqlConsumerKeyServingInspector:
  """Native Serving shape, projection, relationship and managed view operations.

  The caller holds the allocation transaction and revalidates mapping evidence.
  SQL is kept inside the dialect; only native metadata and scalar counts leave
  the warehouse. Candidate SQL can contain resolved runtime literals.
  """

  def __init__(self, dialect, connection):
    self.dialect = dialect
    self.conn = connection

  def candidate_shape(self, select_sql):
    # SQL Server's native result-set describer exposes type arguments,
    # nullability and collation, unlike a Python ODBC type-code comparison.
    rows = self.conn.execute("""
      SELECT column_ordinal, name, system_type_name, max_length, [precision], scale,
        collation_name, is_nullable, user_type_id, is_hidden, error_number
      FROM sys.dm_exec_describe_first_result_set(CAST(? AS nvarchar(max)), NULL, 0)
      ORDER BY column_ordinal
    """, select_sql).fetchall()
    if not rows or any(row[10] is not None or row[9] or row[1] is None or row[2] is None
        or row[7] is None or row[0] != index for index, row in enumerate(rows, start=1)):
      raise NativeConsumerKeyServingError("SQL Server could not describe the complete candidate result-set contract.")
    shape = [(str(row[1]), str(row[2]).upper(), int(row[3]), int(row[4]), int(row[5]),
      row[6], bool(row[7]), row[8]) for row in rows]
    if len({item[0].casefold() for item in shape}) != len(shape):
      raise NativeConsumerKeyServingError("The SQL Server candidate has ambiguous column names.")
    return shape

  def inspect_projection_shape(self, *, base, select, bindings):
    original = self.candidate_shape(base)
    candidate = self.candidate_shape(select)
    fields = [binding["proposed_field"] for binding in bindings]
    expected = original + [(name, "BIGINT", 8, 19, 0, None, True, None) for name in fields]
    if candidate != expected:
      raise NativeConsumerKeyServingError("Candidate projection does not preserve the original SQL Server result-set contract and append exactly the requested nullable BIGINT fields.")
    by_name = {item[0]: item for item in original}
    for binding in bindings:
      field = by_name.get(binding["source_field"]["column_name"])
      if not field or not re.fullmatch(r"N?VARCHAR\((?:[0-9]+|MAX)\)", field[1]) or field[7] is not None:
        raise NativeConsumerKeyServingError("A candidate Consumer Key source is not a native SQL Server VARCHAR/NVARCHAR field.")
    return original, candidate

  def _managed_view_id(self, *, schema, name):
    # ALTER VIEW drops indexed-view indexes and can remove special options.
    # Do not adopt or modify such a view based solely on its observed rows.
    rows = self.conn.execute("""
      SELECT v.object_id, CASE WHEN v.is_ms_shipped = 0 AND v.is_replicated = 0
        AND v.has_replication_filter = 0 AND v.has_opaque_metadata = 0
        AND v.with_check_option = 0 AND v.is_date_correlation_view = 0
        AND m.definition IS NOT NULL AND m.is_schema_bound = 0
        AND m.uses_ansi_nulls = 1 AND m.uses_quoted_identifier = 1
        AND NOT EXISTS (SELECT 1 FROM sys.indexes AS i WHERE i.object_id = v.object_id AND i.index_id > 0)
        AND NOT EXISTS (SELECT 1 FROM sys.triggers AS tr WHERE tr.parent_id = v.object_id)
        THEN 1 ELSE 0 END
      FROM sys.views AS v
      JOIN sys.schemas AS s ON s.schema_id = v.schema_id
      LEFT JOIN sys.sql_modules AS m ON m.object_id = v.object_id
      WHERE s.name = ? AND v.name = ?
    """, schema, name).fetchall()
    if len(rows) != 1:
      raise NativeConsumerKeyServingError(f"{name}: an existing managed view is required.")
    if rows[0][1] != 1:
      raise NativeConsumerKeyServingError(
        f"{name}: the existing SQL Server view has unsupported options, indexes, triggers or unavailable definition evidence.")
    return int(rows[0][0])

  def verify_existing_view(self, *, schema, name, expected):
    """Prove the native view shape and exact observed row multiplicities."""
    object_id = self._managed_view_id(schema=schema, name=name)
    q = self.dialect.quote_ident
    actual = f"SELECT * FROM {q(schema)}.{q(name)}"
    shape = self.candidate_shape(actual)
    if shape != self.candidate_shape(expected):
      raise NativeConsumerKeyServingError(
        f"{name}: the existing view shape differs from its reviewed contract.")
    if self._row_multiset_differs(actual=actual, expected=expected, shape=shape):
      raise NativeConsumerKeyServingError(
        f"{name}: the existing view differs from the canonical projection.")
    if self._managed_view_id(schema=schema, name=name) != object_id:
      raise NativeConsumerKeyServingError(f"{name}: the native view identity changed during verification.")
    return object_id

  def verify_retirement_candidate(self, *, schema, name, previous, select, removed):
    """Prove exact removal-only schema and value preservation on SQL Server."""
    object_id = self.verify_existing_view(schema=schema, name=name, expected=previous)
    old_shape = self.candidate_shape(previous)
    names = set(removed)
    generated = {item[0] for item in old_shape
      if re.fullmatch(r"ck_[0-9a-f]{32}", item[0])
      and item[1:] == ("BIGINT", 8, 19, 0, None, True, None)}
    retained = [item for item in old_shape if item[0] not in names]
    if (not names or len(names) != len(removed) or not names <= generated or not retained
        or self.candidate_shape(select) != retained):
      raise NativeConsumerKeyServingError(
        f"{name}: retirement would change more than the reviewed generated fields.")
    q = self.dialect.quote_ident
    fields = ", ".join(q(item[0]) for item in retained)
    old_projection = f"SELECT {fields} FROM {q(schema)}.{q(name)}"
    if self._row_multiset_differs(actual=old_projection, expected=select, shape=retained):
      raise NativeConsumerKeyServingError(
        f"{name}: retirement would change remaining rows or field values.")
    row = self.conn.execute(f"SELECT COUNT_BIG(*) FROM (\n{select}\n) AS preserved_rows").fetchone()
    if row is None or row[0] is None or int(row[0]) < 0:
      raise NativeConsumerKeyServingError(f"{name}: retirement row-count evidence is unavailable.")
    if self._managed_view_id(schema=schema, name=name) != object_id:
      raise NativeConsumerKeyServingError(f"{name}: the native view identity changed during retirement review.")
    return int(row[0]), object_id

  def alter_existing_view(self, *, schema, name, select, expected_object_id):
    """Alter only a previously reviewed ordinary view in the caller's transaction."""
    object_id = self._managed_view_id(schema=schema, name=name)
    if object_id != expected_object_id:
      raise NativeConsumerKeyServingError(f"{name}: the native view identity changed after verification.")
    q = self.dialect.quote_ident
    self.conn.execute("SET ANSI_NULLS ON; SET QUOTED_IDENTIFIER ON;")
    # ALTER VIEW must be a standalone batch. Unlike CREATE OR ALTER, it
    # cannot recreate a view that disappeared after the physical review.
    self.conn.execute(f"ALTER VIEW {q(schema)}.{q(name)} AS\n{select}")
    if self._managed_view_id(schema=schema, name=name) != object_id:
      raise NativeConsumerKeyServingError(f"{name}: the native view identity changed during modification.")

  def _row_multiset_differs(self, *, actual, expected, shape):
    # SQL Server EXCEPT removes duplicates. Instead group a signed UNION ALL
    # over *all* values. NULLs are grouped together, and unequal multiplicities
    # leave a nonzero balance. No hash surrogate or sampled rows are compared.
    # Compare text/binary bytes and their length, not padded or case-insensitive
    # collation equality. Preserve a datetimeoffset's displayed offset too.
    binary_types = {"CHAR", "VARCHAR", "NCHAR", "NVARCHAR", "BINARY", "VARBINARY", "TIMESTAMP", "ROWVERSION"}
    scalar_types = {"BIT", "TINYINT", "SMALLINT", "INT", "BIGINT", "DECIMAL", "NUMERIC",
      "MONEY", "SMALLMONEY", "FLOAT", "REAL", "DATE", "TIME", "DATETIME",
      "DATETIME2", "SMALLDATETIME", "DATETIMEOFFSET", "UNIQUEIDENTIFIER"}
    expressions = []
    for column, datatype, max_length, _, _, _, _, user_type in shape:
      native = datatype.split("(", 1)[0].strip()
      value = f"r.{self.dialect.quote_ident(column)}"
      if user_type is not None or native not in binary_types | scalar_types:
        raise NativeConsumerKeyServingError(
          "The existing SQL Server view has a datatype without a supported exact row-multiset comparison.")
      if native in binary_types:
        if max_length != -1 and not 1 <= max_length <= 8000:
          raise NativeConsumerKeyServingError("The SQL Server view has an unsupported binary length.")
        width = "max" if max_length == -1 else str(max_length)
        expressions.extend((f"CONVERT(varbinary({width}), {value})", f"DATALENGTH({value})"))
      else:
        expressions.append(value)
        if native == "DATETIMEOFFSET":
          expressions.append(f"DATEPART(TZOFFSET, {value})")
    aliases = [f"value_{index}" for index in range(len(expressions))]
    values = ", ".join(f"{expression} AS {alias}" for expression, alias in zip(expressions, aliases, strict=True))
    groups = ", ".join(aliases)
    row = self.conn.execute(f"""
      WITH actual_rows AS (
        {actual}
      ), expected_rows AS (
        {expected}
      ), differences AS (
        SELECT {values}, CAST(1 AS bigint) AS row_delta FROM actual_rows AS r
        UNION ALL
        SELECT {values}, CAST(-1 AS bigint) AS row_delta FROM expected_rows AS r
      )
      SELECT TOP (1) 1 FROM differences GROUP BY {groups} HAVING SUM(row_delta) <> 0
    """).fetchone()
    return row is not None

  def candidate_counts(self, *, base, select, bindings):
    base_rows = int(self.conn.execute(f"SELECT COUNT_BIG(*) FROM (\n{base}\n) AS base_rows").fetchone()[0])
    q = self.dialect.quote_ident
    aggregates = ["COUNT_BIG(*)"]
    for binding in bindings:
      source = f"s.{q(binding['source_field']['column_name'])}"
      projected = f"s.{q(binding['proposed_field'])}"
      exact = f"{source} COLLATE {CONSUMER_KEY_HASH_COLLATION}"
      invalid = MssqlConsumerKeyAllocator._invalid_hash_sql(source)
      aggregates.extend((
        f"COUNT_BIG(CASE WHEN {source} IS NULL THEN 1 END)",
        f"COUNT_BIG(DISTINCT {exact})",
        f"COUNT_BIG(CASE WHEN {source} IS NOT NULL AND {projected} IS NULL THEN 1 END)",
        f"COUNT_BIG(DISTINCT CASE WHEN {projected} IS NULL THEN {exact} END)",
        f"COUNT_BIG(DISTINCT {projected})",
        f"COUNT_BIG(CASE WHEN {source} IS NULL AND {projected} IS NOT NULL THEN 1 END)",
        f"COUNT_BIG(CASE WHEN {source} IS NOT NULL AND {invalid} THEN 1 END)",
        f"COUNT_BIG(DISTINCT {source})",
      ))
    counts = list(map(int, self.conn.execute(
      "SELECT " + ", ".join(aggregates) + f" FROM (\n{select}\n) AS s",
    ).fetchone()))
    # The first six measures have the same contract as the DuckDB probe.
    # SQL Server additionally checks exact hash validity and native equality.
    common = [counts[0]]
    extras = []
    for index in range(len(bindings)):
      offset = 1 + index * 8
      common.extend(counts[offset:offset+6])
      extras.append({"invalid_non_null_hash_rows": counts[offset+6],
        "native_distinct_non_null_hashes": counts[offset+7]})
    return base_rows, common, extras

  def relationship_counts(self, *, fact, dimension, fact_binding, dimension_binding):
    q = self.dialect.quote_ident
    fh = f"f.{q(fact_binding['source_field']['column_name'])}"
    fk = f"f.{q(fact_binding['proposed_field'])}"
    dh = f"d.{q(dimension_binding['source_field']['column_name'])}"
    dk = f"d.{q(dimension_binding['proposed_field'])}"
    # Three distinct membership sets express the existence tests as ordinary
    # set-based joins, without a correlated TOP(1) probe for every Fact row.
    # Deduplicate each set independently: a defective Dimension must not
    # multiply Fact rows, and separate hash/key matches do not prove a pair.
    # Keep the native hash comparison semantics of the original Relationship.
    sql = f"""
      WITH fact_candidate AS (
        {fact['select']}
      ), dimension_candidate AS (
        {dimension['select']}
      ), dimension_hashes AS (
        SELECT DISTINCT {dh} AS hash_value, 1 AS matched
        FROM dimension_candidate AS d WHERE {dh} IS NOT NULL
      ), dimension_keys AS (
        SELECT DISTINCT {dk} AS consumer_value, 1 AS matched
        FROM dimension_candidate AS d WHERE {dk} IS NOT NULL
      ), dimension_pairs AS (
        SELECT DISTINCT {dh} AS hash_value, {dk} AS consumer_value, 1 AS matched
        FROM dimension_candidate AS d
        WHERE {dh} IS NOT NULL AND {dk} IS NOT NULL
      ), matches AS (
        SELECT {fh} AS hash_value, {fk} AS consumer_value,
          COALESCE(hm.matched, 0) AS hash_match,
          COALESCE(cm.matched, 0) AS consumer_match,
          COALESCE(sm.matched, 0) AS same_member
        FROM fact_candidate AS f
        LEFT JOIN dimension_hashes AS hm ON hm.hash_value = {fh}
        LEFT JOIN dimension_keys AS cm ON cm.consumer_value = {fk}
        LEFT JOIN dimension_pairs AS sm ON sm.hash_value = {fh} AND sm.consumer_value = {fk}
      )
      SELECT COUNT_BIG(*),
        COUNT_BIG(CASE WHEN hash_value IS NULL THEN 1 END),
        COUNT_BIG(CASE WHEN hash_value IS NOT NULL AND hash_match = 0 THEN 1 END),
        COUNT_BIG(CASE WHEN hash_value IS NOT NULL AND consumer_value IS NULL THEN 1 END),
        COUNT_BIG(CASE WHEN consumer_value IS NOT NULL AND consumer_match = 0 THEN 1 END),
        COUNT_BIG(CASE WHEN hash_match <> consumer_match THEN 1 END),
        COUNT_BIG(CASE WHEN hash_match = 1 AND consumer_match = 1 AND same_member = 0 THEN 1 END),
        COUNT_BIG(CASE WHEN hash_match = 1 THEN 1 END),
        COUNT_BIG(CASE WHEN consumer_match = 1 THEN 1 END)
      FROM matches
    """
    return list(map(int, self.conn.execute(sql).fetchone()))
