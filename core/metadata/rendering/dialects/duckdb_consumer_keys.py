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

from metadata.services.consumer_key_physical import MAX_CONSUMER_KEY


# Chunk exact, deterministic SHA-256 proofs on the backend; never transfer
# warehouse keys to Python. Native grouping bounds each concatenated chunk.
_DIGEST_CHUNK = 8192
_HEX_PATTERN = "[0-9A-Fa-f]{64}"


class DuckDBConsumerKeyAllocationError(ValueError):
  """Physical precondition or allocation invariant failed."""


class DuckDBConsumerKeyAllocator:
  """DuckDB-owned SQL. Caller holds the transaction and runtime state lock.

  No MERGE, UPDATE, DELETE, TRUNCATE or automatic recovery of persisted
  mappings is performed. The source is always the qualified Bizcore owner.
  """

  def __init__(self, dialect, connection):
    self.dialect = dialect
    self.conn = connection

  def _table(self, schema, table):
    q = self.dialect.quote_ident
    return f"{q(schema)}.{q(table)}"

  def _one(self, sql, params=()):
    return self.conn.execute(sql, list(params)).fetchone()

  def _rows(self, sql, params=()):
    return self.conn.execute(sql, list(params)).fetchall()

  def _object_type(self, schema, table):
    rows = self._rows("""
      SELECT table_type FROM information_schema.tables
      WHERE table_catalog = current_database()
        AND lower(table_schema) = lower(?) AND lower(table_name) = lower(?)
    """, (schema, table))
    if len(rows) > 1:
      raise DuckDBConsumerKeyAllocationError("The warehouse object name is ambiguous.")
    return rows[0][0] if rows else None

  def _columns(self, schema, table):
    return self._rows("""
      SELECT column_name, data_type, is_nullable
      FROM information_schema.columns
      WHERE table_catalog = current_database()
        AND lower(table_schema) = lower(?) AND lower(table_name) = lower(?)
      ORDER BY ordinal_position
    """, (schema, table))

  @staticmethod
  def _is_varchar(value):
    return bool(re.fullmatch(r"VARCHAR(?:\([0-9]+\))?", str(value).upper()))

  def mapping_exists(self, mapping):
    kind = self._object_type(mapping["schema_name"], mapping["table_name"])
    if kind is not None and kind != "BASE TABLE":
      raise DuckDBConsumerKeyAllocationError("The reserved mapping name is occupied by a non-table warehouse object.")
    return kind is not None

  def validate_owner(self, mapping):
    owner = mapping["owner"]
    schema, table = mapping["owner_schema_name"], owner["dataset_name"]
    if self._object_type(schema, table) is None:
      raise DuckDBConsumerKeyAllocationError(f"Bizcore owner {schema}.{table} does not exist. Materialize it through the ordinary controlled load first.")
    columns = [row for row in self._columns(schema, table) if row[0].casefold() == owner["column_name"].casefold()]
    if len(columns) != 1 or not self._is_varchar(columns[0][1]):
      raise DuckDBConsumerKeyAllocationError(f"The materialized Bizcore owner field {owner['column_name']} is missing or not VARCHAR.")
    q = self.dialect.quote_ident(owner["column_name"])
    source = self._table(schema, table)
    total, distinct, invalid = self._one(f"""
      SELECT count(*), count(DISTINCT {q}),
        count(*) FILTER (WHERE {q} IS NULL OR NOT regexp_full_match({q}, '{_HEX_PATTERN}'))
      FROM {source}
    """)
    if invalid:
      raise DuckDBConsumerKeyAllocationError(f"The Bizcore Surrogate Key contains {invalid} null or invalid SHA-256 values.")
    if total != distinct:
      raise DuckDBConsumerKeyAllocationError("The materialized Bizcore Surrogate Key is not unique.")
    return int(total)

  def validate_mapping_shape(self, mapping):
    schema, table = mapping["schema_name"], mapping["table_name"]
    if not self.mapping_exists(mapping):
      raise DuckDBConsumerKeyAllocationError("The registered physical mapping table is absent.")
    cols = self._columns(schema, table)
    if (len(cols) != 2 or [r[0] for r in cols] != ["hash_key", "consumer_key"]
        or not self._is_varchar(cols[0][1]) or cols[1][1].upper() != "BIGINT"
        or any(str(r[2]).upper() != "NO" for r in cols)):
      raise DuckDBConsumerKeyAllocationError("The existing mapping has an incompatible physical column contract.")
    constraints = self._rows("""
      SELECT constraint_type, constraint_column_names, expression
      FROM duckdb_constraints()
      WHERE database_name = current_database()
        AND lower(schema_name) = lower(?) AND lower(table_name) = lower(?)
    """, (schema, table))
    key_constraints = {(kind, tuple(names or ())) for kind, names, _ in constraints}
    positive = any(
      kind == "CHECK" and
      re.sub(r'[\s()"]', "", str(expression).lower()) in {
        "consumer_key>0", "consumer_key>cast0asbigint", "consumer_key>cast0asinteger",
      }
      for kind, _, expression in constraints
    )
    if (("PRIMARY KEY", ("hash_key",)) not in key_constraints
        or ("UNIQUE", ("consumer_key",)) not in key_constraints or not positive):
      raise DuckDBConsumerKeyAllocationError("The existing mapping is missing the required native key or positive-value constraints.")

  def mapping_evidence(self, mapping, *, through_key=None):
    """Check all rows of the existing mapping (or an already allocated prefix)."""
    table = self._table(mapping["schema_name"], mapping["table_name"])
    where = "" if through_key is None else " WHERE consumer_key <= ?"
    params = () if through_key is None else (through_key,)
    total, unique_hashes, unique_ids, high, invalid = self._one(f"""
      SELECT count(*), count(DISTINCT hash_key), count(DISTINCT consumer_key),
        coalesce(max(consumer_key), 0),
        count(*) FILTER (WHERE hash_key IS NULL OR consumer_key IS NULL
          OR consumer_key <= 0 OR NOT regexp_full_match(hash_key, '{_HEX_PATTERN}'))
      FROM {table}{where}
    """, params)
    if total != unique_hashes or total != unique_ids or invalid:
      raise DuckDBConsumerKeyAllocationError("The existing mapping violates its one-to-one, non-null, SHA-256 or positive-key contract.")
    # Existing rows are assigned once; the prefix digest detects edits,
    # including swaps which a row-count/high-water check cannot detect.
    digest, = self._one(f"""
      WITH chunks AS (
        SELECT consumer_key - ((consumer_key - 1) % {_DIGEST_CHUNK}) AS bucket,
          sha256(string_agg(hash_key || ':' || CAST(consumer_key AS VARCHAR),
            ',' ORDER BY consumer_key)) AS digest
        FROM {table}{where}
        GROUP BY 1
      )
      SELECT sha256(coalesce(string_agg(digest, '' ORDER BY bucket), ''))
      FROM chunks
    """, params)
    return {"row_count": int(total), "max_consumer_key": str(high), "content_fingerprint": str(digest)}

  def _candidates_sql(self, mapping, *, table_exists):
    owner = mapping["owner"]
    source = self._table(mapping["owner_schema_name"], owner["dataset_name"])
    key = self.dialect.quote_ident(owner["column_name"])
    target = self._table(mapping["schema_name"], mapping["table_name"])
    # The owner has already been checked for non-null, well-formed, unique
    # identities. No source hash is transformed or truncated.
    where = (f" WHERE NOT EXISTS (SELECT 1 FROM {target} AS m WHERE m.hash_key = s.{key})"
             if table_exists else "")
    return f"SELECT s.{key} AS hash_key FROM {source} AS s{where}"

  def _hash_set_evidence(self, hash_sql, params=()):
    total, digest = self._one(f"""
      WITH candidates AS ({hash_sql}),
      ranked AS (
        SELECT hash_key, row_number() OVER (ORDER BY hash_key) AS ordinal
        FROM candidates
      ),
      chunks AS (
        SELECT ordinal - ((ordinal - 1) % {_DIGEST_CHUNK}) AS bucket,
          count(*) AS amount, sha256(string_agg(hash_key, '' ORDER BY ordinal)) AS digest
        FROM ranked GROUP BY 1
      )
      SELECT coalesce(sum(amount), 0),
        sha256(coalesce(string_agg(digest, '' ORDER BY bucket), ''))
      FROM chunks
    """, params)
    return {"new_hash_count": int(total), "new_hash_fingerprint": str(digest)}

  def preview_mapping(self, mapping, *, recorded, allow_initialize):
    exists = self.mapping_exists(mapping)
    if recorded is None and exists:
      raise DuckDBConsumerKeyAllocationError("An existing mapping has no matching allocation evidence. Do not initialize or adopt it automatically.")
    if recorded is not None and not exists:
      raise DuckDBConsumerKeyAllocationError("A previously allocated mapping is missing. Recover the original mapping; do not reallocate.")
    if recorded is None and not allow_initialize:
      raise DuckDBConsumerKeyAllocationError("The new mapping requires explicit first-initialization authorization.")
    if recorded is not None:
      self.validate_mapping_shape(mapping)
      previous = self.mapping_evidence(mapping)
      if previous != recorded["evidence"]:
        raise DuckDBConsumerKeyAllocationError("The mapping content differs from its last recorded allocation evidence. Recovery is required.")
    else:
      previous = {"row_count": 0, "max_consumer_key": "0", "content_fingerprint": self._one("SELECT sha256('')")[0]}
    source_count = self.validate_owner(mapping)
    new = self._hash_set_evidence(self._candidates_sql(mapping, table_exists=exists))
    if new["new_hash_count"] > MAX_CONSUMER_KEY - int(previous["max_consumer_key"]):
      raise DuckDBConsumerKeyAllocationError("Allocating the new hashes would overflow BIGINT Consumer Keys.")
    return {
      "mapping_key": mapping["mapping_key"],
      "logical_name": mapping["logical_name"],
      "owner": mapping["owner"]["dataset_name"],
      "action": "initialize" if not exists else "append" if new["new_hash_count"] else "unchanged",
      "source_row_count": source_count,
      "before": previous,
      **new,
    }

  def apply_mapping(self, mapping, operation, *, schema_creation_ddl):
    """Apply exactly one reviewed operation inside the caller-owned transaction."""
    previous = operation["before"]
    old_max = int(previous["max_consumer_key"])
    if operation["action"] == "initialize":
      if self.mapping_exists(mapping):
        raise DuckDBConsumerKeyAllocationError("A new mapping name became occupied during initialization.")
      self.conn.execute(schema_creation_ddl)
      self.conn.execute(mapping["table_creation_ddl"])
      self.validate_mapping_shape(mapping)
      if self.mapping_evidence(mapping) != previous:
        raise DuckDBConsumerKeyAllocationError("The newly initialized mapping is not empty.")
    if operation["action"] == "unchanged":
      return previous
    table = self._table(mapping["schema_name"], mapping["table_name"])
    source = self._candidates_sql(mapping, table_exists=True)
    if operation["new_hash_count"]:
      self.conn.execute(f"""
        INSERT INTO {table} (hash_key, consumer_key)
        SELECT hash_key, CAST(? + row_number() OVER (ORDER BY hash_key) AS BIGINT)
        FROM ({source}) AS new_hashes
      """, [old_max])
    self.validate_mapping_shape(mapping)
    after = self.mapping_evidence(mapping)
    if (after["row_count"] != previous["row_count"] + operation["new_hash_count"]
        or int(after["max_consumer_key"]) != old_max + operation["new_hash_count"]):
      raise DuckDBConsumerKeyAllocationError("The allocated row count or high-water value differs from the reviewed plan.")
    if old_max and self.mapping_evidence(mapping, through_key=old_max) != previous:
      raise DuckDBConsumerKeyAllocationError("A previously allocated mapping row changed during allocation.")
    appended = self._hash_set_evidence(f"SELECT hash_key FROM {table} WHERE consumer_key > ?", (old_max,))
    if appended != {key: operation[key] for key in ("new_hash_count", "new_hash_fingerprint")}:
      raise DuckDBConsumerKeyAllocationError("The appended hashes differ from the reviewed allocation set.")
    remaining = self._hash_set_evidence(self._candidates_sql(mapping, table_exists=True))
    if remaining["new_hash_count"]:
      raise DuckDBConsumerKeyAllocationError("The mapping does not cover the current Bizcore identity.")
    return after
