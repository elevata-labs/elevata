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

from dataclasses import dataclass


@dataclass(frozen=True)
class NativeBatchInsert:
  """Ordered RAW target contract; SQL is the dialect-rendered parameter fallback.

  A batch is an already prepared, bounded sequence of Python row tuples.
  Engines must not retry a write through another path after DML has started.
  """

  schema_name: str
  table_name: str
  column_names: tuple[str, ...]
  column_types: tuple[str | None, ...]
  parameterized_sql: str

  def __post_init__(self):
    if not self.column_names or len(self.column_names) != len(self.column_types):
      raise ValueError("Invalid native batch column contract.")


def insert_raw_batch(engine, batch: NativeBatchInsert, rows):
  """Dispatch a prepared batch, retaining compatibility with legacy engines."""
  if not rows:
    return 0
  # Some existing engines and adapters implement only execute_many. Do not
  # infer support from dynamic instance attributes (e.g. mock/proxy engines).
  if callable(getattr(type(engine), "insert_batch", None)):
    return engine.insert_batch(batch, rows)
  return engine.execute_many(batch.parameterized_sql, rows)


def insert_raw_batches(engine, batch: NativeBatchInsert, chunks):
  """Yield confirmed row counts for a relational load's prepared chunks.

  A dataset-aware engine may group chunks into larger native writes. All other
  engines retain exactly the existing per-chunk dispatch. The caller accounts
  for each successful write before consuming the next one.
  """
  if callable(getattr(type(engine), "insert_batches", None)):
    yield from engine.insert_batches(batch, chunks)
    return
  for rows in chunks:
    if rows:
      insert_raw_batch(engine, batch, rows)
      yield len(rows)
