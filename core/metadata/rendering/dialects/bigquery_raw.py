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

import logging
import sys
import time
from datetime import date, datetime, time as dt_time, timezone
from decimal import Decimal
from itertools import chain
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

logger = logging.getLogger(__name__)

# A dataset-sized decision, not an extraction-page-sized load job.
# Conservative default: exploratory end-to-end loads around 30,000 rows
# did not show a consistent Parquet advantage.
PARQUET_MIN_ROWS = 50_000
LOOKAHEAD_BYTES = 32 * 1024 * 1024

# Rotate only large files. The byte limit is a soft rotation target measured
# after a row group; one extraction chunk and the footer may exceed it.
PARQUET_FILE_BYTES = 512 * 1024 * 1024
PARQUET_FILE_ROWS = 1_000_000

_ALIASES = {
  "INT64": "INTEGER", "FLOAT64": "FLOAT", "BOOL": "BOOLEAN",
  "DECIMAL": "NUMERIC", "BIGDECIMAL": "BIGNUMERIC",
}
_CANONICAL_PHYSICAL = {
  "INTEGER": {"INTEGER"}, "BIGINT": {"INTEGER"},
  "DECIMAL": {"NUMERIC", "BIGNUMERIC"}, "FLOAT": {"FLOAT"},
  "BOOLEAN": {"BOOLEAN"}, "STRING": {"STRING"}, "UUID": {"STRING"},
  "JSON": {"STRING"}, "DATE": {"DATE"}, "TIME": {"TIME"},
  "TIMESTAMP": {"TIMESTAMP"}, "BINARY": {"BYTES"},
}


def _chunk_memory(rows):
  """Approximate the Python scalar buffer footprint; no JSON serialization.

  The lookahead is bounded by both row count and this estimate, plus one
  extraction chunk. This is not a process-wide memory limit.
  """
  size = sys.getsizeof(rows)
  for row in rows:
    size += sys.getsizeof(row)
    for value in row:
      size += sys.getsizeof(value)
      if isinstance(value, memoryview):
        size += value.nbytes
  return size


def _physical_type(field):
  kind = field.field_type.upper()
  return _ALIASES.get(kind, kind)


def _arrow_schema(pa, batch, physical_fields):
  """Get the ordered Arrow schema from the just-provisioned physical contract.

  Return None for a schema outside the qualified flat scalar Parquet path.
  Missing, duplicate or unexpected target columns are contract errors, not
  a reason to perform an unverified bulk write.
  """
  by_name = {field.name: field for field in physical_fields}
  names = batch.column_names
  if (
    len(by_name) != len(physical_fields) or len(set(names)) != len(names)
    or set(names) != set(by_name)
  ):
    raise ValueError("BigQuery RAW Parquet target columns do not match the batch contract.")

  fields = [by_name[name] for name in names]
  arrow_fields = []
  for field, canonical in zip(fields, batch.column_types, strict=True):
    kind = _physical_type(field)
    mode = (field.mode or "NULLABLE").upper()
    if mode not in {"REQUIRED", "NULLABLE"} or field.fields:
      return None
    if kind not in _CANONICAL_PHYSICAL.get((canonical or "").upper(), set()):
      return None
    if kind in {"NUMERIC", "BIGNUMERIC"}:
      precision, scale = field.precision, field.scale
      if precision is None:
        if kind == "BIGNUMERIC":
          # Unparameterized BIGNUMERIC extends beyond Arrow's 76-digit
          # decimal256 range. Retain the established streaming path.
          return None
        precision, scale = 38, 9
      elif scale is None:
        scale = 0
      if not 1 <= precision <= (38 if kind == "NUMERIC" else 76) or not 0 <= scale <= precision:
        return None
      arrow_type = (pa.decimal128 if kind == "NUMERIC" else pa.decimal256)(precision, scale)
    else:
      arrow_type = {
        "INTEGER": pa.int64, "FLOAT": pa.float64, "BOOLEAN": pa.bool_,
        "STRING": pa.string, "DATE": pa.date32, "BYTES": pa.binary,
        "TIME": lambda: pa.time64("us"),
        "TIMESTAMP": lambda: pa.timestamp("us", tz="UTC"),
      }[kind]()
    arrow_fields.append(pa.field(field.name, arrow_type, nullable=(mode != "REQUIRED")))
  return pa.schema(arrow_fields), fields


def _normalize_value(value, kind, canonical):
  """Only explicit, lossless conversions for physical BigQuery scalars."""
  if value is None:
    return None
  if kind == "STRING":
    if isinstance(value, str):
      return value
    if (canonical or "").upper() == "UUID" and isinstance(value, UUID):
      return str(value)
  elif kind == "BYTES" and isinstance(value, (bytes, bytearray, memoryview)):
    return bytes(value)
  elif kind == "INTEGER" and isinstance(value, int) and not isinstance(value, bool):
    return value
  elif kind in {"NUMERIC", "BIGNUMERIC"}:
    if isinstance(value, Decimal):
      return value
    if type(value) is int or isinstance(value, str):
      return Decimal(value)
  elif kind == "FLOAT" and isinstance(value, (int, float)) and not isinstance(value, bool):
    return value
  elif kind == "BOOLEAN" and isinstance(value, bool):
    return value
  elif kind == "DATE" and isinstance(value, date) and not isinstance(value, datetime):
    return value
  elif kind == "TIME" and isinstance(value, dt_time) and value.utcoffset() is None:
    return value
  elif kind == "TIMESTAMP" and isinstance(value, datetime):
    # Same interpretation of naive timestamps as insert_rows_json.
    if value.tzinfo is None or value.utcoffset() is None:
      value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)
  raise ValueError(f"Unqualified Python scalar for BigQuery Parquet {kind}: {type(value).__name__}.")


def _arrow_table(pa, batch, rows, schema, fields):
  if any(len(row) != len(batch.column_names) for row in rows):
    raise ValueError("Row width does not match the BigQuery RAW batch contract.")
  arrays = []
  for field, arrow_field, canonical, values in zip(
    fields, schema, batch.column_types, zip(*rows, strict=True), strict=True,
  ):
    try:
      kind = _physical_type(field)
      array = pa.array(
        [_normalize_value(value, kind, canonical) for value in values],
        type=arrow_field.type, safe=True,
      )
      if not arrow_field.nullable and array.null_count:
        raise ValueError("Required BigQuery column contains NULL.")
    except (ValueError, TypeError, ArithmeticError, pa.ArrowException) as exc:
      raise ValueError(f"Cannot encode BigQuery RAW Parquet column {field.name!r} without loss.") from exc
    arrays.append(array)
  return pa.Table.from_arrays(arrays, schema=schema)


def _stream(engine, batch, chunks):
  logger.info("BigQuery RAW %s.%s: streaming insert", batch.schema_name, batch.table_name)
  for rows in chunks:
    if rows:
      engine.execute_many(batch.parameterized_sql, rows)
      yield len(rows)


def _get_table(engine, table_id, not_found):
  # A read-only visibility retry is safe after the CREATE TABLE query job.
  for attempt in range(5):
    try:
      return engine.client.get_table(table_id)
    except not_found:
      if attempt == 4:
        raise
      time.sleep(0.5 * (2 ** attempt))


def _load_parquet_file(engine, bigquery, table_id, path, fields, row_count):
  """Submit once with a unique job ID; no alternate write on any failure."""
  config = bigquery.LoadJobConfig(
    source_format=bigquery.SourceFormat.PARQUET,
    schema=fields,
    create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
    write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
  )
  # Explicit schema already conveys decimal target types. Do NOT also set
  # decimal_target_types; BigQuery rejects that combination.
  job_id = f"elevata_raw_parquet_{uuid4().hex}"
  size = path.stat().st_size
  with path.open("rb") as file:
    job = engine.client.load_table_from_file(
      file, table_id, size=size, job_config=config, job_id=job_id,
      location=engine.location,
    )
    job.result()
  if job.errors or job.error_result:
    raise RuntimeError(f"BigQuery RAW Parquet job {job_id} reported errors: {job.errors}")
  if job.output_rows is None or int(job.output_rows) != row_count:
    raise RuntimeError(f"BigQuery RAW Parquet job {job_id} did not confirm {row_count} rows.")
  logger.info("BigQuery RAW %s: committed %s rows (%s bytes, job %s)",
              table_id, row_count, size, job_id)
  return row_count


def _parquet(engine, bigquery, pa, pq, batch, chunks, table_id, schema, fields):
  logger.info("BigQuery RAW %s: Parquet load jobs", table_id)
  # No entire-dataset DataFrame or Arrow table. Write each extraction chunk as
  # a row group, and retain only one temporary Parquet file at a time.
  with TemporaryDirectory(prefix="elevata-bq-raw-") as directory:
    path = Path(directory) / "landing.parquet"
    chunks = iter(chunks)
    exhausted = False
    while not exhausted:
      row_count = 0
      with pq.ParquetWriter(str(path), schema, compression="snappy") as writer:
        for rows in chunks:
          if not rows:
            continue
          table = _arrow_table(pa, batch, rows, schema, fields)
          writer.write_table(table)
          row_count += len(rows)
          del table
          if row_count >= PARQUET_FILE_ROWS or path.stat().st_size >= PARQUET_FILE_BYTES:
            break
        else:
          exhausted = True
      if row_count:
        confirmed = _load_parquet_file(engine, bigquery, table_id, path, fields, row_count)
        path.unlink()
        yield confirmed


def insert_relational_batches(engine, batch, chunks):
  """Choose one transport before the first write, for this relational load.

  Buffer a bounded prefix of the already prepared extraction chunks. Small
  loads retain streaming; larger qualified loads use grouped Parquet jobs.
  No COUNT query, re-extraction, or change to the RAW replacement semantics.
  """
  iterator = iter(chunks)
  prefix = []
  count = memory = 0
  use_parquet = False
  for rows in iterator:
    if not rows:
      continue
    prefix.append(rows)
    count += len(rows)
    memory += _chunk_memory(rows)
    if count >= PARQUET_MIN_ROWS or memory >= LOOKAHEAD_BYTES:
      use_parquet = True
      break
  if not prefix:
    return
  chunks = chain(prefix, iterator)
  del prefix
  if not use_parquet:
    yield from _stream(engine, batch, chunks)
    return

  try:
    import pyarrow as pa
    import pyarrow.parquet as pq
  except ImportError:
    logger.info("BigQuery RAW Parquet unavailable; retaining streaming before first write.")
    yield from _stream(engine, batch, chunks)
    return

  from google.cloud import bigquery
  from google.api_core.exceptions import NotFound

  table_id = engine._qualify_table_id(f"{batch.schema_name}.{batch.table_name}")
  target = _get_table(engine, table_id, NotFound)
  contract = _arrow_schema(pa, batch, target.schema)
  if contract is None:
    logger.info("BigQuery RAW %s: schema not qualified for Parquet; retaining streaming.", table_id)
    yield from _stream(engine, batch, chunks)
    return
  schema, fields = contract
  # From this point, conversion, upload, polling and validation failures
  # propagate. Never switch to streaming after the native path is selected.
  yield from _parquet(engine, bigquery, pa, pq, batch, chunks, table_id, schema, fields)
