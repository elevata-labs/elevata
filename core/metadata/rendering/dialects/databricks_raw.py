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

import json
import logging
import math
import re
import sys
from datetime import date, datetime, time, timezone
from decimal import Decimal, localcontext
from itertools import chain
from pathlib import Path
from uuid import UUID, uuid4

logger = logging.getLogger(__name__)

# A dataset-sized decision, independent of the extraction page size.
# 5k Parquet was promising, but provisioning and confirmation add overhead.
PARQUET_MIN_ROWS = 10_000
LOOKAHEAD_BYTES = 32 * 1024 * 1024
FILE_ROWS = 1_000_000
FILE_BYTES = 512 * 1024 * 1024
JSON_BYTES = 256 * 1024
MAX_SINGLE_JSON_BYTES = 512 * 1024
JSON_ROWS = 5_000

_ALIASES = {"INTEGER": "INT", "LONG": "BIGINT", "BOOL": "BOOLEAN"}
_TYPES = {"STRING", "INT", "BIGINT", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP", "BINARY"}
_CANONICAL = {
  "STRING": {"STRING"}, "UUID": {"STRING"}, "JSON": {"STRING"}, "TIME": {"STRING"},
  "INTEGER": {"INT"}, "BIGINT": {"BIGINT"}, "DECIMAL": {"DECIMAL"}, "FLOAT": {"DOUBLE"},
  "BOOLEAN": {"BOOLEAN"}, "DATE": {"DATE"}, "TIMESTAMP": {"TIMESTAMP"}, "BINARY": {"BINARY"},
}


def _quote(name):
  return "`" + name.replace("`", "``") + "`"


def _literal_path(path):
  if "'" in path or "\\" in path or any(ord(c) < 32 for c in path):
    raise ValueError("Unsafe Databricks staging path.")
  return "'" + path + "'"


def _type(raw):
  typ = str(raw).upper().replace(" ", "")
  typ = _ALIASES.get(typ, typ)
  if typ in _TYPES:
    return typ
  m = re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", typ)
  if m and 1 <= int(m[1]) <= 38 and 0 <= int(m[2]) <= int(m[1]):
    return f"DECIMAL({int(m[1])},{int(m[2])})"
  return None


def _contract(engine, batch, table):
  """Inspect the actual just-created target, including exact decimal scale."""
  fields = {}
  for row in engine.fetch_all(f"DESCRIBE TABLE {table}"):
    name = str(row[0] or "")
    if not name.strip() or name.startswith("#"):
      break
    key = name.casefold()
    if key in fields:
      raise ValueError("Duplicate Databricks target column.")
    fields[key] = (name, _type(row[1]))
  keys = [name.casefold() for name in batch.column_names]
  if len(set(keys)) != len(keys) or any(key not in fields for key in keys):
    raise ValueError("Databricks RAW target columns do not match the batch contract.")
  selected = [fields[key] for key in keys]
  # The optimized paths deliberately support only the canonical flat scalar
  # contract. Unknown physical types retain native (not inline) DB-API binding.
  if any(typ is None or typ.split("(")[0] not in _CANONICAL.get(str(canonical).upper(), set())
         for (_, typ), canonical in zip(selected, batch.column_types, strict=True)):
    return None, False
  return selected, len(keys) == len(fields)


def _decimal(value, typ):
  if isinstance(value, bool):
    raise ValueError("Boolean is not a DECIMAL value.")
  number = value if isinstance(value, Decimal) else Decimal(str(value))
  p, s = map(int, re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", typ).groups())
  if not number.is_finite() or (number and number.adjusted() >= p - s):
    raise ValueError("DECIMAL exceeds the target precision.")
  with localcontext() as ctx:
    ctx.prec = p
    scaled = number.quantize(Decimal(1).scaleb(-s))
  if scaled != number:
    raise ValueError("DECIMAL would lose precision in the target.")
  return scaled


def _normalize(value, typ, canonical):
  """Convert only to the declared physical scalar; no implicit lossy casts."""
  if value is None:
    return None
  if typ == "STRING":
    if isinstance(value, str):
      return value
    if isinstance(value, (dict, list, tuple)) and canonical == "JSON":
      return json.dumps(value, ensure_ascii=False, default=str)
    if isinstance(value, bool):
      return "true" if value else "false"
    if isinstance(value, (UUID, int, float, Decimal)):
      return str(value)
    if isinstance(value, (date, datetime, time)):
      return value.isoformat()
  elif typ == "BINARY":
    if isinstance(value, (bytes, bytearray, memoryview)):
      return bytes(value)
  elif typ in {"INT", "BIGINT"}:
    if isinstance(value, bool):
      raise ValueError("Boolean is not an integer value.")
    bits = 32 if typ == "INT" else 64
    if type(value) is int:
      if -(2**(bits-1)) <= value < 2**(bits-1):
        return value
      raise ValueError("Integer exceeds the target range.")
    number = Decimal(str(value))
    if not number.is_finite() or number != number.to_integral_value() or not -(2**(bits-1)) <= number < 2**(bits-1):
      raise ValueError("Integer exceeds or would lose precision in the target.")
    return int(number)
  elif typ.startswith("DECIMAL("):
    return _decimal(value, typ)
  elif typ == "DOUBLE" and not isinstance(value, bool):
    return float(value)
  elif typ == "BOOLEAN":
    if isinstance(value, bool):
      return value
    if isinstance(value, (str, int)) and str(value).strip().lower() in {"true", "false", "1", "0"}:
      return str(value).strip().lower() in {"true", "1"}
  elif typ == "DATE":
    if isinstance(value, date) and not isinstance(value, datetime):
      return value
    if isinstance(value, str):
      return date.fromisoformat(value)
  elif typ == "TIMESTAMP":
    if isinstance(value, str):
      value = datetime.fromisoformat(value)
    if isinstance(value, datetime):
      if getattr(value, "nanosecond", 0):
        raise ValueError("Timestamp would lose sub-microsecond precision.")
      if value.tzinfo is None or value.utcoffset() is None:
        value = value.replace(tzinfo=timezone.utc)
      return value.astimezone(timezone.utc)
  raise ValueError(f"Unqualified Databricks RAW {typ} value of type {type(value).__name__}.")


def _row(batch, fields, row):
  if len(row) != len(fields):
    raise ValueError("Databricks RAW row width mismatch.")
  return tuple(_normalize(value, typ, str(canonical).upper())
               for value, (_, typ), canonical in zip(row, fields, batch.column_types, strict=True))


def _text(value, typ):
  if value is None:
    return None
  if typ == "BINARY":
    return value.hex()
  if typ == "TIMESTAMP":
    return value.isoformat(timespec="microseconds")
  if typ == "DATE":
    return value.isoformat()
  if typ == "BOOLEAN":
    return "true" if value else "false"
  if typ.startswith("DECIMAL("):
    return format(value, "f")
  if typ == "DOUBLE":
    if math.isnan(value):
      return "NaN"
    if math.isinf(value):
      return "Infinity" if value > 0 else "-Infinity"
    return repr(value)
  return str(value)


def _json_payloads(batch, fields, chunks):
  prefix, suffix = '{"rows":[', ']}'
  overhead = len(prefix) + len(suffix)
  parts, used = [], overhead
  for rows in chunks:
    for row in rows:
      normalized = _row(batch, fields, row)
      # Synthetic field names avoid embedding target identifiers in a schema
      # string literal (including quotes and unusual Unicode column names).
      part = json.dumps({f"c{i}": _text(v, typ)
                         for i, (v, (_, typ)) in enumerate(zip(normalized, fields, strict=True))},
                        ensure_ascii=False, separators=(",", ":"), allow_nan=False)
      size = len(part.encode("utf-8"))
      if size + overhead > MAX_SINGLE_JSON_BYTES:
        raise ValueError("Databricks RAW row exceeds the safe native JSON parameter limit; use a staging-enabled relational load.")
      if parts and (used + size + 1 > JSON_BYTES or len(parts) >= JSON_ROWS):
        yield prefix + ",".join(parts) + suffix, len(parts)
        parts, used = [], overhead
      used += size + bool(parts)
      parts.append(part)
  if parts:
    yield prefix + ",".join(parts) + suffix, len(parts)


def _json_write(engine, batch, fields, table, chunks):
  columns = ", ".join(_quote(name) for name, _ in fields)
  schema = "STRUCT<rows:ARRAY<STRUCT<" + ",".join(f"c{i}:STRING" for i in range(len(fields))) + ">>>"
  values = ", ".join(
    f"unhex(r.c{i})" if typ == "BINARY" else f"CAST(r.c{i} AS {typ})"
    for i, (_, typ) in enumerate(fields)
  )
  sql = (f"INSERT INTO {table} ({columns}) SELECT {values} FROM "
         f"(SELECT explode(from_json(?, '{schema}', map('mode','FAILFAST')).rows) AS r) AS src")
  logger.info("Databricks RAW %s: native JSON batches", table)
  for payload, count in _json_payloads(batch, fields, chunks):
    engine.execute_bound(sql, [payload])
    yield count


def _arrow_type(pa, typ):
  if typ.startswith("DECIMAL("):
    p, s = map(int, re.fullmatch(r"DECIMAL\((\d+),(\d+)\)", typ).groups())
    return pa.decimal128(p, s)
  if typ == "TIMESTAMP":
    return pa.timestamp("us", tz="UTC")
  return {"STRING": pa.string, "INT": pa.int32, "BIGINT": pa.int64,
          "DOUBLE": pa.float64, "BOOLEAN": pa.bool_, "DATE": pa.date32,
          "BINARY": pa.binary}[typ]()


def _arrow_table(pa, batch, fields, schema, rows):
  normalized = [_row(batch, fields, row) for row in rows]
  arrays = [pa.array(values, type=field.type, safe=True)
            for field, values in zip(schema, zip(*normalized, strict=True), strict=True)]
  return pa.Table.from_arrays(arrays, schema=schema)


def _unsupported_volume(exc):
  # Fallback only for a clear, pre-write capability/permission rejection.
  # Connection timeouts and ambiguous DDL outcomes are not capability probes.
  message = str(exc).upper()
  return any(key in message for key in (
    "PERMISSION_DENIED", "INSUFFICIENT_PRIVILEGES", "INSUFFICIENT_PERMISSIONS",
    "UNSUPPORTED_FEATURE", "UC_NOT_ENABLED", "UNITY_CATALOG_NOT_ENABLED",
    "DOES NOT HAVE CREATE VOLUME", "NOT AUTHORIZED TO CREATE VOLUME",
  )) or ("NOT SUPPORTED" in message and ("VOLUME" in message or "UNITY CATALOG" in message))


def _parquet_write(engine, batch, fields, table, chunks, volume, root, pa, pq):
  logger.info("Databricks RAW %s: Parquet COPY INTO via %s", table, volume)
  schema = pa.schema([pa.field(name, _arrow_type(pa, typ), nullable=True) for name, typ in fields])
  # This is the relational RAW path, whose landing table was just emptied.
  # Count confirmation also works if a caller supplied an append target.
  total = int(engine.execute_scalar(f"SELECT COUNT(*) FROM {table}"))
  chunks = iter(chunks)
  exhausted = False
  while not exhausted:
    engine._ensure_cursor()
    filename = f"batch_{uuid4().hex}.parquet"
    path = Path(engine._staging_dir.name).resolve() / filename
    count = 0
    try:
      with pq.ParquetWriter(str(path), schema, compression="snappy",
                            use_deprecated_int96_timestamps=False,
                            coerce_timestamps="us", allow_truncated_timestamps=False) as writer:
        for rows in chunks:
          if not rows:
            continue
          arrow = _arrow_table(pa, batch, fields, schema, rows)
          writer.write_table(arrow)
          count += len(rows)
          del arrow
          if count >= FILE_ROWS or path.stat().st_size >= FILE_BYTES:
            break
        else:
          exhausted = True
      if count:
        engine.execute(f"PUT {_literal_path(path.as_posix())} INTO {_literal_path(root + '/' + filename)}")
        engine.execute(
          f"COPY INTO {table} FROM {_literal_path(root)} FILEFORMAT = PARQUET "
          f"FILES = ({_literal_path(filename)}) FORMAT_OPTIONS ('mergeSchema' = 'false') "
          "COPY_OPTIONS ('mergeSchema' = 'false', 'force' = 'false')"
        )
        # COPY result columns vary by backend; confirm the newly inserted
        # cardinality without assuming cursor.rowcount is meaningful.
        actual = engine.execute_scalar(f"SELECT COUNT(*) FROM {table}")
        if actual is None or int(actual) != total + count:
          raise RuntimeError(f"Databricks RAW COPY did not confirm {count} new rows in {table}.")
        total += count
        logger.info("Databricks RAW %s: confirmed %s rows (%s bytes)", table, count, path.stat().st_size)
        # Delete only this run's immutable staged file after confirmation.
        # The enclosing volume cleanup remains a second cleanup opportunity.
        try:
          engine.execute(f"REMOVE {_literal_path(root + '/' + filename)}")
        except Exception:
          logger.warning("Databricks RAW could not remove staged file in %s; volume cleanup will follow.", volume)
        yield count
    finally:
      path.unlink(missing_ok=True)


def _memory(rows):
  return sys.getsizeof(rows) + sum(sys.getsizeof(row) + sum(
    sys.getsizeof(value) + (value.nbytes if isinstance(value, memoryview) else 0)
    for value in row) for row in rows)


def insert_raw_batches(engine, batch, chunks, *, allow_parquet):
  """Select one native transport before target DML; never replay failed writes."""
  from .databricks import DatabricksDialect

  dialect = DatabricksDialect()
  schema = dialect._normalize_uc_object_name(batch.schema_name)
  table_name = dialect._normalize_uc_object_name(batch.table_name)
  catalog = engine.catalog
  table = ".".join(_quote(name) for name in ([catalog] if catalog else []) + [schema, table_name])
  remaining = (rows for rows in chunks if rows)
  first = next(remaining, None)
  if first is None:
    return
  remaining = chain([first], remaining)

  # Strict casts and UTC timestamp semantics, once per prepared load.
  engine.execute("SET TIME ZONE 'UTC'")
  engine.execute("SET ANSI_MODE = true")
  fields, complete = _contract(engine, batch, table)
  if fields is None:
    logger.info("Databricks RAW %s: native DB-API binding for unqualified physical contract", table)
    for rows in remaining:
      engine.execute_many(batch.parameterized_sql, rows)
      yield len(rows)
    return

  # Only an explicitly configured Unity Catalog can receive a staging volume.
  can_stage = (allow_parquet and complete and catalog
               and catalog.lower() not in {"hive_metastore", "system", "samples"}
               and all(re.fullmatch(r"[A-Za-z0-9_-]+", n) for n in (catalog, schema)))
  if not can_stage:
    yield from _json_write(engine, batch, fields, table, remaining)
    return

  buffered, count, size = [], 0, 0
  large_row = False
  for rows in remaining:
    buffered.append(rows)
    count += len(rows)
    size += _memory(rows)
    # Large scalar payloads can exceed the native request limit even for a
    # small dataset. The memory estimate intentionally errs conservatively.
    large_row = large_row or any(sum(sys.getsizeof(v) for v in row) >= JSON_BYTES // 2 for row in rows)
    if count >= PARQUET_MIN_ROWS or size >= LOOKAHEAD_BYTES or large_row:
      break
  all_chunks = chain(buffered, remaining)
  if count < PARQUET_MIN_ROWS and size < LOOKAHEAD_BYTES and not large_row:
    yield from _json_write(engine, batch, fields, table, all_chunks)
    return
  try:
    import pyarrow as pa
    import pyarrow.parquet as pq
  except ImportError:
    yield from _json_write(engine, batch, fields, table, all_chunks)
    return

  volume_name = "elevata_raw_" + uuid4().hex
  volume = ".".join(map(_quote, (catalog, schema, volume_name)))
  root = f"/Volumes/{catalog}/{schema}/{volume_name}"
  try:
    engine.execute(f"CREATE VOLUME {volume}")
  except Exception as exc:
    if not _unsupported_volume(exc):
      raise
    logger.info("Databricks RAW %s: staging unavailable before write; using native JSON.", table)
    # The failed CREATE may have closed the session. Restore strict semantics.
    engine.execute("SET TIME ZONE 'UTC'")
    engine.execute("SET ANSI_MODE = true")
    yield from _json_write(engine, batch, fields, table, all_chunks)
    return

  try:
    yield from _parquet_write(engine, batch, fields, table, all_chunks, volume, root, pa, pq)
  finally:
    # Never drop a pre-existing volume: no IF NOT EXISTS on CREATE, and this
    # block is reached only on confirmed creation of our unique volume.
    try:
      engine.execute(f"DROP VOLUME {volume}")
    except Exception:
      logger.warning("Databricks RAW staging cleanup failed; review only volume %s.", volume)
