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

from dataclasses import asdict, dataclass
import hashlib
from decimal import Decimal
from numbers import Integral
import json
import os
import re
from typing import Literal
from urllib.parse import urlparse

from metadata.ingestion.extraction import (
  _RELATIONAL_SOURCES, SourceExtractionMode, require_native_relational_full_extraction,
  validate_source_extraction_mode,
)
from metadata.intent.ingestion import resolve_ingest_mode


RawAcquisitionKind = Literal["RELATIONAL", "CSV"]
_CSV_PATH = re.compile(r"\$\.([a-zA-Z0-9_]+)\Z")


def _hash(payload):
  canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False,
                         separators=(",", ":"), allow_nan=False)
  return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class RawSourceCoverageContract:
  """Proposed complete read of a configured source extent, not proof of data."""

  dataset_key: str
  target_dataset_id: int
  source_dataset_id: int
  acquisition_kind: RawAcquisitionKind
  extraction_mode: SourceExtractionMode
  schema_name: str
  table_name: str
  metadata_fingerprint: str

  @property
  def fingerprint(self):
    return _hash(asdict(self))

  def to_dict(self):
    return {**asdict(self), "contract_fingerprint": self.fingerprint}


def _column_payload(col, name_field):
  return {
    key: getattr(col, key, None) for key in (
      "pk", name_field, "ordinal_position", "datatype", "max_length",
      "decimal_precision", "decimal_scale", "nullable", "active", "integrate",
      "primary_key_column", "json_path", "system_role",
    )
  }


def _source_columns(source_dataset):
  # Match the configured read order, including available filter-only columns.
  return tuple(source_dataset.source_columns.all().order_by("ordinal_position"))


def required_csv_source_keys(source_dataset):
  keys = []
  for col in _source_columns(source_dataset):
    if not col.integrate:
      continue
    match = _CSV_PATH.fullmatch(str(getattr(col, "json_path", "") or ""))
    if not match:
      raise ValueError("Complete CSV coverage requires flat JSON paths for all integrated columns.")
    keys.append(match.group(1))
  if not keys:
    raise ValueError("Complete source coverage requires integrated columns.")
  return tuple(sorted(set(keys)))


def build_raw_source_coverage_contract(*, source_dataset, target_dataset,
                                       extraction_mode: SourceExtractionMode):
  """Qualify an existing ingestion adapter without reading or mutating data.

  A complete extent is relative to the configured source object and its
  static predicate. It does not assert that the source retains all business
  history. Only the returned fingerprint, not source config or credentials,
  needs to be stored in a rebuild artifact.
  """
  mode = validate_source_extraction_mode(extraction_mode)
  system = source_dataset.source_system
  if not getattr(system, "active", True):
    raise ValueError("Complete source coverage requires an active source system.")
  if type(getattr(source_dataset, "incremental", None)) is not bool:
    raise ValueError("Complete source coverage requires a known source increment mode.")
  if mode == "configured" and source_dataset.incremental:
    raise ValueError("Configured incremental reads cannot establish complete source coverage.")

  source_type = str(system.type or "").strip().lower()
  config = getattr(source_dataset, "ingestion_config", None) or {}
  if not isinstance(config, dict):
    raise ValueError("Complete source coverage requires a JSON ingestion configuration.")
  resolved_file = None
  resolved_file_path = None
  if source_type in _RELATIONAL_SOURCES:
    require_native_relational_full_extraction(source_dataset=source_dataset, target_dataset=target_dataset)
    kind = "RELATIONAL"
  elif source_type == "csv" and mode == "configured":
    kind = "CSV"
    # This separate file-reader fix is required for CSV qualification. A
    # successful read in a legacy reader may be capped without an error.
    try:
      from metadata.ingestion.file_read_limits import read_bounded_file_bytes
    except ImportError as exc:
      raise ValueError("CSV rebuild requires the non-truncating file reader.") from exc
    if not callable(read_bounded_file_bytes):
      raise ValueError("CSV rebuild requires the non-truncating file reader.")
    if not getattr(source_dataset, "active", False) or resolve_ingest_mode(source_dataset) != "native":
      raise ValueError("Complete CSV coverage requires an active native-ingestion SourceDataset.")
    schema = getattr(target_dataset, "target_schema", None)
    if (getattr(schema, "short_name", None) != "raw" or not getattr(target_dataset, "active", False)
        or getattr(target_dataset, "effective_materialization_type", None) != "table"):
      raise ValueError("Complete CSV coverage requires an active managed RAW table.")
    if type(source_dataset.pk) is not int or source_dataset.pk <= 0 or tuple(
      target_dataset.input_links.values_list("source_dataset_id", "upstream_target_dataset_id", "active")
    ) != ((source_dataset.pk, None, True),):
      raise ValueError("Complete CSV coverage requires exactly one active RAW input matching the source.")
    if getattr(source_dataset, "portable_static_filter", None) or getattr(source_dataset, "portable_increment_filter", None):
      raise ValueError("Complete CSV coverage cannot silently ignore configured source predicates.")
    if config.get("max_rows") is not None or config.get("max_bytes") is not None:
      raise ValueError("Complete CSV coverage does not allow explicit read limits.")
    uri = config.get("uri")
    if not isinstance(uri, str) or not uri.strip():
      raise ValueError("Complete CSV coverage requires a configured file URI.")
    resolved_file = os.path.expandvars(uri)
    parsed = urlparse(resolved_file)
    windows_drive = bool(re.match(r"^[A-Za-z]:[\\/]", resolved_file))
    # Match the existing native CSV adapter: a complete file read may use
    # either local storage or an HTTP(S) download. Qualification does not
    # fetch the URI or certify the remote object's contents. The existing
    # bounded reader and fresh RAW landing verification still run at execution.
    if parsed.scheme in {"http", "https"}:
      if not parsed.netloc:
        raise ValueError("CSV download URI must contain a host.")
      file_path = parsed.path
    elif parsed.scheme in {"", "file"} or windows_drive:
      local = resolved_file[len("file://"):] if resolved_file.startswith("file://") else resolved_file
      if len(local) >= 4 and local[0] == "/" and local[2:4] == ":/":
        local = local[1:]
      resolved_file_path = os.path.abspath(local)
      file_path = local
    else:
      raise ValueError("CSV rebuild requires a local file or HTTP(S) download supported by native ingestion.")
    if os.path.splitext(file_path)[1].lower() in {".xlsx", ".xlsm", ".json", ".jsonl", ".ndjson"}:
      raise ValueError("Complete CSV coverage requires the file path to use the configured CSV adapter.")
    required_csv_source_keys(source_dataset)
  else:
    raise ValueError("No complete native source-read contract for this source adapter and mode.")

  target_id, schema = getattr(target_dataset, "pk", None), target_dataset.target_schema
  schema_name, table_name = schema.schema_name, target_dataset.target_dataset_name
  if type(target_id) is not int or target_id <= 0 or not schema_name or not table_name:
    raise ValueError("Complete source coverage requires a declared physical RAW target.")
  source_columns = _source_columns(source_dataset)
  integrated = tuple(col for col in source_columns if col.integrate)
  if not integrated:
    raise ValueError("Complete source coverage requires integrated columns.")
  target_columns = tuple(target_dataset.target_columns.all().order_by("ordinal_position"))
  active = tuple(col for col in target_columns if col.active)
  by_name = {col.target_column_name: col for col in active}
  if (
    len(by_name) != len(active) or "load_run_id" not in by_name
    or getattr(by_name["load_run_id"], "datatype", None) != "STRING"
  ):
    raise ValueError("Complete RAW coverage requires the active load_run_id provenance column.")
  tech = {"payload", "load_run_id", "loaded_at"}
  business = tuple(col for col in active if col.target_column_name not in tech
                   and (getattr(col, "system_role", None) or "") not in tech)
  if len(business) != len(integrated):
    raise ValueError("Complete RAW coverage requires a matching input/output column contract.")
  if kind == "CSV" and (
    "payload" not in by_name or len(active) != len(target_columns)
    or {col.target_column_name for col in business} != {col.source_column_name for col in integrated}
  ):
    raise ValueError("Complete CSV coverage requires matching active RAW columns and payload mapping.")
  metadata = {
    "source": {
      "id": source_dataset.pk, "system_id": getattr(system, "pk", None),
      "system_short": system.short_name, "system_type": source_type,
      "ingest_mode": system.include_ingest,
      "schema_name": source_dataset.schema_name,
      "source_dataset_name": source_dataset.source_dataset_name,
      "incremental": source_dataset.incremental,
      "static_filter": getattr(source_dataset, "portable_static_filter", None),
      "increment_filter": getattr(source_dataset, "portable_increment_filter", None),
      "ingestion_config": config, "resolved_file": resolved_file,
      "resolved_file_path": resolved_file_path,
      "columns": [_column_payload(col, "source_column_name") for col in source_columns],
    },
    "target": {
      "id": target_id, "schema_name": schema_name, "table_name": table_name,
      "columns": [_column_payload(col, "target_column_name") for col in target_columns],
    },
  }
  return RawSourceCoverageContract(
    dataset_key=f"raw.{table_name}", target_dataset_id=target_id,
    source_dataset_id=source_dataset.pk, acquisition_kind=kind, extraction_mode=mode,
    schema_name=schema_name, table_name=table_name, metadata_fingerprint=_hash(metadata),
  )


def validate_raw_source_coverage_contract(expected, *, source_dataset, target_dataset, extraction_mode):
  if not isinstance(expected, RawSourceCoverageContract):
    raise ValueError("Expected a complete RAW source coverage contract.")
  current = build_raw_source_coverage_contract(
    source_dataset=source_dataset, target_dataset=target_dataset, extraction_mode=extraction_mode,
  )
  if expected != current:
    raise ValueError("RAW source or landing contract changed after coverage planning.")
  return current



@dataclass(frozen=True)
class VerifiedRawSourceCoverage:
  """Evidence of a complete read's landing, not of historical source completeness."""

  contract_fingerprint: str
  dataset_key: str
  profile_name: str
  target_system_short: str
  batch_run_id: str
  load_run_id: str
  rows: int
  ingestion_result_fingerprint: str

  def to_dict(self):
    return {**asdict(self), "coverage_fingerprint": _hash(asdict(self))}


def _exact_count(value):
  # Native drivers may return integer-valued Decimal aggregates.
  if isinstance(value, bool):
    return False
  if isinstance(value, Integral):
    return value >= 0
  return isinstance(value, Decimal) and value.is_finite() and value >= 0 and value == value.to_integral_value()


def verify_completed_raw_for_rebuild(
  *, expected, source_dataset, target_dataset, ingestion_result,
  profile_name, target_system_short, batch_run_id, load_run_id, dialect, engine,
):
  """Inspect the existing native ingestion result and its current RAW landing.

  This is a separate, read-only Controlled Rebuild check. The caller must pass
  the actual return value of the successful ingestion invocation, under the
  planned target, current source contract and the existing execution/target
  coordination. A prior log entry, arbitrary user assertion or independently
  supplied count cannot authorize a rebuild. No changes to ingestion, its
  dependency handling or its transaction boundaries are required.
  """
  if not isinstance(expected, RawSourceCoverageContract):
    raise ValueError("Expected a complete RAW source coverage contract.")
  contract = validate_raw_source_coverage_contract(
    expected, source_dataset=source_dataset, target_dataset=target_dataset,
    extraction_mode=expected.extraction_mode,
  )
  if any(not isinstance(value, str) or not value.strip() for value in (
    profile_name, target_system_short, batch_run_id, load_run_id,
  )):
    raise ValueError("RAW rebuild validation requires concrete execution identifiers.")
  if not isinstance(ingestion_result, dict):
    raise ValueError("RAW rebuild validation requires the existing native ingestion result.")

  if contract.acquisition_kind == "RELATIONAL":
    if (ingestion_result.get("status") != "success"
        or ingestion_result.get("batch_run_id") != batch_run_id
        or ingestion_result.get("load_run_id") != load_run_id
        or ingestion_result.get("target_dataset") != contract.table_name
        or ingestion_result.get("source_extraction_mode", "configured") != contract.extraction_mode):
      raise ValueError("Relational RAW ingestion did not complete for the planned mode and run.")
    rows = ingestion_result.get("rows_affected")
    source_sql = ingestion_result.get("source_sql")
    if not isinstance(source_sql, str) or not source_sql.strip():
      raise ValueError("Relational RAW ingestion did not report its source SELECT.")
    result_evidence = {"rows_affected": rows, "source_sql": source_sql}
  else:
    # Existing configured CSV ingestion returns rows_extracted and landing,
    # not a separate success flag or load ID. A returned landing is required:
    # a legacy empty-file no-op must never stand in for a newly populated RAW.
    if ingestion_result.get("status", "success") != "success":
      raise ValueError("Configured CSV ingestion did not complete successfully.")
    rows = ingestion_result.get("rows_extracted")
    landing = ingestion_result.get("landing")
    if (not isinstance(landing, dict) or type(landing.get("rows_inserted")) is not int
        or landing["rows_inserted"] != rows):
      raise ValueError("Configured CSV ingestion did not produce the complete RAW landing.")
    result_evidence = {"rows_extracted": rows, "rows_inserted": landing["rows_inserted"]}

  if type(rows) is not int or rows < 0:
    raise ValueError("Successful RAW ingestion must report a known nonnegative row count.")

  # One combined, dialect-owned aggregate only on the fresh RAW landing
  # required for a Controlled Rebuild. This catches stale or partially
  # written rows without creating another loading or rollback mechanism.
  statement = dialect.render_raw_coverage_counts(
    schema_name=contract.schema_name, table_name=contract.table_name, load_run_id=load_run_id,
  )
  counts = engine.fetch_all(statement)
  if (not isinstance(counts, (list, tuple)) or len(counts) != 1
      or not isinstance(counts[0], (list, tuple)) or len(counts[0]) != 2
      or any(not _exact_count(count) for count in counts[0])
      or tuple(counts[0]) != (rows, rows)):
    raise ValueError("RAW row count or load-run provenance does not match the successful ingestion.")
  evidence = {
    "contract_fingerprint": contract.fingerprint, "dataset_key": contract.dataset_key,
    "profile_name": profile_name, "target_system_short": target_system_short,
    "batch_run_id": batch_run_id, "load_run_id": load_run_id, "rows": rows,
    "result": result_evidence,
  }
  return VerifiedRawSourceCoverage(
    contract_fingerprint=contract.fingerprint, dataset_key=contract.dataset_key,
    profile_name=profile_name, target_system_short=target_system_short,
    batch_run_id=batch_run_id, load_run_id=load_run_id, rows=rows,
    ingestion_result_fingerprint=_hash(evidence),
  )
