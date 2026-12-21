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

from typing import Literal

from metadata.intent.ingestion import resolve_ingest_mode


SourceExtractionMode = Literal["configured", "full"]

# Only the relational adapter renders and streams the complete configured
# source SELECT. File/API ingestion may have pagination or size/row limits.
_RELATIONAL_SOURCES = frozenset({
  "mssql", "postgres", "postgresql", "mysql", "sqlite", "oracle",
  "snowflake", "redshift", "bigquery", "duckdb", "databricks", "fabric_warehouse",
})


def validate_source_extraction_mode(mode: SourceExtractionMode) -> SourceExtractionMode:
  if mode not in ("configured", "full"):
    raise ValueError(f"Unknown source extraction mode: {mode!r}.")
  return mode


def applies_increment_filter(source_dataset, mode: SourceExtractionMode = "configured") -> bool:
  """Determine filter application without mutating persistent source metadata."""
  return (
    validate_source_extraction_mode(mode) == "configured"
    and bool(getattr(source_dataset, "incremental", False))
    and bool(getattr(source_dataset, "portable_increment_filter", None))
  )


def require_native_relational_full_extraction(*, source_dataset, target_dataset):
  """Fail closed for unsupported sources or ambiguous RAW input ownership.

  This is an eligibility check for a low-level extraction operation, not
  execution authorization or proof that the source retains all historical data.
  """
  system = getattr(source_dataset, "source_system", None)
  source_type = str(getattr(system, "type", "") or "").strip().lower()
  if source_type not in _RELATIONAL_SOURCES:
    raise ValueError("Full extraction requires a supported native relational source.")
  if not getattr(source_dataset, "active", False) or resolve_ingest_mode(source_dataset) != "native":
    raise ValueError("Full extraction requires an active native-ingestion SourceDataset.")
  schema = getattr(target_dataset, "target_schema", None)
  if (
    getattr(schema, "short_name", None) != "raw"
    or not getattr(target_dataset, "active", False)
    or getattr(target_dataset, "effective_materialization_type", None) != "table"
  ):
    raise ValueError("Full extraction requires an active managed RAW table.")
  source_id = getattr(source_dataset, "pk", None)
  if type(source_id) is not int or source_id <= 0:
    raise ValueError("Full extraction requires an identified SourceDataset.")
  # Match the actual RAW runtime (one source link, not an ambiguous list of
  # retained links). Do not rely on naming conventions or caller assertions.
  links = tuple(target_dataset.input_links.values_list(
    "source_dataset_id", "upstream_target_dataset_id", "active",
  ))
  if links != ((source_id, None, True),):
    raise ValueError("Full extraction requires exactly one active RAW input matching the source.")

