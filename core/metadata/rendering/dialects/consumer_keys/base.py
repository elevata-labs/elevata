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

from metadata.services.consumer_key_physical import MAX_CONSUMER_KEY


class NativeConsumerKeyAllocationError(ValueError):
  """Physical precondition or allocation invariant failed."""


class NativeConsumerKeyServingError(ValueError):
  """A native Serving contract cannot be proven without changing data."""


class NativeConsumerKeyAllocator:
  """Common append-only verification protocol; all SQL belongs to the dialect.

  A concrete allocator must hold a native transaction and provide exact
  identity comparisons, evidence, creation and set-based append operations.
  The caller also holds the target-scoped runtime evidence lock.
  """

  error_class = NativeConsumerKeyAllocationError

  def preview_mapping(self, mapping, *, recorded, allow_initialize):
    exists = self.mapping_exists(mapping)
    if recorded is None and exists:
      raise self.error_class("An existing mapping has no matching allocation evidence. Do not initialize or adopt it automatically.")
    if recorded is not None and not exists:
      raise self.error_class("A previously allocated mapping is missing. Recover the original mapping; do not reallocate.")
    if recorded is None and not allow_initialize:
      raise self.error_class("The new mapping requires explicit first-initialization authorization.")
    if recorded is not None:
      self.validate_mapping_shape(mapping)
      previous = self.mapping_evidence(mapping)
      if previous != recorded["evidence"]:
        raise self.error_class("The mapping content differs from its last recorded allocation evidence. Recovery is required.")
    else:
      previous = self.empty_mapping_evidence()
    source_count = self.validate_owner(mapping)
    new = self._hash_set_evidence(self._candidates_sql(mapping, table_exists=exists))
    if new["new_hash_count"] > MAX_CONSUMER_KEY - int(previous["max_consumer_key"]):
      raise self.error_class("Allocating the new hashes would overflow BIGINT Consumer Keys.")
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
        raise self.error_class("A new mapping name became occupied during initialization.")
      self.create_mapping(mapping, schema_creation_ddl=schema_creation_ddl)
      self.validate_mapping_shape(mapping)
      if self.mapping_evidence(mapping) != previous:
        raise self.error_class("The newly initialized mapping is not empty.")
    if operation["action"] == "unchanged":
      return previous
    if operation["new_hash_count"]:
      self.append_missing(mapping, old_max=old_max)
    self.validate_mapping_shape(mapping)
    after = self.mapping_evidence(mapping)
    if (after["row_count"] != previous["row_count"] + operation["new_hash_count"]
        or int(after["max_consumer_key"]) != old_max + operation["new_hash_count"]):
      raise self.error_class("The allocated row count or high-water value differs from the reviewed plan.")
    if old_max and self.mapping_evidence(mapping, through_key=old_max) != previous:
      raise self.error_class("A previously allocated mapping row changed during allocation.")
    appended = self.appended_hash_evidence(mapping, old_max=old_max)
    if appended != {key: operation[key] for key in ("new_hash_count", "new_hash_fingerprint")}:
      raise self.error_class("The appended hashes differ from the reviewed allocation set.")
    remaining = self._hash_set_evidence(self._candidates_sql(mapping, table_exists=True))
    if remaining["new_hash_count"]:
      raise self.error_class("The mapping does not cover the current Bizcore identity.")
    return after
