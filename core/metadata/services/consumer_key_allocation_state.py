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

from contextlib import contextmanager
import json
import os
import re
from pathlib import Path
import tempfile

from metadata.architecture.store import _state_write_lock
from metadata.promotion.canonical import canonical_sha256


STATE_VERSION = 1
STATE_FILENAME = "consumer_key_allocation_state.json"


class ConsumerKeyAllocationStateError(ValueError):
  """Missing, incompatible or uncertain runtime evidence; fail closed."""


class ConsumerKeyAllocationStateStore:
  """Non-portable, target-bound runtime evidence outside the warehouse.

  A durable pending marker precedes any warehouse mutation. If the warehouse
  transaction or final evidence write becomes uncertain, automatic allocation
  stops rather than reassigning keys. Recovery is deliberately explicit.
  """

  def __init__(self, path, *, context_label, target_binding):
    self.path = Path(path)
    self.context_label = str(context_label)
    self.target_binding = str(target_binding)

  def empty(self):
    return {
      "version": STATE_VERSION,
      "context": self.context_label,
      "target_binding": self.target_binding,
      "mappings": {},
      "pending": None,
    }

  @contextmanager
  def locked(self):
    with _state_write_lock(self.path):
      yield

  def load(self):
    if not self.path.exists():
      return self.empty()
    try:
      data = json.loads(self.path.read_text(encoding="utf-8"))
      fingerprint = data.pop("fingerprint")
      if fingerprint != canonical_sha256(data):
        raise ValueError("Fingerprint mismatch.")
      if (data["version"] != STATE_VERSION or data["context"] != self.context_label
          or data["target_binding"] != self.target_binding):
        raise ValueError("Runtime target binding mismatch.")
      if (not isinstance(data["mappings"], dict) or "pending" not in data
          or (data["pending"] is not None and not isinstance(data["pending"], dict))):
        raise ValueError("Incomplete allocation state.")
      for key, entry in data["mappings"].items():
        evidence = entry["evidence"]
        if (entry["mapping_key"] != key
            or not all(isinstance(entry[field], str) and entry[field] for field in
              ("schema_name", "table_name", "hash_contract_fingerprint"))
            or type(evidence["row_count"]) is not int
            or evidence["row_count"] < 0 or int(evidence["max_consumer_key"]) < 0
            or not isinstance(evidence["content_fingerprint"], str)
            or not re.fullmatch(r"[0-9a-f]{64}", evidence["content_fingerprint"])):
          raise ValueError("Malformed mapping evidence.")
      return data
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
      raise ConsumerKeyAllocationStateError(
        "Consumer Key allocation evidence is unreadable, invalid or belongs to a different target. Recover the recorded evidence first."
      ) from exc

  def save(self, data):
    self.path.parent.mkdir(parents=True, exist_ok=True)
    artifact = {**data, "fingerprint": canonical_sha256(data)}
    temp = None
    try:
      with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=self.path.parent,
          prefix=f".{self.path.name}.", suffix=".tmp", delete=False) as handle:
        temp = Path(handle.name)
        json.dump(artifact, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.flush()
        os.fsync(handle.fileno())
      os.replace(temp, self.path)
      temp = None
      # Keep the new directory entry durable where directory fsync is
      # available; Windows uses the atomic replacement above.
      if os.name != "nt":
        fd = os.open(self.path.parent, os.O_RDONLY)
        try:
          os.fsync(fd)
        finally:
          os.close(fd)
    finally:
      if temp is not None:
        temp.unlink(missing_ok=True)
