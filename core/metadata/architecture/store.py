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
import errno
import os
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from json import JSONDecodeError
from pathlib import Path
from typing import Any

from .paths import (
  ARCHITECTURE_STATE_DIR_ENV,
  ArchitectureArtifactContext,
  DEFAULT_ARCHITECTURE_STATE_DIR,
  resolve_architecture_state_dir,
)

from .state import ArchitectureState


class ArchitectureStateConflict(ValueError):
  """The recorded state cannot safely be advanced from the reviewed baseline."""


@contextmanager
def _state_write_lock(path: Path, *, timeout: float = 30.0) -> Iterator[None]:
  """Serialize short state transactions across processes on the same filesystem.

  Keep the lock file: replacing or unlinking it would allow different processes
  to lock different inodes. The OS releases the lock on process termination.
  """
  resolved = path.resolve()
  lock_path = resolved.with_name(resolved.name + ".lock")
  lock_path.parent.mkdir(parents=True, exist_ok=True)
  with lock_path.open("a+b") as handle:
    # Windows byte-range locking also works beyond EOF.
    deadline = time.monotonic() + timeout
    while True:
      try:
        handle.seek(0)
        if os.name == "nt":
          import msvcrt
          msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
          import fcntl
          fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        break
      except OSError as exc:
        if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
          raise
        if time.monotonic() >= deadline:
          raise ArchitectureStateConflict(
            "Architecture State is locked by another writer. Retry after the writer finishes."
          ) from exc
        time.sleep(0.05)
    try:
      yield
    finally:
      handle.seek(0)
      if os.name == "nt":
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
      else:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class ArchitectureStateStore:
  """
  Simple file-based persistence for architecture state.

  This is intentionally lightweight and environment-local.
  It allows us to introduce architecture state without
  requiring DB schema changes.
  """

  def __init__(
    self,
    base_path: str | Path | None = None,
    *,
    context: ArchitectureArtifactContext | None = None,
  ):
    self.base_path = (
      Path(base_path)
      if base_path is not None
      else resolve_architecture_state_dir(context=context)
    )

  def state_file_path(self) -> Path:
    """
    Return the file path where the architecture state is stored.
    """
    return self.base_path / "architecture_state.json"

  def _state_file(self) -> Path:
    """
    Return the file path where the architecture state is stored.
    """
    return self.state_file_path()

  def load(self) -> ArchitectureState | None:
    """
    Load previously persisted architecture state.

    Returns None if no state exists yet.
    """
    path = self._state_file()

    if not path.exists():
      return None

    return self.load_file(path)

  def save(self, state: ArchitectureState) -> None:
    """
    Persist the given architecture state to disk.
    """
    with _state_write_lock(self._state_file()):
      self.save_file(self._state_file(), state)

  def update(
    self, transform: Callable[[ArchitectureState | None], ArchitectureState | None],
  ) -> tuple[ArchitectureState | None, ArchitectureState | None]:
    """Read, validate, merge and replace under one short writer lock.

    Returning None from transform leaves the file untouched. An unreadable
    existing baseline is never treated as an empty target.
    """
    with _state_write_lock(self._state_file()):
      previous = self.load()
      if previous is None and self._state_file().exists():
        raise ArchitectureStateConflict(
          "Recorded Architecture State is unreadable. Recover the recorded baseline before advancing it."
        )
      current = transform(previous)
      if current is not None and current != previous:
        self.save_file(self._state_file(), current)
      return previous, current if current is not None else previous

  @classmethod
  def load_file(cls, path: str | Path) -> ArchitectureState | None:
    """
    Load an architecture state from a JSON file.
    """
    state_path = Path(path)

    if not state_path.exists():
      return None

    try:
      raw = state_path.read_text(encoding="utf-8")
    except OSError:
      return None

    if not raw.strip():
      return None

    try:
      data = json.loads(raw)
      return cls.deserialize(data)
    except (JSONDecodeError, TypeError, ValueError, KeyError, AttributeError):
      return None

  @classmethod
  def save_file(cls, path: str | Path, state: ArchitectureState) -> None:
    """
    Persist an architecture state to a JSON file.
    """
    state_path = Path(path)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = state_path.with_name(f".{state_path.name}.{uuid.uuid4().hex}.tmp")
    try:
      with tmp_path.open("x", encoding="utf-8") as f:
        json.dump(cls.serialize(state), f, ensure_ascii=False, indent=2)
        f.flush()
        os.fsync(f.fileno())
      os.replace(tmp_path, state_path)
    finally:
      tmp_path.unlink(missing_ok=True)

  # ---------------------------
  # Serialization
  # ---------------------------

  @staticmethod
  def serialize(state: ArchitectureState) -> dict[str, Any]:
    """
    Return the JSON-serializable representation of an architecture state.
    """
    payload = {
      "datasets": [
        {
          "dataset_key": ds.dataset_key,
          "schema_short_name": ds.schema_short_name,
          "dataset_name": ds.dataset_name,
          "materialization_type": ds.materialization_type,
          "incremental_strategy": ds.incremental_strategy,
          "historize": ds.historize,
          "is_hist": ds.is_hist,
          "active": ds.active,
          "former_names": list(ds.former_names),
          "columns": [
            {
              "column_name": col.column_name,
              "datatype": col.datatype,
              "nullable": col.nullable,
              "active": col.active,
              "lineage_key": col.lineage_key,
              "former_names": list(col.former_names),
              "is_system_managed": col.is_system_managed,
              "system_role": col.system_role,
              **col.extended_contract_payload(),
              **({"consumer_key_mapping_key": col.consumer_key_mapping_key,
                  "consumer_key_source_column_key": col.consumer_key_source_column_key}
                 if col.consumer_key_mapping_key is not None
                 or col.consumer_key_source_column_key is not None else {}),
            }
            for col in ds.column_states
          ],
        }
        for ds in state.datasets
      ]
    }
    if state.semantic_contract:
      payload["semantic_contract"] = list(state.semantic_contract)
    return payload

  @staticmethod
  def deserialize(data: dict[str, Any]) -> ArchitectureState:
    """
    Build an architecture state from a JSON-compatible dictionary.
    """
    from .state import DatasetState, ColumnState, COLUMN_CONTRACT_FIELDS

    datasets = []

    for ds in data.get("datasets", []):
      columns = [
        ColumnState(
          column_name=col["column_name"],
          datatype=col.get("datatype"),
          nullable=col.get("nullable", True),
          active=col.get("active", True),
          lineage_key=col.get("lineage_key"),
          former_names=tuple(col.get("former_names", [])),
          is_system_managed=col.get("is_system_managed", False),
          system_role=col.get("system_role"),
          max_length=col.get("max_length"),
          decimal_precision=col.get("decimal_precision"),
          decimal_scale=col.get("decimal_scale"),
          surrogate_expression=col.get("surrogate_expression"),
          unknown_contract_fields=tuple(key for key in COLUMN_CONTRACT_FIELDS if key not in col),
          consumer_key_mapping_key=col.get("consumer_key_mapping_key"),
          consumer_key_source_column_key=col.get("consumer_key_source_column_key"),
        )
        for col in ds.get("columns", [])
      ]

      datasets.append(
        DatasetState(
          dataset_key=ds["dataset_key"],
          schema_short_name=ds.get("schema_short_name", ""),
          dataset_name=ds["dataset_name"],
          materialization_type=ds.get("materialization_type"),
          incremental_strategy=ds.get("incremental_strategy"),
          historize=ds.get("historize", False),
          is_hist=ds.get("is_hist", False),
          active=ds.get("active", True),
          former_names=tuple(ds.get("former_names", [])),
          column_states=tuple(columns),
        )
      )

    semantic_contract = data.get("semantic_contract", [])
    if not isinstance(semantic_contract, list) or not all(isinstance(row, dict) for row in semantic_contract):
      raise ValueError("Invalid semantic architecture contract payload.")
    return ArchitectureState(
      datasets=tuple(datasets), semantic_contract=tuple(semantic_contract),
    )