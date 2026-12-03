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

from dataclasses import dataclass
from typing import Literal

from metadata.models import TargetSchema, TargetDataset

LoadMode = Literal[
  "view_only",
  "full",
  "append",
  "merge",
  "snapshot",
  "historize"
]


@dataclass
class LoadPlan:
  """
  High-level load plan for a single TargetDataset.

  This is an abstract description that can be used by:
  - SQL generation (which templates to pick)
  - orchestration (which steps to run)
  """
  mode: LoadMode
  handle_deletes: bool = False
  historize: bool = False


def build_load_plan(target_dataset: TargetDataset) -> LoadPlan:
  """
  Decide how a dataset should be loaded based on its metadata.

  IMPORTANT:
  - `incremental_strategy` decides the base load mode (full/append/merge/snapshot).
  - `historize` is an orthogonal flag on the *base* dataset (typically rawcore),
    and must NOT be forced to False for full refresh datasets.
  This does NOT generate any SQL yet, it only describes the load mode.
  """
  schema = getattr(target_dataset, "target_schema", None)
  schema_short = getattr(schema, "short_name", None)
  mat_type = getattr(target_dataset, "materialization_type", "table")
  strategy = getattr(target_dataset, "incremental_strategy", "full")

  # Historize is a property of the *base* dataset and must come through the plan
  # even for full refresh. Hist tables themselves are not "historized".
  historize_enabled = bool(getattr(target_dataset, "historize", False))
  is_hist = bool(getattr(target_dataset, "is_hist", False))

  # Generated Bizcore Calendar is a first-class dataset load. Its rows are
  # maintained by the Calendar runtime adapter, not the generic full-refresh
  # SQL model.  The resulting append mode is also visible to Architecture
  # Control / dependency planning; an explicit rebuild remains separate.
  if getattr(target_dataset, 'calendar_definition', None) is not None:
    return LoadPlan(mode='append', handle_deletes=False, historize=False)

  # 1) Views / logical models: no separate load step, just SELECT/VIEW
  if mat_type == "view":
    return LoadPlan(
      mode="view_only",
      handle_deletes=False,
      historize=False,
    )

  # 2) Tables: decide based on incremental strategy
  if strategy == "historize":
    return LoadPlan(
      mode="historize",
      handle_deletes=False,
      historize=False,  # history-of-history never
    )

  if strategy == "full":
    return LoadPlan(
      mode="full",
      handle_deletes=False,
      historize=(historize_enabled and not is_hist),      
    )

  if strategy == "append":
    # Append-only loads do not perform delete detection or updates.
    return LoadPlan(
      mode="append",
      handle_deletes=False,
      historize=(historize_enabled and not is_hist),    )

  if strategy == "merge":
    if schema_short == "bizcore":
      return LoadPlan(mode="merge", handle_deletes=bool(getattr(target_dataset, "handle_deletes", False)))

    # Preserve existing Rawcore incremental behavior.
    natural_keys = getattr(target_dataset, "natural_key_fields", None)
    has_keys = bool(natural_keys)
    incremental_source = getattr(target_dataset, "incremental_source", None)
    has_source = incremental_source is not None

    if schema_short == "rawcore" and has_keys and has_source:
      return LoadPlan(
        mode="merge",
        handle_deletes=bool(getattr(target_dataset, "handle_deletes", False)),
        historize=(historize_enabled and not is_hist),
      )

    # Fallback if prerequisites for merge are not met
    return LoadPlan(
      mode="full",
      handle_deletes=False,
      historize=(historize_enabled and not is_hist),      
    )

  if strategy == "snapshot":
    return LoadPlan(
      mode="snapshot",
      handle_deletes=False,
      historize=(historize_enabled and not is_hist),      
    )

  # Fallback: treat unknown strategy as full refresh
  return LoadPlan(
    mode="full",
    handle_deletes=False,
    historize=(historize_enabled and not is_hist),    
  )


def effective_merge_delete_enabled(target_dataset, *, impact_decision=None) -> bool:
  """Return whether this execution step applies explicit merge delete detection."""
  if impact_decision in {"REUSE", "FULL_REBUILD", "REVALIDATE", "BLOCKED"}:
    return False
  if not getattr(target_dataset, "handle_deletes", False):
    return False
  if getattr(target_dataset, "incremental_strategy", None) != "merge":
    return False
  plan = build_load_plan(target_dataset)
  return plan.mode == "merge" and plan.handle_deletes
