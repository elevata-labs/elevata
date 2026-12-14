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
from typing import Iterable

from metadata.models import TargetDataset

from .diff import ArchitectureDiff, column_reconciliation_reason
from .migration_plan import MigrationAction, MigrationPlan
from .state import ArchitectureState


@dataclass
class MigrationPlanner:
  """
  Derive a semantic MigrationPlan from an ArchitectureDiff.

  The resulting plan represents architecture-level change intent and is used by
  the load runner to preview, validate, shadow-compare, and drive deterministic
  materialization.
  """

  def plan(
    self,
    arch_diff: ArchitectureDiff,
    *,
    relevant_dataset_keys: set[str] | None = None,
    architecture_state: ArchitectureState | None = None,
    expand_related_hist: bool = True,
  ) -> MigrationPlan:
    actions: list[MigrationAction] = []

    scope_keys = relevant_dataset_keys
    if (
      relevant_dataset_keys is not None
      and architecture_state is not None
      and expand_related_hist
    ):
      scope_keys = self._expand_scope_with_hist(
        architecture_state=architecture_state,
        relevant_dataset_keys=relevant_dataset_keys,
      )

    dataset_state_by_key = (
      architecture_state.datasets_by_key
      if architecture_state is not None
      else {}
    )

    view_rebuild_dataset_keys: set[str] = set()
    resolved_materializations: dict[str, str] = {}

    def _in_scope(dataset_key: str) -> bool:
      if scope_keys is None:
        return True
      return dataset_key in scope_keys

    def _effective_materialization(dataset_key: str) -> str:
      if dataset_key in resolved_materializations:
        return resolved_materializations[dataset_key]

      ds = dataset_state_by_key.get(dataset_key)
      state_materialization = str(
        getattr(ds, "materialization_type", "") or ""
      ).strip().lower()

      if "." in dataset_key:
        schema_short, target_name = dataset_key.split(".", 1)
        try:
          td = (
            TargetDataset.objects
            .select_related("target_schema")
            .filter(
              target_schema__short_name=schema_short,
              target_dataset_name=target_name,
            )
            .first()
          )
          if td is not None:
            mat = (
              getattr(td, "materialization_type", None)
              or getattr(td.target_schema, "default_materialization_type", None)
              or state_materialization
              or "table"
            )
            resolved = str(mat).strip().lower() or "table"
            resolved_materializations[dataset_key] = resolved
            return resolved
        except Exception:
          pass

      return state_materialization or "table"

    def _is_view_dataset(dataset_key: str) -> bool:
      return _effective_materialization(dataset_key) == "view"

    def _append_view_rebuild(dataset_key: str, reason: str) -> None:
      if dataset_key in view_rebuild_dataset_keys:
        return
      view_rebuild_dataset_keys.add(dataset_key)
      actions.append(MigrationAction(
        action_type="REBUILD_DATASET",
        strategy="CREATE_OR_REPLACE_VIEW",
        dataset_key=dataset_key,
        reason=reason,
      ))

    removed_dataset_keys = {
      ch.dataset_key
      for ch in arch_diff.dataset_changes
      if (
        ch.change_type == "DATASET_REMOVED"
        and _in_scope(ch.dataset_key)
      )
    }

    # Dataset-level changes
    for ch in arch_diff.dataset_changes:
      if not _in_scope(ch.dataset_key):
        continue

      if ch.change_type == "DATASET_RENAMED":
        actions.append(MigrationAction(
          action_type="RENAME_DATASET",
          strategy="RENAME_TABLE",
          dataset_key=ch.dataset_key,
          previous_dataset_key=ch.previous_dataset_name,
          reason="Architecture diff detected dataset rename (former_names match).",
        ))
      elif ch.change_type == "DATASET_ADDED":
        actions.append(MigrationAction(
          action_type="CREATE_DATASET",
          strategy="CREATE_VIEW" if _is_view_dataset(ch.dataset_key) else "CREATE_TABLE",
          dataset_key=ch.dataset_key,
          reason="Architecture diff detected new dataset.",
        ))
      elif ch.change_type == "DATASET_REMOVED":
        # Metadata removal retires the architecture contract. It does not
        # implicitly authorize destructive warehouse DDL.
        actions.append(MigrationAction(
          action_type="RETIRE_DATASET",
          strategy="METADATA_ONLY",
          dataset_key=ch.dataset_key,
          reason=(
            "Architecture diff detected retired dataset metadata; "
            "the physical dataset is retained."
          ),
        ))
      elif ch.change_type == "DATASET_CHANGED":
        # Conservative default: changed dataset-level semantics may require ALTER/REBUILD.
        actions.append(MigrationAction(
          action_type="REBUILD_DATASET",
          strategy="CREATE_OR_REPLACE_VIEW" if _is_view_dataset(ch.dataset_key) else "REBUILD",
          dataset_key=ch.dataset_key,
          reason="Dataset-level semantics changed (materialization/incremental/historization/etc.).",
        ))

    # Column-level changes
    for ch in arch_diff.column_changes:
      if not _in_scope(ch.dataset_key):
        continue

      # Dataset retirement subsumes its removed column details. Emitting
      # DROP_COLUMN actions here would incorrectly turn metadata retirement
      # into physical deletion intent.
      if ch.dataset_key in removed_dataset_keys:
        continue

      reconciliation_reason = column_reconciliation_reason(ch)
      if reconciliation_reason:
        actions.append(MigrationAction(
          action_type="RECONCILE_COLUMN",
          strategy="MANUAL_RECONCILIATION",
          dataset_key=ch.dataset_key,
          column_name=ch.column_name,
          reason=reconciliation_reason,
        ))
        continue

      if _is_view_dataset(ch.dataset_key):
        _append_view_rebuild(
          ch.dataset_key,
          "View column semantics changed; recreate or replace the managed view.",
        )
        continue

      if ch.change_type == "COLUMN_RENAMED":
        actions.append(MigrationAction(
          action_type="RENAME_COLUMN",
          strategy="RENAME_COLUMN",
          dataset_key=ch.dataset_key,
          column_name=ch.column_name,
          previous_column_name=ch.previous_column_name,
          reason="Architecture diff detected column rename (former_names/lineage_key match).",
        ))
      elif ch.change_type == "COLUMN_ADDED":
        actions.append(MigrationAction(
          action_type="ADD_COLUMN",
          strategy="ALTER_TABLE",
          dataset_key=ch.dataset_key,
          column_name=ch.column_name,
          reason="Architecture diff detected added column.",
        ))
      elif ch.change_type == "COLUMN_REMOVED":
        actions.append(MigrationAction(
          action_type="DROP_COLUMN",
          strategy="ALTER_TABLE",
          dataset_key=ch.dataset_key,
          column_name=ch.column_name,
          reason="Architecture diff detected removed column.",
        ))
      elif ch.change_type == "COLUMN_CHANGED":
        details = getattr(ch, "details", None) or {}
        changed_fields = list(details.get("changed_fields") or [])
        prev = dict(details.get("previous") or {})
        cur = dict(details.get("current") or {})

        if (changed_fields == ["system_role"]
            and ch.dataset_key.split(".", 1)[0].lower() in {"raw", "stage"}):
          actions.append(MigrationAction(
            action_type="UPDATE_COLUMN_CONTRACT",
            strategy="METADATA_ONLY",
            dataset_key=ch.dataset_key,
            column_name=ch.column_name,
            reason="Source or staging column role changed without a physical type change.",
          ))
          continue

        # Retire/unretire is metadata-only (no automatic DDL)
        if changed_fields == ["active"]:
          prev_active = prev.get("active")
          cur_active = cur.get("active")
          if prev_active is True and cur_active is False:
            actions.append(MigrationAction(
              action_type="RETIRE_COLUMN",
              strategy="METADATA_ONLY",
              dataset_key=ch.dataset_key,
              column_name=ch.column_name,
              reason="Column was retired (active True -> False).",
            ))
            continue
          if prev_active is False and cur_active is True:
            actions.append(MigrationAction(
              action_type="UNRETIRE_COLUMN",
              strategy="METADATA_ONLY",
              dataset_key=ch.dataset_key,
              column_name=ch.column_name,
              reason="Column was unretired (active False -> True).",
            ))
            continue

        actions.append(MigrationAction(
          action_type="ALTER_COLUMN",
          strategy="ALTER_TABLE",
          dataset_key=ch.dataset_key,
          column_name=ch.column_name,
          reason="Architecture diff detected semantic column change (type/nullability/etc.).",
        ))

    return MigrationPlan(actions=tuple(actions))


  def _expand_scope_with_hist(
    self,
    *,
    architecture_state: ArchitectureState,
    relevant_dataset_keys: set[str],
  ) -> set[str]:
    """
    Expand execution scope with related historization datasets.

    In elevata, a dataset may implicitly manage a corresponding *_hist dataset.
    When a user runs --no-deps, execution_order may not include the *_hist dataset,
    but migration preview should still surface related actions.
    """
    expanded = set(relevant_dataset_keys)
    by_key = architecture_state.datasets_by_key

    for base_key in list(relevant_dataset_keys):
      ds = by_key.get(base_key)
      if ds is None:
        continue

      # Only expand from base datasets that historize (not from hist datasets themselves)
      if not getattr(ds, "historize", False):
        continue
      if getattr(ds, "is_hist", False):
        continue

      # Heuristic candidate keys (only add if present in current architecture state)
      candidates = [
        f"{base_key}_hist",
        f"{ds.schema_short_name}.{ds.dataset_name}_hist",
      ]
      for cand in candidates:
        if cand in by_key:
          expanded.add(cand)

      # Secondary heuristic: search for matching schema + name suffix
      expected_name = f"{ds.dataset_name}_hist"
      for cand_ds in architecture_state.datasets:
        if (
          getattr(cand_ds, "is_hist", False)
          and cand_ds.schema_short_name == ds.schema_short_name
          and cand_ds.dataset_name == expected_name
        ):
          expanded.add(cand_ds.dataset_key)

    return expanded