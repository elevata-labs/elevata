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
import re

from .controlled_rebuild import _keys


@dataclass(frozen=True)
class InitialLoadSelection:
  source_dataset_ids: tuple[int, ...] = ()
  bizcore_dataset_keys: tuple[str, ...] = ()
  all_datasets: bool = False
  reset_history_dataset_keys: tuple[str, ...] = ()

  def review_kwargs(self):
    return {
      "source_dataset_ids": self.source_dataset_ids,
      "bizcore_dataset_keys": self.bizcore_dataset_keys,
      "all_datasets": self.all_datasets,
      "reset_history_dataset_keys": self.reset_history_dataset_keys,
    }


def _single(values, name, default=""):
  entries = values.getlist(name)
  if len(entries) > 1:
    raise ValueError(f"Duplicate Initial Load field: {name}.")
  return entries[0] if entries else default


def parse_initial_load_selection(values, *, scope_mode):
  """Decode intent only; the operational review remains the authority."""
  raw_ids = values.getlist("initial_load_source")
  if any(not re.fullmatch(r"[1-9][0-9]{0,18}", item) for item in raw_ids):
    raise ValueError("Invalid source dataset selection.")
  sources = tuple(sorted(int(item) for item in raw_ids))
  if len(set(sources)) != len(sources):
    raise ValueError("Duplicate source dataset selection.")
  bizcore = _keys(tuple(values.getlist("initial_load_bizcore")), "Bizcore selection")
  resets = _keys(tuple(values.getlist("initial_load_reset_history")), "history reset keys")
  all_value = _single(values, "initial_load_all")
  if all_value not in {"", "1"}:
    raise ValueError("Invalid Initial Load selection mode.")
  if all_value and (scope_mode != "all" or sources or bizcore):
    raise ValueError("All incremental datasets requires the All datasets scope and no individual selection.")
  if not all_value and not sources and not bizcore:
    raise ValueError("Select at least one incremental source or Bizcore dataset.")
  return InitialLoadSelection(sources, bizcore, all_value == "1", resets)


def parse_initial_load_confirmation(values, *, scope_mode):
  """Return no confirmation for the unchanged configured load path."""
  if not any(key.startswith("initial_load") for key in values):
    return None
  if _single(values, "initial_load") != "1":
    raise ValueError("Initial Load requires an explicitly reviewed request.")
  fingerprint = _single(values, "initial_load_review_fingerprint")
  if not re.fullmatch(r"[0-9a-f]{64}", fingerprint):
    raise ValueError("Initial Load review is missing. Review the request before executing.")
  selection = parse_initial_load_selection(values, scope_mode=scope_mode)
  confirmed = _keys(tuple(values.getlist("initial_load_confirm_reset")), "confirmed history resets")
  if confirmed != selection.reset_history_dataset_keys:
    raise ValueError("Confirm the exact history tables to reset before executing.")
  from .controlled_rebuild_review import ControlledRebuildConfirmation
  return ControlledRebuildConfirmation(
    expected_review_fingerprint=fingerprint,
    **selection.review_kwargs(),
    confirmed_history_reset_dataset_keys=confirmed,
  )


def initial_load_candidates(graph, execution_dataset_keys):
  """List selections that can introduce an override in the existing scope.

  Eligibility is not physical readiness: the full reviewed plan still
  qualifies source paths, coverage, dependencies and approval bindings.
  """
  executed = set(execution_dataset_keys)
  sources, bizcore = set(), set()
  for node in graph.nodes:
    if node.dataset_key not in executed:
      continue
    if node.layer in {"raw", "stage", "rawcore"} and not node.is_history and node.materialization_type != "external_passthrough":
      sources.update(item.source_dataset_id for item in node.source_inputs if item.incremental)
    if node.layer == "bizcore" and node.incremental_table:
      bizcore.add(node.dataset_key)
  return tuple(sorted(sources)), tuple(sorted(bizcore))


def initial_load_action_rows(actions, execution_selection=None):
  labels = {
    "FULL_EXTRACT": "Full extraction",
    "FULL_REBUILD": "Full rebuild",
    "PRESERVE_HISTORY": "Preserve history",
    "RESET_HISTORY": "Reset history (drop and recreate)",
    "RECREATE_VIEW": "Recreate view",
    "UPDATE_CONTRACT": "Update contract",
  }
  actions = tuple(actions)
  by_key = {action.dataset_key: action for action in actions}
  decisions = execution_selection.effective_decisions_by_key if execution_selection else {}
  original = execution_selection.original_selection.decisions_by_key if execution_selection else {}
  recreate = set(execution_selection.recreate_view_dataset_keys) if execution_selection else set()
  rows = []
  # Use actual execution order when it is available. The reviewed action is
  # distinct from an effective impact decision (e.g. FULL_EXTRACT uses RAW).
  for key in decisions or by_key:
    action = by_key[key]
    if action.kind == "CONFIGURED_LOAD":
      if key in recreate:
        label = "Recreate dependent view"
      elif decisions.get(key) != original.get(key):
        label = "Run configured policy (required input)"
      else:
        continue
    else:
      label = labels.get(action.kind, action.kind)
    rows.append({"dataset_key": key, "label": label, "kind": action.kind,
                 "effective_decision": decisions.get(key, "").replace("_", " ").capitalize()})
  return tuple(rows)


def rebuild_issue_rows(issues):
  """Present the actual failed prerequisite, without internal status codes."""
  labels = {
    "SOURCE_ACQUISITION_NOT_QUALIFIED": "Complete source read cannot be verified",
    "SOURCE_CONTRACTS_INCOMPLETE": "Source-read preparation incomplete",
    "SOURCE_METADATA_CHANGED_OR_UNAVAILABLE": "Source or RAW metadata changed or is unavailable",
    "RETAINED_CONTRACTS_INCOMPLETE": "Retained-input preparation incomplete",
  }
  return tuple({
    "dataset_key": issue.dataset_key,
    "label": labels.get(issue.code, issue.code.replace("_", " ").capitalize()),
    "detail": issue.detail,
  } for issue in issues)
