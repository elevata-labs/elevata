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

from dataclasses import FrozenInstanceError, replace

import pytest

from metadata.architecture.controlled_rebuild import (
  ControlledRebuildAction as Action,
  ControlledRebuildPlan,
)


RAW = "raw.raw_csv_products"
STAGE = "stage.stg_csv_products"
BASE = "rawcore.rc_csv_products"
HISTORY = "rawcore.rc_csv_products_hist"
DOWNSTREAM = "bizcore.bc_products"


def _plan(**overrides):
  values = dict(
    intent="IDENTITY_REBUILD", profile_name="dev", target_system_short="pgdwh",
    scope_key="all", architecture_fingerprint="a" * 64,
    baseline_fingerprint="b" * 64, report_fingerprint="c" * 64,
    dependency_graph_fingerprint="d" * 64, root_dataset_keys=(BASE,),
    scope_dataset_keys=(RAW, STAGE, BASE, HISTORY, DOWNSTREAM),
    actions=(Action(RAW, "UPDATE_CONTRACT"), Action(STAGE, "RECREATE_VIEW"),
             Action(BASE, "FULL_REBUILD"), Action(HISTORY, "RESET_HISTORY"),
             Action(DOWNSTREAM, "FULL_REBUILD")),
    full_coverage_required_dataset_keys=(RAW,),
  )
  return ControlledRebuildPlan(**(values | overrides))


def test_history_reset_is_explicit_and_plan_is_immutable():
  plan = _plan()
  assert plan.history_reset_dataset_keys == (HISTORY,)
  assert plan.requires_history_reset_approval
  assert plan.to_dict()["plan_fingerprint"] == plan.fingerprint
  with pytest.raises(FrozenInstanceError):
    plan.intent = "ON_DEMAND_INITIAL_LOAD"


def test_order_independent_fingerprint():
  plan = _plan()
  equivalent = replace(plan, actions=plan.actions[::-1], scope_dataset_keys=plan.scope_dataset_keys[::-1])
  assert plan.fingerprint == equivalent.fingerprint
  assert plan.to_dict() == equivalent.to_dict()


@pytest.mark.parametrize("field,value", [
  ("intent", "ON_DEMAND_INITIAL_LOAD"), ("profile_name", "prod"),
  ("target_system_short", "dwh"), ("scope_key", "target:rawcore.rc_csv_products"),
  ("architecture_fingerprint", "e" * 64), ("baseline_fingerprint", "e" * 64),
  ("report_fingerprint", "e" * 64), ("dependency_graph_fingerprint", "e" * 64),
  ("root_dataset_keys", (RAW, BASE)), ("scope_dataset_keys", (RAW, STAGE, BASE, HISTORY, DOWNSTREAM, "serving.Products")),
  ("full_coverage_required_dataset_keys", (RAW, STAGE)),
])
def test_plan_fingerprint_binds_context_and_semantics(field, value):
  plan = _plan()
  assert replace(plan, **{field: value}).fingerprint != plan.fingerprint


def test_operational_load_preserves_history_without_explicit_reset_action():
  plan = _plan(intent="ON_DEMAND_INITIAL_LOAD", root_dataset_keys=(RAW,),
               actions=(Action(RAW, "FULL_EXTRACT"), Action(BASE, "FULL_REBUILD")))
  assert not plan.history_reset_dataset_keys
  assert not plan.requires_history_reset_approval
  reset = replace(plan, actions=plan.actions + (Action(HISTORY, "RESET_HISTORY"),))
  assert reset.fingerprint != plan.fingerprint
  assert reset.requires_history_reset_approval


@pytest.mark.parametrize("overrides", [
  {"intent": "UNKNOWN"}, {"profile_name": ""}, {"baseline_fingerprint": "invalid"},
  {"root_dataset_keys": ()}, {"root_dataset_keys": ("rawcore.other",)},
  {"root_dataset_keys": (BASE, BASE)}, {"scope_dataset_keys": (BASE, BASE)},
  {"scope_dataset_keys": (BASE,)}, {"full_coverage_required_dataset_keys": ("raw.other",)},
  {"actions": ()}, {"actions": (Action(BASE, "UPDATE_CONTRACT"),)},
  {"actions": (Action(BASE, "FULL_REBUILD"), Action(BASE, "RESET_HISTORY"))},
  {"actions": (Action("raw.other", "FULL_EXTRACT"),)},
  {"actions": (Action(RAW, "FULL_EXTRACT"),), "full_coverage_required_dataset_keys": ()},
])
def test_invalid_proposals_are_rejected(overrides):
  with pytest.raises(ValueError):
    _plan(**overrides)


@pytest.mark.parametrize("dataset,kind", [("", "FULL_REBUILD"), ("invalid", "FULL_REBUILD"),
                                           (BASE, "UNKNOWN"), (BASE, "FULL_EXTRACT")])
def test_invalid_action(dataset, kind):
  with pytest.raises(ValueError):
    Action(dataset, kind)
