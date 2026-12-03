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

from types import SimpleNamespace

import pytest

from django.test import RequestFactory, override_settings

from metadata.views_grain import grain_contract_layer_allowed, grain_editor_allowed


def _dataset(layer):
  return SimpleNamespace(target_schema=SimpleNamespace(short_name=layer))


@override_settings(ELEVATA_CRUD={"metadata": {"grain_contract": {"editable_layers": ["bizcore", "serving"]}}})
def test_grain_policy_preserves_layer_boundary():
  assert not grain_contract_layer_allowed(_dataset("raw"))
  assert not grain_contract_layer_allowed(_dataset("stage"))
  assert not grain_contract_layer_allowed(_dataset("rawcore"))
  assert grain_contract_layer_allowed(_dataset("bizcore"))
  assert grain_contract_layer_allowed(_dataset("serving"))


@override_settings(
  ELEVATA_CRUD={"metadata": {"grain_contract": {"editable_layers": ["bizcore", "serving"]}}},
  ELEVATA_RUNTIME_MODE="promotion_target",
)
def test_grain_policy_disallows_target_runtime():
  request = RequestFactory().get("/")
  request.user = SimpleNamespace(has_perm=lambda _: True)
  assert not grain_editor_allowed(request, _dataset("serving"))


@override_settings(
  ELEVATA_CRUD={"metadata": {"grain_contract": {"editable_layers": ["bizcore", "serving"]}}},
  ELEVATA_RUNTIME_MODE="authoring",
)
def test_grain_policy_enforces_targetdataset_permission():
  request = RequestFactory().get("/")
  request.user = SimpleNamespace(has_perm=lambda _: False)
  assert not grain_editor_allowed(request, _dataset("bizcore"))
  request.user = SimpleNamespace(has_perm=lambda p: p == "metadata.change_targetdataset")
  assert grain_editor_allowed(request, _dataset("bizcore"))


@pytest.mark.parametrize("join_type,cardinality,expected", [
  ("left", "n_to_1", None),
  ("left", "1_to_1", None),
  ("inner", "n_to_1", None),
  ("inner", "1_to_1", None),
  ("left", "1_to_n", "join_changes_multiplicity"),
  ("inner", "n_to_m", "join_changes_multiplicity"),
  ("left", None, "join_cardinality_unknown"),
  ("inner", "unsupported", "join_cardinality_unknown"),
  ("right", "n_to_1", "join_can_introduce_right_rows"),
  ("full", "1_to_1", "join_can_introduce_right_rows"),
  ("cross", None, "cross_join_changes_multiplicity"),
  ("unsupported", "n_to_1", "join_type_unknown"),
])
def test_join_grain_assessment_is_left_relative_and_conservative(join_type, cardinality, expected):
  from metadata.services.grain_analysis import join_grain_change_reason

  reason = join_grain_change_reason(SimpleNamespace(
    join_type=join_type, relationship_type=cardinality, join_order=1,
  ))
  assert (reason.code if reason else None) == expected
