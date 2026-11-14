"""
elevata - Metadata-driven Data Platform Framework
Copyright © 2026 Ilona Tag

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

from types import SimpleNamespace
from unittest.mock import Mock, patch

from metadata.promotion.apply import EnvironmentPromotionExecutor
from metadata.promotion.plan import (
  EnvironmentPromotionActionType as Action,
  EnvironmentPromotionSubjectType as Subject,
)


def _action(kind, key, position=None):
  desired = None
  if position is not None:
    desired = {"object_key": key, "fields": {
      "hierarchy": "hierarchy-key", "ordinal_position": position,
    }}
  return SimpleNamespace(
    subject_name="SemanticHierarchyLevel",
    subject_type=Subject.OBJECT,
    action_type=kind,
    current={"object_key": key} if kind != Action.CREATE else None,
    desired=desired,
    changed_fields=("ordinal_position",) if kind == Action.UPDATE else (),
  )


def _run_staging(actions, levels):
  executor = object.__new__(EnvironmentPromotionExecutor)
  executor.plan = SimpleNamespace(actions=actions)
  executor.instances = {"hierarchy-key": SimpleNamespace(pk=10)}
  by_key = {f"level-{level.pk}": level for level in levels}
  executor._require_instance = Mock(side_effect=lambda key, **_: by_key[key])
  manager = Mock()
  manager.filter.side_effect = lambda **kwargs: [
    level for level in levels
    if level.hierarchy_id == kwargs["hierarchy_id"]
  ]
  model = Mock(_default_manager=manager)
  saved = []
  with patch("metadata.promotion.apply._require_action_object") as parse:
    parse.side_effect = lambda payload, _: SimpleNamespace(
      object_key=payload["object_key"],
      fields=payload.get("fields", {}),
    )
    with patch("metadata.promotion.apply.apps.get_model", return_value=model):
      with patch("metadata.promotion.apply.Model.save", autospec=True) as save:
        save.side_effect = lambda instance, **kw: saved.append(
          (instance.pk, instance.ordinal_position, kw.get("update_fields"))
        )
        executor._stage_semantic_hierarchy_level_positions()
  return saved


def test_swap_stages_both_levels_outside_approved_positions():
  a = SimpleNamespace(pk=1, hierarchy_id=10, ordinal_position=1)
  b = SimpleNamespace(pk=2, hierarchy_id=10, ordinal_position=2)
  actions = (
    _action(Action.UPDATE, "level-1", 2),
    _action(Action.UPDATE, "level-2", 1),
  )
  saved = _run_staging(actions, [a, b])
  assert saved == [
    (1, 3, ["ordinal_position"]),
    (2, 4, ["ordinal_position"]),
  ]


def test_delete_frees_slot_before_new_level_is_created():
  obsolete = SimpleNamespace(pk=1, hierarchy_id=10, ordinal_position=1)
  unchanged = SimpleNamespace(pk=2, hierarchy_id=10, ordinal_position=2)
  actions = (
    _action(Action.CREATE, "new-level", 1),
    _action(Action.DELETE, "level-1"),
  )
  saved = _run_staging(actions, [obsolete, unchanged])
  assert saved == [(1, 3, ["ordinal_position"])]
  assert unchanged.ordinal_position == 2


def test_non_position_change_does_not_stage_levels():
  a = SimpleNamespace(pk=1, hierarchy_id=10, ordinal_position=1)
  action = _action(Action.UPDATE, "level-1", 1)
  action.changed_fields = ("name",)
  assert _run_staging((action,), [a]) == []
