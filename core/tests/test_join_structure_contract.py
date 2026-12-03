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

from metadata.generation.join_contract import assess_join_structure, resolve_direct_join_reference


class _Predicates(list):
  def all(self):
    return self


class _Columns:
  def __init__(self, names):
    self.names = names

  def filter(self, *, active):
    assert active is True
    return self

  def values_list(self, field, *, flat):
    assert field == "target_column_name" and flat is True
    return self.names


def _input(pk, name, active=True, columns=("id",)):
  return SimpleNamespace(pk=pk, active=active, upstream_target_dataset_id=pk,
                         upstream_target_dataset=SimpleNamespace(target_dataset_name=name,
                                                                 target_columns=_Columns(columns)))


def _predicate(left="id", right="id", *, operator="=", right2=None):
  return SimpleNamespace(ordinal_position=1, left_expr=left, right_expr=right,
                         operator=operator, right_expr_2=right2)


def _join(pk, left, right, *, join_type="left", predicates=True):
  return SimpleNamespace(pk=pk, join_order=pk, left_input_id=left, right_input_id=right,
                         join_type=join_type, predicates=_Predicates([_predicate()] if predicates is True else (predicates or [])))


def _codes(inputs, joins):
  return {i.code for i in assess_join_structure(inputs, joins).issues}


def test_join_structure_preserves_single_input_and_valid_chain():
  inputs = [_input(1, "a"), _input(2, "b"), _input(3, "c")]
  assert not _codes(inputs[:1], [])
  assessment = assess_join_structure(inputs, [_join(2, 2, 3), _join(1, 1, 2)])
  assert not assessment.issues
  assert assessment.base_input_id == 1
  assert assessment.connected_input_ids == {1, 2, 3}


def test_join_structure_detects_pending_inputs_and_predicates():
  inputs = [_input(1, "a"), _input(2, "b"), _input(3, "c")]
  assert _codes(inputs, []) == {"missing_joins"}
  assert _codes(inputs, [_join(1, 1, 2)]) == {"uncovered_inputs"}
  assert _codes(inputs[:2], [_join(1, 1, 2, predicates=False)]) == {"missing_predicates"}


def test_join_structure_rejects_inactive_or_repeated_endpoints():
  assert "inactive_endpoint" in _codes([_input(1, "a"), _input(2, "b", False)], [_join(1, 1, 2)])
  inputs = [_input(1, "a"), _input(2, "b"), _input(3, "c")]
  assert "repeated_right" in _codes(inputs, [_join(1, 1, 2), _join(2, 2, 1)])
  assert "disconnected_left" in _codes(inputs, [_join(1, 1, 2), _join(2, 3, 1)])


def test_join_structure_preserves_cross_semantics_without_predicates():
  inputs = [_input(1, "a"), _input(2, "b")]
  assert not _codes(inputs, [_join(1, 1, 2, join_type="cross", predicates=False)])
  assert "cross_predicates" in _codes(inputs, [_join(1, 1, 2, join_type="cross")])


@pytest.mark.parametrize("expression,side,expected", [
  ("id", "left", ("i1", "id")),
  ("id", "right", ("i2", "id")),
  ("right_only", "left", ("i2", "right_only")),
  ("i2 . id", "left", ("i2", "id")),
  ("'DE'", "right", None),
  ("1", "right", None),
  ("CURRENT_DATE", "right", None),
  ("lower(id)", "right", None),
  ("{{ coalesce(id, 0) }}", "right", None),
  ("(1, 2)", "right", None),
])
def test_direct_reference_resolution_preserves_expression_boundary(expression, side, expected):
  assert resolve_direct_join_reference(
    expression, left_alias="i1", right_alias="i2",
    columns_by_alias={"i1": {"id"}, "i2": {"id", "right_only"}}, side=side,
  ) == expected


@pytest.mark.parametrize("predicate,expected", [
  (_predicate("output_alias"), "Unknown active input column 'output_alias'"),
  (_predicate("i1.missing"), "Unknown active input column 'missing' on i1"),
  (_predicate("i3.id"), "Unknown or not yet connected input alias 'i3'"),
  (_predicate("id", "", operator="="), "Missing predicate expression"),
  (_predicate("id", "id", operator="BETWEEN", right2="missing"), "right_expr_2"),
])
def test_structure_rejects_invalid_direct_predicate_operands(predicate, expected):
  inputs = [_input(1, "a"), _input(2, "b")]
  issues = assess_join_structure(inputs, [_join(1, 1, 2, predicates=[predicate])]).issues
  assert len(issues) == 1
  assert issues[0].code == "invalid_predicate_reference"
  assert expected in issues[0].message


def test_structure_rejects_unknown_predicate_operator():
  inputs = [_input(1, "a"), _input(2, "b")]
  assert _codes(inputs, [_join(1, 1, 2, predicates=[_predicate(operator="???")])]) == {"invalid_predicate_operator"}


def test_explicit_alias_must_be_visible_at_the_current_join():
  inputs = [_input(1, "a"), _input(2, "b"), _input(3, "c")]
  first = _join(1, 1, 2)
  second = _join(2, 2, 3, predicates=[_predicate("i1.id", "i3.id")])
  assert not assess_join_structure(inputs, [first, second]).issues
  first.predicates = _Predicates([_predicate("i1.id", "i3.id")])
  assert "invalid_predicate_reference" in _codes(inputs, [first, second])


def test_unary_predicate_does_not_require_right_operand():
  inputs = [_input(1, "a"), _input(2, "b")]
  assert not _codes(inputs, [_join(1, 1, 2, predicates=[_predicate("id", None, operator="IS NULL")])])


@pytest.mark.django_db
@pytest.mark.parametrize("custom_query", [False, True])
def test_unconnected_input_blocks_compilation_without_losing_output_columns(custom_query):
  from metadata.models import (TargetSchema, TargetDataset, TargetDatasetInput, TargetDatasetJoin,
                               TargetDatasetJoinPredicate, TargetColumn, TargetColumnInput,
                               QueryNode, QuerySelectNode)
  from metadata.generation.validators import validate_semantic_join_integrity
  from metadata.rendering.builder import build_logical_select_for_target, _get_plan_output_column_names
  from metadata.rendering.dialects.mssql import MssqlDialect

  def dataset(layer, name):
    return TargetDataset.objects.create(target_schema=TargetSchema.objects.get(short_name=layer),
                                        target_dataset_name=name)

  a = dataset("rawcore", "rc_join_a")
  b = dataset("rawcore", "rc_join_b")
  c = dataset("rawcore", "rc_join_c")
  td = dataset("bizcore", "bc_join_contract")
  for ds in (a, b, c):
    TargetColumn.objects.create(target_dataset=ds, target_column_name="id", datatype="INTEGER", ordinal_position=1)
  output = TargetColumn.objects.create(target_dataset=td, target_column_name="output_alias", datatype="INTEGER", ordinal_position=1)
  TargetColumnInput.objects.create(target_column=output, upstream_target_column=a.target_columns.get())
  first = TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=a, role="primary")
  second = TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=b, role="enrichment")
  join = TargetDatasetJoin.objects.create(target_dataset=td, left_input=first, right_input=second, join_type="left")
  predicate = TargetDatasetJoinPredicate.objects.create(join=join, left_expr="id", right_expr="id")
  if custom_query:
    root = QueryNode.objects.create(target_dataset=td, node_type="select", name="Base select")
    QuerySelectNode.objects.create(node=root, use_dataset_definition=True)
    td.query_root = root
    td.query_head = root
    td.save(update_fields=["query_root", "query_head"])
  plan = build_logical_select_for_target(td)
  assert _get_plan_output_column_names(plan) == ["output_alias"]
  assert "ON i1.id = i2.id" in MssqlDialect().render_select(plan)
  predicate.left_expr = "output_alias"
  predicate.save(update_fields=["left_expr"])
  assert any("Unknown active input column 'output_alias'" in issue for issue in validate_semantic_join_integrity(td))
  assert td.has_incomplete_joins
  with pytest.raises(ValueError, match="Unknown active input column 'output_alias'"):
    build_logical_select_for_target(td)
  assert td.target_columns.filter(pk=output.pk).exists()
  predicate.left_expr = "i1.id"
  predicate.save(update_fields=["left_expr"])
  assert not validate_semantic_join_integrity(td)
  assert not td.has_incomplete_joins
  assert "ON i1.id = i2.id" in MssqlDialect().render_select(build_logical_select_for_target(td))
  right_column = b.target_columns.get()
  right_column.active = False
  right_column.save(update_fields=["active"])
  predicate.right_expr = "i2.id"
  predicate.save(update_fields=["right_expr"])
  assert any("Unknown active input column 'id' on i2" in issue for issue in validate_semantic_join_integrity(td))
  with pytest.raises(ValueError, match="Unknown active input column 'id' on i2"):
    build_logical_select_for_target(td)
  right_column.active = True
  right_column.save(update_fields=["active"])
  assert not validate_semantic_join_integrity(td)
  assert _get_plan_output_column_names(build_logical_select_for_target(td)) == ["output_alias"]
  third = TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=c, role="enrichment")
  assert any("rc_join_c" in issue for issue in validate_semantic_join_integrity(td))
  assert td.has_incomplete_joins
  with pytest.raises(ValueError, match="Connect: rc_join_c"):
    build_logical_select_for_target(td)
  join2 = TargetDatasetJoin.objects.create(target_dataset=td, left_input=first, right_input=third,
                                           join_type="left", join_order=2)
  with pytest.raises(ValueError, match="has no predicates"):
    build_logical_select_for_target(td)
  TargetDatasetJoinPredicate.objects.create(join=join2, left_expr="id", right_expr="id")
  assert not validate_semantic_join_integrity(td)
  assert not td.has_incomplete_joins
  assert _get_plan_output_column_names(build_logical_select_for_target(td)) == ["output_alias"]
  third.active = False
  third.save(update_fields=["active"])
  with pytest.raises(ValueError, match="inactive or missing upstream input"):
    build_logical_select_for_target(td)
  assert td.target_columns.filter(pk=output.pk).exists()


@pytest.mark.django_db
def test_predicate_form_rejects_invalid_reference_before_save():
  from django.forms import modelform_factory
  from metadata.models import (TargetSchema, TargetDataset, TargetDatasetInput,
                               TargetDatasetJoin, TargetDatasetJoinPredicate, TargetColumn)

  def dataset(layer, name):
    return TargetDataset.objects.create(target_schema=TargetSchema.objects.get(short_name=layer),
                                        target_dataset_name=name)

  a = dataset("rawcore", "rc_predicate_a")
  b = dataset("rawcore", "rc_predicate_b")
  c = dataset("rawcore", "rc_predicate_c")
  td = dataset("bizcore", "bc_predicate_authoring")
  for ds in (a, b, c):
    TargetColumn.objects.create(target_dataset=ds, target_column_name="id", datatype="INTEGER", ordinal_position=1)
  first, second, third = [TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=ds,
                           role="primary" if ds == a else "enrichment") for ds in (a, b, c)]
  join = TargetDatasetJoin.objects.create(target_dataset=td, left_input=first, right_input=second)
  pending = TargetDatasetJoin.objects.create(target_dataset=td, left_input=second, right_input=third, join_order=2)
  Form = modelform_factory(TargetDatasetJoinPredicate, fields=("ordinal_position", "left_expr", "operator", "right_expr", "right_expr_2"))

  def form(left, right="id", instance=None, parent=join):
    return Form(data={"ordinal_position": 1, "left_expr": left, "operator": "=", "right_expr": right},
                instance=instance or TargetDatasetJoinPredicate(join=parent))

  invalid = form("output_alias")
  assert not invalid.is_valid()
  assert "Unknown active input column 'output_alias'" in invalid.errors["left_expr"][0]
  assert not join.predicates.exists()
  assert not form("i99.id").is_valid()
  assert not form("i3.id").is_valid()
  valid = form("id")
  assert valid.is_valid(), valid.errors
  predicate = valid.save()
  invalid_edit = form("missing", instance=predicate)
  assert not invalid_edit.is_valid()
  predicate.refresh_from_db()
  assert predicate.left_expr == "id"
  assert form("lower(id)", instance=predicate).is_valid()
  assert form("i1.id", parent=pending).is_valid()
  assert not pending.predicates.exists()
