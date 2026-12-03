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

import json

import pytest
from django.urls import reverse

from metadata.models import (
  QueryFilterNode, QueryNode, TargetColumn, TargetColumnInput, TargetDataset,
  TargetDatasetInput, TargetSchema,
)
from metadata.services.query_contract_column_sync import QueryContractColumnSyncService
from metadata.services.query_output_contract_guard import _metadata_contract
from metadata.generation.policies import query_tree_mutations_allowed_for_dataset


pytestmark = pytest.mark.django_db


@pytest.fixture
def model(client, django_user_model):
  client.force_login(django_user_model.objects.create_superuser(
    username="query_contract_editor", email="editor@example.test", password="test",
  ))
  rc = TargetDataset.objects.create(target_schema=TargetSchema.objects.get(short_name="rawcore"),
    target_dataset_name="rc_query_guard")
  bc = TargetDataset.objects.create(target_schema=TargetSchema.objects.get(short_name="bizcore"),
    target_dataset_name="bc_query_guard")
  sv = TargetDataset.objects.create(target_schema=TargetSchema.objects.get(short_name="serving"),
    target_dataset_name="QueryGuard")
  TargetDatasetInput.objects.create(target_dataset=bc, upstream_target_dataset=rc, role="primary")
  TargetDatasetInput.objects.create(target_dataset=sv, upstream_target_dataset=bc, role="primary")
  key = TargetColumn.objects.create(target_dataset=rc, target_column_name="customer_id",
    datatype="BIGINT", ordinal_position=1, nullable=False, system_role="business_key")
  flag = TargetColumn.objects.create(target_dataset=rc, target_column_name="default_member",
    datatype="BOOLEAN", ordinal_position=2, nullable=False, system_role="default_member",
    is_system_managed=True)
  out = TargetColumn.objects.create(target_dataset=bc, target_column_name="customer_id",
    datatype="BIGINT", ordinal_position=1, nullable=False, system_role="business_key")
  TargetColumnInput.objects.create(target_column=out, upstream_target_column=key)
  consumer = TargetColumn.objects.create(target_dataset=sv, target_column_name="Customer ID",
    datatype="BIGINT", ordinal_position=1, nullable=False)
  link = TargetColumnInput.objects.create(target_column=consumer, upstream_target_column=out)
  return bc, sv, out, link


def _enable(client, bc):
  return client.post(reverse("targetdataset_create_query_root", args=[bc.pk]))


def _predicate(value=False):
  return {"version": 1, "expression": {
    "type": "comparison", "operator": "=",
    "left": {"type": "column", "name": "default_member"},
    "right": {"type": "literal", "value": value},
  }}


def test_activate_and_filter_with_serving_consumer(client, model):
  bc, sv, out, link = model
  before = _metadata_contract(bc)
  assert not query_tree_mutations_allowed_for_dataset(bc)
  assert _enable(client, bc).status_code == 302
  bc.refresh_from_db()
  assert bc.query_root_id and bc.query_head_id == bc.query_root_id
  assert _metadata_contract(bc) == before
  response = client.post(reverse("targetdataset_add_filter_node", args=[bc.pk]),
    {"predicate": json.dumps(_predicate()), "placement": "after_head"})
  assert response.status_code == 302
  bc.refresh_from_db()
  assert bc.query_head.node_type == "filter"
  flt = bc.query_head.filter
  assert flt.predicate == _predicate()
  assert _metadata_contract(bc) == before
  response = client.post(reverse("queryfilter_edit", args=[flt.pk]),
    {"predicate": json.dumps(_predicate(True))})
  assert response.status_code == 302
  flt.refresh_from_db()
  assert flt.predicate == _predicate(True)
  assert _metadata_contract(bc) == before
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk


def test_activation_rolls_back_if_sync_changes_column_contract(client, model, monkeypatch):
  bc, sv, out, link = model
  before = _metadata_contract(bc)
  def incompatible_sync(self, td):
    TargetColumn.objects.filter(pk=out.pk).update(datatype="STRING")
  monkeypatch.setattr(QueryContractColumnSyncService, "sync_for_dataset", incompatible_sync)
  assert _enable(client, bc).status_code == 302
  bc.refresh_from_db()
  assert bc.query_root_id is None and bc.query_head_id is None
  assert not QueryNode.objects.filter(target_dataset=bc).exists()
  assert _metadata_contract(bc) == before


def test_filter_insertion_rolls_back_if_sync_changes_column_contract(client, model, monkeypatch):
  bc, sv, out, link = model
  _enable(client, bc)
  bc.refresh_from_db()
  assert bc.query_root_id
  before = _metadata_contract(bc)
  def incompatible_sync(self, td):
    TargetColumn.objects.filter(pk=out.pk).update(nullable=True)
  monkeypatch.setattr(QueryContractColumnSyncService, "sync_for_dataset", incompatible_sync)
  client.post(reverse("targetdataset_add_filter_node", args=[bc.pk]),
    {"predicate": json.dumps(_predicate()), "placement": "after_head"})
  bc.refresh_from_db()
  assert bc.query_head_id == bc.query_root_id
  assert not QueryFilterNode.objects.filter(node__target_dataset=bc).exists()
  assert _metadata_contract(bc) == before


def test_system_managed_dataset_cannot_activate_query_builder(client, model):
  bc, sv, out, link = model
  TargetDataset.objects.filter(pk=bc.pk).update(is_system_managed=True)
  assert _enable(client, bc).status_code == 302
  bc.refresh_from_db()
  assert bc.query_root_id is None


def test_filter_removal_and_reset_preserve_serving_mapping(client, model):
  bc, sv, out, link = model
  before = _metadata_contract(bc)
  _enable(client, bc)
  client.post(reverse("targetdataset_add_filter_node", args=[bc.pk]),
              {"predicate": json.dumps(_predicate()), "placement": "after_head"})
  bc.refresh_from_db()
  assert bc.query_head.node_type == "filter"
  client.post(reverse("targetdataset_remove_query_node", args=[bc.pk]),
              {"node_id": bc.query_head_id})
  bc.refresh_from_db()
  assert bc.query_head_id == bc.query_root_id
  client.post(reverse("targetdataset_reset_query_root", args=[bc.pk]))
  bc.refresh_from_db()
  assert bc.query_root_id is None and bc.query_head_id is None
  assert _metadata_contract(bc) == before
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk


def test_compatible_authored_attribute_evolution(client, model):
  from metadata.services.query_output_contract_guard import evolve_query_output_contract
  bc, sv, out, link = model
  _enable(client, bc)
  bc.refresh_from_db()
  with evolve_query_output_contract(bc):
    extra = TargetColumn.objects.create(target_dataset=bc, target_column_name="default_member",
      datatype="BOOLEAN", ordinal_position=2, nullable=False)
    marker = TargetColumn.objects.get(target_dataset__target_dataset_name="rc_query_guard",
                                     target_column_name="default_member")
    TargetColumnInput.objects.create(target_column=extra, upstream_target_column=marker)
  assert TargetColumn.objects.filter(pk=extra.pk).exists()
  with evolve_query_output_contract(bc):
    extra.delete()
  assert not TargetColumn.objects.filter(target_dataset=bc, target_column_name="default_member").exists()
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk


def test_referenced_type_change_rolls_back(client, model):
  from metadata.services.query_output_contract_guard import evolve_query_output_contract
  from metadata.services.query_graph_mutation import QueryGraphMutationError
  bc, sv, out, link = model
  _enable(client, bc)
  bc.refresh_from_db()
  before = _metadata_contract(bc)
  with pytest.raises(QueryGraphMutationError, match="customer_id"):
    with evolve_query_output_contract(bc):
      TargetColumn.objects.filter(pk=out.pk).update(datatype="STRING")
  assert _metadata_contract(bc) == before


def test_window_draft_and_activation_with_serving_consumer(client, model):
  from metadata.models import OrderByExpression, OrderByItem
  bc, sv, out, link = model
  _enable(client, bc)
  bc.refresh_from_db()
  before = _metadata_contract(bc)
  client.post(reverse("targetdataset_add_window_node", args=[bc.pk]),
              {"placement": "after_head"})
  bc.refresh_from_db()
  assert bc.query_head.node_type == "window"
  window = bc.query_head.window
  column = window.columns.get()
  assert column.active
  assert _metadata_contract(bc) == before
  assert any("requires ORDER BY" in issue for issue in column.configuration_issues)
  from metadata.rendering.builder import build_logical_select_for_target
  with pytest.raises(ValueError, match="requires ORDER BY"):
    build_logical_select_for_target(bc)
  order = OrderByExpression.objects.create(target_dataset=bc, name="By customer")
  OrderByItem.objects.create(order_by=order, input_column_name="customer_id", ordinal_position=1)
  column.order_by = order
  column.save(update_fields=["order_by"])
  from metadata.services.query_contract_column_sync import QueryContractColumnSyncService
  QueryContractColumnSyncService().sync_for_dataset(bc)
  column.refresh_from_db()
  assert column.active
  assert not column.configuration_issues
  derived = TargetColumn.objects.get(target_dataset=bc, target_column_name="row_number")
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk
  consumer = TargetColumn.objects.create(target_dataset=sv, target_column_name="Row Number",
    datatype=derived.datatype, ordinal_position=2)
  TargetColumnInput.objects.create(target_column=consumer, upstream_target_column=derived)
  client.post(reverse("targetdataset_remove_query_node", args=[bc.pk]),
              {"node_id": bc.query_head_id})
  bc.refresh_from_db()
  assert bc.query_head.node_type == "window"
  assert TargetColumn.objects.filter(pk=derived.pk).exists()
  consumer.delete()
  client.post(reverse("targetdataset_remove_query_node", args=[bc.pk]),
              {"node_id": bc.query_head_id})
  bc.refresh_from_db()
  assert bc.query_head_id == bc.query_root_id
  assert not TargetColumn.objects.filter(pk=derived.pk).exists()
  assert _metadata_contract(bc) == before


@pytest.mark.parametrize("configured", [False, True])
def test_delete_last_window_column_with_serving_consumer(client, model, configured):
  from metadata.models import OrderByExpression, OrderByItem, QueryWindowColumn
  from metadata.generation.validators import validate_query_tree_integrity
  from metadata.rendering.builder import build_logical_select_for_target, _get_plan_output_column_names
  bc, sv, out, link = model
  before = _metadata_contract(bc)
  _enable(client, bc)
  client.post(reverse("targetdataset_add_window_node", args=[bc.pk]),
              {"placement": "after_head"})
  bc.refresh_from_db()
  window = bc.query_head.window
  column = window.columns.get()
  if configured:
    order = OrderByExpression.objects.create(target_dataset=bc, name="By customer")
    OrderByItem.objects.create(order_by=order, input_column_name="customer_id", ordinal_position=1)
    column.order_by = order
    column.save(update_fields=["order_by"])
    QueryContractColumnSyncService().sync_for_dataset(bc)
    assert TargetColumn.objects.filter(target_dataset=bc, target_column_name="row_number").exists()
    consumer = TargetColumn.objects.create(target_dataset=sv, target_column_name="Row Number",
      datatype=TargetColumn.objects.get(target_dataset=bc, target_column_name="row_number").datatype,
      ordinal_position=2)
    TargetColumnInput.objects.create(target_column=consumer, upstream_target_column=
      TargetColumn.objects.get(target_dataset=bc, target_column_name="row_number"))
    client.post(reverse("querywindowcolumn_row_delete", args=[window.pk, column.pk]), HTTP_HX_REQUEST="true")
    assert QueryWindowColumn.objects.filter(pk=column.pk).exists()
    consumer.delete()
  response = client.post(reverse("querywindowcolumn_row_delete", args=[window.pk, column.pk]), HTTP_HX_REQUEST="true")
  assert response["HX-Redirect"] == reverse("targetdataset_query_builder", args=[bc.pk])
  bc.refresh_from_db()
  assert bc.query_head_id == bc.query_root_id
  assert not QueryNode.objects.filter(pk=window.node_id).exists()
  assert not window.columns.exists()
  assert _metadata_contract(bc) == before
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk
  issues = validate_query_tree_integrity(bc)
  assert not any(level == "error" for level, msg in issues)
  assert list(_get_plan_output_column_names(build_logical_select_for_target(bc))) == ["customer_id"]


def test_delete_one_of_multiple_window_columns_keeps_node(client, model):
  from metadata.models import QueryWindowColumn
  bc, sv, out, link = model
  _enable(client, bc)
  client.post(reverse("targetdataset_add_window_node", args=[bc.pk]),
              {"placement": "after_head"})
  bc.refresh_from_db()
  window = bc.query_head.window
  first = window.columns.get()
  second = QueryWindowColumn.objects.create(window_node=window, output_name="second_row",
    function=first.function, ordinal_position=2, active=False)
  client.post(reverse("querywindowcolumn_row_delete", args=[window.pk, first.pk]), HTTP_HX_REQUEST="true")
  bc.refresh_from_db()
  assert bc.query_head_id == window.node_id
  assert list(window.columns.values_list("pk", flat=True)) == [second.pk]


@pytest.fixture
def aggregate_model(client, model):
  from metadata.models import QueryAggregateNode, QueryAggregateGroupKey, QueryAggregateMeasure
  bc, sv, out, link = model
  _enable(client, bc)
  bc.refresh_from_db()
  node = QueryNode.objects.create(target_dataset=bc, node_type="aggregate", name="Aggregate")
  aggregate = QueryAggregateNode.objects.create(node=node, input_node=bc.query_root)
  group = QueryAggregateGroupKey.objects.create(aggregate_node=aggregate,
    input_column_name="customer_id", ordinal_position=1)
  measure = QueryAggregateMeasure.objects.create(aggregate_node=aggregate,
    output_name="customer_count", function="COUNT", ordinal_position=1)
  bc.query_head = node
  bc.save(update_fields=["query_head"])
  QueryContractColumnSyncService().sync_for_dataset(bc)
  bc.refresh_from_db()
  return bc, sv, out, link, aggregate, group, measure


def test_aggregate_measures_evolve_with_serving_consumer(client, aggregate_model):
  bc, sv, out, link, aggregate, group, measure = aggregate_model
  from metadata.models import QueryAggregateMeasure
  from metadata.services.query_output_contract_guard import evolve_aggregate_measure_contract
  with evolve_aggregate_measure_contract(bc):
    extra = QueryAggregateMeasure.objects.create(aggregate_node=aggregate,
      output_name="extra_count", function="COUNT", ordinal_position=2)
  derived = TargetColumn.objects.get(target_dataset=bc, target_column_name="extra_count")
  with evolve_aggregate_measure_contract(bc):
    extra.input_column_name = "customer_id"
    extra.save(update_fields=["input_column_name"])
  assert TargetColumn.objects.filter(pk=derived.pk).exists()
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk
  # The scoped deletion endpoint must also pass the generic deletion guard.
  client.post(reverse("queryaggregatemeasure_row_delete", args=[aggregate.pk, extra.pk]),
              HTTP_HX_REQUEST="true")
  assert not QueryAggregateMeasure.objects.filter(pk=extra.pk).exists()
  assert not TargetColumn.objects.filter(pk=derived.pk).exists()
  group.refresh_from_db()
  assert group.input_column_name == "customer_id"


def test_aggregate_grouping_and_referenced_measure_are_protected(client, aggregate_model):
  from metadata.services.query_output_contract_guard import evolve_aggregate_measure_contract
  from metadata.services.query_graph_mutation import QueryGraphMutationError
  bc, sv, out, link, aggregate, group, measure = aggregate_model
  derived = TargetColumn.objects.get(target_dataset=bc, target_column_name="customer_count")
  consumer = TargetColumn.objects.create(target_dataset=sv, target_column_name="Customer Count",
    datatype=derived.datatype, ordinal_position=2)
  TargetColumnInput.objects.create(target_column=consumer, upstream_target_column=derived)
  before = _metadata_contract(bc)
  client.post(reverse("queryaggregategroupkey_row_delete", args=[aggregate.pk, group.pk]),
              HTTP_HX_REQUEST="true")
  assert type(group).objects.filter(pk=group.pk).exists()
  with pytest.raises(QueryGraphMutationError, match="grouping"):
    with evolve_aggregate_measure_contract(bc):
      group.output_name = "different_key"
      group.save(update_fields=["output_name"])
  group.refresh_from_db()
  assert not group.output_name
  # Keep another valid measure, so the failure is specifically reference protection.
  with evolve_aggregate_measure_contract(bc):
    type(measure).objects.create(aggregate_node=aggregate, output_name="other_count",
                                 function="COUNT", ordinal_position=2)
  before = _metadata_contract(bc)
  client.post(reverse("queryaggregatemeasure_row_delete", args=[aggregate.pk, measure.pk]),
              HTTP_HX_REQUEST="true")
  assert type(measure).objects.filter(pk=measure.pk).exists()
  assert _metadata_contract(bc) == before
  client.post(reverse("targetdataset_remove_query_node", args=[bc.pk]), {"node_id": aggregate.node_id})
  bc.refresh_from_db()
  assert bc.query_head_id == aggregate.node_id


@pytest.mark.parametrize("missing", [False, True])
def test_aggregate_health_uses_selectable_inputs_through_filter(aggregate_model, missing):
  from metadata.generation.query_contract import infer_query_node_contract
  from metadata.generation.validators import summarize_targetdataset_health
  bc, sv, out, link, aggregate, group, measure = aggregate_model
  raw = bc.input_links.get().upstream_target_dataset
  TargetColumn.objects.create(target_dataset=raw, target_column_name="source_group",
    datatype="BIGINT", ordinal_position=3)
  node = QueryNode.objects.create(target_dataset=bc, node_type="filter", name="Filter")
  QueryFilterNode.objects.create(node=node, input_node=bc.query_root, predicate=_predicate())
  type(aggregate).objects.filter(pk=aggregate.pk).update(input_node=node)
  name = "unknown_group" if missing else "source_group"
  type(group).objects.filter(pk=group.pk).update(input_column_name=name, output_name="customer_id")
  bc.refresh_from_db()
  contract = infer_query_node_contract(node)
  assert "source_group" not in contract.columns
  assert "source_group" in contract.available_input_columns
  level, issues = summarize_targetdataset_health(bc)
  group_errors = [msg for msg in issues if "missing input column" in msg and name in msg]
  if missing:
    assert level == "error"
    assert group_errors
  else:
    assert not group_errors
    assert not any(msg.startswith("Query: ERROR:") for msg in issues)
  assert not any(msg.startswith("Query: (") for msg in issues)


def test_referenced_output_contract_reports_actual_property_changes(model):
  from copy import deepcopy
  from metadata.services.query_output_contract_guard import _check_evolved_contract
  from metadata.services.query_graph_mutation import QueryGraphMutationError
  bc, sv, out, link = model
  before = _metadata_contract(bc)
  after = deepcopy(before)
  row = next(c for c in after[0] if c["pk"] == out.pk)
  row.update(datatype="STRING", nullable=True)
  names = (out.target_column_name,)
  with pytest.raises(QueryGraphMutationError) as caught:
    _check_evolved_contract(before, after, names, names, {out.pk: "serving.QueryGuard"})
  message = str(caught.value)
  assert "serving.QueryGuard" in message
  assert "datatype: BIGINT -> STRING" in message
  assert "nullable: False -> True" in message
  assert "maximum length:" not in message
  with pytest.raises(QueryGraphMutationError, match="existing output name would no longer be projected"):
    _check_evolved_contract(before, before, names, (), {out.pk: "serving.QueryGuard"})
  with pytest.raises(QueryGraphMutationError, match="column would be removed"):
    _check_evolved_contract(before, ([], []), names, (), {out.pk: "serving.QueryGuard"})


def test_invalid_filter_predicate_is_reported_once(aggregate_model):
  from metadata.generation.validators import validate_query_tree_integrity
  from metadata.services.query_output_contract_guard import _validate_query_graph
  from metadata.services.query_graph_mutation import QueryGraphMutationError
  bc, sv, out, link, aggregate, group, measure = aggregate_model
  node = QueryNode.objects.create(target_dataset=bc, node_type="filter", name="Post Aggregate Filter")
  predicate = _predicate()
  predicate["expression"]["left"]["name"] = "missing_count"
  QueryFilterNode.objects.create(node=node, input_node=aggregate.node, predicate=predicate)
  bc.query_head = node
  bc.save(update_fields=["query_head"])
  errors = [msg for level, msg in validate_query_tree_integrity(bc) if level == "error"]
  relevant = [msg for msg in errors if "invalid predicate" in msg and "missing_count" in msg]
  assert len(relevant) == 1
  assert "Post Aggregate Filter" in relevant[0]
  with pytest.raises(QueryGraphMutationError) as caught:
    _validate_query_graph(bc)
  assert str(caught.value).count("invalid predicate") == 1


@pytest.mark.parametrize("with_filter", [False, True])
def test_union_passthrough_insertion_and_removal_preserve_serving_contract(client, model, with_filter):
  from metadata.generation.validators import validate_query_tree_integrity
  bc, sv, out, link = model
  _enable(client, bc)
  if with_filter:
    client.post(reverse("targetdataset_add_filter_node", args=[bc.pk]),
      {"predicate": json.dumps(_predicate()), "placement": "after_head"})
  bc.refresh_from_db()
  assert bc.query_head.node_type == ("filter" if with_filter else "select")
  before = _metadata_contract(bc)
  root_id = bc.query_head_id
  response = client.post(reverse("targetdataset_add_union_node", args=[bc.pk]),
    {"placement": "after_head"})
  bc.refresh_from_db()
  assert response.status_code == 302
  assert bc.query_head.node_type == "union"
  union = bc.query_head.union
  assert union.mode == "union_all"
  branch = union.branches.get()
  assert branch.input_node_id == root_id
  assert list(union.output_columns.values_list("output_name", flat=True)) == ["customer_id"]
  assert list(branch.mappings.values_list("input_column_name", flat=True)) == ["customer_id"]
  assert not [message for level, message in validate_query_tree_integrity(bc) if level == "error"]
  assert _metadata_contract(bc) == before
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk
  node_id = bc.query_head_id
  client.post(reverse("targetdataset_remove_query_node", args=[bc.pk]), {"node_id": node_id})
  bc.refresh_from_db()
  assert bc.query_head_id == root_id
  assert not QueryNode.objects.filter(pk=node_id).exists()
  assert _metadata_contract(bc) == before
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk


def test_union_insertion_rolls_back_if_sync_changes_column_contract(client, model, monkeypatch):
  bc, sv, out, link = model
  _enable(client, bc)
  bc.refresh_from_db()
  before = _metadata_contract(bc)
  root_id = bc.query_head_id
  original_sync = QueryContractColumnSyncService.sync_for_dataset

  def incompatible_sync(self, td):
    original_sync(self, td)
    TargetColumn.objects.filter(pk=out.pk).update(datatype="STRING")

  monkeypatch.setattr(QueryContractColumnSyncService, "sync_for_dataset", incompatible_sync)
  client.post(reverse("targetdataset_add_union_node", args=[bc.pk]), {"placement": "after_head"})
  bc.refresh_from_db()
  assert bc.query_head_id == root_id
  assert not QueryNode.objects.filter(target_dataset=bc, node_type="union").exists()
  assert _metadata_contract(bc) == before
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk



def test_published_union_branch_evolution_is_atomic(client, model):
  from metadata.models import QueryUnionBranch, QueryFilterNode
  from metadata.services.query_output_contract_guard import evolve_union_branch_contract
  from metadata.services.query_graph_mutation import QueryGraphMutationError
  bc, sv, out, link = model
  _enable(client, bc)
  client.post(reverse("targetdataset_add_union_node", args=[bc.pk]), {"placement": "after_head"})
  bc.refresh_from_db()
  union = bc.query_head.union
  before = _metadata_contract(bc)
  extra_node = QueryNode.objects.create(target_dataset=bc, node_type="filter", name="Other rows")
  QueryFilterNode.objects.create(node=extra_node, input_node=bc.query_root, predicate=_predicate())
  with evolve_union_branch_contract(bc, union.pk):
    extra = QueryUnionBranch.objects.create(union_node=union, input_node=extra_node, ordinal_position=2)
  assert extra.mappings.get().input_column_name == "customer_id"
  assert _metadata_contract(bc) == before
  with pytest.raises(QueryGraphMutationError):
    with evolve_union_branch_contract(bc, union.pk):
      extra.mappings.all().delete()
  assert extra.mappings.count() == 1
  with pytest.raises(QueryGraphMutationError):
    with evolve_union_branch_contract(bc, union.pk):
      QueryUnionBranch.objects.create(union_node=union, input_node=union.node, ordinal_position=3)
  assert union.branches.count() == 2
  with evolve_union_branch_contract(bc, union.pk):
    extra.delete()
  assert union.branches.count() == 1
  assert _metadata_contract(bc) == before
  link.refresh_from_db()
  assert link.upstream_target_column_id == out.pk


@pytest.fixture
def published_union_with_window(client, model):
  from metadata.models import OrderByExpression, OrderByItem, QueryUnionNode
  from metadata.services.query_graph_mutation import insert_union_node_after
  from metadata.services.query_output_contract_guard import evolve_window_output_contract

  bc, sv, out, link = model
  _enable(client, bc)
  client.post(reverse("targetdataset_add_window_node", args=[bc.pk]), {"placement": "after_head"})
  bc.refresh_from_db()
  first_window = bc.query_head.window
  with evolve_window_output_contract(bc):
    order = OrderByExpression.objects.create(target_dataset=bc, name="By customer")
    OrderByItem.objects.create(order_by=order, input_column_name="customer_id", ordinal_position=1)
    column = first_window.columns.get()
    column.order_by = order
    column.save(update_fields=["order_by"])
  bc.refresh_from_db()
  # A pre-existing UNION with a complete WINDOW branch and downstream consumers.
  union_node = QueryNode.objects.create(target_dataset=bc, node_type="union", name="Union")
  union = QueryUnionNode.objects.create(node=union_node, mode="union_all")
  insert_union_node_after(bc, union_node, bc.query_head)
  bc.refresh_from_db()
  QueryContractColumnSyncService().sync_for_dataset(bc)
  row_number = TargetColumn.objects.get(target_dataset=bc, target_column_name="row_number")
  consumer = TargetColumn.objects.create(target_dataset=sv, target_column_name="Row Number",
    datatype=row_number.datatype, ordinal_position=2)
  measure_link = TargetColumnInput.objects.create(target_column=consumer, upstream_target_column=row_number)

  # A reusable foreign SELECT exposes the same key but not the WINDOW output.
  foreign = TargetDataset.objects.create(target_schema=bc.target_schema, target_dataset_name="bc_union_helper")
  rc_key = out.input_links.get().upstream_target_column
  TargetDatasetInput.objects.create(target_dataset=foreign, upstream_target_dataset=rc_key.target_dataset, role="primary")
  foreign_key = TargetColumn.objects.create(target_dataset=foreign, target_column_name="customer_id",
    datatype=out.datatype, ordinal_position=1, nullable=False)
  TargetColumnInput.objects.create(target_column=foreign_key, upstream_target_column=rc_key)
  _enable(client, foreign)
  foreign.refresh_from_db()
  return bc, union, foreign, order, row_number, measure_link


@pytest.mark.parametrize("same_name", [True, False])
def test_published_union_incremental_branch_reconciliation(client, published_union_with_window, same_name):
  from metadata.generation.query_contract import IncompleteUnionConfiguration, infer_query_node_contract
  from metadata.generation.validators import validate_query_tree_integrity
  from metadata.models import QueryUnionBranchMapping
  from metadata.rendering.builder import build_logical_select_for_target
  from metadata.rendering.logical_plan import LogicalUnion
  from metadata.services.query_output_contract_guard import evolve_union_branch_contract
  from metadata.services.union_reconciliation import assess_union_branch_reconciliation

  bc, union, foreign, order, row_number, measure_link = published_union_with_window
  before = _metadata_contract(bc)
  response = client.post(reverse("queryunionbranch_row_create", args=[union.pk]),
    {"input_node": foreign.query_root_id, "ordinal_position": 2}, HTTP_HX_REQUEST="true")
  assert response.status_code == 204
  assert response["HX-Redirect"] == reverse("queryunionbranch_list", args=[union.pk])
  branch = union.branches.get(ordinal_position=2)
  assert list(branch.mappings.values_list("input_column_name", flat=True)) == ["customer_id"]
  assert _metadata_contract(bc) == before
  assert any("row_number" in issue and issue.startswith("ERROR:") for issue in infer_query_node_contract(bc.query_head).issues)
  assert any(level == "error" and "row_number" in message for level, message in validate_query_tree_integrity(bc))
  with pytest.raises(IncompleteUnionConfiguration, match="row_number"):
    build_logical_select_for_target(bc)
  preview = client.get(reverse("targetdataset_sql_preview", args=[bc.pk]), {"dialect": "duckdb"})
  assert b"Incomplete UNION" in preview.content and b"Execution is blocked" in preview.content
  assert b"row_number" in preview.content

  # Extend the foreign projection locally, with the default active but
  # incomplete Window Column. It must not be mapped until configured.
  client.post(reverse("targetdataset_add_window_node", args=[bc.pk]),
    {"placement": "union_branch", "branch_id": branch.pk})
  branch.refresh_from_db()
  assert branch.input_node.node_type == "window"
  window = branch.input_node.window
  assert window.input_node_id == foreign.query_root_id
  column = window.columns.get()
  assert column.active and column.configuration_issues
  assert branch.mappings.count() == 1
  assert _metadata_contract(bc) == before
  with pytest.raises(IncompleteUnionConfiguration):
    build_logical_select_for_target(bc)

  # The usual scoped editor may finish the function. An exact compatible
  # alias is mapped automatically; another alias can be mapped explicitly.
  alias = "row_number" if same_name else "branch_row_number"
  response = client.post(reverse("querywindowcolumn_row_edit", args=[window.pk, column.pk]), {
    "output_name": alias, "function": "ROW_NUMBER", "order_by": order.pk,
    "ordinal_position": 1, "active": "on",
  }, HTTP_HX_REQUEST="true")
  assert response.status_code == 200
  column.refresh_from_db()
  assert column.output_name == alias and not column.configuration_issues
  if not same_name:
    assert branch.mappings.count() == 1
    with evolve_union_branch_contract(bc, union.pk):
      QueryUnionBranchMapping.objects.create(branch=branch,
        output_column=union.output_columns.get(output_name="row_number"), input_column_name=alias)
  assert branch.mappings.get(output_column__output_name="row_number").input_column_name == alias
  assert all(item.status == "valid" for item in assess_union_branch_reconciliation(branch).assessments)
  bc.refresh_from_db()
  plan = build_logical_select_for_target(bc)
  assert isinstance(plan, LogicalUnion) and len(plan.selects) == 2
  assert _metadata_contract(bc) == before
  measure_link.refresh_from_db()
  assert measure_link.upstream_target_column_id == row_number.pk
  assert not any(level == "error" for level, message in validate_query_tree_integrity(bc))
  preview = client.get(reverse("targetdataset_sql_preview", args=[bc.pk]), {"dialect": "duckdb"})
  assert b"Incomplete UNION" not in preview.content and b"UNION ALL" in preview.content

  # A second branch can reuse the same local step. Removing just one branch
  # must not remove the shared step or its foreign SELECT input.
  from metadata.models import QuerySelectNode, QueryUnionBranch
  local_node_id = branch.input_node_id
  foreign_root_id = foreign.query_root_id
  with evolve_union_branch_contract(bc, union.pk):
    shared = QueryUnionBranch.objects.create(union_node=union, input_node_id=local_node_id, ordinal_position=3)
    if not same_name:
      QueryUnionBranchMapping.objects.create(branch=shared,
        output_column=union.output_columns.get(output_name="row_number"), input_column_name=alias)
  response = client.post(reverse("queryunionbranch_row_delete", args=[union.pk, shared.pk]), HTTP_HX_REQUEST="true")
  assert response.status_code == 204
  assert not union.branches.filter(pk=shared.pk).exists()
  assert QueryNode.objects.filter(pk=local_node_id).exists()

  # Removing its last consumer prunes the local WINDOW but not the foreign
  # dataset's base SELECT, its details or the published UNION interface.
  response = client.post(reverse("queryunionbranch_row_delete", args=[union.pk, branch.pk]), HTTP_HX_REQUEST="true")
  assert response.status_code == 204
  assert response["HX-Redirect"] == reverse("queryunionbranch_list", args=[union.pk])
  assert union.branches.count() == 1
  assert not QueryNode.objects.filter(pk=local_node_id).exists()
  assert QueryNode.objects.filter(pk=foreign_root_id).exists()
  assert QuerySelectNode.objects.filter(node_id=foreign_root_id).exists()
  foreign.refresh_from_db()
  assert foreign.query_root_id == foreign_root_id
  bc.refresh_from_db()
  assert len(build_logical_select_for_target(bc).selects) == 1
  assert not any(level == "error" for level, message in validate_query_tree_integrity(bc))
  assert _metadata_contract(bc) == before
  measure_link.refresh_from_db()
  assert measure_link.upstream_target_column_id == row_number.pk


@pytest.mark.parametrize("invalid_retained_root", [False, True])
def test_published_union_branch_removal_validates_the_surviving_selects(client, published_union_with_window, invalid_retained_root):
  from metadata.models import QuerySelectNode, QueryUnionBranch
  from metadata.services.query_output_contract_guard import evolve_union_branch_contract
  from metadata.generation.validators import validate_query_tree_integrity

  bc, union, foreign, order, row_number, measure_link = published_union_with_window
  before = _metadata_contract(bc)
  with evolve_union_branch_contract(bc, union.pk):
    branch = QueryUnionBranch.objects.create(union_node=union, input_node=foreign.query_root, ordinal_position=2)
  # Legacy or externally edited metadata can have a SELECT without its detail
  # record. Only the graph retained by a deletion must be structurally valid.
  invalid_node = bc.query_root if invalid_retained_root else foreign.query_root
  QuerySelectNode.objects.filter(node=invalid_node).delete()
  response = client.post(reverse("queryunionbranch_row_delete", args=[union.pk, branch.pk]), HTTP_HX_REQUEST="true")
  if invalid_retained_root:
    assert b"has no select details" in response.content
    assert f"node #{invalid_node.pk}".encode() in response.content
    assert union.branches.filter(pk=branch.pk).exists()
  else:
    assert response.status_code == 204
    assert not union.branches.filter(pk=branch.pk).exists()
    assert not any(level == "error" for level, message in validate_query_tree_integrity(bc))
  assert _metadata_contract(bc) == before
  assert QueryNode.objects.filter(pk=foreign.query_root_id).exists()
  measure_link.refresh_from_db()
  assert measure_link.upstream_target_column_id == row_number.pk


def test_published_union_pending_branch_preserves_schema_and_can_be_removed(published_union_with_window):
  from metadata.models import QueryUnionBranch
  from metadata.rendering.builder import build_logical_select_for_target
  from metadata.services.query_graph_mutation import QueryGraphMutationError
  from metadata.services.query_output_contract_guard import evolve_union_branch_contract

  bc, union, foreign, order, row_number, measure_link = published_union_with_window
  before = _metadata_contract(bc)
  with evolve_union_branch_contract(bc, union.pk):
    pending = QueryUnionBranch.objects.create(union_node=union, input_node=foreign.query_root, ordinal_position=2)
  assert pending.mappings.count() == 1
  with pytest.raises(QueryGraphMutationError):
    with evolve_union_branch_contract(bc, union.pk):
      union.output_columns.filter(output_name="row_number").update(datatype="STRING")
  with pytest.raises(QueryGraphMutationError):
    with evolve_union_branch_contract(bc, union.pk):
      pending.mappings.all().delete()
  assert pending.mappings.count() == 1
  with pytest.raises(QueryGraphMutationError):
    with evolve_union_branch_contract(bc, union.pk):
      union.branches.get(ordinal_position=1).delete()
  assert union.branches.count() == 2
  with evolve_union_branch_contract(bc, union.pk):
    pending.delete()
  assert union.branches.count() == 1
  assert len(build_logical_select_for_target(bc).selects) == 1
  assert _metadata_contract(bc) == before
  measure_link.refresh_from_db()
  assert measure_link.upstream_target_column_id == row_number.pk


def test_published_union_incomplete_branch_cannot_omit_key_mapping(published_union_with_window):
  from metadata.models import QueryUnionBranch
  from metadata.services.query_graph_mutation import QueryGraphMutationError
  from metadata.services.query_output_contract_guard import evolve_union_branch_contract

  bc, union, foreign, order, row_number, measure_link = published_union_with_window
  # The helper's SELECT no longer publishes the key under the required alias.
  TargetColumn.objects.filter(target_dataset=foreign, target_column_name="customer_id").update(target_column_name="other_id")
  with pytest.raises(QueryGraphMutationError, match="customer_id"):
    with evolve_union_branch_contract(bc, union.pk):
      QueryUnionBranch.objects.create(union_node=union, input_node=foreign.query_root, ordinal_position=2)
  assert union.branches.count() == 1


@pytest.mark.parametrize("method", ["post", "delete"])
def test_shared_base_select_detail_cannot_be_deleted_independently(client, published_union_with_window, method):
  from metadata.models import QueryUnionBranch, QuerySelectNode
  from metadata.services.query_output_contract_guard import evolve_union_branch_contract

  bc, union, foreign, order, row_number, measure_link = published_union_with_window
  with evolve_union_branch_contract(bc, union.pk):
    branch = QueryUnionBranch.objects.create(union_node=union, input_node=foreign.query_root, ordinal_position=2)
  root_id = foreign.query_root_id
  detail = QuerySelectNode.objects.get(node_id=root_id)
  delete_url = reverse("queryselectnode_row_delete", args=[root_id, detail.pk])
  page = client.get(reverse("queryselectnode_list", args=[root_id]))
  assert page.status_code == 200
  assert f'hx-delete="{delete_url}"'.encode() not in page.content
  response = getattr(client, method)(delete_url, HTTP_HX_REQUEST="true")
  assert b"Select details belong to the Base select" in response.content
  assert QuerySelectNode.objects.filter(pk=detail.pk, node_id=root_id).exists()
  assert QueryUnionBranch.objects.filter(pk=branch.pk, input_node_id=root_id).exists()
  foreign.refresh_from_db()
  assert foreign.query_root_id == root_id and foreign.query_head_id == root_id


def test_union_output_datatype_display_distinguishes_inference_from_explicit_type(client, published_union_with_window):
  bc, union, foreign, order, row_number, measure_link = published_union_with_window
  inferred = union.output_columns.get(output_name="customer_id")
  explicit = union.output_columns.get(output_name="row_number")
  # Test presentation of both supported metadata configurations without
  # triggering reconciliation as a side effect of preparing the fixture.
  union.output_columns.filter(pk=inferred.pk).update(datatype=None, max_length=None)
  union.output_columns.filter(pk=explicit.pk).update(datatype="BIGINT")
  inferred.refresh_from_db()
  explicit.refresh_from_db()
  assert str(inferred) == f"#{inferred.ordinal_position} customer_id"
  assert str(explicit) == f"#{explicit.ordinal_position} row_number"
  page = client.get(reverse("queryunionoutputcolumn_list", args=[union.pk]))
  assert page.status_code == 200
  assert b"Inferred</span>" in page.content
  assert b"BIGINT" in page.content
  branch = union.branches.first()
  page = client.get(reverse("queryunionbranchmapping_list", args=[branch.pk]))
  assert page.status_code == 200
  assert str(explicit).encode() in page.content
  assert (str(explicit) + " : BIGINT").encode() not in page.content


def test_union_output_column_suggests_next_ordinal(client, published_union_with_window):
  bc, union, foreign, order, row_number, measure_link = published_union_with_window
  highest = max(union.output_columns.values_list("ordinal_position", flat=True))
  url = reverse("queryunionoutputcolumn_row_new", args=[union.pk])
  response = client.get(url, HTTP_HX_REQUEST="true")
  assert response.status_code == 200
  assert response.context["form"]["ordinal_position"].value() == highest + 1
  response = client.get(url, {"ordinal_position": 25}, HTTP_HX_REQUEST="true")
  assert str(response.context["form"]["ordinal_position"].value()) == "25"
  existing = union.output_columns.first()
  response = client.get(reverse("queryunionoutputcolumn_row_edit", args=[union.pk, existing.pk]))
  assert response.context["form"]["ordinal_position"].value() == existing.ordinal_position


def test_shared_select_returns_to_origin_query_builder(client, published_union_with_window):
  from metadata.models import QueryUnionBranch, QuerySelectNode
  from metadata.services.query_output_contract_guard import evolve_union_branch_contract

  bc, union, foreign, order, row_number, measure_link = published_union_with_window
  with evolve_union_branch_contract(bc, union.pk):
    QueryUnionBranch.objects.create(union_node=union, input_node=foreign.query_root, ordinal_position=2)
  node_id = foreign.query_root_id
  detail = QuerySelectNode.objects.get(node_id=node_id)
  suffix = f"?origin_dataset={bc.pk}"
  list_url = reverse("queryselectnode_list", args=[node_id])
  builder_url = reverse("targetdataset_query_builder", args=[bc.pk])
  edit_url = reverse("queryselectnode_row_edit", args=[node_id, detail.pk])
  cancel_url = reverse("queryselectnode_row", args=[node_id, detail.pk])

  builder = client.get(builder_url)
  assert (list_url + suffix).encode() in builder.content
  page = client.get(list_url + suffix)
  assert page.status_code == 200
  assert page.context["scoped_query_dataset_pk"] == foreign.pk
  assert page.context["scoped_parent_url"] == builder_url
  assert b"Editing a shared query node" in page.content
  assert (edit_url + suffix).encode() in page.content
  form = client.get(edit_url + suffix, HTTP_HX_REQUEST="true")
  assert (edit_url + suffix).encode() in form.content
  assert (cancel_url + suffix).encode() in form.content
  row = client.get(cancel_url + suffix, HTTP_HX_REQUEST="true")
  assert (edit_url + suffix).encode() in row.content
  saved = client.post(edit_url + suffix, {"use_dataset_definition": "on"}, HTTP_HX_REQUEST="true")
  assert saved.status_code == 200
  assert (edit_url + suffix).encode() in saved.content
  detail.refresh_from_db()
  assert detail.node_id == node_id
  assert detail.use_dataset_definition is True

  owner_url = reverse("targetdataset_query_builder", args=[foreign.pk])
  unrelated = TargetDataset.objects.get(target_dataset_name="QueryGuard")
  for query in ("", f"?origin_dataset={unrelated.pk}", "?origin_dataset=invalid"):
    direct = client.get(list_url + query)
    assert direct.context["scoped_parent_url"] == owner_url
    assert "scoped_query_owner_label" not in direct.context
