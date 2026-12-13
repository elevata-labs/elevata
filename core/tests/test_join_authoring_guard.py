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

import pytest
from django.urls import reverse

from metadata.generation.validators import validate_semantic_join_integrity
from metadata.models import (
  QueryNode, QuerySelectNode, TargetColumn, TargetColumnInput, TargetDataset,
  TargetDatasetInput, TargetDatasetJoin, TargetDatasetJoinPredicate, TargetSchema,
)
from metadata.rendering.builder import build_logical_select_for_target, _get_plan_output_column_names
from metadata.services.join_authoring_guard import preserve_join_definition_contract, evolve_join_column_contract
from metadata.services.query_contract_column_sync import QueryContractColumnSyncService
from metadata.services.query_graph_mutation import QueryGraphMutationError
from metadata.services.query_output_contract_guard import _metadata_contract


pytestmark = pytest.mark.django_db


@pytest.fixture
def model(client, django_user_model):
  client.force_login(django_user_model.objects.create_superuser(
    username="join_contract_editor", email="join@example.test", password="test",
  ))
  def dataset(layer, name):
    return TargetDataset.objects.create(target_schema=TargetSchema.objects.get(short_name=layer), target_dataset_name=name)
  left = dataset("rawcore", "rc_join_guard_orders")
  right = dataset("rawcore", "rc_join_guard_customer")
  target = dataset("bizcore", "bc_join_guard_orders")
  serving = dataset("serving", "JoinGuardOrders")
  primary = TargetDatasetInput.objects.create(target_dataset=target, upstream_target_dataset=left, role="primary")
  TargetDatasetInput.objects.create(target_dataset=serving, upstream_target_dataset=target, role="primary")
  for position, name in enumerate(("customer_id", "company_id"), 1):
    original = TargetColumn.objects.create(target_dataset=left, target_column_name=name, datatype="INTEGER", ordinal_position=position, nullable=False, system_role="business_key")
    TargetColumn.objects.create(target_dataset=right, target_column_name=name, datatype="INTEGER", ordinal_position=position, nullable=False, system_role="business_key")
    output = TargetColumn.objects.create(target_dataset=target, target_column_name=name, datatype="INTEGER", ordinal_position=position, nullable=False, system_role="business_key")
    TargetColumnInput.objects.create(target_column=output, upstream_target_column=original)
    consumer = TargetColumn.objects.create(target_dataset=serving, target_column_name=name, datatype="INTEGER", ordinal_position=position, nullable=False)
    TargetColumnInput.objects.create(target_column=consumer, upstream_target_column=output)
  return left, right, target, serving, primary


def _enable_select(td):
  node = QueryNode.objects.create(target_dataset=td, node_type="select", name="Base select")
  QuerySelectNode.objects.create(node=node, use_dataset_definition=True)
  td.query_root = node
  td.query_head = node
  td.save(update_fields=("query_root", "query_head"))


def _dataset_edit(client, td, upstreams):
  return client.post(reverse("targetdataset_edit", kwargs={"pk": td.pk}), {
    "target_schema": td.target_schema_id, "target_dataset_name": td.target_dataset_name,
    "combination_mode": td.combination_mode, "incremental_strategy": td.incremental_strategy,
    "sensitivity": td.sensitivity, "active": "on", "upstream_datasets": [d.pk for d in upstreams],
  })


def _join_create(client, td, left, right, *, join_type="left", relationship="n_to_1"):
  return client.post(reverse("targetdatasetjoin_row_create", kwargs={"parent_pk": td.pk}), {
    "left_input": left.pk, "right_input": right.pk, "join_type": join_type,
    "relationship_type": relationship, "join_order": 1,
  }, HTTP_HX_REQUEST="true")


def _predicate_create(client, join, name, position):
  return client.post(reverse("targetdatasetjoinpredicate_row_create", kwargs={"parent_pk": join.pk}), {
    "left_expr": name, "right_expr": name, "operator": "=", "ordinal_position": position,
  }, HTTP_HX_REQUEST="true")


def _assert_pending(td, before, issue):
  td.refresh_from_db()
  assert td.has_incomplete_joins
  assert any(issue in message for message in validate_semantic_join_integrity(td))
  with pytest.raises(ValueError, match="Incomplete or invalid JOIN configuration"):
    build_logical_select_for_target(td)
  QueryContractColumnSyncService().sync_for_dataset(td)
  assert _metadata_contract(td) == before


@pytest.mark.parametrize("custom_query", [False, True])
@pytest.mark.parametrize("join_type", ["left", "inner"])
def test_guided_join_from_normal_dataset_editor_preserves_consumers(client, model, custom_query, join_type):
  left, right, td, serving, primary = model
  if custom_query:
    _enable_select(td)
  before = _metadata_contract(td)
  serving_before = _metadata_contract(serving)
  assert _dataset_edit(client, td, [left, right]).status_code == 302
  new_input = td.input_links.get(upstream_target_dataset=right)
  _assert_pending(td, before, "no join definitions")
  # The new dataset must not silently become the existing base input.
  _join_create(client, td, new_input, primary, join_type=join_type)
  assert not td.joins.exists()
  _join_create(client, td, primary, new_input, join_type=join_type)
  join = td.joins.get()
  _assert_pending(td, before, "no predicates")
  _predicate_create(client, join, "customer_id", 1)
  assert join.predicates.count() == 1
  assert not td.has_incomplete_joins
  assert _metadata_contract(td) == before
  _predicate_create(client, join, "company_id", 2)
  assert join.predicates.count() == 2
  assert not td.has_incomplete_joins
  assert not validate_semantic_join_integrity(td)
  assert _get_plan_output_column_names(build_logical_select_for_target(td)) == ["customer_id", "company_id"]
  assert _metadata_contract(td) == before
  assert _metadata_contract(serving) == serving_before
  # A matching component can be removed while a valid condition remains.
  pred = join.predicates.get(ordinal_position=2)
  response = client.post(reverse("targetdatasetjoinpredicate_row_delete", kwargs={"parent_pk": join.pk, "pk": pred.pk}), HTTP_HX_REQUEST="true")
  assert response.get("HX-Reswap") != "none", response.content.decode()
  assert join.predicates.count() == 1
  pred = join.predicates.get()
  response = client.post(reverse("targetdatasetjoinpredicate_row_delete", kwargs={"parent_pk": join.pk, "pk": pred.pk}), HTTP_HX_REQUEST="true")
  assert "retain at least one predicate" in response.content.decode()
  assert join.predicates.count() == 1
  assert _metadata_contract(td) == before
  # The regular dataset editor must not bypass the same protection via M2M.set.
  _dataset_edit(client, td, [right])
  assert td.input_links.filter(pk=primary.pk).exists()
  assert td.joins.filter(pk=join.pk).exists()
  assert _metadata_contract(td) == before


@pytest.mark.parametrize("join_type,relationship", [("left", "1_to_n"), ("left", "n_to_m"), ("left", ""), ("right", "n_to_1"), ("full", "1_to_1"), ("cross", "")])
def test_new_grain_changing_join_rolls_back(client, model, join_type, relationship):
  left, right, td, _, primary = model
  before = _metadata_contract(td)
  _dataset_edit(client, td, [left, right])
  new_input = td.input_links.get(upstream_target_dataset=right)
  _join_create(client, td, primary, new_input, join_type=join_type, relationship=relationship)
  assert not td.joins.exists()
  _assert_pending(td, before, "no join definitions")
  # Cancelling the not-yet-connected input restores the valid original model.
  _dataset_edit(client, td, [left])
  assert list(td.input_links.values_list("pk", flat=True)) == [primary.pk]
  assert not td.has_incomplete_joins
  assert _metadata_contract(td) == before


def test_declared_cardinality_accepts_alternative_non_key_column(model):
  left, right, td, _, primary = model
  for dataset in (left, right):
    TargetColumn.objects.create(target_dataset=dataset, target_column_name="alternate_code",
      datatype="STRING", ordinal_position=3, nullable=False)
  before = _metadata_contract(td)
  with preserve_join_definition_contract(td):
    new_input = TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=right, role="enrichment")
    join = TargetDatasetJoin.objects.create(target_dataset=td, left_input=primary, right_input=new_input, relationship_type="n_to_1", join_type="left")
    TargetDatasetJoinPredicate.objects.create(join=join, left_expr="alternate_code", right_expr="alternate_code", ordinal_position=1)
  assert not td.has_incomplete_joins
  assert _metadata_contract(td) == before


def test_shared_select_cannot_be_changed_through_join_authoring(model):
  left, right, td, serving, _ = model
  _enable_select(td)
  serving.query_root = td.query_root
  serving.query_head = td.query_root
  serving.save(update_fields=("query_root", "query_head"))
  with pytest.raises(QueryGraphMutationError, match="another query graph"):
    with preserve_join_definition_contract(td):
      td.upstream_datasets.add(right)
  assert not td.input_links.filter(upstream_target_dataset=right).exists()


def test_ordinary_modeling_without_consumers_retains_cross_join(model):
  _, right, td, serving, primary = model
  serving.delete()
  with preserve_join_definition_contract(td):
    new_input = TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=right, role="enrichment")
    TargetDatasetJoin.objects.create(target_dataset=td, left_input=primary, right_input=new_input, join_type="cross")
  assert not td.has_incomplete_joins
  assert build_logical_select_for_target(td).joins[0].join_type == "cross"


def test_pending_join_blocks_column_edit_and_preserves_identity(client, model):
  left, right, td, _, _ = model
  before = _metadata_contract(td)
  _dataset_edit(client, td, [left, right])
  output = td.target_columns.get(target_column_name="company_id")
  response = client.post(reverse("targetcolumn_row_toggle", kwargs={"parent_pk": td.pk, "pk": output.pk}), {"field": "active"}, HTTP_HX_REQUEST="true")
  assert "pending JOIN configuration" in response.content.decode()
  output.refresh_from_db()
  assert output.active
  assert _metadata_contract(td) == before


def test_existing_non_key_join_remains_valid_without_authoring_guard(model):
  left, right, td, _, primary = model
  new_input = TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=right, role="enrichment")
  join = TargetDatasetJoin.objects.create(target_dataset=td, left_input=primary, right_input=new_input, relationship_type="n_to_1", join_type="left")
  TargetDatasetJoinPredicate.objects.create(join=join, left_expr="customer_id", right_expr="customer_id", ordinal_position=1)
  assert not td.has_incomplete_joins
  assert not validate_semantic_join_integrity(td)
  assert build_logical_select_for_target(td).joins


def test_supported_definition_rejects_explicit_base_select(client, model):
  left, right, target, serving, primary = model
  _enable_select(target)
  target.query_root.select.use_dataset_definition = False
  target.query_root.select.save(update_fields=("use_dataset_definition",))

  response = _dataset_edit(client, target, [left, right])

  assert response.status_code == 302
  assert not target.input_links.filter(upstream_target_dataset=right).exists()
  response = client.get(response.url)
  assert response.status_code == 200
  messages = [str(m) for m in response.context["messages"]]
  assert any("explicit Base SELECT projection" in m for m in messages)


def test_supported_definition_rejects_aggregate_with_specific_message(client, model):
  left, right, target, serving, primary = model
  _enable_select(target)
  aggregate = QueryNode.objects.create(target_dataset=target, node_type="aggregate", name="Aggregate")
  target.query_head = aggregate
  target.save(update_fields=("query_head",))
  response = _dataset_edit(client, target, [left, right])
  assert response.status_code == 302
  assert not target.input_links.filter(upstream_target_dataset=right).exists()
  response = client.get(response.url)
  assert response.status_code == 200
  assert any("unsupported 'aggregate' operator" in str(m) for m in response.context["messages"])


def _add_filter(td, column_name):
  from metadata.models import QueryFilterNode
  node = QueryNode.objects.create(target_dataset=td, node_type="filter", name="Filter")
  detail = QueryFilterNode.objects.create(node=node, input_node=td.query_head, predicate={
    "version": 1, "expression": {"type": "comparison", "operator": "=",
      "left": {"type": "column", "name": column_name},
      "right": {"type": "literal", "value": 1}},
  })
  td.query_head = node
  td.save(update_fields=("query_head",))
  return detail


def _add_window(td, order_column):
  from metadata.models import QueryWindowNode, QueryWindowColumn, OrderByExpression, OrderByItem
  node = QueryNode.objects.create(target_dataset=td, node_type="window", name="Window")
  detail = QueryWindowNode.objects.create(node=node, input_node=td.query_head)
  order = OrderByExpression.objects.create(target_dataset=td, name="By source column")
  OrderByItem.objects.create(order_by=order, input_column_name=order_column, ordinal_position=1)
  QueryWindowColumn.objects.create(window_node=detail, output_name="row_number",
    function="ROW_NUMBER", ordinal_position=1, active=True, order_by=order)
  td.query_head = node
  td.save(update_fields=("query_head",))
  QueryContractColumnSyncService().sync_for_dataset(td)
  return detail


@pytest.mark.parametrize("operators", [("filter",), ("window",), ("filter", "window", "filter")])
@pytest.mark.parametrize("expression_owner", [None, "column", "link"])
def test_compatible_join_through_local_filter_window_chain(client, model, operators, expression_owner):
  left, right, td, serving, primary = model
  # A non-projected base input remains available to FILTER/WINDOW. A same-named
  # enrichment column must not change its origin.
  for upstream in (left, right):
    TargetColumn.objects.create(target_dataset=upstream, target_column_name="source_flag",
      datatype="INTEGER", ordinal_position=3, nullable=False)
  if expression_owner:
    column = td.target_columns.get(target_column_name="company_id")
    owner = column if expression_owner == "column" else column.input_links.get()
    owner.portable_expression = {"version": 1, "expression": {
      "type": "cast", "expression": {"type": "column", "name": "company_id"},
      "target_type": "INTEGER",
    }}
    owner.save(update_fields=("portable_expression",))
  _enable_select(td)
  for op in operators:
    if op == "filter":
      _add_filter(td, "source_flag")
    else:
      _add_window(td, "source_flag")
  td.refresh_from_db()
  before = _metadata_contract(td)
  serving_before = _metadata_contract(serving)
  expected = _get_plan_output_column_names(build_logical_select_for_target(td))
  nodes = list(td.query_nodes.order_by("pk").values_list("pk", "node_type"))
  head_id = td.query_head_id
  assert _dataset_edit(client, td, [left, right]).status_code == 302
  new_input = td.input_links.get(upstream_target_dataset=right)
  _assert_pending(td, before, "no join definitions")
  _join_create(client, td, primary, new_input, relationship="1_to_n")
  assert not td.joins.exists()
  _join_create(client, td, primary, new_input)
  join = td.joins.get()
  _assert_pending(td, before, "no predicates")
  _predicate_create(client, join, "customer_id", 1)
  td.refresh_from_db()
  assert join.predicates.count() == 1
  assert not td.has_incomplete_joins
  assert _get_plan_output_column_names(build_logical_select_for_target(td)) == expected
  assert _metadata_contract(td) == before
  assert _metadata_contract(serving) == serving_before
  assert td.query_head_id == head_id
  assert list(td.query_nodes.order_by("pk").values_list("pk", "node_type")) == nodes
  client.post(reverse("targetdatasetjoin_row_delete", kwargs={"parent_pk": td.pk, "pk": join.pk}), HTTP_HX_REQUEST="true")
  assert not td.joins.exists()
  _dataset_edit(client, td, [left])
  td.refresh_from_db()
  assert not td.has_incomplete_joins
  assert _get_plan_output_column_names(build_logical_select_for_target(td)) == expected
  assert _metadata_contract(td) == before
  assert _metadata_contract(serving) == serving_before


@pytest.mark.parametrize("operator", ["filter", "window"])
def test_hidden_query_input_prevents_join_removal(model, operator):
  left, right, td, serving, primary = model
  TargetColumn.objects.create(target_dataset=right, target_column_name="right_only",
    datatype="INTEGER", ordinal_position=3, nullable=False)
  new_input = TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=right, role="enrichment")
  join = TargetDatasetJoin.objects.create(target_dataset=td, left_input=primary, right_input=new_input, relationship_type="n_to_1", join_type="left")
  TargetDatasetJoinPredicate.objects.create(join=join, left_expr="customer_id", right_expr="customer_id", ordinal_position=1)
  _enable_select(td)
  if operator == "filter":
    _add_filter(td, "right_only")
  else:
    _add_window(td, "right_only")
  before = _metadata_contract(td)
  with pytest.raises(QueryGraphMutationError, match="unambiguous connected upstream origin"):
    with preserve_join_definition_contract(td):
      join.delete()
  assert td.joins.count() == 1
  assert _metadata_contract(td) == before


def test_successful_join_retry_clears_inline_warning(client, model):
  left, right, td, _, primary = model
  _dataset_edit(client, td, [left, right])
  new_input = td.input_links.get(upstream_target_dataset=right)
  clear = '<div id="grid-feedback-inline" hx-swap-oob="innerHTML"></div>'
  rejected = _join_create(client, td, primary, new_input, relationship="1_to_n")
  assert rejected["HX-Reswap"] == "none"
  assert "changes Grain" in rejected.content.decode()
  assert clear not in rejected.content.decode()
  assert not td.joins.exists()
  accepted = _join_create(client, td, primary, new_input)
  assert accepted.status_code == 200
  assert clear in accepted.content.decode()
  join = td.joins.get()
  assert join.relationship_type == "n_to_1"
  assert "Missing predicates" in accepted.content.decode()
  invalid = _predicate_create(client, join, "unknown_input_column", 1)
  assert clear not in invalid.content.decode()
  assert not join.predicates.exists()
  valid = _predicate_create(client, join, "customer_id", 1)
  assert clear in valid.content.decode()
  assert join.predicates.count() == 1


@pytest.mark.parametrize("custom_query", [False, True])
@pytest.mark.parametrize("relationship", ["n_to_1", "1_to_1"])
def test_unused_terminal_left_join_can_be_removed(client, model, custom_query, relationship):
  left, right, td, serving, primary = model
  if custom_query:
    _enable_select(td)
  before = _metadata_contract(td)
  serving_before = _metadata_contract(serving)
  _dataset_edit(client, td, [left, right])
  new_input = td.input_links.get(upstream_target_dataset=right)
  _join_create(client, td, primary, new_input, relationship=relationship)
  join = td.joins.get()
  _predicate_create(client, join, "customer_id", 1)
  response = client.post(reverse("targetdatasetjoin_row_delete", kwargs={"parent_pk": td.pk, "pk": join.pk}), HTTP_HX_REQUEST="true")
  assert response.status_code == 200
  assert not td.joins.exists()
  assert td.input_links.filter(pk=new_input.pk).exists()
  _assert_pending(td, before, "no join definitions")
  _dataset_edit(client, td, [left])
  td.refresh_from_db()
  assert not td.has_incomplete_joins
  assert _get_plan_output_column_names(build_logical_select_for_target(td)) == ["customer_id", "company_id"]
  assert _metadata_contract(td) == before
  assert _metadata_contract(serving) == serving_before


def test_inner_join_removal_is_blocked(client, model):
  left, right, td, _, primary = model
  _dataset_edit(client, td, [left, right])
  new_input = td.input_links.get(upstream_target_dataset=right)
  _join_create(client, td, primary, new_input, join_type="inner")
  join = td.joins.get()
  _predicate_create(client, join, "customer_id", 1)
  before = _metadata_contract(td)
  response = client.post(reverse("targetdatasetjoin_row_delete", kwargs={"parent_pk": td.pk, "pk": join.pk}), HTTP_HX_REQUEST="true")
  assert "terminal LEFT JOIN" in response.content.decode()
  assert td.joins.filter(pk=join.pk).exists()
  assert join.predicates.count() == 1
  assert _metadata_contract(td) == before


@pytest.mark.parametrize("calculated", [False, True])
def test_projected_right_input_blocks_join_removal(model, calculated):
  left, right, td, _, primary = model
  new_input = TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=right, role="enrichment")
  join = TargetDatasetJoin.objects.create(target_dataset=td, left_input=primary, right_input=new_input, relationship_type="n_to_1", join_type="left")
  TargetDatasetJoinPredicate.objects.create(join=join, left_expr="customer_id", right_expr="customer_id", ordinal_position=1)
  output = td.target_columns.get(target_column_name="company_id")
  link = output.input_links.get()
  link.upstream_target_column = right.target_columns.get(target_column_name="company_id")
  link.save(update_fields=("upstream_target_column",))
  if calculated:
    output.portable_expression = {"version": 1, "expression": {
      "type": "cast", "expression": {"type": "column", "name": "company_id"},
      "target_type": "INTEGER",
    }}
    output.save(update_fields=("portable_expression",))
  before = _metadata_contract(td)
  with pytest.raises(QueryGraphMutationError, match="lose its existing input origin"):
    with preserve_join_definition_contract(td):
      join.delete()
  assert td.joins.count() == 1
  assert _metadata_contract(td) == before


def _complete_enrichment(client, model):
  left, right, td, serving, primary = model
  source = TargetColumn.objects.create(target_dataset=right, target_column_name="model_label",
    datatype="INTEGER", ordinal_position=3, nullable=False)
  _dataset_edit(client, td, [left, right])
  enrichment = td.input_links.get(upstream_target_dataset=right)
  _join_create(client, td, primary, enrichment)
  join = td.joins.get()
  _predicate_create(client, join, "customer_id", 1)
  td.refresh_from_db()
  assert not td.has_incomplete_joins
  return source, join


@pytest.mark.parametrize("operator", [None, "filter", "window"])
def test_join_attribute_evolution_through_column_editor(client, model, operator):
  left, right, td, serving, primary = model
  if operator:
    _enable_select(td)
    if operator == "filter":
      _add_filter(td, "customer_id")
    else:
      _add_window(td, "customer_id")
  source, join = _complete_enrichment(client, model)
  serving_before = _metadata_contract(serving)
  before_ids = set(td.target_columns.values_list("pk", flat=True))
  ordinal = max(td.target_columns.values_list("ordinal_position", flat=True)) + 1
  response = client.post(reverse("targetcolumn_row_create", kwargs={"parent_pk": td.pk}), {
    "target_column_name": "model_label", "ordinal_position": ordinal,
    "upstream_columns": [source.pk], "datatype": "INTEGER", "nullable": "on",
    "lineage_origin": "direct", "pii_level": "none", "sensitivity": "public", "active": "on",
  }, HTTP_HX_REQUEST="true")
  assert response.status_code == 200
  assert response.get("HX-Reswap") != "none", response.content.decode()
  attribute = td.target_columns.get(target_column_name="model_label")
  assert attribute.input_links.get().upstream_target_column_id == source.pk
  assert attribute.nullable
  # A stale NOT NULL declaration cannot be saved unchanged. The author
  # explicitly widens the contract or provides a replacement expression.
  TargetColumn.objects.filter(pk=attribute.pk).update(nullable=False)
  invalid = client.post(reverse("targetcolumn_row_edit", kwargs={"parent_pk": td.pk, "pk": attribute.pk}), {
    "target_column_name": attribute.target_column_name, "ordinal_position": ordinal,
    "upstream_columns": [source.pk], "datatype": "INTEGER",
    "lineage_origin": "direct", "pii_level": "none", "sensitivity": "public", "active": "on",
  }, HTTP_HX_REQUEST="true")
  assert "This direct projection may contain NULL" in invalid.content.decode()
  attribute.refresh_from_db()
  assert not attribute.nullable
  response = client.post(reverse("targetcolumn_row_edit", kwargs={"parent_pk": td.pk, "pk": attribute.pk}), {
    "target_column_name": attribute.target_column_name, "ordinal_position": ordinal,
    "upstream_columns": [source.pk], "datatype": "INTEGER", "nullable": "on",
    "lineage_origin": "direct", "pii_level": "none", "sensitivity": "public", "active": "on",
  }, HTTP_HX_REQUEST="true")
  assert response.status_code == 200
  assert response.get("HX-Reswap") != "none", response.content.decode()
  attribute.refresh_from_db()
  assert attribute.nullable
  assert not source.nullable
  meta = client.get(reverse("targetcolumn_upstream_meta"), {"upstream_column_id": source.pk, "target_dataset_id": td.pk})
  assert meta.json()["nullable"] is True
  assert set(td.target_columns.values_list("pk", flat=True)) == before_ids | {attribute.pk}
  td.refresh_from_db()
  assert "model_label" in _get_plan_output_column_names(build_logical_select_for_target(td))
  assert _metadata_contract(serving) == serving_before
  response = client.post(reverse("targetdatasetjoin_row_delete", kwargs={"parent_pk": td.pk, "pk": join.pk}), HTTP_HX_REQUEST="true")
  assert response.get("HX-Reswap") == "none"
  assert td.joins.filter(pk=join.pk).exists()
  # A separate column input editor must not bypass the binding contract.
  link = attribute.input_links.get()
  response = client.post(reverse("targetcolumninput_row_toggle", kwargs={"parent_pk": attribute.pk, "pk": link.pk}), {"field": "active"}, HTTP_HX_REQUEST="true")
  assert response.get("HX-Reswap") == "none"
  link.refresh_from_db()
  assert link.active
  consumer_column = TargetColumn.objects.create(target_dataset=serving, target_column_name="Model Label",
    datatype="INTEGER", nullable=True, ordinal_position=3)
  TargetColumnInput.objects.create(target_column=consumer_column, upstream_target_column=attribute)
  response = client.post(reverse("targetcolumn_row_toggle", kwargs={"parent_pk": td.pk, "pk": attribute.pk}), {"field": "active"}, HTTP_HX_REQUEST="true")
  assert response.get("HX-Reswap") == "none"
  attribute.refresh_from_db()
  assert attribute.active
  client.post(reverse("targetcolumn_row_delete", kwargs={"parent_pk": td.pk, "pk": attribute.pk}), HTTP_HX_REQUEST="true")
  assert td.target_columns.filter(pk=attribute.pk).exists()
  consumer_column.delete()
  response = client.post(reverse("targetcolumn_row_delete", kwargs={"parent_pk": td.pk, "pk": attribute.pk}), HTTP_HX_REQUEST="true")
  assert response.get("HX-Reswap") != "none", response.content.decode()
  assert set(td.target_columns.values_list("pk", flat=True)) == before_ids
  assert _metadata_contract(serving) == serving_before
  client.post(reverse("targetdatasetjoin_row_delete", kwargs={"parent_pk": td.pk, "pk": join.pk}), HTTP_HX_REQUEST="true")
  assert not td.joins.exists()
  _dataset_edit(client, td, [left])
  td.refresh_from_db()
  assert not td.has_incomplete_joins
  assert "model_label" not in _get_plan_output_column_names(build_logical_select_for_target(td))


@pytest.mark.parametrize("operator", ["filter", "window"])
def test_join_attribute_needed_by_query_cannot_be_removed_or_disabled(client, model, operator):
  left, right, td, _, primary = model
  source, join = _complete_enrichment(client, model)
  with evolve_join_column_contract(td):
    attribute = TargetColumn.objects.create(target_dataset=td, target_column_name="model_label",
      datatype="INTEGER", ordinal_position=3, nullable=True)
    TargetColumnInput.objects.create(target_column=attribute, upstream_target_column=source)
  _enable_select(td)
  if operator == "filter":
    _add_filter(td, "model_label")
  else:
    _add_window(td, "model_label")
  td.refresh_from_db()
  before = _metadata_contract(td)
  for action, data in (("row_delete", {}), ("row_toggle", {"field": "active"})):
    response = client.post(reverse(f"targetcolumn_{action}", kwargs={"parent_pk": td.pk, "pk": attribute.pk}), data, HTTP_HX_REQUEST="true")
    assert response.get("HX-Reswap") == "none"
    assert _metadata_contract(td) == before


def test_join_attribute_cannot_shadow_existing_hidden_filter_input(client, model):
  left, right, td, _, primary = model
  source, join = _complete_enrichment(client, model)
  TargetColumn.objects.create(target_dataset=left, target_column_name="model_label", datatype="INTEGER",
    ordinal_position=3, nullable=False)
  _enable_select(td)
  _add_filter(td, "model_label")
  before = _metadata_contract(td)
  with pytest.raises(QueryGraphMutationError, match="FILTER and WINDOW input origins"):
    with evolve_join_column_contract(td):
      attribute = TargetColumn.objects.create(target_dataset=td, target_column_name="model_label",
        datatype="INTEGER", ordinal_position=3, nullable=True)
      TargetColumnInput.objects.create(target_column=attribute, upstream_target_column=source)
  assert _metadata_contract(td) == before


@pytest.mark.parametrize("operator", [None, "filter", "window"])
def test_compatible_matching_modification(client, model, operator):
  left, right, td, serving, primary = model
  if operator:
    _enable_select(td)
    if operator == "filter":
      _add_filter(td, "customer_id")
    else:
      _add_window(td, "customer_id")
  source, join = _complete_enrichment(client, model)
  before = _metadata_contract(td)
  consumer_before = _metadata_contract(serving)
  with preserve_join_definition_contract(td):
    join.join_type = "inner"
    join.relationship_type = "1_to_1"
    join.save(update_fields=("join_type", "relationship_type"))
  with preserve_join_definition_contract(td):
    predicate = join.predicates.get()
    predicate.left_expr = "company_id"
    predicate.right_expr = "company_id"
    predicate.save(update_fields=("left_expr", "right_expr"))
  with preserve_join_definition_contract(td):
    join.join_type = "left"
    join.relationship_type = "n_to_1"
    join.save(update_fields=("join_type", "relationship_type"))
  assert not td.has_incomplete_joins
  assert _metadata_contract(td) == before
  assert _metadata_contract(serving) == consumer_before
  with pytest.raises(QueryGraphMutationError, match="multiplicity|multiply|Grain"):
    with preserve_join_definition_contract(td):
      join.relationship_type = "1_to_n"
      join.save(update_fields=("relationship_type",))
  join.refresh_from_db()
  assert join.relationship_type == "n_to_1"


def test_matching_change_protects_right_identity(client, model):
  left, right, td, serving, primary = model
  source, join = _complete_enrichment(client, model)
  output = td.target_columns.get(target_column_name="company_id")
  link = output.input_links.get()
  link.upstream_target_column = right.target_columns.get(target_column_name="company_id")
  link.save(update_fields=("upstream_target_column",))
  before = _metadata_contract(td)
  with pytest.raises(QueryGraphMutationError, match="identity column"):
    with preserve_join_definition_contract(td):
      join.join_type = "inner"
      join.save(update_fields=("join_type",))
  join.refresh_from_db()
  assert join.join_type == "left"
  assert _metadata_contract(td) == before


def test_inner_to_left_protects_non_nullable_right_attribute(client, model):
  left, right, td, serving, primary = model
  source, join = _complete_enrichment(client, model)
  with preserve_join_definition_contract(td):
    join.join_type = "inner"
    join.save(update_fields=("join_type",))
  attribute = TargetColumn.objects.create(target_dataset=td, target_column_name="model_label",
    datatype="INTEGER", nullable=False, ordinal_position=3)
  TargetColumnInput.objects.create(target_column=attribute, upstream_target_column=source)
  before = _metadata_contract(td)
  with pytest.raises(QueryGraphMutationError, match="non-nullable column"):
    with preserve_join_definition_contract(td):
      join.join_type = "left"
      join.save(update_fields=("join_type",))
  join.refresh_from_db()
  assert join.join_type == "inner"
  assert _metadata_contract(td) == before


def test_join_predicate_suggests_next_ordinal(client, model):
  left, right, td, serving, primary = model
  _dataset_edit(client, td, [left, right])
  enrichment = td.input_links.get(upstream_target_dataset=right)
  _join_create(client, td, primary, enrichment)
  join = td.joins.get()
  url = reverse("targetdatasetjoinpredicate_row_new", args=[join.pk])
  response = client.get(url, HTTP_HX_REQUEST="true")
  assert response.status_code == 200
  assert response.context["form"]["ordinal_position"].value() == 1
  _predicate_create(client, join, "customer_id", 4)
  existing = join.predicates.get()
  response = client.get(url, HTTP_HX_REQUEST="true")
  assert response.context["form"]["ordinal_position"].value() == 5
  response = client.get(url, {"ordinal_position": 25}, HTTP_HX_REQUEST="true")
  assert str(response.context["form"]["ordinal_position"].value()) == "25"
  response = client.get(reverse("targetdatasetjoinpredicate_row_edit", args=[join.pk, existing.pk]))
  assert response.context["form"]["ordinal_position"].value() == 4


@pytest.mark.parametrize("consumer_nullabilities, indirect_nullable, allowed", [
  ([False], None, False),
  ([True], None, True),
  ([True, False], None, False),
  ([True, True], None, True),
  ([True], False, False),
  ([True], True, True),
])
def test_join_nullability_correction_respects_all_consumer_contracts(
    client, model, consumer_nullabilities, indirect_nullable, allowed):
  left, right, td, serving, primary = model
  source, join = _complete_enrichment(client, model)
  _enable_select(td)
  ordinal = max(td.target_columns.values_list("ordinal_position", flat=True)) + 1
  with evolve_join_column_contract(td):
    attribute = TargetColumn.objects.create(target_dataset=td, target_column_name="model_label",
      datatype="INTEGER", ordinal_position=ordinal, nullable=True)
    TargetColumnInput.objects.create(target_column=attribute, upstream_target_column=source)
  TargetColumn.objects.filter(pk=attribute.pk).update(nullable=False)
  consumers = []
  for index, nullable in enumerate(consumer_nullabilities):
    if index == 0:
      dataset = serving
    else:
      dataset = TargetDataset.objects.create(target_schema=serving.target_schema,
        target_dataset_name=f"JoinGuardConsumer{index}")
      TargetDatasetInput.objects.create(target_dataset=dataset, upstream_target_dataset=td, role="primary")
    column = TargetColumn.objects.create(target_dataset=dataset, target_column_name="Model Label",
      datatype="INTEGER", nullable=nullable, ordinal_position=3)
    TargetColumnInput.objects.create(target_column=column, upstream_target_column=attribute)
    consumers.append(column)
  if indirect_nullable is not None:
    dataset = TargetDataset.objects.create(target_schema=serving.target_schema,
      target_dataset_name="JoinGuardIndirectConsumer")
    TargetDatasetInput.objects.create(target_dataset=dataset, upstream_target_dataset=serving, role="primary")
    column = TargetColumn.objects.create(target_dataset=dataset, target_column_name="Indirect Label",
      datatype="INTEGER", nullable=indirect_nullable, ordinal_position=1)
    TargetColumnInput.objects.create(target_column=column, upstream_target_column=consumers[0])
    consumers.append(column)
  consumer_contracts = {c.target_dataset_id: _metadata_contract(c.target_dataset) for c in consumers}
  before = _metadata_contract(td)
  response = client.post(reverse("targetcolumn_row_edit", kwargs={"parent_pk": td.pk, "pk": attribute.pk}), {
    "target_column_name": attribute.target_column_name, "ordinal_position": ordinal,
    "upstream_columns": [source.pk], "datatype": "INTEGER", "nullable": "on",
    "lineage_origin": "direct", "pii_level": "none", "sensitivity": "public", "active": "on",
  }, HTTP_HX_REQUEST="true")
  attribute.refresh_from_db()
  assert attribute.nullable is allowed, response.content.decode()
  if not allowed:
    assert response.get("HX-Reswap") == "none"
    assert _metadata_contract(td) == before
  else:
    assert response.get("HX-Reswap") != "none", response.content.decode()
  for column in consumers:
    assert _metadata_contract(column.target_dataset) == consumer_contracts[column.target_dataset_id]
  source.refresh_from_db()
  assert source.nullable is False


@pytest.mark.parametrize("hierarchy_key", [False, True])
def test_join_nullability_respects_semantic_contract_boundary(client, model, hierarchy_key):
  import json
  from metadata.models import SemanticHierarchy, SemanticHierarchyLevel
  from metadata.services.semantic_dimensions import initialize_semantic_dimension
  from metadata.services.semantic_validation import validate_semantic_dimension

  left, right, td, serving, primary = model
  source, join = _complete_enrichment(client, model)
  _enable_select(td)
  _add_window(td, "customer_id")
  ordinal = max(td.target_columns.values_list("ordinal_position", flat=True)) + 1
  with evolve_join_column_contract(td):
    attribute = TargetColumn.objects.create(target_dataset=td, target_column_name="model_label",
      datatype="INTEGER", ordinal_position=ordinal, nullable=True)
    TargetColumnInput.objects.create(target_column=attribute, upstream_target_column=source)
  # Reproduce historical metadata that was authored before the direct JOIN check.
  TargetColumn.objects.filter(pk=attribute.pk).update(nullable=False)
  output = TargetColumn.objects.create(target_dataset=serving, target_column_name="Model Label",
    datatype="INTEGER", nullable=not hierarchy_key, ordinal_position=3)
  TargetColumnInput.objects.create(target_column=output, upstream_target_column=attribute)
  dimension = initialize_semantic_dimension(name="Product", source_dataset=serving,
    key_column_ids=[serving.target_columns.get(target_column_name="customer_id").pk],
    attribute_column_ids=[output.pk])
  hierarchy = SemanticHierarchy.objects.create(dimension=dimension, name="Product hierarchy")
  level = SemanticHierarchyLevel.objects.create(hierarchy=hierarchy, name="Model", ordinal_position=1,
    label_column=output)
  # Attribute + label may be nullable. Only actual level keys require NOT NULL.
  level.key_components.create(target_column=output if hierarchy_key else
    serving.target_columns.get(target_column_name="customer_id"))
  if hierarchy_key:
    # Simulate a pre-existing invalid contract without bypassing normal authoring
    # during creation of the otherwise valid hierarchy.
    TargetColumn.objects.filter(pk=output.pk).update(nullable=True)
    output.refresh_from_db()
  before = _metadata_contract(td)
  payload = {"target_column_name": attribute.target_column_name, "ordinal_position": ordinal,
    "upstream_columns": [source.pk], "datatype": "INTEGER", "nullable": "on",
    "lineage_origin": "direct", "pii_level": "none", "sensitivity": "public", "active": "on"}
  url = reverse("targetcolumn_row_edit", kwargs={"parent_pk": td.pk, "pk": attribute.pk})
  response = client.post(url, payload, HTTP_HX_REQUEST="true")
  attribute.refresh_from_db()
  if not hierarchy_key:
    assert attribute.nullable, response.content.decode()
    assert validate_semantic_dimension(dimension).valid
    return

  assert not attribute.nullable
  assert response.get("HX-Reswap") == "none"
  assert "Hierarchy level key" in response.content.decode()
  assert _metadata_contract(td) == before
  assert "HIERARCHY_KEY_NULLABLE" in {issue.code for issue in validate_semantic_dimension(dimension).issues}
  # Repair the existing NOT NULL contract with an explicit replacement
  # expression; the author owns its result, not a SQL-nullability analyzer.
  payload.pop("nullable")
  payload["portable_expression_editor"] = json.dumps({"version": 1, "expression": {
    "type": "coalesce", "parts": [{"type": "column", "name": source.target_column_name},
                                  {"type": "literal", "value": -1}],
  }})
  repaired = client.post(url, payload, HTTP_HX_REQUEST="true")
  attribute.refresh_from_db()
  assert attribute.portable_expression is not None, repaired.content.decode()
  assert not attribute.nullable
  assert attribute.input_links.get().upstream_target_column_id == source.pk
  assert attribute.pk == output.input_links.get().upstream_target_column_id
  # Now the existing Serving key can be repaired, without changing its identity.
  serving_response = client.post(reverse("targetcolumn_row_toggle", kwargs={"parent_pk": serving.pk, "pk": output.pk}),
    {"field": "nullable"}, HTTP_HX_REQUEST="true")
  output.refresh_from_db()
  assert not output.nullable, serving_response.content.decode()
  assert validate_semantic_dimension(dimension).valid
  assert dimension.attributes.filter(target_column=output).exists()
  assert level.key_components.filter(target_column=output).exists()
  # The same toggle may not subsequently widen the required semantic key.
  blocked = client.post(reverse("targetcolumn_row_toggle", kwargs={"parent_pk": serving.pk, "pk": output.pk}),
    {"field": "nullable"}, HTTP_HX_REQUEST="true")
  assert blocked.get("HX-Reswap") == "none"
  output.refresh_from_db()
  assert not output.nullable


def test_nullable_toggle_cannot_strengthen_a_direct_outer_join_projection(client, model):
  left, right, td, serving, primary = model
  source, join = _complete_enrichment(client, model)
  attribute = TargetColumn.objects.create(target_dataset=td, target_column_name="model_label",
    datatype="INTEGER", ordinal_position=3, nullable=True)
  TargetColumnInput.objects.create(target_column=attribute, upstream_target_column=source)
  response = client.post(reverse("targetcolumn_row_toggle", kwargs={"parent_pk": td.pk, "pk": attribute.pk}),
    {"field": "nullable"}, HTTP_HX_REQUEST="true")
  assert response.get("HX-Reswap") == "none"
  assert "This direct projection may contain NULL" in response.content.decode()
  attribute.refresh_from_db()
  assert attribute.nullable
