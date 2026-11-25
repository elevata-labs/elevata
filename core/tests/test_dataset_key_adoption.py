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

from unittest.mock import patch

import pytest
from django.contrib.auth import get_user_model
from django.core.exceptions import ValidationError
from django.test import override_settings
from django.urls import reverse

from metadata.models import (
  QueryFilterNode, QueryNode, QuerySelectNode, TargetColumn, TargetColumnInput, TargetDataset,
  TargetDatasetInput, TargetDatasetJoin, TargetDatasetJoinPredicate, TargetSchema,
)
from metadata.rendering.expr import ColumnRef, Literal
from metadata.rendering.logical_plan import LogicalSelect, SelectItem, SubquerySource
from metadata.rendering.builder import build_logical_select_for_target
from metadata.services.key_adoption import adopt_dataset_keys, suggest_dataset_keys


def dataset(layer, name):
  return TargetDataset.objects.create(
    target_schema=TargetSchema.objects.get(short_name=layer), target_dataset_name=name,
  )


def column(ds, name, role="", managed=False):
  return TargetColumn.objects.create(
    target_dataset=ds, target_column_name=name, datatype="STRING", max_length=64,
    system_role=role, is_system_managed=managed,
  )


def mapped_column(ds, name, source):
  dst = column(ds, name)
  TargetColumnInput.objects.create(target_column=dst, upstream_target_column=source)
  return dst


@pytest.fixture
def keys(db):
  upstream = dataset("rawcore", "rc_customer")
  target = dataset("bizcore", "bc_customer")
  a = column(upstream, "tenant_id", "business_key", True)
  b = column(upstream, "customer_no", "business_key", True)
  sk = column(upstream, "rc_customer_key", "surrogate_key", True)
  primary = TargetDatasetInput.objects.create(target_dataset=target, upstream_target_dataset=upstream, role="primary")
  aa = mapped_column(target, "tenant", a)
  bb = mapped_column(target, "number", b)
  ss = mapped_column(target, "customer_identity", sk)
  return target, upstream, primary, aa, bb, ss


def test_complete_keys_can_be_adopted_with_renamed_columns(keys):
  target, _, _, a, b, sk = keys
  proposal = suggest_dataset_keys(target)
  assert [m.target.pk for m in proposal.business_key] == [a.pk, b.pk]
  assert [m.target.pk for m in proposal.surrogate_key] == [sk.pk]
  assert not target.target_columns.exclude(system_role="").exists()
  adopt_dataset_keys(target.pk, selection="both", expected_signature=proposal.signature)
  for col in (a, b, sk):
    col.refresh_from_db()
  assert a.system_role == b.system_role == "business_key"
  assert sk.system_role == "surrogate_key"
  assert not sk.is_system_managed and not sk.surrogate_expression
  assert sk.target_column_name == "customer_identity"
  assert sk.input_links.count() == 1
  assert not suggest_dataset_keys(target).business_key
  assert not suggest_dataset_keys(target).surrogate_key


def test_incomplete_composite_key_is_not_suggested(keys):
  target, _, _, _, b, sk = keys
  b.active = False
  b.save()
  proposal = suggest_dataset_keys(target)
  assert not proposal.business_key
  assert [m.target.pk for m in proposal.surrogate_key] == [sk.pk]


def test_existing_business_key_is_not_replaced(keys):
  target, _, _, a, _, _ = keys
  a.system_role = "business_key"
  a.full_clean()
  a.save()
  proposal = suggest_dataset_keys(target)
  assert not proposal.business_key
  assert "A Business Key is already defined for this dataset. Adoption does not replace existing key definitions." in proposal.reasons


def test_changed_proposal_cannot_be_applied(keys):
  target, _, _, _, b, _ = keys
  proposal = suggest_dataset_keys(target)
  b.active = False
  b.save()
  with pytest.raises(ValidationError, match="proposal has changed"):
    adopt_dataset_keys(target.pk, selection="both", expected_signature=proposal.signature)
  assert not target.target_columns.exclude(system_role="").exists()


@pytest.mark.parametrize("operator", ["aggregate", "union"])
def test_identity_changing_query_operations_require_explicit_declaration(keys, operator):
  target, _, _, _, _, _ = keys
  QueryNode.objects.create(target_dataset=target, node_type=operator)
  proposal = suggest_dataset_keys(target)
  assert not proposal.business_key and not proposal.surrogate_key


def test_pass_through_projection_preserves_keys_but_recalculation_does_not(keys):
  target, _, _, a, b, sk = keys
  inner = build_logical_select_for_target(target)
  outer = LogicalSelect(from_=SubquerySource(select=inner, alias="f"), select_list=[
    SelectItem(expr=ColumnRef(table_alias="f", column_name=a.target_column_name), alias=a.target_column_name),
    SelectItem(expr=ColumnRef(table_alias="f", column_name=b.target_column_name), alias=b.target_column_name),
    SelectItem(expr=Literal(value="replacement"), alias=sk.target_column_name),
  ])
  with patch("metadata.services.key_adoption.build_logical_select_for_target", return_value=outer):
    proposal = suggest_dataset_keys(target)
  assert len(proposal.business_key) == 2
  assert not proposal.surrogate_key


@pytest.mark.parametrize("cardinality,expected", [("n_to_1", True), ("1_to_1", True), ("1_to_n", False), ("n_to_m", False), (None, False)])
def test_join_cardinality_controls_key_suggestions(keys, cardinality, expected):
  target, _, primary, _, _, _ = keys
  lookup = dataset("rawcore", "rc_lookup")
  column(lookup, "tenant_id")
  right = TargetDatasetInput.objects.create(target_dataset=target, upstream_target_dataset=lookup, role="enrichment")
  join = TargetDatasetJoin.objects.create(target_dataset=target, left_input=primary, right_input=right,
    join_type="left", relationship_type=cardinality)
  TargetDatasetJoinPredicate.objects.create(join=join, left_expr="tenant_id", right_expr="tenant_id")
  proposal = suggest_dataset_keys(target)
  assert bool(proposal.business_key) == expected
  assert bool(proposal.surrogate_key) == expected


def test_serving_adopts_existing_bizcore_keys_without_generation(keys):
  target, _, _, a, b, sk = keys
  proposal = suggest_dataset_keys(target)
  adopt_dataset_keys(target.pk, selection="both", expected_signature=proposal.signature)
  serving = dataset("serving", "Customer")
  TargetDatasetInput.objects.create(target_dataset=serving, upstream_target_dataset=target, role="primary")
  mapped_column(serving, "Tenant", a)
  mapped_column(serving, "Customer No", b)
  adopted = mapped_column(serving, "Customer ID", sk)
  proposal = suggest_dataset_keys(serving)
  adopt_dataset_keys(serving.pk, selection="both", expected_signature=proposal.signature)
  adopted.refresh_from_db()
  assert adopted.system_role == "surrogate_key" and not adopted.surrogate_expression


def test_adoption_review_and_explicit_post(keys, client):
  target, _, _, _, _, sk = keys
  user = get_user_model().objects.create_superuser(username="key_editor", password="test-password")
  client.force_login(user)
  url = reverse("dataset_key_adoption", args=[target.pk])
  response = client.get(url)
  assert response.status_code == 200
  assert not target.target_columns.exclude(system_role="").exists()
  response = client.post(url, {"proposal": response.context["signed_proposal"], "selection": "surrogate_key"})
  assert response.status_code == 302
  sk.refresh_from_db()
  assert sk.system_role == "surrogate_key"


@override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
def test_key_adoption_is_forbidden_outside_authoring(keys, client):
  target, _, _, _, _, _ = keys
  user = get_user_model().objects.create_superuser(username="key_reader", password="test-password")
  client.force_login(user)
  url = reverse("dataset_key_adoption", args=[target.pk])
  assert client.get(url).status_code == 403
  assert client.post(url).status_code == 403


def test_real_filter_preserves_direct_key_mappings(keys):
  target, _, _, _, _, _ = keys
  root = QueryNode.objects.create(target_dataset=target, node_type="select")
  QuerySelectNode.objects.create(node=root, use_dataset_definition=True)
  head = QueryNode.objects.create(target_dataset=target, node_type="filter")
  QueryFilterNode.objects.create(node=head, input_node=root, predicate={
    "version": 1,
    "expression": {"type": "comparison", "operator": "=",
      "left": {"type": "literal", "value": 1}, "right": {"type": "literal", "value": 1}},
  })
  target.query_root = root
  target.query_head = head
  target.save(update_fields=["query_root", "query_head"])
  proposal = suggest_dataset_keys(target)
  assert len(proposal.business_key) == 2
  assert len(proposal.surrogate_key) == 1


def test_ambiguous_column_mapping_does_not_suggest_partial_business_key(keys):
  target, _, _, a, _, _ = keys
  mapped_column(target, "tenant_copy", a.input_links.get().upstream_target_column)
  assert not suggest_dataset_keys(target).business_key


def test_generated_bizcore_key_is_adopted_in_serving_without_copying_expression(keys):
  from metadata.services.bizcore_surrogate_keys import generate_bizcore_surrogate_key

  target, _, _, a, b, _ = keys
  proposal = suggest_dataset_keys(target)
  adopt_dataset_keys(target.pk, selection="business_key", expected_signature=proposal.signature)
  generated = generate_bizcore_surrogate_key(target.pk)
  assert generated.surrogate_expression
  serving = dataset("serving", "Customer")
  TargetDatasetInput.objects.create(target_dataset=serving, upstream_target_dataset=target, role="primary")
  mapped_column(serving, "Tenant", a)
  mapped_column(serving, "Customer No", b)
  adopted = mapped_column(serving, "Customer ID", generated)
  proposal = suggest_dataset_keys(serving)
  assert [m.target.pk for m in proposal.surrogate_key] == [adopted.pk]
  adopt_dataset_keys(serving.pk, selection="both", expected_signature=proposal.signature)
  adopted.refresh_from_db()
  assert adopted.system_role == "surrogate_key" and not adopted.surrogate_expression
  assert not adopted.is_system_managed
