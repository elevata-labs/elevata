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
from django.core.exceptions import ValidationError

from metadata.generation.hashing import build_surrogate_expression
from metadata.models import TargetColumn, TargetDataset, TargetSchema
from metadata.rendering.builder import _append_generated_bizcore_sk
from metadata.rendering.logical_plan import LogicalSelect, SourceTable, SelectItem
from metadata.rendering.expr import ColumnRef
from metadata.services.bizcore_surrogate_keys import (
  generate_bizcore_surrogate_key, validate_generate_bizcore_sk,
)


def make_dataset(layer, name):
  schema = TargetSchema.objects.get(short_name=layer)
  return TargetDataset.objects.create(target_schema=schema, target_dataset_name=name)


def add_column(dataset, name, *, role="", managed=False):
  return TargetColumn.objects.create(
    target_dataset=dataset, target_column_name=name, datatype="STRING",
    system_role=role, is_system_managed=managed,
  )


def fake_final_plan(*names):
  return LogicalSelect(
    from_=SourceTable(schema="bizcore", name="source", alias="s"),
    select_list=[SelectItem(expr=ColumnRef(table_alias="s", column_name=n), alias=n) for n in names],
  )


@pytest.mark.django_db
def test_generates_bizcore_sk_as_first_column_using_existing_hash_contract():
  dataset = make_dataset("bizcore", "bc_key_test")
  add_column(dataset, "tenant_id", role="business_key")
  add_column(dataset, "customer_no", role="business_key")
  add_column(dataset, "description")
  with patch("metadata.rendering.builder.build_logical_select_for_target", return_value=fake_final_plan("tenant_id", "customer_no", "description")):
    sk = generate_bizcore_surrogate_key(dataset.pk)
  assert sk.target_column_name == "bc_key_test_key"
  assert sk.ordinal_position == 1
  assert sk.is_system_managed
  assert sk.system_role == "surrogate_key"
  assert sk.lineage_origin == "surrogate_key"
  assert "{runtime:pepper}" in sk.surrogate_expression
  assert [c.ordinal_position for c in dataset.target_columns.order_by("ordinal_position")] == [1, 2, 3, 4]
  expr = build_surrogate_expression(
    ["tenant_id", "customer_no"], "", dataset.target_schema.surrogate_key_null_token,
    dataset.target_schema.surrogate_key_pair_separator,
    dataset.target_schema.surrogate_key_component_separator,
  )
  assert sk.surrogate_expression == expr
  assert not sk.input_links.exists()


@pytest.mark.django_db
def test_generated_sk_is_projected_after_query_and_at_first_position():
  dataset = make_dataset("bizcore", "bc_plan_key")
  add_column(dataset, "customer_no", role="business_key")
  with patch("metadata.rendering.builder.build_logical_select_for_target", return_value=fake_final_plan("customer_no", "total")):
    key = generate_bizcore_surrogate_key(dataset.pk)
  plan = _append_generated_bizcore_sk(fake_final_plan("customer_no", "total"), dataset)
  assert [item.alias for item in plan.select_list] == [key.target_column_name, "customer_no", "total"]
  assert plan.from_.alias == "sk_source"


@pytest.mark.django_db
def test_bizcore_sk_generation_rejects_missing_bk_and_existing_sk():
  dataset = make_dataset("bizcore", "bc_no_bk")
  add_column(dataset, "some_value")
  with pytest.raises(ValidationError, match="Declare at least one"):
    validate_generate_bizcore_sk(dataset)
  add_column(dataset, "bk", role="business_key")
  adopted = add_column(dataset, "adopted")
  adopted.system_role = "surrogate_key"
  adopted.full_clean()
  adopted.save(update_fields=["system_role"])
  with pytest.raises(ValidationError, match="already has a declared"):
    validate_generate_bizcore_sk(dataset)


@pytest.mark.django_db
def test_sk_generation_rejects_serving_even_with_bk():
  dataset = make_dataset("serving", "sv_no_generate")
  add_column(dataset, "customer_no", role="business_key")
  with pytest.raises(ValidationError, match="only for Bizcore"):
    validate_generate_bizcore_sk(dataset)


@pytest.mark.django_db
def test_sk_generation_rejects_bk_absent_from_final_query_output():
  dataset = make_dataset("bizcore", "bc_missing_final")
  add_column(dataset, "customer_no", role="business_key")
  with patch("metadata.rendering.builder.build_logical_select_for_target", return_value=fake_final_plan("total")):
    with pytest.raises(ValidationError, match="absent from the final dataset output"):
      generate_bizcore_surrogate_key(dataset.pk)
  assert not dataset.target_columns.filter(system_role="surrogate_key").exists()


@pytest.mark.django_db
def test_sk_generation_rejects_query_output_name_collision():
  dataset = make_dataset("bizcore", "bc_duplicate_output")
  add_column(dataset, "customer_no", role="business_key")
  with patch("metadata.rendering.builder.build_logical_select_for_target", return_value=fake_final_plan("customer_no", "bc_duplicate_output_key")):
    with pytest.raises(ValidationError, match="reserved Surrogate Key name"):
      generate_bizcore_surrogate_key(dataset.pk)
  assert not dataset.target_columns.filter(system_role="surrogate_key").exists()


@pytest.mark.django_db
def test_generated_bizcore_sk_is_not_a_select_input_but_adopted_sk_is():
  from metadata.generation.query_contract import _select_authored_column_names
  from metadata.rendering.builder import _target_columns_for_base_projection

  dataset = make_dataset("bizcore", "bc_contract_sk")
  add_column(dataset, "customer_no", role="business_key")
  with patch("metadata.rendering.builder.build_logical_select_for_target", return_value=fake_final_plan("customer_no")):
    generated = generate_bizcore_surrogate_key(dataset.pk)

  assert generated.target_column_name not in _select_authored_column_names(dataset)
  assert generated.target_column_name not in [c.target_column_name for c in _target_columns_for_base_projection(dataset)]
  assert "customer_no" in _select_authored_column_names(dataset)

  adopted_dataset = make_dataset("bizcore", "bc_contract_adopted")
  add_column(adopted_dataset, "source_key", role="surrogate_key")
  assert "source_key" in _select_authored_column_names(adopted_dataset)
  assert "source_key" in [c.target_column_name for c in _target_columns_for_base_projection(adopted_dataset)]
