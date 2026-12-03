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
from django.core.exceptions import ValidationError

from metadata.generation.hashing import build_surrogate_expression
from metadata.models import TargetColumn, TargetColumnInput, TargetDataset, TargetSchema
from metadata.rendering.expr import ColumnRef, Literal, Comparison
from metadata.rendering.logical_plan import LogicalSelect, SelectItem, SourceTable, SubquerySource, Join
from metadata.services.bizcore_merge_contract import resolve_bizcore_merge_contract


def dataset(layer, name):
  return TargetDataset.objects.create(
    target_schema=TargetSchema.objects.get(short_name=layer), target_dataset_name=name,
  )


def column(td, name, role, pos, **kwargs):
  return TargetColumn.objects.create(
    target_dataset=td, target_column_name=name, system_role=role,
    ordinal_position=pos, datatype="STRING", **kwargs,
  )


def projection(source, mappings):
  return LogicalSelect(
    from_=SourceTable(source.target_schema.schema_name, source.target_dataset_name, "s"),
    select_list=[SelectItem(ColumnRef("s", original), alias) for original, alias in mappings],
  )


@pytest.mark.django_db
def test_composite_bk_and_unqualified_adopted_sk():
  td = dataset("bizcore", "bc_merge_contract")
  column(td, "tenant", "business_key", 1)
  column(td, "customer", "business_key", 2)
  column(td, "adopted", "surrogate_key", 3)
  plan = projection(td, [(n, n) for n in ("tenant", "customer", "adopted")])
  contract = resolve_bizcore_merge_contract(td, plan=plan)
  assert contract.match_keys == ("tenant", "customer")
  assert contract.immutable_columns == ("tenant", "customer", "adopted")


@pytest.mark.django_db
def test_missing_or_duplicated_projected_key_is_rejected():
  td = dataset("bizcore", "bc_merge_missing")
  column(td, "customer", "business_key", 1)
  for mappings in ([], [("customer", "customer"), ("other", "customer")]):
    with pytest.raises(ValidationError, match="exactly once"):
      resolve_bizcore_merge_contract(td, plan=projection(td, mappings))


@pytest.mark.django_db
def test_no_declared_bk_is_rejected():
  td = dataset("bizcore", "bc_merge_no_bk")
  with pytest.raises(ValidationError, match="complete declared Business Key"):
    resolve_bizcore_merge_contract(td, plan=projection(td, []))


@pytest.mark.django_db
def test_generated_sk_requires_current_bk_expression():
  td = dataset("bizcore", "bc_merge_generated")
  column(td, "customer", "business_key", 2)
  schema = td.target_schema
  expr = build_surrogate_expression(
    ["customer"], "", schema.surrogate_key_null_token,
    schema.surrogate_key_pair_separator, schema.surrogate_key_component_separator,
  )
  sk = column(td, "customer_key", "surrogate_key", 1,
              is_system_managed=True, surrogate_expression=expr)
  plan = projection(td, [("customer", "customer"), ("customer_key", "customer_key")])
  contract = resolve_bizcore_merge_contract(td, plan=plan)
  assert contract.match_keys == ("customer_key",)
  assert contract.adopted_equivalent_identity is False
  TargetColumn.objects.filter(pk=sk.pk).update(surrogate_expression="stale")
  with pytest.raises(ValidationError, match="inconsistent"):
    resolve_bizcore_merge_contract(td, plan=plan)


@pytest.mark.django_db
def test_adopted_rawcore_key_does_not_require_complete_direct_bk_mapping():
  source = dataset("rawcore", "rc_merge_identity")
  raw_sk = column(source, "raw_key", "surrogate_key", 1, is_system_managed=True)
  raw_bk = column(source, "customer", "business_key", 2)
  td = dataset("bizcore", "bc_merge_adopted")
  sk = column(td, "consumer_key", "surrogate_key", 1)
  bk = column(td, "customer_id", "business_key", 2)
  TargetColumnInput.objects.create(target_column=sk, upstream_target_column=raw_sk)
  TargetColumnInput.objects.create(target_column=bk, upstream_target_column=raw_bk)
  plan = projection(source, [("raw_key", "consumer_key"), ("customer", "customer_id")])
  contract = resolve_bizcore_merge_contract(td, plan=plan)
  assert contract.match_keys == ("consumer_key",)
  assert contract.adopted_equivalent_identity is True
  column(source, "tenant", "business_key", 3)
  contract = resolve_bizcore_merge_contract(td, plan=plan)
  assert contract.match_keys == ("consumer_key",)
  assert contract.identity_business_keys == ()
  assert contract.adopted_equivalent_identity is False


@pytest.fixture
def adopted_only():
  source = dataset("rawcore", "rc_sk_only")
  raw_sk = column(source, "raw_key", "surrogate_key", 1, is_system_managed=True)
  column(source, "customer", "business_key", 2)
  td = dataset("bizcore", "bc_sk_only")
  sk = column(td, "consumer_key", "surrogate_key", 1)
  TargetColumnInput.objects.create(target_column=sk, upstream_target_column=raw_sk)
  return source, td


@pytest.mark.django_db
def test_adopted_sk_without_bk(adopted_only):
  source, td = adopted_only
  plan = projection(source, [("raw_key", "consumer_key")])
  contract = resolve_bizcore_merge_contract(td, plan=plan)
  assert contract.match_keys == ("consumer_key",)
  assert contract.business_keys == contract.identity_business_keys == ()
  assert contract.immutable_columns == ("consumer_key",)


@pytest.mark.django_db
def test_adopted_sk_through_filter(adopted_only):
  source, td = adopted_only
  inner = projection(source, [("raw_key", "consumer_key")])
  plan = LogicalSelect(
    from_=SubquerySource(inner, "f"),
    select_list=[SelectItem(ColumnRef("f", "consumer_key"), "consumer_key")],
    where=Comparison(ColumnRef("f", "consumer_key"), "=", Literal("key")),
  )
  assert resolve_bizcore_merge_contract(td, plan=plan).match_keys == ("consumer_key",)


@pytest.mark.django_db
@pytest.mark.parametrize("operation", ["join", "group", "expression"])
def test_adopted_sk_with_unproven_identity_is_rejected(adopted_only, operation):
  source, td = adopted_only
  plan = projection(source, [("raw_key", "consumer_key")])
  if operation == "join":
    plan.joins.append(Join("s", SourceTable("rawcore", "other", "j"), Literal(True)))
  elif operation == "group":
    plan.group_by.append(ColumnRef("s", "customer"))
  else:
    plan.select_list[0].expr = Literal("not_an_identity")
  with pytest.raises(ValidationError, match="qualified Surrogate Key"):
    resolve_bizcore_merge_contract(td, plan=plan)


@pytest.mark.django_db
def test_generated_sk_without_bk_is_rejected():
  td = dataset("bizcore", "bc_generated_missing_bk")
  column(td, "generated", "surrogate_key", 1,
         is_system_managed=True, surrogate_expression="stale")
  with pytest.raises(ValidationError, match="requires a declared Business Key"):
    resolve_bizcore_merge_contract(td, plan=projection(td, [("generated", "generated")]))


@pytest.mark.django_db
def test_composite_bk_without_sk():
  td = dataset("bizcore", "bc_composite_only")
  column(td, "tenant", "business_key", 1)
  column(td, "customer", "business_key", 2)
  contract = resolve_bizcore_merge_contract(td, plan=projection(td, [("tenant", "tenant"), ("customer", "customer")]))
  assert contract.match_keys == contract.identity_business_keys == ("tenant", "customer")
