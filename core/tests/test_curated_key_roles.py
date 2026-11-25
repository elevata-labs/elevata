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

from metadata.models import TargetColumn, TargetDataset, TargetSchema
from metadata.forms import TargetColumnForm
from metadata.generation.validators import validate_surrogate_key_integrity
from metadata.services.rename_targetcolumn import _ensure_targetcolumn_rename_allowed


def dataset(layer, name):
  schema = TargetSchema.objects.get(short_name=layer)
  return TargetDataset.objects.create(target_schema=schema, target_dataset_name=name)


def column(ds, name, *, role="", managed=False, expression=None):
  return TargetColumn.objects.create(
    target_dataset=ds, target_column_name=name, datatype="STRING",
    system_role=role, is_system_managed=managed,
    surrogate_expression=expression,
  )


@pytest.mark.django_db
def test_curated_business_key_is_optional_and_composite():
  ds = dataset("bizcore", "bc_bkeys")
  for name in ("tenant_id", "customer_no"):
    col = column(ds, name)
    col.system_role = "business_key"
    col.full_clean()
    col.save(update_fields=["system_role"])
  assert list(ds.target_columns.filter(system_role="business_key").values_list("target_column_name", flat=True)) == ["tenant_id", "customer_no"]
  assert validate_surrogate_key_integrity(ds) == []


@pytest.mark.django_db
@pytest.mark.parametrize("layer", ["bizcore", "serving"])
def test_adopted_surrogate_key_keeps_name_without_recalculation(layer):
  ds = dataset(layer, f"{layer}_adopted")
  key = column(ds, "upstream_customer_key")
  key.system_role = "surrogate_key"
  key.full_clean()
  key.save(update_fields=["system_role"])
  assert key.surrogate_expression is None
  assert not key.is_system_managed
  assert _ensure_targetcolumn_rename_allowed(key) == []
  ds.target_dataset_name = f"{layer}_renamed"
  ds.save()
  key.refresh_from_db()
  assert key.target_column_name == "upstream_customer_key"
  assert validate_surrogate_key_integrity(ds) == []


@pytest.mark.django_db
def test_unkeyed_bizcore_fact_is_valid():
  ds = dataset("bizcore", "bc_unkeyed_fact")
  column(ds, "amount")
  assert validate_surrogate_key_integrity(ds) == []


@pytest.mark.django_db
def test_only_one_active_adopted_sk():
  ds = dataset("bizcore", "bc_unique_key")
  a = column(ds, "first")
  b = column(ds, "second")
  a.system_role = "surrogate_key"
  a.full_clean()
  a.save(update_fields=["system_role"])
  b.system_role = "surrogate_key"
  with pytest.raises(ValidationError, match="Only one active surrogate key"):
    b.full_clean()


@pytest.mark.django_db
def test_non_system_managed_technical_role_stays_forbidden():
  ds = dataset("serving", "sv_role_guard")
  c = column(ds, "foreign_id")
  c.system_role = "foreign_key"
  with pytest.raises(ValidationError, match="system_role can only be set"):
    c.full_clean()


@pytest.mark.django_db
def test_declaration_not_available_when_creating_column():
  ds = dataset("bizcore", "bc_form_guards")
  new_form = TargetColumnForm(instance=TargetColumn(target_dataset=ds))
  assert "system_role" not in new_form.fields
  existing = column(ds, "customer_no")
  edit_form = TargetColumnForm(instance=existing)
  assert [v for v, _ in edit_form.fields["system_role"].choices] == ["", "business_key", "surrogate_key"]
  assert "surrogate_expression" in edit_form.fields


@pytest.mark.django_db
def test_role_edit_not_available_on_rawcore_generated_columns():
  ds = dataset("rawcore", "rc_role_guard")
  c = column(ds, "rc_role_guard_key", role="surrogate_key", managed=True)
  form = TargetColumnForm(instance=c)
  assert "system_role" not in form.fields
  assert c.is_protected_name


@pytest.mark.django_db
def test_adopted_sk_cannot_have_generation_expression():
  ds = dataset("bizcore", "bc_adopted_guard")
  c = column(ds, "reference_key")
  c.system_role = "surrogate_key"
  c.surrogate_expression = 'hash256(col("customer_no"))'
  with pytest.raises(ValidationError, match="must not define a generation expression"):
    c.full_clean()
