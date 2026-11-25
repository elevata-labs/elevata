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
from django.test import override_settings

from generic import GenericCRUDView
from metadata.generation import naming
from metadata.models import TargetColumn, TargetDataset, TargetSchema
from metadata.services.rename_targetcolumn import _ensure_targetcolumn_rename_allowed


@pytest.mark.parametrize("role", ["business_key", "surrogate_key", "foreign_key", "row_hash"])
def test_model_validation_rejects_roles_without_system_management_or_layer_context(role):
  """Role declarations without a qualifying dataset must be rejected."""
  column = TargetColumn(system_role=role, is_system_managed=False)

  with pytest.raises(ValidationError, match="system_role can only be set"):
    column.clean()


@pytest.mark.parametrize("role", ["business_key", "surrogate_key", "foreign_key"])
def test_model_validation_allows_system_managed_role(role):
  column = TargetColumn(system_role=role, is_system_managed=True)
  column.clean()


def test_surrogate_key_name_follows_dataset_convention():
  assert naming.build_surrogate_key_name("rc_customer") == "rc_customer_key"
  assert naming.build_surrogate_key_name("bc_customer") == "bc_customer_key"


def test_system_managed_surrogate_key_name_remains_protected():
  column = TargetColumn(target_column_name="rc_customer_key", system_role="surrogate_key", is_system_managed=True)
  assert column.is_protected_name is True


def test_system_managed_key_roles_retain_global_crud_locks():
  """System-managed key columns retain their global field protections."""
  config = {
    "metadata": {
      "system_managed": {
        "TargetColumn": ["target_column_name", "system_role", "nullable"],
        "schema_overrides": {
          "bizcore": {"TargetColumn": {"unlock": ["target_column_name"]}},
        },
      },
    },
  }
  view = GenericCRUDView()
  view.model = TargetColumn
  view._get_schema_short_name_for_instance = lambda instance: "bizcore"

  with override_settings(ELEVATA_CRUD=config):
    key_column = TargetColumn(system_role="surrogate_key", is_system_managed=True)
    normal_column = TargetColumn(system_role="", is_system_managed=True)
    assert "target_column_name" in view.get_system_managed_locked_fields(key_column)
    assert "target_column_name" not in view.get_system_managed_locked_fields(normal_column)


@pytest.mark.django_db
def test_rawcore_dataset_rename_updates_existing_surrogate_key_name():
  schema = TargetSchema.objects.get(short_name="rawcore")
  dataset = TargetDataset.objects.create(
    target_schema=schema,
    target_dataset_name="rc_customer_old",
  )
  key = TargetColumn.objects.create(
    target_dataset=dataset,
    target_column_name="rc_customer_old_key",
    datatype="STRING",
    ordinal_position=1,
    is_system_managed=True,
    system_role="surrogate_key",
  )

  dataset.target_dataset_name = "rc_customer_new"
  dataset.save()
  key.refresh_from_db()

  assert key.target_column_name == "rc_customer_new_key"
  assert key.system_role == "surrogate_key"


@pytest.mark.django_db
def test_dataset_rename_does_not_rename_column_without_sk_role():
  schema = TargetSchema.objects.get(short_name="bizcore")
  dataset = TargetDataset.objects.create(
    target_schema=schema,
    target_dataset_name="bc_customer_old",
  )
  column = TargetColumn.objects.create(
    target_dataset=dataset,
    target_column_name="upstream_customer_key",
    datatype="STRING",
    ordinal_position=1,
  )

  dataset.target_dataset_name = "bc_customer_new"
  dataset.save()
  column.refresh_from_db()

  assert column.target_column_name == "upstream_customer_key"


@pytest.mark.django_db
def test_rename_service_rejects_protected_surrogate_key():
  schema = TargetSchema.objects.get(short_name="rawcore")
  dataset = TargetDataset.objects.create(
    target_schema=schema,
    target_dataset_name="rc_key_rename_guard",
  )
  key = TargetColumn.objects.create(
    target_dataset=dataset,
    target_column_name="rc_key_rename_guard_key",
    datatype="STRING",
    ordinal_position=1,
    system_role="surrogate_key",
    is_system_managed=True,
  )

  errors = _ensure_targetcolumn_rename_allowed(key)
  assert errors
  assert any("cannot be renamed" in error for error in errors)
