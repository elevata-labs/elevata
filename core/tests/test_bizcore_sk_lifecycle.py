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
from types import SimpleNamespace

import pytest
from django.core.exceptions import ValidationError
from django import forms
from django.http import HttpResponse
from django.test import RequestFactory

from metadata.models import TargetColumn, TargetColumnInput, TargetDataset, TargetSchema
from metadata.services.bizcore_surrogate_keys import (
  generate_bizcore_surrogate_key,
)
from metadata.rendering.logical_plan import LogicalSelect, SelectItem, SourceTable
from metadata.rendering.expr import ColumnRef


def _dataset(name):
  return TargetDataset.objects.create(
    target_schema=TargetSchema.objects.get(short_name="bizcore"),
    target_dataset_name=name,
  )


def _col(ds, name, role=""):
  return TargetColumn.objects.create(
    target_dataset=ds, target_column_name=name, system_role=role,
    datatype="STRING",
  )


def _plan(*names):
  return LogicalSelect(
    from_=SourceTable(schema="bizcore", name="source", alias="s"),
    select_list=[SelectItem(expr=ColumnRef(table_alias="s", column_name=n), alias=n) for n in names],
  )


def _generated(ds, *bk_names):
  with patch("metadata.rendering.builder.build_logical_select_for_target", return_value=_plan(*bk_names)):
    return generate_bizcore_surrogate_key(ds.pk)


@pytest.mark.django_db
def test_add_bk_updates_generated_expression_without_changing_key_identity():
  ds = _dataset("bc_key_extension")
  _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  expression_before = key.surrogate_expression
  _col(ds, "tenant_id", "business_key")
  key.refresh_from_db()
  assert key.surrogate_expression != expression_before
  assert "tenant_id" in key.surrogate_expression
  assert key.ordinal_position == 1


@pytest.mark.django_db
def test_bk_rename_updates_expression_without_replacing_sk():
  ds = _dataset("bc_key_rename")
  bk = _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  bk.target_column_name = "client_no"
  bk.save(update_fields=["target_column_name"])
  key.refresh_from_db()
  assert "client_no" in key.surrogate_expression
  assert key.pk == ds.target_columns.get(system_role="surrogate_key").pk


@pytest.mark.django_db
def test_removing_bk_role_physically_deletes_generated_sk():
  ds = _dataset("bc_key_role_removal")
  bk = _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  bk.system_role = ""
  bk.save(update_fields=["system_role"])
  assert not TargetColumn.objects.filter(pk=key.pk).exists()
  assert ds.target_columns.filter(target_column_name="customer_no").exists()


@pytest.mark.django_db
def test_disabling_bk_physically_deletes_generated_sk():
  ds = _dataset("bc_key_deactivation")
  bk = _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  bk.active = False
  bk.save(update_fields=["active", "retired_at"])
  assert not TargetColumn.objects.filter(pk=key.pk).exists()


@pytest.mark.django_db
def test_deleting_bk_physically_deletes_generated_sk():
  ds = _dataset("bc_key_column_deletion")
  bk = _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  bk.delete()
  assert not TargetColumn.objects.filter(pk=key.pk).exists()


@pytest.mark.django_db
def test_adopted_sk_remains_untouched_when_bk_changes():
  ds = _dataset("bc_adopted_key")
  bk = _col(ds, "customer_no", "business_key")
  adopted = _col(ds, "source_key")
  adopted.system_role = "surrogate_key"
  adopted.full_clean()
  adopted.save(update_fields=["system_role"])
  bk.system_role = ""
  bk.save(update_fields=["system_role"])
  adopted.refresh_from_db()
  assert adopted.system_role == "surrogate_key"
  assert not adopted.surrogate_expression


@pytest.mark.django_db
@pytest.mark.parametrize("action, reason", [
  ("remove_role", "Removing this Business Key component"),
  ("deactivate", "Deactivating this Business Key column"),
  ("delete", "Deleting this Business Key column"),
])
def test_protected_generated_key_explains_bk_change_and_rolls_back(action, reason):
  ds = _dataset("bc_protected_customer")
  bk = _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  key_id = key.pk
  serving = TargetDataset.objects.create(
    target_schema=TargetSchema.objects.get(short_name="serving"),
    target_dataset_name="Customer",
  )
  downstream = _col(serving, "Customer ID")
  link = TargetColumnInput.objects.create(
    target_column=downstream, upstream_target_column=key,
  )

  with pytest.raises(ValidationError) as error:
    if action == "remove_role":
      bk.system_role = ""
      bk.save(update_fields=["system_role"])
    elif action == "deactivate":
      bk.active = False
      bk.save(update_fields=["active", "retired_at"])
    else:
      bk.delete()

  message = error.value.messages[0]
  assert message.startswith(reason)
  assert key.target_column_name in message
  assert "still referenced" in message
  assert "Remove or update the dependent references" in message
  bk.refresh_from_db()
  assert bk.active and bk.system_role == "business_key"
  assert TargetColumn.objects.filter(pk=key_id).exists()
  link.refresh_from_db()
  assert link.upstream_target_column_id == key_id


@pytest.mark.django_db
@pytest.mark.parametrize("protected, remove_role", [(False, True), (True, True), (False, False)])
@pytest.mark.parametrize("scoped_list", [True, False])
def test_inline_bk_edit_removes_only_deleted_generated_key_row(monkeypatch, protected, remove_role, scoped_list):
  import generic
  import metadata.views_scoped as scoped

  ds = _dataset("bc_customer_grid")
  bk = _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  if protected:
    serving = TargetDataset.objects.create(
      target_schema=TargetSchema.objects.get(short_name="serving"),
      target_dataset_name="Customer",
    )
    downstream = _col(serving, "Customer ID")
    TargetColumnInput.objects.create(target_column=downstream, upstream_target_column=key)

  class RoleForm(forms.Form):
    system_role = forms.CharField(required=False)

    def __init__(self, *args, instance, **kwargs):
      super().__init__(*args, **kwargs)
      self.instance = instance

    def save(self, commit=False):
      self.instance.system_role = self.cleaned_data["system_role"]
      return self.instance

  if scoped_list:
    view = scoped.TargetColumnScopedView()
    module = scoped
    monkeypatch.setattr(view, "_guard_query_mutation_or_redirect", lambda request: None)
    monkeypatch.setattr(view, "_remove_parent_fk_from_form", lambda form: form)
    monkeypatch.setattr(view, "get_parent_object", lambda: ds)
    monkeypatch.setattr(view, "get_parent_pk", lambda: ds.pk)
    monkeypatch.setattr(view, "_bind_parent_on_instance", lambda *args: None)
    monkeypatch.setattr(scoped, "_maybe_trigger_query_contract_sync", lambda obj: None)
  else:
    view = generic.GenericCRUDView()
    view.model = TargetColumn
    module = generic
  monkeypatch.setattr(view, "get_form_class", lambda: RoleForm)
  monkeypatch.setattr(view, "apply_system_managed_locking", lambda *args, **kwargs: None)
  monkeypatch.setattr(view, "enhance_form", lambda form: form)
  monkeypatch.setattr(view, "_set_audit_fields", lambda *args, **kwargs: None)
  monkeypatch.setattr(view, "enforce_system_managed_integrity", lambda *args: None)
  monkeypatch.setattr(view, "_apply_autofocus", lambda form: form)
  monkeypatch.setattr(view, "get_list_fields", lambda: [])
  monkeypatch.setattr(module, "get_current_user", lambda: None)

  def render(request, template, context, status=200):
    if template == "generic/row_form.html":
      return HttpResponse(" | ".join(context["form"].non_field_errors()), status=status)
    return HttpResponse(f'<tr id="row-{bk.pk}"></tr>', status=status)

  monkeypatch.setattr(module, "render", render)
  request = RequestFactory().post("/", {"system_role": "" if remove_role else "business_key"})
  request.user = SimpleNamespace(is_authenticated=True)
  response = view.row_edit(request, bk.pk)
  assert response.status_code == 200
  html = response.content.decode()
  deleted = remove_role and not protected
  assert (f'<tr id="row-{key.pk}" hx-swap-oob="delete">' in html) == deleted
  assert TargetColumn.objects.filter(pk=key.pk).exists() != deleted
  bk.refresh_from_db()
  assert bk.system_role == ("" if deleted else "business_key")
  if protected:
    assert "Removing this Business Key component" in html
    assert key.target_column_name in html


@pytest.mark.django_db
@pytest.mark.parametrize("protected", [True, False])
def test_inline_bk_column_delete_reports_dependency_or_removes_key_row(protected):
  from generic import GenericCRUDView

  ds = _dataset("bc_customer_grid_delete")
  bk = _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  bk_id, key_id = bk.pk, key.pk
  if protected:
    serving = TargetDataset.objects.create(
      target_schema=TargetSchema.objects.get(short_name="serving"),
      target_dataset_name="Customer",
    )
    downstream = _col(serving, "Customer ID")
    TargetColumnInput.objects.create(target_column=downstream, upstream_target_column=key)

  view = GenericCRUDView()
  view.model = TargetColumn
  request = RequestFactory().delete("/")
  response = view.row_delete(request, bk_id)
  assert response.status_code == 200
  html = response.content.decode()
  if protected:
    assert response["HX-Reswap"] == "none"
    assert "Deleting this Business Key column" in html
    assert key.target_column_name in html
    assert 'hx-swap-oob="delete"' not in html
  else:
    assert f'<tr id="row-{bk_id}" hx-swap-oob="delete">' in html
    assert f'<tr id="row-{key_id}" hx-swap-oob="delete">' in html
  assert TargetColumn.objects.filter(pk=bk_id).exists() == protected
  assert TargetColumn.objects.filter(pk=key_id).exists() == protected


@pytest.mark.django_db
def test_direct_generated_sk_delete_explains_protected_reference():
  from generic import GenericCRUDView

  ds = _dataset("bc_customer_protected_key")
  _col(ds, "customer_no", "business_key")
  key = _generated(ds, "customer_no")
  serving = TargetDataset.objects.create(
    target_schema=TargetSchema.objects.get(short_name="serving"),
    target_dataset_name="Customer",
  )
  downstream = _col(serving, "Customer ID")
  TargetColumnInput.objects.create(target_column=downstream, upstream_target_column=key)

  view = GenericCRUDView()
  view.model = TargetColumn
  response = view.row_delete(RequestFactory().delete("/"), key.pk)
  assert response.status_code == 200
  assert response["HX-Reswap"] == "none"
  assert f"Deleting this Surrogate Key &#x27;{key.target_column_name}&#x27;" in response.content.decode()
  assert TargetColumn.objects.filter(pk=key.pk).exists()
