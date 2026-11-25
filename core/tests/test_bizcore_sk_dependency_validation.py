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

from django import forms
from django.core.exceptions import ValidationError
from django.http import HttpResponse
from django.test import RequestFactory

import metadata.views_scoped as views_scoped
from metadata.views_scoped import TargetColumnScopedView


def test_protected_generated_sk_returns_inline_form_error(monkeypatch):
  message = "Cannot remove the generated Surrogate Key: it is referenced by another contract."

  class BlockedColumn:
    pk = 17

    def save(self):
      raise ValidationError(message)

  column = BlockedColumn()
  view = TargetColumnScopedView()
  view.model = type("DummyColumn", (), {"objects": SimpleNamespace(get=lambda pk: column), "_meta": SimpleNamespace(model_name="targetcolumn"), "__name__": "TargetColumn"})
  form = forms.Form(data={"system_role": ""})
  form.instance = column
  form.save = lambda commit=False: column

  monkeypatch.setattr(view, "_guard_query_mutation_or_redirect", lambda request: None)
  monkeypatch.setattr(view, "get_form_class", lambda: lambda *args, **kwargs: form)
  monkeypatch.setattr(view, "apply_system_managed_locking", lambda *args, **kwargs: None)
  monkeypatch.setattr(view, "enhance_form", lambda f: f)
  monkeypatch.setattr(view, "_remove_parent_fk_from_form", lambda f: f)
  monkeypatch.setattr(view, "get_parent_object", lambda: None)
  monkeypatch.setattr(view, "get_parent_pk", lambda: 6)
  monkeypatch.setattr(view, "_bind_parent_on_instance", lambda *args: None)
  monkeypatch.setattr(view, "_set_audit_fields", lambda *args, **kwargs: None)
  monkeypatch.setattr(view, "enforce_system_managed_integrity", lambda *args: None)
  monkeypatch.setattr(view, "_apply_autofocus", lambda f: f)
  monkeypatch.setattr(view, "get_list_fields", lambda: [])
  monkeypatch.setattr(views_scoped, "get_current_user", lambda: None)
  monkeypatch.setattr(
    views_scoped, "render",
    lambda request, template, context, status=200: HttpResponse(
      " | ".join(str(error) for error in context["form"].non_field_errors()),
      status=status,
    ),
  )

  request = RequestFactory().post("/metadata/targetcolumn/17/row-edit/", {"system_role": ""})
  request.user = SimpleNamespace(is_authenticated=True)
  response = view.row_edit(request, column.pk)

  assert response.status_code == 200
  assert message in response.content.decode()
  assert form.non_field_errors()
