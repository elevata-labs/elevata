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

from __future__ import annotations

from django import forms
from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied, ValidationError
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.views.decorators.http import require_http_methods

from metadata.models import DatasetGrain, TargetColumn, TargetDataset
from metadata.services.grain_analysis import analyze_dataset_grain
from metadata.services.grain_contracts import apply_grain_suggestion, set_dataset_grain


def grain_contract_layer_allowed(dataset: TargetDataset) -> bool:
  """Single ELEVATA_CRUD policy used by navigation and the mutation endpoint."""
  config = getattr(settings, "ELEVATA_CRUD", {}).get("metadata", {})
  allowed_layers = config.get("grain_contract", {}).get("editable_layers", ())
  from metadata.services.calendar_authoring import calendar_managed_layer
  return dataset.target_schema.short_name in allowed_layers and not calendar_managed_layer(dataset)


def grain_editor_allowed(request, dataset: TargetDataset) -> bool:
  return (
    getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
    and grain_contract_layer_allowed(dataset)
    and request.user.has_perm("metadata.change_targetdataset")
  )


def target_dataset_grain_detail_context(*, request, instance):
  """Expose the link only if the same ELEVATA_CRUD policy permits editing."""
  from metadata.views_key_adoption import key_adoption_allowed
  context = {
    "can_manage_dataset_grain": grain_editor_allowed(request, instance),
    "can_adopt_dataset_keys": key_adoption_allowed(request, instance),
  }
  can_generate = (
    getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
    and request.user.has_perm("metadata.change_targetdataset")
    and request.user.has_perm("metadata.add_targetcolumn")
    and instance.target_schema.short_name == "bizcore"
    and instance.target_schema.surrogate_keys_enabled
    and instance.active
    and instance.target_columns.filter(active=True, system_role="business_key").exists()
    and not instance.target_columns.filter(active=True, system_role="surrogate_key").exists()
  )
  context["can_generate_bizcore_sk"] = can_generate
  context["can_show_bizcore_sk_action"] = (
    getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
    and request.user.has_perm("metadata.change_targetdataset")
    and request.user.has_perm("metadata.add_targetcolumn")
    and instance.target_schema.short_name == "bizcore"
  )
  return context


class DatasetGrainEditorForm(forms.Form):
  name = forms.CharField(
    label="Observation level", max_length=100, required=False,
    help_text="Business grain name, for example Order Line.",
  )
  description = forms.CharField(
    max_length=255, required=False, widget=forms.Textarea(attrs={"rows": 3}),
    help_text="A migrated note is descriptive only; it does not confirm Grain.",
  )
  components = forms.ModelMultipleChoiceField(
    label="Grain components", queryset=TargetColumn.objects.none(), required=False,
    widget=forms.CheckboxSelectMultiple,
    help_text="Select output columns that define one analytical observation. Field order comes from the TargetDataset.",
  )

  def __init__(self, *args, target_dataset, grain=None, **kwargs):
    super().__init__(*args, **kwargs)
    self.fields["components"].queryset = (
      TargetColumn.objects.filter(target_dataset=target_dataset, active=True)
      .order_by("ordinal_position", "pk")
    )
    if not self.is_bound and grain is not None:
      self.initial.update({
        "name": grain.name,
        "description": grain.description,
        "components": list(grain.components.values_list("target_column_id", flat=True)),
      })
    for field in ("name", "description"):
      self.fields[field].widget.attrs["class"] = "form-control"


@login_required
@require_http_methods(["GET", "POST"])
def dataset_grain_editor(request, pk):
  dataset = get_object_or_404(
    TargetDataset.objects.select_related("target_schema"), pk=pk,
  )
  # Defense in depth: navigating to this URL directly must not bypass layer rules.
  if not grain_editor_allowed(request, dataset):
    raise PermissionDenied("Dataset Grain editing is available only for Bizcore/Serving in the authoring runtime with TargetDataset change permission.")

  grain = DatasetGrain.objects.filter(target_dataset=dataset).first()
  form = DatasetGrainEditorForm(
    request.POST if request.method == "POST" else None,
    target_dataset=dataset, grain=grain,
  )
  if request.method == "POST":
    action = request.POST.get("action", "save_draft")
    if action == "apply_suggestion":
      try:
        apply_grain_suggestion(dataset)
      except ValidationError as exc:
        form.add_error(None, exc)
      else:
        return redirect("dataset_grain_editor", pk=pk)
    elif action in {"save_draft", "confirm"}:
      if form.is_valid():
        try:
          set_dataset_grain(
            dataset,
            name=form.cleaned_data["name"],
            description=form.cleaned_data["description"],
            component_ids=[column.pk for column in form.cleaned_data["components"]],
            provenance="manual",
            status="confirmed" if action == "confirm" else "needs_review",
          )
        except ValidationError as exc:
          form.add_error(None, exc)
        else:
          return redirect("dataset_grain_editor", pk=pk)
    else:
      form.add_error(None, "Unsupported Grain operation.")

  analysis = analyze_dataset_grain(dataset)
  return render(request, "metadata/grain/editor.html", {
    "dataset": dataset,
    "grain": grain,
    "form": form,
    "analysis": analysis,
    "can_apply_suggestion": (
      analysis.outcome in {"suggested", "extended", "reduced"}
      and bool(analysis.suggested_component_ids)
      and (grain is None or grain.status != "confirmed")
    ),
    "back_url": reverse("targetdataset_detail", args=[pk]),
  })
