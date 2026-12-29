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

from hashlib import sha256
import json

from django import forms
from django.conf import settings
from django.contrib import messages
from django.contrib.auth.decorators import login_required, permission_required
from django.core.exceptions import PermissionDenied, ValidationError
from django.db import IntegrityError, transaction
from django.db.models.deletion import ProtectedError
from django.http import HttpResponse
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils.http import content_disposition_header
from django.utils.text import slugify
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_http_methods

from metadata.models import (
  SemanticLayer, SemanticDomain, SemanticModel, SemanticDimension, SemanticHierarchy,
  SemanticHierarchyLevel, SemanticRelationship, SemanticMetric, SemanticMetricExpressionNode, TargetDataset, TargetColumn,
  SemanticMetricContextOverride, SemanticMetricTimeContext, CalendarDefinition,
  SemanticMetricRollupBehavior, System,
)
from metadata.services.calendar_authoring import (
  create_calendar_architecture, calendar_delete_blockers, delete_calendar_architecture,
)
from metadata.services.calendar_contracts import CALENDAR_PATHS, resolve_calendar_source, validate_calendar_dimension
import calendar as calendar_months
from metadata.services.semantic_dimensions import (
  suggest_dimension_initialization, initialize_semantic_dimension,
  set_dimension_attributes, set_dimension_key,
)
from metadata.services.semantic_hierarchies import (
  add_hierarchy_level, remove_hierarchy_level, reorder_hierarchy_levels,
  initialize_calendar_hierarchy, edit_hierarchy_level, delete_hierarchy, hierarchy_is_referenced,
  hierarchy_required_by_ordered_rollup,
)
from metadata.constants import (
  SEMANTIC_AGGREGATION_CHOICES, SEMANTIC_ROLLUP_STRATEGY_CHOICES,
  SEMANTIC_CONTEXT_STATE_CHOICES, SEMANTIC_TIME_RANGE_CHOICES,
  SEMANTIC_TIME_SHIFT_CHOICES,
)
from metadata.services.semantic_metric_presentation import (
  METRIC_FORMAT_CHOICES, resolve_metric_presentation,
)
from metadata.services.semantic_metrics import (
  create_base_metric, set_metric_rollup, validate_base_metric,
  derive_base_metric_additivity, validate_metric_rollup,
)
from metadata.services.semantic_derived_metrics import (
  create_derived_metric, update_metric_reference,
)
from metadata.services.semantic_context import set_metric_context_override
from metadata.services.semantic_time import (
  set_metric_time_context, clear_metric_time_context, supported_time_ranges,
)
from metadata.constants import RELATIONSHIP_TYPE_CHOICES
from metadata.services.semantic_relationships import (
  create_semantic_relationship, set_semantic_relationship_mapping,
  validate_semantic_relationship,
)
from metadata.services.semantic_lifecycle import (
  metric_delete_blockers, model_delete_blockers, delete_semantic_metric, delete_semantic_model,
  relationship_delete_blockers, delete_semantic_relationship,
)
from metadata.services.semantic_validation import (
  validate_semantic_model_contract, validate_semantic_metric,
)

from metadata.services.semantic_consumer_contract import build_semantic_consumer_contract
from metadata.services.semantic_tmdl_consumer_keys import prepare_tmdl_consumer_keys
from metadata.services.semantic_tmdl import (
  TMDLCompatibilityError, render_semantic_tmdl, semantic_tmdl_type_limitations,
)

from metadata.config.profiles import load_profile
from metadata.config.targets import resolve_target_system_name
from metadata.services.semantic_tmdl_binding import (
  target_tmdl_binding, target_binding_defaults, merge_binding_values,
)


# Export authorization covers the complete canonical semantic contract.
# The TMDL adapter then derives its own explicit field projection.
TMDL_EXPORT_PERMISSIONS = (
  "metadata.view_semanticmodel", "metadata.view_semanticdomain",
  "metadata.view_semanticdimension", "metadata.view_semantichierarchy",
  "metadata.view_semanticrelationship", "metadata.view_semanticmetric",
  "metadata.view_calendardefinition", "metadata.view_targetdataset",
  "metadata.view_targetcolumn", "metadata.view_targetschema", "metadata.view_system",
)


class SemanticTMDLExportForm(forms.Form):
  def __init__(self, *args, binding, defaults, **kwargs):
    super().__init__(*args, **kwargs)
    for spec in binding.fields:
      default = defaults.get(spec.name)
      self.fields[spec.name] = forms.CharField(
        required=False, max_length=spec.max_length, label=spec.label,
        help_text="Leave blank to use the resolved target connection." if default else "Required if not available from the target connection.",
        widget=forms.TextInput(attrs={"placeholder": default or "", "autocomplete": "off"}),
      )


class CalendarDefinitionForm(forms.ModelForm):
  bizcore_name = forms.CharField(
    max_length=63, label="Bizcore Dataset Name", initial="bc_calendar",
    help_text="Technical name for the automatically generated Bizcore Calendar dataset.",
  )
  serving_name = forms.CharField(
    max_length=63, label="Serving Dataset Name", initial="Calendar",
    help_text="Published Calendar dataset name. You may customize it later in the Architecture Catalog.",
  )

  class Meta:
    model = CalendarDefinition
    fields = (
      "name", "description", "range_mode", "past_years", "future_years",
      "start_year", "end_year", "retention", "fiscal_enabled",
      "fiscal_start_month", "active",
    )
    widgets = {"description": forms.Textarea(attrs={"rows": 2})}

  def __init__(self, *args, **kwargs):
    super().__init__(*args, **kwargs)
    if not self.is_bound and self.instance._state.adding:
      self.initial.setdefault("name", "Calendar")
      self.initial.setdefault("description", "Standard calendar for analytical consumption.")
    self.fields["fiscal_start_month"].widget = forms.Select(choices=[
      ("", "Select a month"),
      *[(str(number), calendar_months.month_name[number]) for number in range(1, 13)],
    ])
    if self.instance.pk:
      self.fields.pop("bizcore_name", None)
      self.fields.pop("serving_name", None)
    self.order_fields((
      "name", "description", "bizcore_name", "serving_name", "range_mode",
      "past_years", "future_years", "start_year", "end_year", "retention",
      "fiscal_enabled", "fiscal_start_month", "active",
    ))

  def clean(self):
    cleaned = super().clean()
    if cleaned.get("range_mode") == "rolling":
      cleaned["start_year"] = None
      cleaned["end_year"] = None
    elif cleaned.get("range_mode") == "fixed":
      cleaned["past_years"] = None
      cleaned["future_years"] = None
    if not cleaned.get("fiscal_enabled"):
      cleaned["fiscal_start_month"] = None
    if self.instance.pk and (
      cleaned.get("fiscal_enabled") != self.instance.fiscal_enabled
      or cleaned.get("fiscal_start_month") != self.instance.fiscal_start_month
    ):
      self.add_error(
        "fiscal_enabled",
        "Fiscal Calendar configuration cannot be changed after dataset generation because existing calendar rows and published fields must remain consistent.",
      )
    if not self.instance.pk:
      from metadata.generation import validators
      from metadata.generation.validators import serving_clean_identifier, serving_normalize_identifier
      bizcore_name = cleaned.get("bizcore_name")
      serving_name = cleaned.get("serving_name")
      if bizcore_name:
        try:
          validators.validate_or_raise(bizcore_name, context="target_dataset_name")
        except Exception as exc:
          self.add_error("bizcore_name", str(exc))
      if serving_name:
        try:
          cleaned["serving_name"] = serving_clean_identifier(serving_name, kind="Dataset")
        except Exception as exc:
          self.add_error("serving_name", str(exc))
      for field_name, layer in (("bizcore_name", "bizcore"), ("serving_name", "serving")):
        name = cleaned.get(field_name)
        if not name:
          continue
        existing = TargetDataset.objects.filter(target_schema__short_name=layer)
        for current in existing.values_list("target_dataset_name", flat=True):
          if (serving_normalize_identifier(current) if layer == "serving" else current.lower()) == (serving_normalize_identifier(name) if layer == "serving" else name.lower()):
            self.add_error(field_name, f"Dataset '{current}' already exists in {layer}.")
            break
    return cleaned


@login_required
@permission_required("metadata.view_calendardefinition", raise_exception=True)
def semantic_calendar_catalog(request):
  calendars = CalendarDefinition.objects.select_related("generated_dataset").order_by("name")
  return render(request, "metadata/semantic/calendars.html", {
    "calendars": calendars,
    "can_create": request.user.has_perm("metadata.add_calendardefinition") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
  })


@login_required
@permission_required("metadata.view_calendardefinition", raise_exception=True)
def semantic_calendar_detail(request, pk):
  definition = get_object_or_404(CalendarDefinition.objects.select_related("generated_dataset"), pk=pk)
  serving = TargetDataset.objects.filter(
    input_links__upstream_target_dataset_id=definition.generated_dataset_id,
    target_schema__short_name="serving", input_links__active=True,
  ).distinct().order_by("pk")
  return render(request, "metadata/semantic/calendar_detail.html", {
    "calendar": definition, "serving_datasets": serving,
    "can_delete": request.user.has_perm("metadata.delete_calendardefinition") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
    "delete_blockers": calendar_delete_blockers(definition),
    "can_edit": request.user.has_perm("metadata.change_calendardefinition") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
  })


@login_required
@require_http_methods(["POST"])
def semantic_calendar_delete(request, pk):
  _require_authoring()
  if not request.user.has_perm("metadata.delete_calendardefinition"):
    raise PermissionDenied
  definition = get_object_or_404(CalendarDefinition, pk=pk)
  try:
    delete_calendar_architecture(definition)
  except (ValidationError, ProtectedError, IntegrityError):
    messages.error(request, "Calendar cannot be deleted while its generated architecture is referenced or customized.")
    return redirect("semantic_calendar_detail", pk=pk)
  messages.success(request, "Calendar and generated dataset metadata deleted.")
  return redirect("semantic_calendar_catalog")


@login_required
@require_http_methods(["GET", "POST"])
def semantic_calendar_editor(request, pk=None):
  _require_authoring()
  permission = "metadata.change_calendardefinition" if pk is not None else "metadata.add_calendardefinition"
  if not request.user.has_perm(permission):
    raise PermissionDenied
  definition = get_object_or_404(CalendarDefinition, pk=pk) if pk is not None else None
  form = _field_styles(CalendarDefinitionForm(request.POST or None, instance=definition))
  if request.method == "POST" and form.is_valid():
    try:
      with transaction.atomic():
        if definition is None:
          created, _, _ = create_calendar_architecture(
            definition=form.save(commit=False),
            bizcore_name=form.cleaned_data["bizcore_name"],
            serving_name=form.cleaned_data["serving_name"],
          )
        else:
          created = form.save()
      return redirect("semantic_calendar_detail", pk=created.pk)
    except (ValidationError, IntegrityError) as exc:
      form.add_error(None, str(exc))
  return render(request, "metadata/semantic/calendar_editor.html", {
    "form": form,
    "calendar": definition,
    "heading": "Edit Calendar Definition" if definition else "Create Calendar Definition",
    "back_url": reverse("semantic_calendar_detail", args=[pk]) if definition else reverse("semantic_calendar_catalog"),
  })


class SemanticLayerForm(forms.Form):
  use_consumer_keys = forms.BooleanField(
    required=False,
    label="Use Consumer Keys",
    widget=forms.CheckboxInput(attrs={"class": "form-check-input", "role": "switch"}),
  )


class SemanticDomainForm(forms.ModelForm):
  class Meta:
    model = SemanticDomain
    fields = ("name", "description", "active")
    widgets = {"description": forms.Textarea(attrs={"rows": 2})}


class SemanticModelForm(forms.ModelForm):
  class Meta:
    model = SemanticModel
    fields = ("domain", "name", "description", "fact_dataset", "active")
    widgets = {"description": forms.Textarea(attrs={"rows": 2})}
    labels = {"fact_dataset": "Fact Dataset"}

  def __init__(self, *args, **kwargs):
    super().__init__(*args, **kwargs)
    self.fields["fact_dataset"].queryset = (
      TargetDataset.objects.filter(target_schema__short_name="serving", active=True)
      .select_related("target_schema").order_by("target_schema__short_name", "target_dataset_name")
    )
    # Preserve an existing retired binding so it can be repaired deliberately.
    if self.instance.pk and self.instance.fact_dataset_id:
      self.fields["fact_dataset"].queryset = (
        TargetDataset.objects.filter(
          pk=self.instance.fact_dataset_id,
        ) | self.fields["fact_dataset"].queryset
      ).distinct()
    self.fields["domain"].queryset = SemanticDomain.objects.filter(active=True)
    if self.instance.pk and self.instance.domain_id:
      self.fields["domain"].queryset = (
        SemanticDomain.objects.filter(pk=self.instance.domain_id) |
        self.fields["domain"].queryset
      ).distinct()

  def clean_fact_dataset(self):
    dataset = self.cleaned_data["fact_dataset"]
    if dataset.target_schema.short_name != "serving":
      raise forms.ValidationError("Choose a dataset in the Serving layer.")
    return dataset


def _require_authoring():
  if getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") != "authoring":
    raise PermissionDenied("Semantic metadata may only be edited in the authoring environment.")


def _field_styles(form):
  for field in form.fields.values():
    kind = "form-check-input" if isinstance(field.widget, (forms.CheckboxInput, forms.CheckboxSelectMultiple)) else "form-select" if isinstance(field.widget, forms.Select) else "form-control"
    field.widget.attrs["class"] = kind
  return form


@login_required
@permission_required(("metadata.view_semanticdomain", "metadata.view_semanticmodel"), raise_exception=True)
def semantic_catalog(request):
  domains = SemanticDomain.objects.all().prefetch_related("semantic_models")
  models = SemanticModel.objects.select_related("domain", "fact_dataset", "fact_dataset__target_schema")
  semantic_layer = SemanticLayer.current() if request.user.has_perm("metadata.view_semanticlayer") else None
  can_review = (semantic_layer is not None and request.user.has_perm("metadata.change_targetdataset")
    and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring")
  if can_review and not semantic_layer.use_consumer_keys:
    from metadata.architecture.consumer_key_serving import consumer_key_provisioning_needs_review
    can_review = consumer_key_provisioning_needs_review()
  return render(request, "metadata/semantic/catalog.html", {
    "domains": domains,
    "models": models.order_by("domain__name", "name"),
    "unassigned_models": models.filter(domain__isnull=True).order_by("name"),
    "semantic_layer": semantic_layer,
    "can_review_consumer_keys": can_review,
    "can_add_domain": request.user.has_perm("metadata.add_semanticdomain") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
    "can_add_model": request.user.has_perm("metadata.add_semanticmodel") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
    "can_edit_domain": request.user.has_perm("metadata.change_semanticdomain") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
    "can_delete_domain": request.user.has_perm("metadata.delete_semanticdomain") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
  })


@login_required
@permission_required("metadata.view_semanticlayer", raise_exception=True)
@require_http_methods(["GET", "POST"])
def semantic_layer_settings(request):
  can_edit = (
    request.user.has_perm("metadata.change_semanticlayer")
    and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
  )
  if request.method == "POST":
    _require_authoring()
    if not can_edit:
      raise PermissionDenied
    form = SemanticLayerForm(request.POST)
    if form.is_valid():
      with transaction.atomic():
        layer, _ = SemanticLayer.objects.select_for_update().get_or_create(
          scope=SemanticLayer.GLOBAL_SCOPE,
        )
        enabled = form.cleaned_data["use_consumer_keys"]
        if layer.use_consumer_keys != enabled:
          layer.use_consumer_keys = enabled
          layer.save()
      messages.success(request, "Semantic Layer settings saved.")
      return redirect("semantic_layer_settings")
  else:
    form = SemanticLayerForm(initial={"use_consumer_keys": SemanticLayer.current().use_consumer_keys})
  if not can_edit:
    form.fields["use_consumer_keys"].disabled = True
  return render(request, "metadata/semantic/layer_settings.html", {
    "form": form, "can_edit": can_edit,
  })


@login_required
@require_http_methods(["GET", "POST"])
def semantic_domain_editor(request, pk=None):
  _require_authoring()
  permission = "metadata.change_semanticdomain" if pk is not None else "metadata.add_semanticdomain"
  if not request.user.has_perm(permission):
    raise PermissionDenied
  instance = get_object_or_404(SemanticDomain, pk=pk) if pk is not None else None
  form = _field_styles(SemanticDomainForm(request.POST or None, instance=instance))
  if request.method == "POST" and form.is_valid():
    with transaction.atomic():
      domain = form.save()
    return redirect("semantic_catalog")
  return render(request, "metadata/semantic/editor.html", {
    "form": form, "heading": "Edit Semantic Domain" if instance else "Create Semantic Domain",
    "back_url": reverse("semantic_catalog"),
  })


@login_required
@require_http_methods(["POST"])
def semantic_domain_delete(request, pk):
  _require_authoring()
  if not request.user.has_perm("metadata.delete_semanticdomain"):
    raise PermissionDenied
  with transaction.atomic():
    domain = get_object_or_404(SemanticDomain.objects.select_for_update(), pk=pk)
    if domain.semantic_models.exists():
      messages.error(request, "Semantic Domain cannot be deleted while Semantic Models are assigned to it.")
    else:
      domain.delete()
      messages.success(request, "Semantic Domain deleted.")
  return redirect("semantic_catalog")


@login_required
@require_http_methods(["GET", "POST"])
def semantic_model_editor(request, pk=None):
  _require_authoring()
  permission = "metadata.change_semanticmodel" if pk is not None else "metadata.add_semanticmodel"
  if not request.user.has_perm(permission):
    raise PermissionDenied
  instance = get_object_or_404(SemanticModel, pk=pk) if pk is not None else None
  form = _field_styles(SemanticModelForm(request.POST or None, instance=instance))
  if request.method == "POST" and form.is_valid():
    with transaction.atomic():
      model = form.save()
    return redirect("semantic_model_detail", pk=model.pk)
  return render(request, "metadata/semantic/editor.html", {
    "form": form, "heading": "Edit Semantic Model" if instance else "Create Semantic Model",
    "back_url": reverse("semantic_model_detail", args=[pk]) if instance else reverse("semantic_catalog"),
    "guidance": "The Fact Dataset must come from Serving. Confirm its Grain before publication; incomplete models remain editable.",
  })


@login_required
@permission_required("metadata.view_semanticmodel", raise_exception=True)
def semantic_model_detail(request, pk):
  model = get_object_or_404(
    SemanticModel.objects.select_related("domain", "fact_dataset", "fact_dataset__target_schema"),
    pk=pk,
  )
  report = validate_semantic_model_contract(model)
  return render(request, "metadata/semantic/model_detail.html", {
    "semantic_model": model,
    "report": report,
    "can_export_tmdl": request.user.has_perms(TMDL_EXPORT_PERMISSIONS),
    "can_delete": request.user.has_perm("metadata.delete_semanticmodel") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
    "delete_blockers": model_delete_blockers(model),
    "relationships": model.relationships.select_related("dimension").order_by("role"),
    "can_add_relationship": request.user.has_perm("metadata.add_semanticrelationship") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
    "metrics": model.metrics.order_by("name"),
    "can_add_metric": request.user.has_perm("metadata.add_semanticmetric") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
    "can_edit": request.user.has_perm("metadata.change_semanticmodel") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
  })


@login_required
@permission_required(TMDL_EXPORT_PERMISSIONS, raise_exception=True)
@never_cache
@require_http_methods(["GET", "POST"])
def semantic_model_export_tmdl(request, pk):
  model = get_object_or_404(SemanticModel, pk=pk)
  targets = list(System.objects.filter(active=True, is_target=True).order_by("short_name"))
  selected_name = (request.POST if request.method == "POST" else request.GET).get("target_system")
  if selected_name is None and request.method == "GET":
    try:
      selected_name = resolve_target_system_name()
    except RuntimeError:
      selected_name = targets[0].short_name if len(targets) == 1 else None
  target = next((item for item in targets if item.short_name == selected_name), None)
  form, fingerprint, limitations, changed = None, None, (), False
  binding, defaults, profile_name, error = None, {}, None, None
  reviewed_connection = ()
  consumer_key_evidence = None
  if target is None:
    error = "Select an active Target System." if targets else "No active Target System is configured."
  else:
    try:
      binding = target_tmdl_binding(target)
    except TMDLCompatibilityError as exc:
      error = str(exc)
    if binding is not None:
      try:
        profile_name = load_profile(None).name
      except Exception:
        error = "The active runtime profile could not be resolved. Check the runtime configuration."
      if not error:
        defaults = target_binding_defaults(target, binding)
        form = _field_styles(SemanticTMDLExportForm(
          request.POST if request.method == "POST" else None, binding=binding, defaults=defaults,
        ))
  if request.method == "POST" and form is not None and form.is_valid():
    try:
      values = merge_binding_values(binding, defaults, form.cleaned_data)
      with transaction.atomic():
        contract = build_semantic_consumer_contract(model)
        contract, consumer_key_evidence = prepare_tmdl_consumer_keys(
          contract, target=target, binding_values=values, profile_name=profile_name)
        script = render_semantic_tmdl(contract, binding=binding, binding_values=values)
        limitations = semantic_tmdl_type_limitations(contract)
      evidence = json.dumps([profile_name, target.short_name, target.type, script, limitations, consumer_key_evidence], ensure_ascii=False)
      fingerprint = sha256(evidence.encode("utf-8")).hexdigest()
      reviewed_connection = tuple((field.label, values[field.name]) for field in binding.fields)
    except (ValidationError, TMDLCompatibilityError) as exc:
      form.add_error(None, " ".join(exc.messages) if isinstance(exc, ValidationError) else str(exc))
    else:
      if request.POST.get("action") == "download":
        if request.POST.get("review_fingerprint") == fingerprint:
          filename = (slugify(model.name) or str(model.logical_key)) + ".tmdl"
          response = HttpResponse(script, content_type="text/plain; charset=utf-8")
          response["Content-Disposition"] = content_disposition_header(True, filename)
          response["X-Content-Type-Options"] = "nosniff"
          return response
        changed = True
  return render(request, "metadata/semantic/tmdl_export.html", {
    "semantic_model": model, "form": form, "review_fingerprint": fingerprint,
    "limitations": limitations, "review_changed": changed, "targets": targets,
    "target": target, "profile_name": profile_name, "preview": bool(binding and binding.preview),
    "binding_error": error, "reviewed_connection": reviewed_connection,
    "preview_notice": getattr(binding, "preview_notice", ""),
    "consumer_key_evidence": consumer_key_evidence,
    "show_overrides": bool(form is not None and (form.errors or any(
      request.POST.get(field.name) or not defaults.get(field.name) for field in binding.fields
    ))),
  })


@login_required
@require_http_methods(["POST"])
def semantic_model_delete(request, pk):
  _require_authoring()
  if not request.user.has_perm("metadata.delete_semanticmodel"):
    raise PermissionDenied
  model = get_object_or_404(SemanticModel, pk=pk)
  try:
    delete_semantic_model(model)
  except ValidationError as exc:
    messages.error(request, " ".join(exc.messages))
    return redirect("semantic_model_detail", pk=pk)
  except (ProtectedError, IntegrityError):
    messages.error(request, "Semantic Model cannot be deleted while its metadata is referenced.")
    return redirect("semantic_model_detail", pk=pk)
  messages.success(request, "Semantic Model deleted.")
  return redirect("semantic_catalog")


# Dimension and hierarchy editing is intentionally separate from ELEVATA_CRUD.
# Only the canonical semantic services write membership and level positions.
def _serving_datasets():
  return TargetDataset.objects.filter(
    target_schema__short_name="serving", active=True,
  ).order_by("target_dataset_name", "pk")


def _available_dimension_datasets():
  return _serving_datasets().exclude(pk__in=SemanticDimension.objects.values("source_dataset_id"))


def _requested_serving_dataset(value):
  try:
    return _serving_datasets().filter(pk=value).first()
  except (ValueError, TypeError, ValidationError, OverflowError):
    return None


def _published_columns(dataset):
  if dataset is None:
    return TargetColumn.objects.none()
  return TargetColumn.objects.filter(
    target_dataset=dataset, active=True,
  ).order_by("ordinal_position", "pk")


def _column_choices(dataset, *, key=False):
  return [(column.pk, column.target_column_name + (" (nullable — not a valid key)" if key and column.nullable else ""))
          for column in _published_columns(dataset)]


class SemanticDimensionEditorForm(forms.ModelForm):
  key_columns = forms.MultipleChoiceField(
    label="Dimension key fields", required=True,
    widget=forms.CheckboxSelectMultiple,
    help_text="Select one or more Serving fields. Composite keys are supported.",
  )
  attribute_columns = forms.MultipleChoiceField(
    label="Published semantic attributes", required=False,
    widget=forms.CheckboxSelectMultiple,
    help_text="Select the fields to publish as semantic attributes. No attributes are selected automatically. TMDL also retains declared keys, labels and hierarchy fields.",
  )

  class Meta:
    model = SemanticDimension
    fields = ("source_dataset", "name", "description", "key_columns", "label_column", "attribute_columns", "active")
    widgets = {"description": forms.Textarea(attrs={"rows": 2})}
    labels = {"source_dataset": "Serving Dataset", "label_column": "Label Field (optional)"}

  def __init__(self, *args, **kwargs):
    super().__init__(*args, **kwargs)
    self.fields["source_dataset"].queryset = _available_dimension_datasets()
    self.fields["source_dataset"].error_messages["invalid_choice"] = (
      "Select an active Serving dataset that is not already bound to a Semantic Dimension."
    )
    if self.instance.pk:
      self.fields["source_dataset"].disabled = True
      self.fields["source_dataset"].queryset = TargetDataset.objects.filter(pk=self.instance.source_dataset_id)
    dataset = None
    if self.instance.pk:
      dataset = self.instance.source_dataset
    elif self.is_bound or self.initial.get("source_dataset"):
      value = self.data.get("source_dataset") if self.is_bound else self.initial["source_dataset"]
      candidate = _requested_serving_dataset(value)
      if candidate and self.fields["source_dataset"].queryset.filter(pk=candidate.pk).exists():
        dataset = candidate
    self.calendar_source = resolve_calendar_source(dataset)
    columns = _published_columns(dataset)
    self.fields["key_columns"].choices = _column_choices(dataset, key=True)
    suggestion = suggest_dimension_initialization(dataset) if dataset and dataset.target_schema.short_name == "serving" else None
    attribute_ids = set(suggestion.candidate_attribute_column_ids) if suggestion else set()
    if self.instance.pk:
      attribute_ids.update(self.instance.attributes.values_list("target_column_id", flat=True))
    self.fields["attribute_columns"].choices = [
      (col.pk, col.target_column_name) for col in columns if col.pk in attribute_ids
    ]
    self.fields["label_column"].queryset = columns
    self.fields["label_column"].label_from_instance = lambda column: column.target_column_name
    if self.instance.pk:
      self.initial["key_columns"] = list(self.instance.key_components.values_list("target_column_id", flat=True))
      self.initial["attribute_columns"] = list(self.instance.attributes.values_list("target_column_id", flat=True))
    elif dataset and not self.is_bound:
      self.initial.setdefault("name", dataset.target_dataset_name)
      self.initial["key_columns"] = suggestion.suggested_key_column_ids
    if not self.instance.pk:
      self.fields["source_dataset"].widget.attrs.update({
        "hx-get": reverse("semantic_dimension_create"),
        "hx-trigger": "change",
        "hx-target": "#dimension-fields",
        "hx-swap": "outerHTML",
        "hx-include": "#id_name, #id_description, #id_active, #dimension-previous-dataset",
        "hx-sync": "closest form:replace",
        "hx-disabled-elt": "#dimension-save, #id_name, #id_description, #id_active",
      })

  def clean(self):
    cleaned = super().clean()
    dataset = cleaned.get("source_dataset")
    label = cleaned.get("label_column")
    if dataset and dataset.target_schema.short_name != "serving":
      self.add_error("source_dataset", "Select a Serving dataset.")
    if dataset and label and label.target_dataset_id != dataset.pk:
      self.add_error("label_column", "Select a field from this Serving dataset.")
    return cleaned


@login_required
@permission_required("metadata.view_semanticdimension", raise_exception=True)
def semantic_dimension_catalog(request):
  dimensions = SemanticDimension.objects.select_related("source_dataset").prefetch_related(
    "attributes__target_column", "key_components__target_column",
  ).order_by("name")
  return render(request, "metadata/semantic/dimensions.html", {
    "dimensions": dimensions,
    "can_add": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and request.user.has_perm("metadata.add_semanticdimension"),
    "can_edit": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and request.user.has_perm("metadata.change_semanticdimension"),
  })


@login_required
@require_http_methods(["GET", "POST"])
def semantic_dimension_editor(request, pk=None):
  _require_authoring()
  permission = "metadata.change_semanticdimension" if pk else "metadata.add_semanticdimension"
  if not request.user.has_perm(permission):
    raise PermissionDenied
  instance = get_object_or_404(SemanticDimension, pk=pk) if pk else None
  initial = {}
  if not instance and request.method == "GET":
    dataset = _requested_serving_dataset(request.GET.get("source_dataset"))
    if dataset and not _available_dimension_datasets().filter(pk=dataset.pk).exists():
      dataset = None
    if dataset:
      initial["source_dataset"] = dataset.pk
    if "previous_dataset" in request.GET:
      previous = _requested_serving_dataset(request.GET.get("previous_dataset"))
      name = request.GET.get("name", "")
      previous_name = previous.target_dataset_name if previous else ""
      initial["name"] = (dataset.target_dataset_name if dataset else "") if name == previous_name else name
      initial["description"] = request.GET.get("description", "")
      initial["active"] = request.GET.get("active") == "on"
  form = _field_styles(SemanticDimensionEditorForm(
    request.POST if request.method == "POST" else None, instance=instance, initial=initial,
  ))
  if request.method == "POST" and form.is_valid():
    data = form.cleaned_data
    try:
      with transaction.atomic():
        if instance:
          obj = form.save()
          set_dimension_key(obj, key_column_ids=data["key_columns"])
          set_dimension_attributes(obj, attribute_column_ids=data["attribute_columns"])
        else:
          obj = initialize_semantic_dimension(
            name=data["name"], description=data["description"],
            source_dataset=data["source_dataset"],
            key_column_ids=data["key_columns"],
            attribute_column_ids=data["attribute_columns"],
            label_column_id=data["label_column"].pk if data["label_column"] else None,
          )
          if not data["active"]:
            obj.active = False
            obj.save(update_fields=["active", "retired_at"])
      return redirect("semantic_dimension_detail", pk=obj.pk)
    except ValidationError as exc:
      form.add_error(None, exc)
    except IntegrityError:
      if instance or not SemanticDimension.objects.filter(source_dataset=data["source_dataset"]).exists():
        raise
      form.add_error("source_dataset", "This Serving dataset already has a Semantic Dimension.")
  template = "metadata/semantic/dimension_editor.html"
  if not instance and request.method == "GET" and request.headers.get("HX-Request") == "true":
    template = "metadata/partials/_dimension_fields.html"
  return render(request, template, {
    "form": form,
    "dimension": instance,
    "heading": "Edit Semantic Dimension" if instance else "Create Semantic Dimension",
    "back_url": reverse("semantic_dimension_detail", args=[pk]) if instance else reverse("semantic_dimension_catalog"),
  })


def _dimension_delete_blocked(dimension):
  return (
    dimension.relationships.exists()
    or SemanticMetricContextOverride.objects.filter(hierarchy__dimension=dimension).exists()
    or SemanticMetricContextOverride.objects.filter(target_level__hierarchy__dimension=dimension).exists()
    or SemanticMetricTimeContext.objects.filter(hierarchy__dimension=dimension).exists()
    or SemanticMetricTimeContext.objects.filter(rolling_level__hierarchy__dimension=dimension).exists()
  )


@login_required
@require_http_methods(["POST"])
def semantic_dimension_delete(request, pk):
  _require_authoring()
  if not request.user.has_perm("metadata.delete_semanticdimension"):
    raise PermissionDenied
  try:
    with transaction.atomic():
      dimension = get_object_or_404(SemanticDimension.objects.select_for_update(), pk=pk)
      if _dimension_delete_blocked(dimension):
        messages.error(request, "Semantic Dimension cannot be deleted while it or its hierarchies are referenced.")
        return redirect("semantic_dimension_detail", pk=pk)
      dimension.delete()
  except ProtectedError:
    messages.error(request, "Semantic Dimension cannot be deleted while it or its hierarchies are referenced.")
    return redirect("semantic_dimension_detail", pk=pk)
  messages.success(request, "Semantic Dimension deleted.")
  return redirect("semantic_dimension_catalog")


@login_required
@permission_required("metadata.view_semanticdimension", raise_exception=True)
def semantic_dimension_detail(request, pk):
  dimension = get_object_or_404(SemanticDimension.objects.select_related(
    "source_dataset", "label_column",
  ), pk=pk)
  calendar_source = resolve_calendar_source(dimension.source_dataset)
  return render(request, "metadata/semantic/dimension_detail.html", {
    "dimension": dimension,
    "calendar_source": calendar_source,
    "calendar_issues": validate_calendar_dimension(dimension) if calendar_source.definitions else (),
    "key_components": dimension.key_components.select_related("target_column"),
    "attributes": dimension.attributes.select_related("target_column"),
    "hierarchies": dimension.hierarchies.prefetch_related("levels").order_by("name"),
    "can_delete": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and request.user.has_perm("metadata.delete_semanticdimension"),
    "delete_blocked": _dimension_delete_blocked(dimension),
    "can_edit": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and request.user.has_perm("metadata.change_semanticdimension"),
    "can_add_hierarchy": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and request.user.has_perm("metadata.add_semantichierarchy"),
  })


class SemanticHierarchyForm(forms.ModelForm):
  class Meta:
    model = SemanticHierarchy
    fields = ("name", "description", "calendar_kind")
    widgets = {"description": forms.Textarea(attrs={"rows": 2})}

  def __init__(self, *args, dimension, allow_calendar=False, **kwargs):
    super().__init__(*args, **kwargs)
    source = resolve_calendar_source(dimension.source_dataset)
    if self.instance.pk or not source.definitions or not allow_calendar:
      self.fields.pop("calendar_kind")
    else:
      field = self.fields["calendar_kind"]
      field.label = "Hierarchy type"
      field.help_text = "Calendar hierarchies initialize their period levels from the generated Calendar."
      field.choices = [(value, label if value else "Custom hierarchy")
        for value, label in field.choices
        if value != "fiscal" or (source.definition and source.definition.fiscal_enabled)]


@login_required
@require_http_methods(["GET", "POST"])
def semantic_hierarchy_editor(request, dimension_pk, pk=None):
  _require_authoring()
  permission = "metadata.change_semantichierarchy" if pk else "metadata.add_semantichierarchy"
  if not request.user.has_perm(permission):
    raise PermissionDenied
  dimension = get_object_or_404(SemanticDimension, pk=dimension_pk)
  hierarchy = get_object_or_404(SemanticHierarchy, pk=pk, dimension=dimension) if pk else None
  allow_calendar = request.user.has_perm("metadata.add_semantichierarchylevel") and request.user.has_perm(
    "metadata.add_semantichierarchylevelkeycomponent")
  form = SemanticHierarchyForm(request.POST or None, instance=hierarchy,
    dimension=dimension, allow_calendar=allow_calendar)
  if request.method == "POST" and form.is_valid():
    try:
      with transaction.atomic():
        obj = form.save(commit=False)
        obj.dimension = dimension
        obj.full_clean()
        obj.save()
        if hierarchy is None and obj.calendar_kind:
          initialize_calendar_hierarchy(obj)
      return redirect("semantic_hierarchy_detail", pk=obj.pk)
    except ValidationError as exc:
      form.add_error(None, ValidationError(exc.messages))
  return render(request, "metadata/semantic/editor.html", {
    "form": _field_styles(form), "heading": "Edit Hierarchy" if hierarchy else "Create Hierarchy",
    "back_url": reverse("semantic_hierarchy_detail", args=[hierarchy.pk]) if hierarchy else reverse("semantic_dimension_detail", args=[dimension.pk]),
    "guidance": "Levels run from detail to coarser grouping. Their order is managed automatically.",
  })


class SemanticHierarchyLevelForm(forms.Form):
  name = forms.CharField(max_length=100)
  label_column = forms.ChoiceField(required=False, label="Label field (optional)")
  key_columns = forms.MultipleChoiceField(
    label="Level key fields", widget=forms.CheckboxSelectMultiple,
    help_text="Choose one or more columns identifying this level.",
  )
  after_level = forms.ChoiceField(required=False, label="Insert after")

  def __init__(self, *args, hierarchy, level=None, **kwargs):
    super().__init__(*args, **kwargs)
    choices = _column_choices(hierarchy.dimension.source_dataset)
    self.fields["key_columns"].choices = _column_choices(hierarchy.dimension.source_dataset, key=True)
    self.fields["label_column"].choices = [("", "— no label —")] + choices
    self.fields["after_level"].choices = [("", "At end")] + [
      (item.pk, item.name) for item in hierarchy.levels.order_by("ordinal_position", "pk")
    ]
    if level:
      self.fields.pop("after_level")
      if hierarchy.calendar_kind or hierarchy_is_referenced(hierarchy):
        self.fields.pop("key_columns")
      self.initial.update({
        "name": level.name,
        "label_column": level.label_column_id or "",
        "key_columns": list(level.key_components.values_list("target_column_id", flat=True)),
      })


@login_required
@permission_required("metadata.view_semantichierarchy", raise_exception=True)
def semantic_hierarchy_detail(request, pk):
  hierarchy = get_object_or_404(SemanticHierarchy.objects.select_related("dimension"), pk=pk)
  referenced = hierarchy_is_referenced(hierarchy)
  authoring = getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
  return render(request, "metadata/semantic/hierarchy_detail.html", {
    "referenced": referenced,
    "required_by_ordered_rollup": hierarchy_required_by_ordered_rollup(hierarchy),
    "can_delete": authoring and request.user.has_perm("metadata.delete_semantichierarchy"),
    "can_edit_level": authoring and request.user.has_perm("metadata.change_semantichierarchylevel"),
    "hierarchy": hierarchy,
    "levels": hierarchy.levels.select_related("label_column").prefetch_related("key_components__target_column").order_by("ordinal_position", "pk"),
    "can_edit": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and request.user.has_perm("metadata.change_semantichierarchy"),
    # Visibility reflects applicability and permission; availability reflects the contract.
    "show_reorder": not hierarchy.calendar_kind and authoring
      and request.user.has_perm("metadata.change_semantichierarchylevel"),
    "show_add_level": not hierarchy.calendar_kind and authoring
      and request.user.has_perm("metadata.add_semantichierarchylevel"),
    "show_remove_level": not hierarchy.calendar_kind and authoring
      and request.user.has_perm("metadata.delete_semantichierarchylevel"),
    "can_reorder": not hierarchy.calendar_kind and not referenced and authoring
      and request.user.has_perm("metadata.change_semantichierarchylevel"),
    "can_add_level": not hierarchy.calendar_kind and not referenced and authoring
      and request.user.has_perm("metadata.add_semantichierarchylevel"),
    "can_remove_level": not hierarchy.calendar_kind and not referenced and authoring
      and request.user.has_perm("metadata.delete_semantichierarchylevel"),
  })


@login_required
@require_http_methods(["GET", "POST"])
def semantic_hierarchy_add_level(request, pk):
  _require_authoring()
  if not request.user.has_perm("metadata.add_semantichierarchylevel"):
    raise PermissionDenied
  hierarchy = get_object_or_404(SemanticHierarchy, pk=pk)
  if hierarchy.calendar_kind:
    raise PermissionDenied("Calendar hierarchy levels follow the generated period path.")
  if request.method == "GET" and hierarchy_is_referenced(hierarchy):
    messages.error(request, "This Hierarchy is used by a Metric context. Its level path is protected.")
    return redirect("semantic_hierarchy_detail", pk=pk)
  form = SemanticHierarchyLevelForm(request.POST or None, hierarchy=hierarchy)
  if request.method == "POST" and form.is_valid():
    data = form.cleaned_data
    try:
      add_hierarchy_level(
        hierarchy, name=data["name"], key_column_ids=data["key_columns"],
        label_column_id=int(data["label_column"]) if data["label_column"] else None,
        after_level_id=int(data["after_level"]) if data["after_level"] else None,
      )
      return redirect("semantic_hierarchy_detail", pk=hierarchy.pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/editor.html", {
    "form": _field_styles(form), "heading": "Add Hierarchy Level",
    "back_url": reverse("semantic_hierarchy_detail", args=[pk]),
    "guidance": "Select a level key and its place in the detail-to-coarse hierarchy.",
  })


@login_required
@require_http_methods(["POST"])
def semantic_hierarchy_delete(request, pk):
  _require_authoring()
  if not request.user.has_perm("metadata.delete_semantichierarchy"):
    raise PermissionDenied
  hierarchy = get_object_or_404(SemanticHierarchy, pk=pk)
  dimension_pk = hierarchy.dimension_id
  try:
    delete_hierarchy(hierarchy)
  except ValidationError as exc:
    messages.error(request, " ".join(exc.messages))
    return redirect("semantic_hierarchy_detail", pk=pk)
  except ProtectedError:
    messages.error(request, "This Hierarchy cannot be deleted while referenced.")
    return redirect("semantic_hierarchy_detail", pk=pk)
  messages.success(request, "Hierarchy deleted.")
  return redirect("semantic_dimension_detail", pk=dimension_pk)


@login_required
@require_http_methods(["POST"])
def semantic_hierarchy_level_action(request, pk, level_pk):
  _require_authoring()
  hierarchy = get_object_or_404(SemanticHierarchy, pk=pk)
  if hierarchy.calendar_kind:
    raise PermissionDenied("Calendar hierarchy levels follow the generated period path.")
  action = request.POST.get("action")
  try:
    with transaction.atomic():
      hierarchy = get_object_or_404(SemanticHierarchy.objects.select_for_update(), pk=pk)
      level = get_object_or_404(SemanticHierarchyLevel, pk=level_pk, hierarchy=hierarchy)
      if action == "delete":
        if not request.user.has_perm("metadata.delete_semantichierarchylevel"):
          raise PermissionDenied
        remove_hierarchy_level(level)
      elif action in ("up", "down"):
        if not request.user.has_perm("metadata.change_semantichierarchylevel"):
          raise PermissionDenied
        ids = list(hierarchy.levels.order_by("ordinal_position", "pk").values_list("pk", flat=True))
        index = ids.index(level.pk)
        next_index = index + (-1 if action == "up" else 1)
        if 0 <= next_index < len(ids):
          ids[index], ids[next_index] = ids[next_index], ids[index]
          reorder_hierarchy_levels(hierarchy, level_ids=ids)
      else:
        raise ValidationError("Unsupported hierarchy action.")
  except ValidationError as exc:
    messages.error(request, " ".join(exc.messages))
  except ProtectedError:
    messages.error(request, "This Hierarchy level cannot be removed while referenced.")
  return redirect("semantic_hierarchy_detail", pk=pk)


@login_required
@require_http_methods(["GET", "POST"])
def semantic_hierarchy_edit_level(request, pk, level_pk):
  _require_authoring()
  if not request.user.has_perm("metadata.change_semantichierarchylevel"):
    raise PermissionDenied
  hierarchy = get_object_or_404(SemanticHierarchy, pk=pk)
  level = get_object_or_404(SemanticHierarchyLevel, pk=level_pk, hierarchy=hierarchy)
  form = SemanticHierarchyLevelForm(request.POST or None, hierarchy=hierarchy, level=level)
  if request.method == "POST" and form.is_valid():
    data = form.cleaned_data
    try:
      edit_hierarchy_level(
        level, name=data["name"],
        label_column_id=int(data["label_column"]) if data["label_column"] else None,
        key_column_ids=data.get("key_columns"),
      )
      return redirect("semantic_hierarchy_detail", pk=pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/editor.html", {
    "form": _field_styles(form), "heading": "Edit Hierarchy Level",
    "back_url": reverse("semantic_hierarchy_detail", args=[pk]),
    "show_protected_level_keys": "key_columns" not in form.fields,
    "protected_level_keys": list(level.key_components.select_related("target_column").values_list(
      "target_column__target_column_name", flat=True)) if "key_columns" not in form.fields else None,
    "guidance": "Change the name or label. The level key and path are protected." if "key_columns" not in form.fields else "Change the name, key fields or label without changing this level's identity or position.",
  })


# Semantic Relationship editor: one Fact field is chosen for every Dimension key component.
# No direct CRUD editing of SemanticRelationshipComponent is exposed.
class SemanticRelationshipForm(forms.ModelForm):
  class Meta:
    model = SemanticRelationship
    fields = ("dimension", "role", "cardinality")
    labels = {"dimension": "Semantic Dimension", "role": "Relationship Role (optional)", "cardinality": "Fact-to-Dimension Cardinality"}

  def __init__(self, *args, semantic_model, **kwargs):
    super().__init__(*args, **kwargs)
    self.semantic_model = semantic_model
    self.instance.semantic_model = semantic_model
    self.fields["dimension"].queryset = SemanticDimension.objects.filter(active=True).select_related("source_dataset").order_by("name")
    if self.instance.pk:
      # Changing the Dimension would silently invalidate existing mapped target keys.
      self.fields["dimension"].disabled = True
      self.fields["dimension"].queryset = SemanticDimension.objects.filter(pk=self.instance.dimension_id)
    dimension = self.instance.dimension if self.instance.pk else None
    if not self.instance.pk:
      self.fields["dimension"].widget.attrs.update({
        "hx-get": reverse("semantic_relationship_create", args=[semantic_model.pk]),
        "hx-trigger": "change", "hx-target": "#relationship-fields",
        "hx-swap": "outerHTML", "hx-include": "#id_role, #id_cardinality",
        "hx-sync": "closest form:replace",
        "hx-disabled-elt": "#relationship-save, #id_role, #id_cardinality",
      })
      selected = self.data.get("dimension") if self.is_bound else self.initial.get("dimension")
      if selected and str(selected).isdigit():
        dimension = self.fields["dimension"].queryset.filter(pk=selected).first()
    self.selected_dimension = dimension
    self.mapping_fields = []
    if dimension is not None:
      source_columns = list(_published_columns(semantic_model.fact_dataset))
      source_choices = [("", "— Select Fact field —")] + [
        (str(column.pk), column.target_column_name) for column in source_columns
      ]
      existing = {}
      if self.instance.pk:
        existing = dict(self.instance.components.values_list("target_column_id", "source_column_id"))
      for key in dimension.key_components.select_related("target_column").order_by(
        "target_column__ordinal_position", "target_column_id",
      ):
        field_name = f"fact_key_for_{key.target_column_id}"
        field = forms.ChoiceField(
          label=f"Key field in Fact Dataset for {key.target_column.target_column_name}",
          choices=source_choices, required=True,
          help_text="Select the field in the Fact Dataset that matches this Dimension Key.",
        )
        self.fields[field_name] = field
        if key.target_column_id in existing:
          self.initial[field_name] = str(existing[key.target_column_id])
        self.mapping_fields.append(field_name)

  def clean(self):
    cleaned = super().clean()
    dimension = cleaned.get("dimension")
    if dimension is None:
      return cleaned
    if dimension.source_dataset.target_schema.short_name != "serving":
      self.add_error("dimension", "Choose a Dimension based on a Serving dataset.")
    keys = list(dimension.key_components.values_list("target_column_id", flat=True))
    if not keys:
      self.add_error("dimension", "Define the Dimension key before creating a Relationship.")
      return cleaned
    if len(keys) != len(self.mapping_fields):
      self.add_error("dimension", "Dimension keys changed; reload the editor before saving.")
      return cleaned
    sources = [cleaned.get(name) for name in self.mapping_fields]
    if all(sources) and len(sources) != len(set(sources)):
      raise forms.ValidationError("Each Fact field may be mapped only once.")
    return cleaned

  def column_pairs(self):
    return [
      (int(self.cleaned_data[name]), int(name.removeprefix("fact_key_for_")))
      for name in self.mapping_fields
    ]


@login_required
@require_http_methods(["GET", "POST"])
def semantic_relationship_editor(request, model_pk, pk=None):
  _require_authoring()
  permission = "metadata.change_semanticrelationship" if pk else "metadata.add_semanticrelationship"
  if not request.user.has_perm(permission):
    raise PermissionDenied
  semantic_model = get_object_or_404(SemanticModel, pk=model_pk)
  relationship = get_object_or_404(
    SemanticRelationship, pk=pk, semantic_model=semantic_model,
  ) if pk else None
  initial = {}
  if not relationship and request.method == "GET":
    selected = request.GET.get("dimension")
    if selected and selected.isdigit() and SemanticDimension.objects.filter(pk=selected, active=True).exists():
      initial["dimension"] = selected
    for name in ("role", "cardinality"):
      if name in request.GET:
        initial[name] = request.GET[name]
  form = SemanticRelationshipForm(
    request.POST or None, instance=relationship,
    semantic_model=semantic_model, initial=initial,
  )
  # GET refreshes the key mapping; POST validates the complete mapping.
  if request.method == "POST" and form.is_valid():
    data = form.cleaned_data
    try:
      if relationship:
        with transaction.atomic():
          SemanticModel.objects.select_for_update().get(pk=semantic_model.pk)
          locked = SemanticRelationship.objects.select_for_update().get(pk=relationship.pk)
          locked.role = data["role"]
          locked.cardinality = data["cardinality"]
          locked.full_clean()
          locked.save(update_fields=["role", "cardinality"])
          set_semantic_relationship_mapping(locked, column_pairs=form.column_pairs())
      else:
        relationship = create_semantic_relationship(
          semantic_model=semantic_model,
          dimension=data["dimension"], role=data["role"],
          cardinality=data["cardinality"], column_pairs=form.column_pairs(),
        )
      return redirect("semantic_relationship_detail", model_pk=model_pk, pk=relationship.pk)
    except ValidationError as exc:
      form.add_error(None, exc)
    except IntegrityError:
      form.add_error(None, "Relationship names or key mappings conflict with existing metadata. Reload and try again.")
  template = "metadata/semantic/relationship_editor.html"
  if not relationship and request.method == "GET" and request.headers.get("HX-Request") == "true":
    template = "metadata/partials/_relationship_fields.html"
  return render(request, template, {
    "form": _field_styles(form), "semantic_model": semantic_model,
    "relationship": relationship, "selected_dimension": form.selected_dimension,
    "mapping_fields": form.mapping_fields,
    "heading": "Edit Dimension Relationship" if relationship else "Add Dimension Relationship",
  })


@login_required
@permission_required("metadata.view_semanticrelationship", raise_exception=True)
def semantic_relationship_detail(request, model_pk, pk):
  relationship = get_object_or_404(
    SemanticRelationship.objects.select_related(
      "semantic_model", "dimension", "dimension__source_dataset",
    ), pk=pk, semantic_model_id=model_pk,
  )
  result = validate_semantic_relationship(relationship)
  return render(request, "metadata/semantic/relationship_detail.html", {
    "relationship": relationship, "validation": result,
    "can_delete": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and request.user.has_perm("metadata.delete_semanticrelationship"),
    "delete_blockers": relationship_delete_blockers(relationship),
    "components": relationship.components.select_related(
      "source_column", "target_column",
    ).order_by("target_column__ordinal_position", "target_column_id"),
    "can_edit": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and request.user.has_perm("metadata.change_semanticrelationship"),
  })


@login_required
@require_http_methods(["POST"])
def semantic_relationship_delete(request, model_pk, pk):
  _require_authoring()
  if not request.user.has_perm("metadata.delete_semanticrelationship"):
    raise PermissionDenied
  relationship = get_object_or_404(SemanticRelationship, pk=pk, semantic_model_id=model_pk)
  try:
    delete_semantic_relationship(relationship)
  except ValidationError as exc:
    messages.error(request, " ".join(exc.messages))
    return redirect("semantic_relationship_detail", model_pk=model_pk, pk=pk)
  except (ProtectedError, IntegrityError):
    messages.error(request, "Relationship cannot be deleted while referenced.")
    return redirect("semantic_relationship_detail", model_pk=model_pk, pk=pk)
  messages.success(request, "Relationship deleted.")
  return redirect("semantic_model_detail", pk=model_pk)


# Metric UI: guarded, guided metadata mutations only. No generic Semantic CRUD.
def _metric_permission(request, action):
  if not request.user.has_perm(f"metadata.{action}_semanticmetric"):
    raise PermissionDenied


def _metric_reference_permission(request):
  if not request.user.has_perm("metadata.change_semanticmetric"):
    raise PermissionDenied


class MetricPresentationForm(forms.Form):

  def __init__(self, *args, **kwargs):
    super().__init__(*args, **kwargs)
    derived = not isinstance(self, BaseMetricForm)
    choices = [("", "Inherit where possible" if derived else "Not specified"), *METRIC_FORMAT_CHOICES]
    existing = self.initial.get("format")
    if existing and existing not in dict(choices):
      choices.append((existing, existing))
    self.fields["format"].widget.choices = choices
    self.fields["unit"].widget.attrs["list"] = "metric-unit-suggestions"
    self.fields["format"].help_text = "Preferred presentation of the Metric value."
    if derived:
      self.fields["unit"].help_text += " Leave empty to inherit where possible."

  def clean_format(self):
    value = self.cleaned_data["format"]
    if value not in dict(self.fields["format"].widget.choices):
      raise ValidationError("Choose a supported presentation format.")
    return value


class BaseMetricForm(MetricPresentationForm):
  name = forms.CharField(max_length=100)
  description = forms.CharField(max_length=255, required=False, widget=forms.Textarea(attrs={"rows": 2}))
  source_column = forms.ModelChoiceField(queryset=TargetColumn.objects.none(), label="Fact Serving Field")
  base_aggregation = forms.ChoiceField(choices=SEMANTIC_AGGREGATION_CHOICES)
  format = forms.CharField(max_length=50, required=False, widget=forms.Select)
  unit = forms.CharField(max_length=50, required=False, help_text="Business unit, e.g. EUR, kg or days.")
  active = forms.BooleanField(required=False, initial=True)

  def __init__(self, *args, semantic_model, **kwargs):
    super().__init__(*args, **kwargs)
    self.fields["source_column"].queryset = _published_columns(semantic_model.fact_dataset)


class DerivedMetricForm(MetricPresentationForm):
  name = forms.CharField(max_length=100)
  description = forms.CharField(max_length=255, required=False, widget=forms.Textarea(attrs={"rows": 2}))
  operator = forms.ChoiceField(label="Expression", choices=[
    ("metric_reference", "Single Metric Reference"), ("divide", "Divide"), ("add", "Add"), ("subtract", "Subtract"),
    ("multiply", "Multiply"),
  ])
  left_metric = forms.ModelChoiceField(queryset=SemanticMetric.objects.none(), label="First Metric")
  right_metric = forms.ModelChoiceField(queryset=SemanticMetric.objects.none(), label="Second Metric", required=False)
  format = forms.CharField(max_length=50, required=False, widget=forms.Select)
  unit = forms.CharField(max_length=50, required=False, help_text="Business unit, e.g. EUR, kg or days.")

  def __init__(self, *args, semantic_model, **kwargs):
    super().__init__(*args, **kwargs)
    available = SemanticMetric.objects.filter(
      semantic_model=semantic_model, active=True,
    ).order_by("name")
    self.fields["left_metric"].queryset = available
    self.fields["right_metric"].queryset = available

  def clean(self):
    data = super().clean()
    if data.get("operator") == "metric_reference":
      if data.get("right_metric"):
        self.add_error("right_metric", "A single Metric Reference does not use a second Metric.")
    elif data.get("operator") and not data.get("right_metric"):
      self.add_error("right_metric", "Choose a second Metric for this arithmetic expression.")
    return data


def _base_metric_initial(metric):
  return {name: getattr(metric, name) for name in (
    "name", "description", "source_column", "base_aggregation", "format", "unit", "active",
  )}


@login_required
@require_http_methods(["GET", "POST"])
def semantic_base_metric_editor(request, model_pk, pk=None):
  _require_authoring()
  _metric_permission(request, "change" if pk else "add")
  model = get_object_or_404(SemanticModel, pk=model_pk)
  metric = get_object_or_404(
    SemanticMetric, pk=pk, semantic_model=model, metric_type="base",
  ) if pk else None
  form = BaseMetricForm(
    request.POST or None, semantic_model=model,
    initial=_base_metric_initial(metric) if metric else None,
  )
  if request.method == "POST" and form.is_valid():
    data = form.cleaned_data
    try:
      if metric is None:
        with transaction.atomic():
          metric = create_base_metric(
            semantic_model=model, name=data["name"], description=data["description"],
            source_column=data["source_column"], base_aggregation=data["base_aggregation"],
            format=data["format"], unit=data["unit"],
          )
          if not data["active"]:
            metric.active = False
            metric.save()
      else:
        with transaction.atomic():
          locked = SemanticMetric.objects.select_for_update().get(pk=metric.pk)
          for key in ("name", "description", "source_column", "base_aggregation", "format", "unit", "active"):
            setattr(locked, key, data[key])
          locked.full_clean()
          result = validate_base_metric(locked)
          blockers = {
            "The Metric source must belong to its Model's Fact Dataset.",
            "Choose an active Serving column; this source field is retired.",
            "SUM and AVERAGE require a numeric Serving column.",
            "MIN and MAX require an orderable Serving column.",
            "Select SUM, COUNT, COUNT DISTINCT, AVERAGE, MIN or MAX.",
          }
          if any(message in blockers for message in result.issues):
            raise ValidationError(result.issues)
          locked.save()
          metric = locked
      return redirect("semantic_metric_detail", model_pk=model.pk, pk=metric.pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/metric_editor.html", {
    "form": _field_styles(form), "semantic_model": model, "metric": metric,
    "heading": "Edit Base Metric" if metric else "Create Base Metric",
    "guidance": "Base Metrics aggregate one published Fact field. Use Bizcore/Serving for row-level business calculations.",
  })


@login_required
@require_http_methods(["GET", "POST"])
def semantic_derived_metric_editor(request, model_pk):
  _require_authoring()
  _metric_permission(request, "add")
  model = get_object_or_404(SemanticModel, pk=model_pk)
  form = DerivedMetricForm(request.POST or None, semantic_model=model)
  if request.method == "POST" and form.is_valid():
    data = form.cleaned_data
    first = {"type": "metric_reference", "metric_id": data["left_metric"].pk}
    expression = first if data["operator"] == "metric_reference" else {
      "type": data["operator"], "operands": [
        first, {"type": "metric_reference", "metric_id": data["right_metric"].pk},
      ],
    }
    try:
      metric = create_derived_metric(
        semantic_model=model, name=data["name"], description=data["description"],
        format=data["format"], unit=data["unit"], expression=expression,
      )
      return redirect("semantic_metric_detail", model_pk=model.pk, pk=metric.pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/metric_editor.html", {
    "form": _field_styles(form), "semantic_model": model, "metric": None,
    "heading": "Create Derived Metric",
    "guidance": "Reference a single Metric for a context-specific calculation, or combine two Metrics using arithmetic. On the detail page, set a Context or Time transformation for each reference.",
    "derived_expression_editor": True,
  })


def _metric_expression_rows(nodes):
  """Present the expression in operand order without exposing storage ordinals."""
  children = {}
  for node in nodes:
    children.setdefault(node.parent_id, []).append(node)
  for siblings in children.values():
    siblings.sort(key=lambda node: (node.ordinal_position, node.pk))
  rows, visited = [], set()
  symbols = {"divide": "÷", "add": "+", "subtract": "−", "multiply": "×", "negate": "−"}
  def visit(node, label, depth):
    if node.pk in visited:
      return
    visited.add(node.pk)
    rows.append({"node": node, "label": label, "depth": depth,
      "symbol": symbols.get(node.node_type, ""), "operation": node.get_node_type_display()})
    for index, child in enumerate(children.get(node.pk, ()), 1):
      operand = ({1: "Numerator", 2: "Denominator"}.get(index)
        if node.node_type == "divide" else None)
      visit(child, operand or f"Operand {index}", depth + 1)
  for root in children.get(None, ()):
    visit(root, "Metric" if root.node_type == "metric_reference" else "Expression", 0)
  # Keep malformed or disconnected nodes visible for diagnostics and repair.
  for node in nodes:
    if node.pk not in visited:
      visit(node, "Disconnected expression", 0)
  if (len(rows) == 3 and rows[0]["node"].node_type in {"add", "subtract", "multiply", "divide"}
      and all(row["depth"] == 1 and row["node"].node_type in {"metric_reference", "literal"} for row in rows[1:])):
    # A simple binary expression reads naturally as two operands and an operator.
    first, second = rows[1:]
    first["depth"] = second["depth"] = 0
    second["preceding_operator"] = rows[0]["symbol"]
    return [first, second]
  return rows


@login_required
@permission_required("metadata.view_semanticmetric", raise_exception=True)
def semantic_metric_detail(request, model_pk, pk):
  metric = get_object_or_404(
    SemanticMetric.objects.select_related("semantic_model", "source_column"),
    pk=pk, semantic_model_id=model_pk,
  )
  validation = validate_semantic_metric(metric)
  nodes = metric.expression_nodes.select_related("referenced_metric").prefetch_related("context_overrides__relationship", "context_overrides__target_level", "context_overrides__hierarchy", "time_context__relationship", "time_context__hierarchy", "time_context__rolling_level").order_by("id") if metric.metric_type == "derived" else ()
  return render(request, "metadata/semantic/metric_detail.html", {
    "metric": metric, "validation": validation, "nodes": nodes,
    "can_delete": request.user.has_perm("metadata.delete_semanticmetric") and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring",
    "delete_blockers": metric_delete_blockers(metric),
    "expression_rows": _metric_expression_rows(list(nodes)),
    "presentation": resolve_metric_presentation(metric),
    "rollups": metric.rollup_behaviors.select_related("relationship").order_by("relationship__role"),
    "can_add_override": metric.metric_type == "base" and metric.semantic_model.relationships.exclude(
      pk__in=metric.rollup_behaviors.values("relationship_id")).exists(),
    "relationships": metric.semantic_model.relationships.order_by("role") if metric.metric_type == "base" else (),
    "additivity": derive_base_metric_additivity(metric) if metric.metric_type == "base" else "derived",
    "can_edit": getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring" and request.user.has_perm("metadata.change_semanticmetric"),
  })


@login_required
@require_http_methods(["POST"])
def semantic_metric_delete(request, model_pk, pk):
  _require_authoring()
  _metric_permission(request, "delete")
  metric = get_object_or_404(SemanticMetric, pk=pk, semantic_model_id=model_pk)
  try:
    delete_semantic_metric(metric)
  except ValidationError as exc:
    messages.error(request, " ".join(exc.messages))
    return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)
  except (ProtectedError, IntegrityError):
    messages.error(request, "Metric cannot be deleted while referenced.")
    return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)
  messages.success(request, "Metric deleted.")
  return redirect("semantic_model_detail", pk=model_pk)


class MetricRollupForm(forms.Form):
  relationship = forms.ModelChoiceField(queryset=SemanticRelationship.objects.none(), label="Relationship Role",
    help_text="Select the analysis axis for which the Base Aggregation should be overridden.")
  strategy = forms.ChoiceField(label="Aggregation", choices=[
    (value, label) for value, label in SEMANTIC_ROLLUP_STRATEGY_CHOICES if value != "default"
  ])

  def __init__(self, *args, metric, override=None, **kwargs):
    super().__init__(*args, **kwargs)
    roles = metric.semantic_model.relationships.order_by("role")
    if override is not None:
      roles = roles.filter(pk=override.relationship_id)
      self.initial.update(relationship=override.relationship_id, strategy=override.strategy)
      self.fields["relationship"].disabled = True
    else:
      roles = roles.exclude(pk__in=metric.rollup_behaviors.values("relationship_id"))
    self.fields["relationship"].queryset = roles
    self.options = {}
    for role in roles:
      self.options[str(role.pk)] = [value for value, _ in self.fields["strategy"].choices
        if validate_metric_rollup(SemanticMetricRollupBehavior(
          metric=metric, relationship=role, strategy=value)).valid]

  def clean(self):
    data = super().clean()
    role, strategy = data.get("relationship"), data.get("strategy")
    if role and strategy and strategy not in self.options.get(str(role.pk), ()):
      self.add_error("strategy", "This aggregation is not supported for the selected Relationship Role.")
    return data


@login_required
@require_http_methods(["GET", "POST"])
def semantic_metric_rollup_editor(request, model_pk, pk, override_pk=None):
  _require_authoring()
  _metric_reference_permission(request)
  metric = get_object_or_404(SemanticMetric, pk=pk, semantic_model_id=model_pk, metric_type="base")
  override = get_object_or_404(metric.rollup_behaviors, pk=override_pk) if override_pk is not None else None
  form = MetricRollupForm(request.POST or None, metric=metric, override=override)
  if request.method == "POST" and form.is_valid():
    try:
      with transaction.atomic():
        locked = SemanticMetric.objects.select_for_update().get(pk=metric.pk)
        existing = locked.rollup_behaviors.filter(relationship=form.cleaned_data["relationship"]).first()
        if (override is None and existing is not None) or (override is not None and (existing is None or existing.pk != override.pk)):
          raise ValidationError("The aggregation override has changed. Reopen the Metric and try again.")
        set_metric_rollup(metric=locked, **form.cleaned_data)
      return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/metric_editor.html", {
    "form": _field_styles(form), "semantic_model": metric.semantic_model,
    "metric": metric, "heading": "Edit Aggregation Override" if override else "Add Aggregation Override",
    "guidance": "Override the Base Aggregation for a specific analysis axis.",
    "aggregation_override_editor": True, "aggregation_options": form.options,
  })


@login_required
@require_http_methods(["POST"])
def semantic_metric_rollup_remove(request, model_pk, pk, override_pk):
  _require_authoring()
  _metric_reference_permission(request)
  with transaction.atomic():
    metric = get_object_or_404(SemanticMetric.objects.select_for_update(), pk=pk,
      semantic_model_id=model_pk, metric_type="base")
    override = get_object_or_404(metric.rollup_behaviors.select_related("relationship"), pk=override_pk)
    try:
      set_metric_rollup(metric=metric, relationship=override.relationship, strategy="default")
    except ValidationError as exc:
      messages.error(request, " ".join(exc.messages))
    else:
      messages.success(request, "Aggregation override removed.")
  return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)


class MetricReferenceForm(forms.Form):
  referenced_metric = forms.ModelChoiceField(queryset=SemanticMetric.objects.none(), label="Referenced Metric")

  def __init__(self, *args, node, **kwargs):
    super().__init__(*args, **kwargs)
    self.fields["referenced_metric"].queryset = SemanticMetric.objects.filter(
      semantic_model_id=node.metric.semantic_model_id, active=True,
    ).order_by("name")


@login_required
@require_http_methods(["GET", "POST"])
def semantic_metric_reference_editor(request, model_pk, pk, node_pk):
  _require_authoring()
  _metric_reference_permission(request)
  node = get_object_or_404(SemanticMetricExpressionNode.objects.select_related("metric"),
    pk=node_pk, metric_id=pk, metric__semantic_model_id=model_pk,
    node_type="metric_reference")
  form = MetricReferenceForm(request.POST or None, node=node,
    initial={"referenced_metric": node.referenced_metric_id})
  if request.method == "POST" and form.is_valid():
    try:
      update_metric_reference(node=node, referenced_metric=form.cleaned_data["referenced_metric"])
      return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/metric_editor.html", {
    "form": _field_styles(form), "semantic_model": node.metric.semantic_model,
    "metric": node.metric, "heading": "Change Metric Reference",
    "guidance": "The expression node keeps its logical identity and existing Context/Time settings.",
  })


class MetricContextForm(forms.Form):
  relationship = forms.ModelChoiceField(queryset=SemanticRelationship.objects.none(), label="Relationship Role")
  state = forms.ChoiceField(choices=SEMANTIC_CONTEXT_STATE_CHOICES, label="Evaluation Context", initial="current")
  hierarchy = forms.ModelChoiceField(queryset=SemanticHierarchy.objects.none(), required=False)
  target_level = forms.ModelChoiceField(queryset=SemanticHierarchyLevel.objects.none(), required=False)

  def __init__(self, *args, node, **kwargs):
    super().__init__(*args, **kwargs)
    model = node.metric.semantic_model
    self.fields["relationship"].queryset = model.relationships.order_by("role")
    self.fields["hierarchy"].queryset = SemanticHierarchy.objects.filter(
      dimension__relationships__semantic_model=model,
    ).distinct().order_by("dimension__name", "name")
    self.fields["target_level"].queryset = SemanticHierarchyLevel.objects.filter(
      hierarchy__dimension__relationships__semantic_model=model,
    ).distinct().order_by("hierarchy__name", "ordinal_position")
    self.fields["relationship"].label_from_instance = lambda role: role.analytical_name
    self.fields["hierarchy"].label_from_instance = lambda hierarchy: f"{hierarchy.dimension.name} · {hierarchy.name}"
    self.fields["target_level"].label_from_instance = lambda level: level.name
    overrides = list(node.context_overrides.all())
    self.context_options = {
      "roles": {str(role.pk): role.dimension_id for role in self.fields["relationship"].queryset},
      "hierarchies": {str(h.pk): h.dimension_id for h in self.fields["hierarchy"].queryset.select_related("dimension")},
      "levels": {str(level.pk): str(level.hierarchy_id) for level in self.fields["target_level"].queryset},
      "overrides": {str(o.relationship_id): {"state": o.state,
        "hierarchy": str(o.hierarchy_id or ""), "level": str(o.target_level_id or "")}
        for o in overrides},
    }
    if not self.is_bound and len(overrides) == 1:
      o = overrides[0]
      self.initial.update(relationship=o.relationship_id, state=o.state,
        hierarchy=o.hierarchy_id, target_level=o.target_level_id)

  def clean(self):
    data = super().clean()
    relationship = data.get("relationship")
    hierarchy = data.get("hierarchy")
    level = data.get("target_level")
    if data.get("state") == "roll_up":
      if not hierarchy or not level:
        raise forms.ValidationError("ROLL_UP requires a Hierarchy and a target Level.")
      if relationship and hierarchy.dimension_id != relationship.dimension_id:
        self.add_error("hierarchy", "Choose a Hierarchy from this Relationship's Dimension.")
      if level and hierarchy and level.hierarchy_id != hierarchy.pk:
        self.add_error("target_level", "Choose a Level of the selected Hierarchy.")
    elif hierarchy or level:
      raise forms.ValidationError("CURRENT and REMOVE do not specify a Hierarchy or target Level.")
    return data


@login_required
@require_http_methods(["GET", "POST"])
def semantic_metric_context_editor(request, model_pk, pk, node_pk):
  _require_authoring()
  _metric_reference_permission(request)
  node = get_object_or_404(SemanticMetricExpressionNode.objects.select_related("metric"),
    pk=node_pk, metric_id=pk, metric__semantic_model_id=model_pk,
    node_type="metric_reference")
  form = MetricContextForm(request.POST or None, node=node)
  if request.method == "POST" and form.is_valid():
    try:
      set_metric_context_override(metric_reference=node, **form.cleaned_data)
      return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/metric_editor.html", {
    "form": _field_styles(form), "semantic_model": node.metric.semantic_model,
    "metric": node.metric, "heading": "Evaluation Context",
    "guidance": "Choose how this Metric Reference is evaluated for one Relationship Role. Other Roles remain unchanged.",
    "context_options": form.context_options,
  })


class MetricTimeForm(forms.Form):
  relationship = forms.ModelChoiceField(queryset=SemanticRelationship.objects.none(), label="Calendar Role")
  hierarchy = forms.ModelChoiceField(queryset=SemanticHierarchy.objects.none(), label="Calendar Hierarchy")
  range_strategy = forms.ChoiceField(choices=SEMANTIC_TIME_RANGE_CHOICES)
  shift_strategy = forms.ChoiceField(choices=SEMANTIC_TIME_SHIFT_CHOICES)
  rolling_count = forms.IntegerField(min_value=1, required=False)
  rolling_level = forms.ModelChoiceField(queryset=SemanticHierarchyLevel.objects.none(), required=False)

  def __init__(self, *args, node, **kwargs):
    super().__init__(*args, **kwargs)
    model = node.metric.semantic_model
    # The role's source already identifies its Calendar. Do not select by name,
    # datatype, or a separately maintained association. Leave incomplete roles
    # editable; the canonical time-context validator controls publication.
    source_by_dimension = {}
    role_ids = []
    for relationship in model.relationships.select_related("dimension__source_dataset__target_schema"):
      if relationship.dimension_id not in source_by_dimension:
        source_by_dimension[relationship.dimension_id] = resolve_calendar_source(relationship.dimension.source_dataset)
      if source_by_dimension[relationship.dimension_id].definition is not None:
        role_ids.append(relationship.pk)
    relationships = model.relationships.filter(pk__in=role_ids).select_related(
      "semantic_model", "dimension",
    ).order_by("role", "pk")
    hierarchies = SemanticHierarchy.objects.filter(
      dimension__relationships__in=relationships, calendar_kind__in=CALENDAR_PATHS,
    ).select_related("dimension").distinct().order_by("dimension__name", "name", "pk")
    levels = SemanticHierarchyLevel.objects.filter(
      hierarchy__in=hierarchies,
    ).exclude(calendar_period="").select_related("hierarchy__dimension").order_by(
      "hierarchy__name", "ordinal_position", "pk",
    )
    self.fields["relationship"].queryset = relationships
    self.fields["relationship"].label_from_instance = lambda role: role.analytical_name
    self.fields["hierarchy"].queryset = hierarchies
    self.fields["rolling_level"].queryset = levels
    self.fields["rolling_level"].label_from_instance = lambda level: (
      f"{level.hierarchy.dimension.name} · {level.hierarchy.name} · {level.name}"
    )
    self.fields["rolling_count"].label = "Number of periods"
    self.fields["rolling_level"].label = "Rolling period"
    self.fields["rolling_count"].help_text = "Used only for a Rolling time range."
    self.fields["rolling_level"].help_text = "Choose a period from the selected Calendar Hierarchy."
    self.fields["range_strategy"].initial = "current"
    self.fields["shift_strategy"].initial = "none"
    # The browser only narrows already-authorized choices. The service validates
    # the submitted combination independently, including direct POST requests.
    self.time_options = {
      "roles": {str(role.pk): role.dimension_id for role in relationships},
      "hierarchies": {str(hierarchy.pk): {
        "dimension": hierarchy.dimension_id,
        "ranges": sorted(supported_time_ranges(hierarchy)),
        "periods": list(CALENDAR_PATHS[hierarchy.calendar_kind]),
      } for hierarchy in hierarchies},
      "levels": {str(level.pk): {"hierarchy": str(level.hierarchy_id), "period": level.calendar_period}
        for level in levels},
    }

  def clean(self):
    data = super().clean()
    relationship, hierarchy = data.get("relationship"), data.get("hierarchy")
    if relationship and hierarchy and relationship.dimension_id != hierarchy.dimension_id:
      self.add_error("hierarchy", "Choose a Calendar Hierarchy on the selected Role.")
    if hierarchy and data.get("range_strategy") and data["range_strategy"] not in supported_time_ranges(hierarchy):
      self.add_error("range_strategy", "Choose a time range supported by this Calendar Hierarchy.")
    if data.get("range_strategy") == "rolling":
      if not data.get("rolling_count") or not data.get("rolling_level"):
        raise forms.ValidationError("ROLLING requires a count and a Calendar period Level.")
      if hierarchy and data["rolling_level"].hierarchy_id != hierarchy.pk:
        self.add_error("rolling_level", "Choose a Level from this Calendar Hierarchy.")
    elif data.get("rolling_count") is not None or data.get("rolling_level"):
      raise forms.ValidationError("Rolling count and Level are only used with ROLLING.")
    return data


@login_required
@require_http_methods(["GET", "POST"])
def semantic_metric_time_editor(request, model_pk, pk, node_pk):
  _require_authoring()
  _metric_reference_permission(request)
  node = get_object_or_404(SemanticMetricExpressionNode.objects.select_related("metric"),
    pk=node_pk, metric_id=pk, metric__semantic_model_id=model_pk,
    node_type="metric_reference")
  existing = node.time_context if hasattr(node, "time_context") else None
  initial = None
  if existing:
    initial = {name: getattr(existing, name) for name in (
      "relationship", "hierarchy", "range_strategy", "shift_strategy", "rolling_count", "rolling_level",
    )}
  form = MetricTimeForm(request.POST or None, node=node, initial=initial)
  if request.method == "POST" and form.is_valid():
    try:
      set_metric_time_context(metric_reference=node, **form.cleaned_data)
      return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/metric_editor.html", {
    "form": _field_styles(form), "semantic_model": node.metric.semantic_model,
    "metric": node.metric, "heading": "Time Intelligence",
    "guidance": "The selected Calendar Role and hierarchy define the time basis. Range and Shift are independent semantic choices.",
    "can_clear_time": bool(existing), "time_node": node, "time_options": form.time_options,
  })


@login_required
@require_http_methods(["POST"])
def semantic_metric_time_clear(request, model_pk, pk, node_pk):
  _require_authoring()
  _metric_reference_permission(request)
  node = get_object_or_404(SemanticMetricExpressionNode,
    pk=node_pk, metric_id=pk, metric__semantic_model_id=model_pk,
    node_type="metric_reference")
  clear_metric_time_context(metric_reference=node)
  return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)


class DerivedMetricMetadataForm(MetricPresentationForm):
  name = forms.CharField(max_length=100)
  description = forms.CharField(max_length=255, required=False, widget=forms.Textarea(attrs={"rows": 2}))
  format = forms.CharField(max_length=50, required=False, widget=forms.Select)
  unit = forms.CharField(max_length=50, required=False, help_text="Business unit, e.g. EUR, kg or days.")
  active = forms.BooleanField(required=False)


@login_required
@require_http_methods(["GET", "POST"])
def semantic_derived_metric_metadata_editor(request, model_pk, pk):
  _require_authoring()
  _metric_reference_permission(request)
  metric = get_object_or_404(SemanticMetric, pk=pk, semantic_model_id=model_pk, metric_type="derived")
  fields = ("name", "description", "format", "unit", "active")
  form = DerivedMetricMetadataForm(request.POST or None,
    initial={key: getattr(metric, key) for key in fields})
  if request.method == "POST" and form.is_valid():
    try:
      with transaction.atomic():
        locked = SemanticMetric.objects.select_for_update().get(pk=metric.pk)
        for key in fields:
          setattr(locked, key, form.cleaned_data[key])
        locked.full_clean()
        locked.save()
      return redirect("semantic_metric_detail", model_pk=model_pk, pk=pk)
    except ValidationError as exc:
      form.add_error(None, exc)
  return render(request, "metadata/semantic/metric_editor.html", {
    "form": _field_styles(form), "semantic_model": metric.semantic_model,
    "metric": metric, "heading": "Edit Derived Metric",
    "presentation": resolve_metric_presentation(metric),
    "guidance": "Edit business metadata without replacing the expression or its stable references.",
  })
