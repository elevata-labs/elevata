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

from dataclasses import asdict
from functools import wraps

from django.conf import settings
from django.contrib.auth.decorators import login_required
from django.core.exceptions import ValidationError
from django.db import transaction
from django.http import JsonResponse
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_safe

from metadata.models import SemanticModel
from metadata.services.semantic_consumer_contract import (
  SEMANTIC_CONTRACT_VERSION, build_semantic_consumer_contract,
)
from metadata.services.semantic_validation import validate_semantic_model_contract
from metadata.views_semantic import TMDL_EXPORT_PERMISSIONS


def _error(code, status, **details):
  return JsonResponse({"error": code, **details}, status=status)


def _consumer_read(view):
  """Use the same full metadata read boundary as the TMDL export."""
  @never_cache
  @login_required
  @require_safe
  @wraps(view)
  def guarded(request, *args, **kwargs):
    if getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "promotion_target":
      return _error("not_found", 404)
    if not request.user.has_perms(TMDL_EXPORT_PERMISSIONS):
      return _error("forbidden", 403)
    return view(request, *args, **kwargs)
  return guarded


@_consumer_read
def semantic_consumer_models(request):
  models = SemanticModel.objects.filter(active=True).order_by("logical_key")
  return JsonResponse({
    "contract_version": SEMANTIC_CONTRACT_VERSION,
    "models": [{"key": str(model.logical_key), "name": model.name,
                "description": model.description} for model in models],
  })


@_consumer_read
def semantic_consumer_contract(request, logical_key):
  with transaction.atomic():
    model = SemanticModel.objects.filter(logical_key=logical_key).first()
    if model is None:
      return _error("not_found", 404)
    try:
      contract = build_semantic_consumer_contract(model)
    except ValidationError as exc:
      return _error("invalid_semantic_contract", 409, messages=exc.messages)
  return JsonResponse(contract)


@_consumer_read
def semantic_consumer_validation(request, logical_key):
  with transaction.atomic():
    model = SemanticModel.objects.filter(logical_key=logical_key).first()
    if model is None:
      return _error("not_found", 404)
    report = validate_semantic_model_contract(model)
  issues = sorted(report.issues, key=lambda issue: (
    issue.object_type, issue.object_id or 0, issue.code, issue.message,
  ))
  return JsonResponse({
    "contract_version": SEMANTIC_CONTRACT_VERSION,
    "model_key": str(model.logical_key),
    "valid": report.valid,
    "issues": [asdict(issue) for issue in issues],
  })
