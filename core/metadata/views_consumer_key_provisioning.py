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

import logging

from django.contrib.auth.decorators import login_required, permission_required
from django.core.exceptions import PermissionDenied
from django.shortcuts import render
from django.urls import reverse
from django.views.decorators.http import require_http_methods

from metadata.services.consumer_key_provisioning import ConsumerKeyProvisioning, ConsumerKeyProvisioningError


logger = logging.getLogger(__name__)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_http_methods(["GET", "POST"])
def architecture_control_consumer_keys(request):
  """Global Consumer Key review; GET never registers or allocates."""
  # Navigation is deliberately independent of the reviewed execution contract.
  # Only the two known entry points are accepted, never an arbitrary return URL.
  from_catalog = (
    request.GET.get("source") == "semantic_catalog"
    and request.user.has_perms(("metadata.view_semanticdomain", "metadata.view_semanticmodel"))
  )
  review_url = reverse("architecture_control_consumer_keys")
  if from_catalog:
    review_url += "?source=semantic_catalog"
  ctx = {
    "title": "Consumer Key Provisioning",
    "back_url": reverse("semantic_catalog" if from_catalog else "architecture_control"),
    "back_label": "Semantic Catalog" if from_catalog else "Architecture Control",
    "review_url": review_url,
  }
  service = None
  try:
    service = ConsumerKeyProvisioning.current()
    ctx["can_register"] = request.user.has_perm("metadata.change_semanticlayer")
    if request.method == "POST":
      phase = request.POST.get("phase")
      if phase == "register" and not ctx["can_register"]:
        raise PermissionDenied("Consumer Key registration requires Semantic Layer change permission.")
      if request.POST.get("confirmed") != "yes":
        raise ConsumerKeyProvisioningError("Confirm the reviewed Consumer Key action first.")
      actor = request.user.get_username()
      record = service.confirm(phase=phase, expected_fingerprint=request.POST.get("review_fingerprint"), actor=actor)
      ctx["record"] = record
      # Do not automatically retry on a failed or uncertain execution.
      if record.status != "success":
        return render(request, "metadata/architecture/architecture_control_consumer_keys.html", ctx)
    review = service.review()
    ctx["review"] = review
    # Presentation only: preserve the reviewed payload and its fingerprint.
    ctx["demand_rows"] = sorted(review["semantic_plan"]["mappings"], key=lambda item: (
      item["owner"]["dataset_name"].casefold(), item["mapping_key"] or "", item["owner"]["column_name"].casefold()))
    ctx["physical_rows"] = sorted((review["allocation"] or {}).get("mappings", ()), key=lambda item: (
      item["owner"].casefold(), item["mapping_key"]))
  except PermissionDenied:
    raise
  except ConsumerKeyProvisioningError as exc:
    ctx["error_message"] = str(exc)
  except Exception:
    logger.exception("Consumer Key provisioning review failed")
    ctx["error_message"] = "Could not complete the Consumer Key review. Check the target, recorded evidence and application log before retrying."
  finally:
    if service is not None:
      service.close()
  return render(request, "metadata/architecture/architecture_control_consumer_keys.html", ctx)
