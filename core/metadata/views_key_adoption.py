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

from django.conf import settings
from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied, ValidationError
from django.core import signing
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.views.decorators.http import require_http_methods

from metadata.models import TargetDataset
from metadata.services.key_adoption import adopt_dataset_keys, suggest_dataset_keys


_SIGNING_SALT = "metadata.key_adoption"


def key_adoption_allowed(request, dataset):
  from metadata.services.calendar_authoring import calendar_managed_layer
  return (
    not calendar_managed_layer(dataset)
    and getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
    and dataset.target_schema.short_name in {"bizcore", "serving"}
    and request.user.has_perm("metadata.change_targetdataset")
    and request.user.has_perm("metadata.change_targetcolumn")
  )


@login_required
@require_http_methods(["GET", "POST"])
def dataset_key_adoption(request, pk):
  dataset = get_object_or_404(TargetDataset.objects.select_related("target_schema"), pk=pk)
  if not key_adoption_allowed(request, dataset):
    raise PermissionDenied("Key adoption is not permitted.")
  error = ""
  if request.method == "POST":
    try:
      payload = signing.loads(request.POST.get("proposal", ""), salt=_SIGNING_SALT)
      if payload[0] != pk:
        raise ValidationError("Review the proposal for this dataset.")
      adopt_dataset_keys(pk, selection=request.POST.get("selection"), expected_signature=payload[1])
    except signing.BadSignature:
      error = "The key proposal is invalid. Review the current proposal."
    except ValidationError as exc:
      error = "; ".join(exc.messages)
    else:
      messages.success(request, "Selected key roles adopted. Existing column values remain unchanged.")
      return redirect("targetdataset_detail", pk=pk)
  proposal = suggest_dataset_keys(dataset)
  return render(request, "metadata/keys/adoption.html", {
    "dataset": dataset, "proposal": proposal, "error": error,
    "signed_proposal": signing.dumps([pk, proposal.signature], salt=_SIGNING_SALT),
    "back_url": reverse("targetdataset_detail", kwargs={"pk": pk}),
  })
