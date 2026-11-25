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
from django.shortcuts import get_object_or_404, redirect
from django.views.decorators.http import require_POST

from metadata.models import TargetDataset
from metadata.services.bizcore_surrogate_keys import generate_bizcore_surrogate_key


@login_required
@require_POST
def generate_bizcore_sk(request, pk):
  dataset = get_object_or_404(TargetDataset.objects.select_related("target_schema"), pk=pk)
  from metadata.services.calendar_authoring import calendar_managed_layer
  if (calendar_managed_layer(dataset)
      or getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") != "authoring"
      or not request.user.has_perm("metadata.change_targetdataset")
      or not request.user.has_perm("metadata.add_targetcolumn")
      or dataset.target_schema.short_name != "bizcore"):
    raise PermissionDenied("Bizcore Surrogate Key generation is not permitted.")
  try:
    sk = generate_bizcore_surrogate_key(pk, actor=request.user)
  except ValidationError as exc:
    messages.error(request, "; ".join(exc.messages))
  except ValueError as exc:
    messages.error(request, str(exc))
  else:
    messages.success(request, f"Surrogate Key '{sk.target_column_name}' generated at position 1.")
  return redirect("targetdataset_detail", pk=pk)
