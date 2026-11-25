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
from unittest.mock import patch

import pytest
from django.core.exceptions import ValidationError

from metadata.services.grain_contracts import apply_grain_suggestion


def _analysis():
  return SimpleNamespace(
    outcome="suggested",
    suggested_name="",
    suggested_component_ids=(17,),
    provenance="derived",
  )


@pytest.mark.django_db
def test_suggestion_preserves_submitted_business_text():
  existing = SimpleNamespace(name="Old", description="Old description", status="needs_review")
  with (
    patch("metadata.services.grain_contracts.DatasetGrain.objects.filter") as finder,
    patch("metadata.services.grain_contracts.set_dataset_grain") as save,
  ):
    finder.return_value.first.return_value = existing
    apply_grain_suggestion(
      SimpleNamespace(), analysis=_analysis(),
      name="Product Model", description="One row per product model",
    )
  assert save.call_args.kwargs["name"] == "Product Model"
  assert save.call_args.kwargs["description"] == "One row per product model"
  assert save.call_args.kwargs["component_ids"] == (17,)
  assert save.call_args.kwargs["status"] == "suggested"
  assert save.call_args.kwargs["provenance"] == "derived"


@pytest.mark.django_db
def test_suggestion_without_submitted_text_keeps_existing_definition():
  existing = SimpleNamespace(name="Product Model", description="Existing text", status="needs_review")
  with (
    patch("metadata.services.grain_contracts.DatasetGrain.objects.filter") as finder,
    patch("metadata.services.grain_contracts.set_dataset_grain") as save,
  ):
    finder.return_value.first.return_value = existing
    apply_grain_suggestion(SimpleNamespace(), analysis=_analysis())
  assert save.call_args.kwargs["name"] == "Product Model"
  assert save.call_args.kwargs["description"] == "Existing text"


@pytest.mark.django_db
def test_suggestion_cannot_replace_confirmed_grain():
  with patch("metadata.services.grain_contracts.DatasetGrain.objects.filter") as finder:
    finder.return_value.first.return_value = SimpleNamespace(status="confirmed")
    with pytest.raises(ValidationError):
      apply_grain_suggestion(SimpleNamespace(), analysis=_analysis(), name="Product Model")
