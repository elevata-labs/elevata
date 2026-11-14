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

from dataclasses import dataclass

from django.core.exceptions import ValidationError
from django.db import transaction

from metadata.models import SemanticModel


@dataclass(frozen=True)
class SemanticModelValidationResult:
  valid: bool
  issues: tuple[str, ...]


def validate_semantic_model(model: SemanticModel) -> SemanticModelValidationResult:
  """Check the initial single-fact contract without mutating the model."""
  issues = []
  if not model.fact_dataset_id:
    issues.append("Select a Serving Fact Dataset for this Semantic Model.")
    return SemanticModelValidationResult(valid=False, issues=tuple(issues))

  dataset = model.fact_dataset
  if dataset.target_schema.short_name != "serving":
    issues.append("The Fact Dataset must belong to the Serving layer.")
  if not dataset.active:
    issues.append("Activate the Serving Fact Dataset before publishing this model.")
  if model.domain_id and not model.domain.active:
    issues.append("Activate the Semantic Domain or select an active Domain.")

  grain = getattr(dataset, "grain_contract", None)
  if grain is None or grain.status != "confirmed":
    issues.append("Confirm the Fact Dataset Grain before using this Semantic Model.")
  elif not grain.components.exists():
    issues.append("Add at least one Grain component and confirm the Grain Contract.")
  else:
    if grain.components.exclude(target_column__target_dataset_id=dataset.pk).exists():
      issues.append("Grain components must belong to the Fact Dataset.")
    if grain.components.filter(target_column__active=False).exists():
      issues.append("Replace inactive Grain components before publishing this model.")

  return SemanticModelValidationResult(valid=not issues, issues=tuple(issues))


@transaction.atomic
def validate_semantic_model_for_publication(model: SemanticModel) -> None:
  """One publication gate; metadata remains editable while incomplete."""
  from metadata.services.semantic_validation import validate_semantic_model_contract
  validate_semantic_model_contract(model).raise_for_publication()
