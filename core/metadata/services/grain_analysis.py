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

from dataclasses import asdict, dataclass
from typing import Any, Literal

from django.core.exceptions import ObjectDoesNotExist

from metadata.models import DatasetGrain, TargetColumn, TargetDataset


GrainAnalysisOutcome = Literal[
  "preserved",
  "suggested",
  "extended",
  "reduced",
  "invalidated",
  "ambiguous",
]


@dataclass(frozen=True)
class GrainAnalysisReason:
  """One user-facing piece of structural evidence used by Grain analysis."""

  code: str
  message: str

  def to_dict(self) -> dict[str, Any]:
    return asdict(self)


@dataclass(frozen=True)
class GrainAnalysisResult:
  """Transient, read-only result of canonical Dataset Grain analysis."""

  dataset_id: int | None
  outcome: GrainAnalysisOutcome
  suggested_name: str
  suggested_component_ids: tuple[int, ...]
  suggested_component_names: tuple[str, ...]
  provenance: str
  reasons: tuple[GrainAnalysisReason, ...]

  def to_dict(self) -> dict[str, Any]:
    return asdict(self)


def analyze_dataset_grain(target_dataset: TargetDataset) -> GrainAnalysisResult:
  """
  Analyze the complete TargetDataset definition for Grain evidence.

  The service is deliberately read-only. It may infer structural evidence and
  propose components where deterministic, but it never persists or confirms
  business semantics. Ambiguous multiplicity fails closed.
  """
  existing_grain = _get_grain_contract(target_dataset)
  existing_components = _load_grain_components(existing_grain)

  invalid_components = tuple(
    column
    for column in existing_components
    if not getattr(column, "active", True)
  )
  if invalid_components:
    return _result(
      target_dataset,
      outcome="invalidated",
      provenance=getattr(existing_grain, "provenance", "manual") or "manual",
      reasons=(GrainAnalysisReason(
        code="inactive_grain_component",
        message=(
          "The existing Grain references inactive output columns: "
          + ", ".join(column.target_column_name for column in invalid_components)
          + ". Review and redefine the Grain before semantic use."
        ),
      ),),
    )

  aggregate_result = _analyze_final_aggregate(target_dataset)
  if aggregate_result is not None:
    return aggregate_result

  union_reason = _final_union_reason(target_dataset)
  if union_reason is not None:
    return _result(
      target_dataset,
      outcome="ambiguous",
      provenance=getattr(existing_grain, "provenance", "derived") or "derived",
      reasons=(union_reason,),
    )

  join_reasons = _grain_changing_join_reasons(target_dataset)
  if join_reasons:
    return _result(
      target_dataset,
      outcome="ambiguous",
      provenance=getattr(existing_grain, "provenance", "derived") or "derived",
      reasons=join_reasons,
    )

  if existing_grain is not None and existing_components:
    reasons = [GrainAnalysisReason(
      code="existing_grain_preserved",
      message=(
        "The existing Grain components remain available and no configured operation "
        "proves a change of analytical observation level."
      ),
    )]
    if target_dataset.distinct_select:
      reasons.append(GrainAnalysisReason(
        code="distinct_preserves_declared_grain",
        message=(
          "DISTINCT can change row uniqueness, but it does not by itself prove a different "
          "analytical Grain while all declared Grain components remain available."
        ),
      ))
    return _result(
      target_dataset,
      outcome="preserved",
      suggested_name=existing_grain.name,
      components=existing_components,
      provenance=existing_grain.provenance,
      reasons=tuple(reasons),
    )

  inherited_result = _suggest_from_single_upstream_grain(target_dataset)
  if inherited_result is not None:
    return inherited_result

  business_key_columns = tuple(
    target_dataset.target_columns
    .filter(active=True, system_role="business_key")
    .order_by("ordinal_position", "id")
  )
  if business_key_columns:
    return _result(
      target_dataset,
      outcome="suggested",
      components=business_key_columns,
      provenance="derived",
      reasons=(GrainAnalysisReason(
        code="business_key_evidence",
        message=(
          "Active business-key columns provide structural evidence for a Grain suggestion. "
          "Primary-key metadata is evidence only and does not confirm analytical Grain."
        ),
      ),),
    )

  return _result(
    target_dataset,
    outcome="ambiguous",
    provenance="derived",
    reasons=(GrainAnalysisReason(
      code="insufficient_grain_evidence",
      message=(
        "The dataset definition does not contain enough deterministic evidence to propose "
        "a structured Grain. Define the business observation level explicitly."
      ),
    ),),
  )


def _analyze_final_aggregate(
  target_dataset: TargetDataset,
) -> GrainAnalysisResult | None:
  head = getattr(target_dataset, "query_head", None) or getattr(target_dataset, "query_root", None)
  if head is None or getattr(head, "node_type", None) != "aggregate":
    return None

  try:
    aggregate = head.aggregate
  except ObjectDoesNotExist:
    return _result(
      target_dataset,
      outcome="ambiguous",
      provenance="derived",
      reasons=(GrainAnalysisReason(
        code="aggregate_contract_missing",
        message="The final query node is Aggregate but its aggregate contract is missing.",
      ),),
    )

  group_keys = tuple(aggregate.group_keys.all().order_by("ordinal_position", "id"))
  if not group_keys:
    return _result(
      target_dataset,
      outcome="suggested",
      provenance="derived",
      reasons=(GrainAnalysisReason(
        code="global_aggregate",
        message=(
          "The final query operation is a global Aggregate without grouping columns. "
          "It represents one analytical observation for the complete result set."
        ),
      ),),
    )

  target_columns_by_name = {
    column.target_column_name: column
    for column in target_dataset.target_columns.filter(active=True)
  }
  components = []
  missing = []
  for group_key in group_keys:
    output_name = (group_key.output_name or group_key.input_column_name or "").strip()
    column = target_columns_by_name.get(output_name)
    if column is None:
      missing.append(output_name or "<unnamed group key>")
      continue
    components.append(column)

  if missing:
    return _result(
      target_dataset,
      outcome="ambiguous",
      provenance="derived",
      reasons=(GrainAnalysisReason(
        code="aggregate_group_key_not_published",
        message=(
          "Aggregate grouping defines the resulting Grain, but these grouping outputs are "
          "not available as active TargetColumns: " + ", ".join(missing) + "."
        ),
      ),),
    )

  return _result(
    target_dataset,
    outcome="suggested",
    components=tuple(components),
    provenance="derived",
    reasons=(GrainAnalysisReason(
      code="aggregate_grouping",
      message=(
        "The final Aggregate deterministically suggests Grain components from its grouping "
        "columns: " + ", ".join(column.target_column_name for column in components) + "."
      ),
    ),),
  )


def _final_union_reason(target_dataset: TargetDataset) -> GrainAnalysisReason | None:
  head = getattr(target_dataset, "query_head", None) or getattr(target_dataset, "query_root", None)
  if head is None or getattr(head, "node_type", None) != "union":
    return None
  return GrainAnalysisReason(
    code="union_requires_grain_reconciliation",
    message=(
      "The final query operation is UNION. Branches may preserve, extend, or invalidate Grain; "
      "the current metadata does not prove one compatible observation level automatically."
    ),
  )


def join_grain_change_reason(join) -> GrainAnalysisReason | None:
  """Assess declared left-side grain impact of one dataset join.

  No reason means the declared join semantics permit grain preservation;
  it does not establish key coverage or actual right-side uniqueness.
  This assessment is shared by dataset grain analysis and join authoring.
  """
  join_type = (join.join_type or "").lower().strip()
  relationship_type = (join.relationship_type or "").lower().strip()

  if join_type == "cross":
    return GrainAnalysisReason(
      code="cross_join_changes_multiplicity",
      message=(
        f"Join #{join.join_order} is a CROSS join. A Cartesian product changes row "
        "multiplicity and requires a derived Grain suggestion or explicit review."
      ),
    )

  if join_type in {"right", "full"}:
    return GrainAnalysisReason(
      code="join_can_introduce_right_rows",
      message=(
        f"Join #{join.join_order} uses {join_type.upper()} semantics and may introduce "
        "right-side observations. Grain preservation cannot be proven from left-side "
        "cardinality alone."
      ),
    )

  if join_type not in {"left", "inner"}:
    return GrainAnalysisReason(
      code="join_type_unknown",
      message=f"Join #{join.join_order} has no supported join type. Grain impact cannot be evaluated.",
    )

  if not relationship_type:
    return GrainAnalysisReason(
      code="join_cardinality_unknown",
      message=(
        f"Join #{join.join_order} has no declared relationship cardinality. Set n:1, 1:1, "
        "1:n, or n:m so Grain impact can be evaluated deterministically."
      ),
    )

  if relationship_type in {"1_to_n", "n_to_m"}:
    return GrainAnalysisReason(
      code="join_changes_multiplicity",
      message=(
        f"Join #{join.join_order} has relationship cardinality {relationship_type}. "
        "The join can multiply left-side observations and therefore changes Grain."
      ),
    )

  if relationship_type not in {"n_to_1", "1_to_1"}:
    return GrainAnalysisReason(
      code="join_cardinality_unknown",
      message=f"Join #{join.join_order} has an unsupported relationship cardinality. Grain impact cannot be evaluated.",
    )

  return None


def _grain_changing_join_reasons(
  target_dataset: TargetDataset,
) -> tuple[GrainAnalysisReason, ...]:
  reasons: list[GrainAnalysisReason] = []
  for join in target_dataset.joins.all().order_by("join_order", "id"):
    reason = join_grain_change_reason(join)
    if reason is not None:
      reasons.append(reason)
  return tuple(reasons)


def _suggest_from_single_upstream_grain(
  target_dataset: TargetDataset,
) -> GrainAnalysisResult | None:
  inputs = tuple(
    target_dataset.input_links
    .filter(active=True, upstream_target_dataset__isnull=False)
    .select_related("upstream_target_dataset")
    .order_by("id")
  )
  if len(inputs) != 1:
    return None

  upstream_dataset = inputs[0].upstream_target_dataset
  upstream_grain = _get_grain_contract(upstream_dataset)
  if upstream_grain is None or upstream_grain.status != "confirmed":
    return None

  upstream_components = _load_grain_components(upstream_grain)
  if not upstream_components:
    return None

  mapped_columns: list[TargetColumn] = []
  missing_names: list[str] = []
  for upstream_column in upstream_components:
    candidates = tuple(
      target_dataset.target_columns
      .filter(
        active=True,
        input_links__active=True,
        input_links__upstream_target_column=upstream_column,
      )
      .distinct()
      .order_by("ordinal_position", "id")
    )
    if len(candidates) != 1:
      missing_names.append(upstream_column.target_column_name)
      continue
    mapped_columns.append(candidates[0])

  if missing_names:
    return _result(
      target_dataset,
      outcome="ambiguous",
      provenance="inherited",
      reasons=(GrainAnalysisReason(
        code="upstream_grain_mapping_incomplete",
        message=(
          "A single upstream dataset has confirmed Grain, but its components cannot be "
          "mapped one-to-one to active output columns: " + ", ".join(missing_names) + "."
        ),
      ),),
    )

  return _result(
    target_dataset,
    outcome="suggested",
    suggested_name=upstream_grain.name,
    components=tuple(mapped_columns),
    provenance="inherited",
    reasons=(GrainAnalysisReason(
      code="confirmed_upstream_grain",
      message=(
        "The single upstream TargetDataset has confirmed Grain and every Grain component "
        "maps one-to-one to an active output column."
      ),
    ),),
  )


def _get_grain_contract(target_dataset: TargetDataset) -> DatasetGrain | None:
  try:
    return target_dataset.grain_contract
  except ObjectDoesNotExist:
    return None


def _load_grain_components(grain: DatasetGrain | None) -> tuple[TargetColumn, ...]:
  if grain is None:
    return ()
  return tuple(
    TargetColumn.objects
    .filter(grain_components__grain=grain)
    .order_by("ordinal_position", "id")
  )


def _result(
  target_dataset: TargetDataset,
  *,
  outcome: GrainAnalysisOutcome,
  suggested_name: str = "",
  components: tuple[TargetColumn, ...] = (),
  provenance: str,
  reasons: tuple[GrainAnalysisReason, ...],
) -> GrainAnalysisResult:
  return GrainAnalysisResult(
    dataset_id=getattr(target_dataset, "id", None),
    outcome=outcome,
    suggested_name=(suggested_name or "").strip(),
    suggested_component_ids=tuple(
      int(column.pk)
      for column in components
      if column.pk is not None
    ),
    suggested_component_names=tuple(
      column.target_column_name
      for column in components
    ),
    provenance=provenance,
    reasons=reasons,
  )
