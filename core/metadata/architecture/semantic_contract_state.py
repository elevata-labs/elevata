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

from metadata.models import (
  CalendarDefinition, DatasetGrain, SemanticDimension, SemanticDomain,
  SemanticModel,
)
from metadata.services.calendar_contracts import resolve_calendar_source


def _key(obj):
  if obj is None:
    return None
  return str(obj.logical_key)


def _dataset(dataset):
  if dataset is None:
    return None
  return f"{dataset.target_schema.short_name}.{dataset.target_dataset_name}"


def _column(column):
  if column is None:
    return None
  return {
    "dataset": _dataset(column.target_dataset),
    "lineage_key": str(column.lineage_key or ""),
    "name": column.target_column_name,
  }


def _sorted(rows):
  return sorted(rows, key=lambda row: str(row))


def build_semantic_contract_state() -> tuple[dict, ...]:
  """Build deterministic, portable semantic change evidence without DDL effects.

  Only contract values are included; database IDs, timestamps and audit data
  are excluded. Records are kept even when retired to detect retirement.
  """
  rows = []
  for grain in DatasetGrain.objects.select_related(
      "target_dataset__target_schema").all():
    rows.append({
      "kind": "grain", "dataset": _dataset(grain.target_dataset),
      "name": grain.name, "description": grain.description,
      "status": grain.status, "provenance": grain.provenance,
      "components": _sorted(_column(item.target_column) for item in
        grain.components.select_related("target_column__target_dataset__target_schema")),
    })

  for definition in CalendarDefinition.objects.select_related(
      "generated_dataset__target_schema").all():
    rows.append({
      "kind": "calendar", "key": _key(definition),
      "name": definition.name, "description": definition.description,
      "dataset": _dataset(definition.generated_dataset),
      "range_mode": definition.range_mode, "past_years": definition.past_years,
      "future_years": definition.future_years, "start_year": definition.start_year,
      "end_year": definition.end_year, "retention": definition.retention,
      "fiscal_enabled": definition.fiscal_enabled,
      "fiscal_start_month": definition.fiscal_start_month,
      "active": definition.active,
    })

  for domain in SemanticDomain.objects.all():
    rows.append({
      "kind": "domain", "key": _key(domain), "name": domain.name,
      "description": domain.description, "active": domain.active,
    })

  for dimension in SemanticDimension.objects.select_related(
      "source_dataset__target_schema").all():
    calendar_source = resolve_calendar_source(dimension.source_dataset)
    calendar_input_state = None
    if calendar_source.definitions:
      active_inputs = list(dimension.source_dataset.input_links.filter(active=True)
        .values_list("upstream_target_dataset_id", flat=True))
      calendar_input_state = {
        "active_input_count": len(active_inputs),
        "active_calendars": sorted(_key(item) for item in calendar_source.definitions
          if item.generated_dataset_id in active_inputs),
      }
    hierarchies = []
    for hierarchy in dimension.hierarchies.all():
      levels = []
      for level in hierarchy.levels.all():
        levels.append({
          "key": _key(level), "name": level.name,
          "position": level.ordinal_position,
          "calendar_period": level.calendar_period,
          "label": _column(level.label_column),
          "keys": _sorted(_column(item.target_column) for item in
            level.key_components.select_related("target_column__target_dataset__target_schema")),
        })
      hierarchies.append({
        "key": _key(hierarchy), "name": hierarchy.name,
        "description": hierarchy.description,
        "calendar_kind": hierarchy.calendar_kind,
        "levels": sorted(levels, key=lambda row: (row["position"], row["key"])),
      })
    rows.append({
      "kind": "dimension", "key": _key(dimension),
      "name": dimension.name, "description": dimension.description,
      "dataset": _dataset(dimension.source_dataset), "active": dimension.active,
      # Snapshot evidence for scoped reports, derived from authoritative lineage.
      "calendar": _key(calendar_source.definition),
      **({"calendar_input_state": calendar_input_state} if calendar_input_state is not None else {}),
      **({"calendar_candidates": sorted(_key(item) for item in calendar_source.definitions)}
         if len(calendar_source.definitions) > 1 else {}),
      "label": _column(dimension.label_column),
      "keys": _sorted(_column(item.target_column) for item in
        dimension.key_components.select_related("target_column__target_dataset__target_schema")),
      "attributes": _sorted(_column(item.target_column) for item in
        dimension.attributes.select_related("target_column__target_dataset__target_schema")),
      "hierarchies": sorted(hierarchies, key=lambda row: row["key"]),
    })

  for model in SemanticModel.objects.select_related(
      "domain", "fact_dataset__target_schema").all():
    relationships = []
    for relationship in model.relationships.select_related("dimension").all():
      relationships.append({
        "key": _key(relationship), "dimension": _key(relationship.dimension),
        "role": relationship.role, "cardinality": relationship.cardinality,
        "components": _sorted({
          "source": _column(component.source_column),
          "target": _column(component.target_column),
        } for component in relationship.components.select_related(
          "source_column__target_dataset__target_schema",
          "target_column__target_dataset__target_schema",
        )),
      })
    metrics = []
    for metric in model.metrics.all():
      nodes = []
      for node in metric.expression_nodes.all():
        overrides = [{
          "relationship": _key(override.relationship),
          "state": override.state, "hierarchy": _key(override.hierarchy),
          "target_level": _key(override.target_level),
        } for override in node.context_overrides.select_related(
          "relationship", "hierarchy", "target_level")]
        context = getattr(node, "time_context", None)
        nodes.append({
          "key": _key(node), "parent": _key(node.parent),
          "position": node.ordinal_position, "type": node.node_type,
          "reference": _key(node.referenced_metric),
          "literal": str(node.literal_value) if node.literal_value is not None else None,
          "overrides": _sorted(overrides),
          "time": None if context is None else {
            "relationship": _key(context.relationship),
            "hierarchy": _key(context.hierarchy),
            "range": context.range_strategy, "shift": context.shift_strategy,
            "rolling_count": context.rolling_count,
            "rolling_level": _key(context.rolling_level),
          },
        })
      metrics.append({
        "key": _key(metric), "name": metric.name,
        "description": metric.description, "active": metric.active,
        "type": metric.metric_type, "source": _column(metric.source_column),
        "aggregation": metric.base_aggregation, "format": metric.format,
        "unit": metric.unit,
        "rollups": _sorted({
          "relationship": _key(rollup.relationship), "strategy": rollup.strategy,
        } for rollup in metric.rollup_behaviors.select_related("relationship")),
        "expression": sorted(nodes, key=lambda row: row["key"]),
      })
    rows.append({
      "kind": "model", "key": _key(model),
      "name": model.name, "description": model.description,
      "domain": _key(model.domain), "active": model.active,
      "fact_dataset": _dataset(model.fact_dataset),
      "relationships": sorted(relationships, key=lambda row: row["key"]),
      "metrics": sorted(metrics, key=lambda row: row["key"]),
    })
  return tuple(sorted(rows, key=lambda row: (row["kind"], str(row.get("key") or row.get("dataset")))))
