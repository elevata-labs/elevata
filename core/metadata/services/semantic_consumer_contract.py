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

from metadata.promotion.canonical import canonicalize_metadata_value
from metadata.promotion.snapshot_builder import MetadataIdentityResolver
from metadata.services.calendar_contracts import resolve_calendar_source
from metadata.services.semantic_metric_presentation import resolve_metric_presentation
from metadata.services.semantic_metrics import derive_base_metric_additivity
from metadata.services.semantic_validation import validate_semantic_model_for_publication


SEMANTIC_CONTRACT_VERSION = "1"


def _key(obj):
  return str(obj.logical_key) if obj is not None else None


def _named(obj):
  return {"key": _key(obj), "name": obj.name, "description": obj.description}


def build_semantic_consumer_contract(model):
  """Build a validated, JSON-compatible contract for a trusted internal caller.

  Authorization and consistent-read isolation belong to the calling boundary.
  This is neither a data access grant nor a consumer capability assessment.
  """
  validate_semantic_model_for_publication(model)
  resolver = MetadataIdentityResolver()
  ref = resolver.object_key_for
  datasets = {}

  def keys(components):
    return [ref(item.target_column) for item in components.select_related("target_column").order_by(
      "target_column__ordinal_position", "target_column__target_column_name")]

  def dataset(obj):
    key = ref(obj)
    if key not in datasets:
      grain = getattr(obj, "grain_contract", None)
      datasets[key] = {
        "key": key, "name": obj.target_dataset_name,
        "layer": obj.target_schema.short_name,
        "schema": obj.target_schema.schema_name,
        "description": obj.description,
        "sensitivity": obj.sensitivity, "access_intent": obj.access_intent,
        "grain": None if grain is None else {
          "name": grain.name, "description": grain.description,
          "status": grain.status, "components": keys(grain.components),
        },
        "fields": [{
          "key": ref(col), "name": col.target_column_name,
          "datatype": col.datatype, "nullable": col.nullable,
          "max_length": col.max_length, "precision": col.decimal_precision,
          "scale": col.decimal_scale, "description": col.description,
          "sensitivity": col.sensitivity, "pii_level": col.pii_level,
          "system_role": col.system_role,
        } for col in obj.target_columns.filter(active=True).order_by(
          "ordinal_position", "target_column_name")],
      }
    return key

  def hierarchy(obj):
    return {**_named(obj), "calendar_kind": obj.calendar_kind, "levels": [
      {"key": _key(level), "name": level.name,
       "position": level.ordinal_position, "calendar_period": level.calendar_period,
       "label_field": ref(level.label_column), "key_fields": keys(level.key_components)}
      for level in obj.levels.order_by("ordinal_position", "logical_key")],
    }

  def dimension(obj):
    calendar = resolve_calendar_source(obj.source_dataset).definition
    return {**_named(obj), "dataset": dataset(obj.source_dataset),
      "label_field": ref(obj.label_column), "key_fields": keys(obj.key_components),
      "attributes": keys(obj.attributes),
      "hierarchies": [hierarchy(h) for h in obj.hierarchies.order_by("logical_key")],
      "calendar": None if calendar is None else {
        **_named(calendar), "range_mode": calendar.range_mode,
        "past_years": calendar.past_years, "future_years": calendar.future_years,
        "start_year": calendar.start_year, "end_year": calendar.end_year,
        "retention": calendar.retention, "fiscal_enabled": calendar.fiscal_enabled,
        "fiscal_start_month": calendar.fiscal_start_month,
      },
    }

  def node(obj):
    time = getattr(obj, "time_context", None)
    return {"key": _key(obj), "parent": _key(obj.parent),
      "position": obj.ordinal_position, "type": obj.node_type,
      "metric": _key(obj.referenced_metric), "literal": obj.literal_value,
      "evaluation_contexts": [
        {"relationship": _key(c.relationship), "state": c.state,
         "hierarchy": _key(c.hierarchy), "target_level": _key(c.target_level)}
        for c in obj.context_overrides.order_by("relationship__logical_key")],
      "time_context": None if time is None else {
        "relationship": _key(time.relationship), "hierarchy": _key(time.hierarchy),
        "range": time.range_strategy, "shift": time.shift_strategy,
        "rolling_count": time.rolling_count, "rolling_level": _key(time.rolling_level),
      },
    }

  def metric(obj):
    return {**_named(obj), "type": obj.metric_type,
      "source_field": ref(obj.source_column), "base_aggregation": obj.base_aggregation,
      "presentation": asdict(resolve_metric_presentation(obj)),
      "additivity": derive_base_metric_additivity(obj) if obj.metric_type == "base" else "derived",
      "aggregation_overrides": [
        {"relationship": _key(b.relationship), "strategy": b.strategy}
        for b in obj.rollup_behaviors.order_by("relationship__logical_key")],
      "expression_nodes": [node(n) for n in obj.expression_nodes.order_by("logical_key")],
    }

  fact = dataset(model.fact_dataset)
  dimensions = {}
  relationships = []
  for role in model.relationships.select_related("dimension").order_by("logical_key"):
    key = _key(role.dimension)
    if key not in dimensions:
      dimensions[key] = dimension(role.dimension)
    relationships.append({"key": _key(role), "dimension": key,
      "role": role.role, "name": role.analytical_name, "cardinality": role.cardinality,
      "components": [{"source_field": ref(c.source_column), "target_field": ref(c.target_column)}
        for c in role.components.select_related("source_column", "target_column").order_by(
          "target_column__ordinal_position", "target_column__target_column_name")],
    })
  return canonicalize_metadata_value({
    "contract_version": SEMANTIC_CONTRACT_VERSION,
    "model": {**_named(model), "domain": _named(model.domain) if model.domain_id else None,
      "fact_dataset": fact},
    "datasets": [datasets[k] for k in sorted(datasets)],
    "dimensions": [dimensions[k] for k in sorted(dimensions)],
    "relationships": relationships,
    "metrics": [metric(m) for m in model.metrics.order_by("logical_key")],
  })
