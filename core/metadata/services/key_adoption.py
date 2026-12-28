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

from django.core.exceptions import ObjectDoesNotExist, ValidationError
from django.db import transaction
from django.db.models import Prefetch

from metadata.models import TargetColumn, TargetColumnInput, TargetDataset
from metadata.rendering.builder import build_logical_select_for_target
from metadata.rendering.expr import ColumnRef
from metadata.rendering.logical_plan import LogicalSelect, SourceTable, SubquerySource


@dataclass(frozen=True)
class KeyMapping:
  source: TargetColumn
  target: TargetColumn


@dataclass(frozen=True)
class KeyProposal:
  source: TargetDataset | None = None
  business_key: tuple[KeyMapping, ...] = ()
  surrogate_key: tuple[KeyMapping, ...] = ()
  reasons: tuple[str, ...] = ()

  @property
  def signature(self):
    return [
      self.source.pk if self.source else None,
      [[m.source.pk, m.target.pk, m.source.target_column_name,
        m.target.target_column_name] for m in self.business_key],
      [[m.source.pk, m.target.pk, m.source.target_column_name,
        m.target.target_column_name] for m in self.surrogate_key],
    ]


def _preserved_input(dataset):
  inputs = list(dataset.input_links.filter(active=True).select_related(
    "upstream_target_dataset__target_schema").order_by("pk"))
  if not inputs or any(not i.upstream_target_dataset_id for i in inputs):
    return None
  joins = list(dataset.joins.order_by("join_order", "pk"))
  if len(inputs) == 1:
    return inputs[0].upstream_target_dataset if not joins else None
  if not joins:
    return None
  known = {joins[0].left_input_id}
  for join in joins:
    if (join.left_input_id not in known or join.right_input_id in known
        or join.join_type not in {"left", "inner"}
        or join.relationship_type not in {"n_to_1", "1_to_1"}):
      return None
    known.add(join.right_input_id)
  if known != {i.pk for i in inputs}:
    return None
  primary = next((i for i in inputs if i.pk == joins[0].left_input_id), None)
  return primary.upstream_target_dataset if primary else None


def _direct_output_origin(plan, name, source):
  """Trace a final output through pass-through projections to the preserved input."""
  if not isinstance(plan, LogicalSelect) or plan.group_by:
    return None
  matches = [item for item in plan.select_list if item.alias == name]
  if len(matches) != 1 or not isinstance(matches[0].expr, ColumnRef):
    return None
  expr = matches[0].expr
  base = plan.from_
  if expr.table_alias != base.alias:
    return None
  if isinstance(base, SubquerySource):
    return _direct_output_origin(base.select, expr.column_name, source)
  if (isinstance(base, SourceTable)
      and base.schema == source.target_schema.schema_name
      and base.name == source.target_dataset_name):
    return expr.column_name
  return None


def _shape(column):
  return (column.datatype, column.max_length, column.decimal_precision, column.decimal_scale)


def trace_adopted_surrogate_key(column):
  """Re-prove an already declared key's unchanged, identity-preserving input.

  Unlike the authoring suggestion, this is valid after adoption. It never
  adopts/replaces keys, and uses the same preserved-input and query-output
  rules as the existing Key Adoption service.
  """
  dataset = column.target_dataset
  if (not dataset.active or dataset.is_hist or dataset.target_schema.short_name not in {"bizcore", "serving"}
      or not column.active or column.system_role != "surrogate_key"
      or column.is_system_managed or column.portable_expression is not None
      or column.surrogate_expression or column.nullable):
    return None
  if dataset.target_columns.filter(active=True, system_role="surrogate_key").count() != 1:
    return None
  if (dataset.combination_mode == "union"
      or dataset.query_nodes.filter(node_type__in=("aggregate", "union")).exists()):
    return None
  source = _preserved_input(dataset)
  if source is None or not source.active or source.is_hist:
    return None
  keys = list(source.target_columns.filter(active=True, system_role="surrogate_key"))
  if len(keys) != 1:
    return None
  key = keys[0]
  if key.nullable or _shape(column) != _shape(key):
    return None
  links = list(column.input_links.filter(active=True))
  if (len(links) != 1 or links[0].upstream_target_column_id != key.pk
      or links[0].portable_expression is not None):
    return None
  try:
    plan = build_logical_select_for_target(dataset)
  except (ValueError, TypeError, ValidationError, ObjectDoesNotExist):
    return None
  if _direct_output_origin(plan, column.target_column_name, source) != key.target_column_name:
    return None
  return key


def suggest_dataset_keys(dataset):
  """Read-only suggestions based on declared cardinalities and direct output lineage.

  Structural evidence is not a physical uniqueness check. Only complete key
  groups are proposed, and existing declarations are never replaced.
  """
  if dataset.target_schema.short_name not in {"bizcore", "serving"} or not dataset.active:
    return KeyProposal(reasons=("Key adoption requires an active Bizcore or Serving dataset.",))
  if (dataset.combination_mode == "union"
      or dataset.query_nodes.filter(node_type__in=("aggregate", "union")).exists()):
    return KeyProposal(reasons=("Aggregate or UNION operations require an explicit key definition.",))
  source = _preserved_input(dataset)
  if source is None or not source.active or source.is_hist:
    return KeyProposal(reasons=("No active, identity-preserving upstream input can be established from the configured relationships.",))
  try:
    plan = build_logical_select_for_target(dataset)
  except (ValueError, TypeError, ValidationError, ObjectDoesNotExist):
    return KeyProposal(source=source, reasons=("The dataset query cannot be compiled. Review its definition before adopting keys.",))

  columns = list(dataset.target_columns.filter(active=True).prefetch_related(
    Prefetch("input_links", queryset=TargetColumnInput.objects.filter(active=True),
             to_attr="adoption_inputs"),
  ).order_by("ordinal_position", "pk"))
  source_keys = list(source.target_columns.filter(
    active=True, system_role__in=("business_key", "surrogate_key")
  ).order_by("ordinal_position", "pk"))
  reasons = []

  def map_group(group, role):
    mappings = []
    for src in group:
      candidates = []
      for dst in columns:
        if (dst.is_system_managed or dst.system_role not in {"", role}
            or dst.portable_expression is not None or dst.surrogate_expression
            or _shape(dst) != _shape(src)):
          continue
        links = dst.adoption_inputs
        if (len(links) == 1 and links[0].upstream_target_column_id == src.pk
            and links[0].portable_expression is None
            and _direct_output_origin(plan, dst.target_column_name, source) == src.target_column_name):
          candidates.append(dst)
      if len(candidates) != 1:
        reasons.append(f"No unambiguous unchanged output mapping for {src.target_column_name}.")
        return ()
      mappings.append(KeyMapping(src, candidates[0]))
    if len({m.target.pk for m in mappings}) != len(mappings):
      return ()
    return tuple(mappings)

  bk = map_group([c for c in source_keys if c.system_role == "business_key"], "business_key")
  sk_source = [c for c in source_keys if c.system_role == "surrogate_key"]
  sk = map_group(sk_source, "surrogate_key") if len(sk_source) == 1 else ()
  existing_bk = {c.pk for c in columns if c.system_role == "business_key"}
  existing_sk = [c for c in columns if c.system_role == "surrogate_key"]
  if existing_bk:
    bk = ()
    reasons.append("A Business Key is already defined for this dataset. Adoption does not replace existing key definitions.")
  elif any(c.is_system_managed for c in existing_sk):
    bk = ()
    reasons.append("A generated Surrogate Key is already defined for this dataset. Adoption does not change its Business Key definition.")
  if existing_sk:
    sk = ()
    reasons.append("The dataset already has a Surrogate Key; adoption does not replace it.")
  if not bk and not sk and not reasons:
    reasons.append("No complete upstream key is available for adoption.")
  return KeyProposal(source, bk, sk, tuple(reasons))


@transaction.atomic
def adopt_dataset_keys(dataset_id, *, selection, expected_signature):
  """Re-evaluate a reviewed proposal and apply complete key groups atomically."""
  dataset = TargetDataset.objects.select_for_update().select_related("target_schema").get(pk=dataset_id)
  list(dataset.target_columns.select_for_update().order_by("pk"))
  proposal = suggest_dataset_keys(dataset)
  if proposal.signature != expected_signature:
    raise ValidationError("The key proposal has changed. Review the current proposal before adopting it.")
  groups = {"business_key": proposal.business_key, "surrogate_key": proposal.surrogate_key}
  if selection not in {"business_key", "surrogate_key", "both"}:
    raise ValidationError("Choose a key group to adopt.")
  roles = tuple(groups) if selection == "both" else (selection,)
  if any(not groups[role] for role in roles):
    raise ValidationError("The selected complete key group is not available for adoption.")
  changed = []
  for role in roles:
    for mapping in groups[role]:
      column = mapping.target
      column.system_role = role
      column.full_clean()
      column.save()
      changed.append(column)
  return tuple(changed)
