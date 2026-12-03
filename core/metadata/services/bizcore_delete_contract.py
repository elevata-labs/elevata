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

from copy import deepcopy
from dataclasses import dataclass, fields, is_dataclass

from django.core.exceptions import ValidationError

from metadata.models import CalendarDefinition
from metadata.rendering.expr import CaseBranch, CaseWhen, ColumnRef, Comparison, FuncCall, Literal, RawSql, WindowFunction
from metadata.rendering.logical_plan import LogicalSelect, SelectItem, SourceTable, SubquerySource
from metadata.rendering.portable_expression import PORTABLE_FUNCTIONS
from metadata.services.bizcore_merge_contract import (
  _direct_upstream, _has_equivalent_bk, _trace_passthrough, resolve_bizcore_merge_contract,
)


@dataclass(frozen=True)
class BizcoreDeleteContract:
  """Inputs required by the complete-source merge renderer."""

  source_complete: bool
  protected_flags: tuple[str, ...]
  source_plan: LogicalSelect
  snapshot_guard_column: str | None = None


_SCALAR_FUNCTIONS = PORTABLE_FUNCTIONS | {"HASH256", "CONCAT", "CONCAT_WS", "COALESCE"}


def _opaque_or_aggregate(value):
  """Do not infer row preservation from opaque SQL or scalar aggregates."""
  if isinstance(value, (RawSql, WindowFunction)):
    return True
  if isinstance(value, FuncCall) and value.name.upper() not in _SCALAR_FUNCTIONS:
    return True
  if isinstance(value, (tuple, list)):
    return any(_opaque_or_aggregate(item) for item in value)
  if is_dataclass(value):
    return any(_opaque_or_aggregate(getattr(value, f.name)) for f in fields(value))
  return False


def _complete_source(plan):
  """Only certify transparent, identity-preserving single-source projections."""
  filters = []
  while isinstance(plan, LogicalSelect):
    if plan.joins or plan.group_by or plan.distinct:
      raise ValidationError("Delete detection requires an unfiltered, ungrouped single-source projection.")
    if any(_opaque_or_aggregate(item.expr) for item in plan.select_list):
      raise ValidationError("Delete detection cannot prove completeness of this projection expression.")
    if plan.where is not None:
      filters.append((plan.from_, plan.where))
    source = plan.from_
    if isinstance(source, SourceTable):
      return source, filters
    if isinstance(source, SubquerySource):
      plan = source.select
    else:
      break
  raise ValidationError("Delete detection cannot prove completeness of this logical source.")


def _is_default_exclusion(source, predicate, leaf, marker):
  """Recognize only an explicit comparison to boolean FALSE on the system marker."""
  if not isinstance(predicate, Comparison) or predicate.operator != "=":
    return False
  left, right = predicate.left, predicate.right
  if isinstance(left, Literal):
    left, right = right, left
  if not (isinstance(left, ColumnRef) and isinstance(right, Literal) and
          right.value is False and left.table_alias == source.alias):
    return False
  traced = ((source, left.column_name) if isinstance(source, SourceTable) else
            _trace_passthrough(source.select, left.column_name) if isinstance(source, SubquerySource) else None)
  return traced is not None and traced[0] == leaf and traced[1] == marker


def _with_snapshot_guard(plan, marker):
  """Carry the authoritative marker only in a copied source plan, not target metadata."""
  result = deepcopy(plan)
  levels = []
  current = result
  while isinstance(current, LogicalSelect):
    levels.append(current)
    if not isinstance(current.from_, SubquerySource):
      break
    current = current.from_.select
  names = {item.alias.casefold() for level in levels for item in level.select_list if item.alias}
  name = "elevata_merge_default_status"
  while name.casefold() in names:
    name += "_"
  for level in reversed(levels):
    source = level.from_
    if isinstance(source, SourceTable):
      flag = ColumnRef(source.alias, marker)
      expr = CaseWhen([
        CaseBranch(Comparison(flag, "=", Literal(True)), Literal(1)),
        CaseBranch(Comparison(flag, "=", Literal(False)), Literal(0)),
      ], Literal(-1))
    else:
      expr = ColumnRef(source.alias, name)
    level.select_list.append(SelectItem(expr, name))
  return result, name


def _same_type(column, upstream):
  attrs = ("datatype", "max_length", "decimal_precision", "decimal_scale")
  return all(getattr(column, attr) == getattr(upstream, attr) for attr in attrs)


def resolve_bizcore_delete_contract(dataset, *, plan=None):
  """Certify a complete business projection and its snapshot-only safety checks.

  Rawcore owns system members; Bizcore can include or explicitly exclude its
  default identity. Semantic relationships do not impose physical integrity
  constraints on the materialization.
  """
  if (dataset.target_schema.short_name != "bizcore" or not dataset.active or
      dataset.is_system_managed or dataset.effective_materialization_type != "table" or
      dataset.incremental_strategy != "merge" or dataset.incremental_source_id is not None):
    raise ValidationError("Delete detection requires an active user-modeled Bizcore merge table without a delta source.")
  if plan is None:
    from metadata.rendering.builder import build_logical_select_for_target
    plan = build_logical_select_for_target(dataset)
  leaf, filters = _complete_source(plan)
  inputs = list(dataset.input_links.filter(active=True).select_related(
    "upstream_target_dataset__target_schema",
  ))
  if len(inputs) != 1 or inputs[0].upstream_target_dataset is None:
    raise ValidationError("Delete detection requires exactly one authoritative target dataset input.")
  upstream = inputs[0].upstream_target_dataset
  if (not upstream.active or upstream.is_hist or upstream.pk == dataset.pk or
      upstream.effective_materialization_type != "table" or
      (leaf.schema, leaf.name) != (upstream.target_schema.schema_name, upstream.target_dataset_name)):
    raise ValidationError("Delete detection requires a matching active authoritative source table.")
  rawcore = upstream.target_schema.short_name == "rawcore"
  calendar = (upstream.target_schema.short_name == "bizcore" and upstream.is_system_managed and
              CalendarDefinition.objects.filter(generated_dataset=upstream, active=True).exists())
  if not (rawcore or calendar):
    raise ValidationError("Delete detection cannot establish the authoritative identity and member contract for this source.")
  contract = resolve_bizcore_merge_contract(dataset, plan=plan)
  columns = list(dataset.target_columns.filter(active=True).order_by("ordinal_position", "pk"))
  by_name = {c.target_column_name: c for c in columns}
  bks = [by_name[name] for name in contract.business_keys]
  sk = by_name.get(contract.surrogate_key)
  mapped_sk = _direct_upstream(sk, plan) if sk is not None else None
  adopted_identity = (rawcore and sk is not None and contract.match_keys == (sk.target_column_name,) and
                      mapped_sk is not None and mapped_sk.target_dataset_id == upstream.pk and
                      mapped_sk.system_role == "surrogate_key" and mapped_sk.is_system_managed and
                      _same_type(sk, mapped_sk))
  equivalent_bk = _has_equivalent_bk(bks, plan, upstream) and all(
    _same_type(bk, _direct_upstream(bk, plan)) for bk in bks
  )
  uses_bk_identity = contract.match_keys == contract.business_keys or (
    sk is not None and sk.is_system_managed and contract.match_keys == (sk.target_column_name,)
  )
  if not (adopted_identity or (equivalent_bk and uses_bk_identity)):
    raise ValidationError("Delete detection requires the complete unchanged authoritative identity.")
  if not rawcore:
    if filters:
      raise ValidationError("Delete detection requires an unfiltered authoritative projection.")
    return BizcoreDeleteContract(source_complete=True, protected_flags=(), source_plan=plan)
  source_flags = list(upstream.target_columns.filter(
    active=True, system_role="default_member", is_system_managed=True, datatype="BOOLEAN",
  ))
  if len(source_flags) != 1:
    if filters:
      raise ValidationError("Delete detection cannot establish the source default_member marker for this filter.")
    return BizcoreDeleteContract(source_complete=True, protected_flags=(), source_plan=plan)
  marker = source_flags[0].target_column_name
  if any(not _is_default_exclusion(source, predicate, leaf, marker) for source, predicate in filters):
    raise ValidationError("Delete detection requires an unfiltered projection or exclusive default_member exclusion.")
  guarded_plan, guard = _with_snapshot_guard(plan, marker)
  return BizcoreDeleteContract(
    source_complete=True, protected_flags=(), source_plan=guarded_plan,
    snapshot_guard_column=guard,
  )
