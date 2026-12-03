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

from metadata.generation.hashing import build_surrogate_expression
from metadata.rendering.expr import ColumnRef
from metadata.rendering.logical_plan import LogicalSelect, SourceTable, SubquerySource


@dataclass(frozen=True)
class BizcoreMergeContract:
  """Structural identity contract; physical uniqueness must be checked at load time.

  identity_business_keys identifies the BK tuple eligible for identity checks.
  A qualified adopted SK may have no equivalent BK tuple in the projection.
  """

  business_keys: tuple[str, ...]
  surrogate_key: str | None
  match_keys: tuple[str, ...]
  immutable_columns: tuple[str, ...]
  identity_business_keys: tuple[str, ...]
  adopted_equivalent_identity: bool = False


def _trace_passthrough(plan, name):
  """Trace an unchanged column through single-source, non-grouped projections."""
  if not isinstance(plan, LogicalSelect) or plan.joins or plan.group_by:
    return None
  source = plan.from_
  items = [item for item in plan.select_list if item.alias == name]
  if len(items) != 1 or not isinstance(items[0].expr, ColumnRef):
    return None
  expr = items[0].expr
  if expr.table_alias != source.alias:
    return None
  if isinstance(source, SubquerySource):
    return _trace_passthrough(source.select, expr.column_name)
  if isinstance(source, SourceTable):
    return source, expr.column_name
  return None


def _direct_upstream(column, plan):
  """Require metadata lineage and the final projection to agree."""
  if column.portable_expression or column.surrogate_expression:
    return None
  links = list(column.input_links.filter(active=True).select_related(
    "upstream_target_column__target_dataset__target_schema",
  ))
  if len(links) != 1 or links[0].portable_expression:
    return None
  upstream = links[0].upstream_target_column
  if upstream is None or not upstream.active:
    return None
  dataset = upstream.target_dataset
  if not dataset.active or dataset.is_hist:
    return None
  traced = _trace_passthrough(plan, column.target_column_name)
  if traced is None:
    return None
  source, name = traced
  if (source.schema, source.name, name) != (
    dataset.target_schema.schema_name, dataset.target_dataset_name,
    upstream.target_column_name,
  ):
    return None
  if column.datatype != upstream.datatype:
    return None
  return upstream


def _adopted_rawcore_identity(sk, plan):
  upstream = _direct_upstream(sk, plan)
  if upstream is None or upstream.system_role != "surrogate_key":
    return None
  if upstream.target_dataset.target_schema.short_name != "rawcore" or not upstream.is_system_managed:
    return None
  return upstream.target_dataset


def _has_equivalent_bk(bks, plan, upstream):
  mapped = [_direct_upstream(bk, plan) for bk in bks]
  if not mapped or any(col is None or col.target_dataset_id != upstream.pk or
                       col.system_role != "business_key" for col in mapped):
    return False
  names = [col.target_column_name for col in mapped]
  return len(names) == len(set(names)) and set(names) == set(upstream.natural_key_fields)


def resolve_bizcore_merge_contract(dataset, *, plan=None):
  """Resolve match keys from the declared identity and final logical projection.

  SK qualification is structural, not proof of physical uniqueness or
  cross-load integrity. All declared key
  columns are immutable on matched rows, including an unqualified adopted SK.
  """
  if dataset.target_schema.short_name != "bizcore":
    raise ValidationError("Bizcore merge requires a Bizcore dataset.")
  columns = list(dataset.target_columns.filter(active=True).order_by("ordinal_position", "pk"))
  bks = [col for col in columns if col.system_role == "business_key"]
  sks = [col for col in columns if col.system_role == "surrogate_key"]
  if len(sks) > 1:
    raise ValidationError("Bizcore merge allows at most one Surrogate Key.")
  from metadata.rendering.builder import build_logical_select_for_target, _get_plan_output_column_names
  if plan is None:
    plan = build_logical_select_for_target(dataset)
  output = _get_plan_output_column_names(plan)
  keys = tuple(col.target_column_name for col in bks)
  sk = sks[0] if sks else None
  sk_name = sk.target_column_name if sk else None
  immutable = keys + ((sk_name,) if sk_name else ())
  for name in immutable:
    if output.count(name) != 1:
      raise ValidationError(f"Bizcore merge key '{name}' must occur exactly once in the final projection.")
  qualified = False
  adopted_equivalent_identity = False
  identity_bks = keys
  if sk and sk.is_system_managed:
    if not keys:
      raise ValidationError("Generated Bizcore Surrogate Key requires a declared Business Key.")
    schema = dataset.target_schema
    expected = build_surrogate_expression(
      natural_key_cols=list(keys), pepper="",
      null_token=schema.surrogate_key_null_token,
      pair_sep=schema.surrogate_key_pair_separator,
      comp_sep=schema.surrogate_key_component_separator,
    )
    if (sk.surrogate_expression or "").strip() != expected:
      raise ValidationError("Generated Bizcore Surrogate Key expression is inconsistent with the Business Key.")
    qualified = True
  elif sk:
    upstream = _adopted_rawcore_identity(sk, plan)
    qualified = upstream is not None
    if qualified:
      adopted_equivalent_identity = _has_equivalent_bk(bks, plan, upstream)
      if not adopted_equivalent_identity:
        identity_bks = ()
  if not qualified and not keys:
    raise ValidationError("Bizcore merge requires a qualified Surrogate Key or a complete declared Business Key.")
  return BizcoreMergeContract(
    business_keys=keys, surrogate_key=sk_name,
    match_keys=(sk_name,) if qualified else keys,
    immutable_columns=immutable,
    identity_business_keys=identity_bks,
    adopted_equivalent_identity=adopted_equivalent_identity,
  )
