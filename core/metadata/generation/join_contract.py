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

import re
from dataclasses import dataclass

from metadata.constants import OPERATOR_CHOICES


@dataclass(frozen=True)
class JoinStructureIssue:
  code: str
  message: str


@dataclass(frozen=True)
class JoinStructureAssessment:
  issues: tuple[JoinStructureIssue, ...]
  connected_input_ids: frozenset[int]
  base_input_id: int | None


# Recognize only whole, direct references. This is not a SQL expression parser.
_DIRECT_REFERENCE = re.compile(r"(?:(?P<alias>[A-Za-z_][A-Za-z0-9_]*)\s*\.\s*)?(?P<column>[A-Za-z_][A-Za-z0-9_]*)")
_PREDICATE_OPERATORS = frozenset(value for value, _ in OPERATOR_CHOICES)
_SQL_VALUES = {"NULL", "TRUE", "FALSE", "UNKNOWN", "CURRENT_DATE", "CURRENT_TIME",
               "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "CURRENT_USER",
               "SESSION_USER", "SYSTEM_USER", "USER", "DEFAULT"}


def resolve_direct_join_reference(expression, *, left_alias, right_alias, columns_by_alias, side):
  """Resolve a direct reference, or return None for an opaque expression/value.

  Bare names use the existing endpoint preference; explicit aliases may name
  any input already visible in the join chain. Output aliases are not inputs.
  Complex SQL and DSL expressions are not certified by this check.
  """
  expression = (expression or "").strip()
  if not expression:
    raise ValueError("Missing predicate expression.")
  match = _DIRECT_REFERENCE.fullmatch(expression)
  if not match:
    return None
  alias, name = match.group("alias", "column")
  if alias:
    if alias not in columns_by_alias:
      raise ValueError(f"Unknown or not yet connected input alias {alias!r}.")
    if name not in columns_by_alias[alias]:
      raise ValueError(f"Unknown active input column {name!r} on {alias}.")
    return alias, name
  preferred = (left_alias, right_alias) if side == "left" else (right_alias, left_alias)
  for candidate in preferred:
    if name in columns_by_alias[candidate]:
      return candidate, name
  if name.upper() in _SQL_VALUES:
    return None
  raise ValueError(f"Unknown active input column {name!r} on {left_alias} or {right_alias}.")


def join_input_aliases(inputs):
  return {pk: f"i{index}" for index, pk in enumerate(sorted(i.pk for i in inputs), 1)}


def active_join_column_names(dataset):
  return set(dataset.target_columns.filter(active=True).values_list("target_column_name", flat=True))


def join_predicate_operands(predicate):
  """Return the required operands, with their endpoint preferences."""
  op = (predicate.operator or "").strip().upper()
  if op not in _PREDICATE_OPERATORS:
    raise ValueError(f"Unsupported predicate operator {op!r}.")
  yield "left_expr", "left", predicate.left_expr
  if op not in {"IS NULL", "IS NOT NULL"}:
    yield "right_expr", "right", predicate.right_expr
  if op == "BETWEEN":
    yield "right_expr_2", "right", predicate.right_expr_2


def join_predicate_errors(predicate, *, left_alias, right_alias, columns_by_alias):
  """Return field-specific errors using the same resolver as SQL rendering."""
  try:
    operands = tuple(join_predicate_operands(predicate))
  except ValueError as exc:
    return {"operator": str(exc)}
  errors = {}
  for field, side, expression in operands:
    try:
      resolve_direct_join_reference(expression, left_alias=left_alias, right_alias=right_alias,
                                    columns_by_alias=columns_by_alias, side=side)
    except ValueError as exc:
      errors[field] = str(exc)
  return errors


def authored_join_predicate_errors(predicate):
  """Validate an individual proposed predicate, independent of other missing predicates.

  A disconnected edge can still be configured using its own endpoints. Additional
  aliases are visible only when the edge extends the connected preceding chain.
  The complete structure is independently checked before compilation.
  """
  join = predicate.join
  td = join.target_dataset
  inputs = list(td.input_links.filter(active=True, upstream_target_dataset__isnull=False)
                .select_related("upstream_target_dataset"))
  active = {i.pk: i for i in inputs}
  left, right = join.left_input_id, join.right_input_id
  if left not in active or right not in active:
    return {"__all__": "Both join endpoints must be active upstream inputs of this dataset."}
  aliases = join_input_aliases(inputs)
  preceding = list(td.joins.filter(join_order__lt=join.join_order).prefetch_related("predicates"))
  visible_ids = {left, right}
  if preceding:
    connected = assess_join_structure(inputs, preceding).connected_input_ids
    if left in connected and right not in connected:
      visible_ids.update(connected)
  visible = {aliases[i]: active_join_column_names(active[i].upstream_target_dataset)
             for i in visible_ids}
  return join_predicate_errors(predicate, left_alias=aliases[left], right_alias=aliases[right],
                               columns_by_alias=visible)


def assess_join_structure(inputs, joins) -> JoinStructureAssessment:
  """Assess the complete active upstream JOIN chain, independently of row data.

  The compiler accepts one left-rooted chain. Every edge must introduce a new
  right-side input, and every active upstream target must be covered. A missing
  edge or predicate is a legitimate authoring state, but not an executable one.
  """
  active = {i.pk: i for i in inputs if i.active and i.upstream_target_dataset_id is not None}
  ordered = sorted(joins, key=lambda j: (j.join_order, j.pk))
  issues = []

  def issue(code, message):
    issues.append(JoinStructureIssue(code, message))

  def label(input_id):
    inp = active[input_id]
    return inp.upstream_target_dataset.target_dataset_name

  if not ordered:
    if len(active) > 1:
      names = ', '.join(label(i) for i in sorted(active))
      issue('missing_joins', f'Dataset has multiple active upstream targets but no join definitions. Define joins for: {names}.')
    base = next(iter(active)) if len(active) == 1 else None
    return JoinStructureAssessment(tuple(issues), frozenset({base} if base is not None else ()), base)

  base = ordered[0].left_input_id
  used = {base} if base in active else set()
  upstream_ids = [i.upstream_target_dataset_id for i in active.values()]
  if len(set(upstream_ids)) != len(upstream_ids):
    issue('duplicate_upstream', 'Multiple active input links refer to the same upstream dataset. Use distinct upstream datasets for the join chain.')
  aliases = join_input_aliases(active.values())
  column_cache = {}
  for join in ordered:
    left, right = join.left_input_id, join.right_input_id
    prefix = f'Join #{join.join_order}'
    if left not in active or right not in active:
      issue('inactive_endpoint', f'{prefix} references an inactive or missing upstream input. Both endpoints must be active inputs of this dataset.')
      continue
    if left not in used:
      issue('disconnected_left', f'{prefix} is not connected: left input {label(left)} is not yet part of the join chain.')
      continue
    if right in used:
      issue('repeated_right', f'{prefix} reuses right input {label(right)}. Each join must introduce a new right-side input.')
      continue
    used.add(right)
    join_type = (join.join_type or '').strip().lower()
    predicates = list(join.predicates.all())
    if join_type not in {'left', 'inner', 'right', 'full', 'cross'}:
      issue('invalid_type', f'{prefix} has an unsupported join type.')
    elif join_type == 'cross' and predicates:
      issue('cross_predicates', f'{prefix} is CROSS but defines predicates (must be empty).')
    elif join_type != 'cross' and not predicates:
      issue('missing_predicates', f'{prefix} ({label(left)} -> {label(right)}) has no predicates. Define the join condition.')
    elif join_type != 'cross':
      for input_id in used:
        if input_id not in column_cache:
          column_cache[input_id] = active_join_column_names(active[input_id].upstream_target_dataset)
      visible = {aliases[i]: column_cache[i] for i in used}
      for predicate in predicates:
        errors = join_predicate_errors(predicate, left_alias=aliases[left], right_alias=aliases[right],
                                       columns_by_alias=visible)
        for field, message in errors.items():
          if field == "operator":
            issue('invalid_predicate_operator', f'{prefix}, predicate #{predicate.ordinal_position}: {message}')
          else:
            issue('invalid_predicate_reference',
                  f'{prefix}, predicate #{predicate.ordinal_position} ({field}): {message}')

  missing = sorted(set(active) - used)
  if missing:
    names = ', '.join(label(i) for i in missing)
    issue('uncovered_inputs', f'Not all active upstream inputs are covered by joins. Connect: {names}.')
  return JoinStructureAssessment(tuple(issues), frozenset(used), base if base in active else None)


def null_extended_upstream_dataset_ids(dataset):
  """Return upstream datasets that may be null-extended by the base JOIN chain.

  Later matching conditions do not establish a non-null guarantee. RIGHT and
  FULL joins extend the entire accumulated left relation, not just an endpoint.
  """
  if dataset is None or not dataset.pk or dataset.target_schema.short_name not in {"bizcore", "serving"}:
    return set()
  inputs = dict(dataset.input_links.filter(active=True, upstream_target_dataset__isnull=False)
                .values_list("pk", "upstream_target_dataset_id"))
  if len(inputs) < 2:
    return set()
  joins = list(dataset.joins.order_by("join_order", "pk"))
  if not joins:
    return set()
  visible = {joins[0].left_input_id}
  extended = set()
  for join in joins:
    if join.left_input_id not in visible or join.right_input_id in visible or not {join.left_input_id, join.right_input_id} <= inputs.keys():
      # An incomplete chain is not executable; do not infer from invalid edges.
      break
    if join.join_type in {"right", "full"}:
      extended.update(visible)
    if join.join_type in {"left", "full"}:
      extended.add(join.right_input_id)
    visible.add(join.right_input_id)
  return {inputs[i] for i in extended if i in inputs}


def direct_projection_requires_nullable(dataset, source):
  """A direct source reference inherits source and outer-JOIN nullability."""
  return bool(source.nullable or source.target_dataset_id in null_extended_upstream_dataset_ids(dataset))


def direct_projection_nullability_issue(dataset, source, nullable):
  """Reject only a known contradiction in a direct projection."""
  if (not nullable and source is not None and dataset is not None
      and dataset.target_schema.short_name in {"bizcore", "serving"}
      and direct_projection_requires_nullable(dataset, source)):
    return ("This direct projection may contain NULL (source or outer JOIN). "
            "Enable Nullable or define an explicit expression and take responsibility for its NOT NULL result.")
  return None


def same_name_projection_source(dataset, name):
  """Resolve the renderer's same-name base fallback only for a known input."""
  if not dataset.pk or not name:
    return None
  inputs = list(dataset.input_links.filter(active=True, upstream_target_dataset__isnull=False)
                .select_related("upstream_target_dataset"))
  if not inputs:
    return None
  if len(inputs) == 1:
    base = inputs[0]
  else:
    assessment = assess_join_structure(inputs, list(dataset.joins.prefetch_related("predicates")))
    if assessment.issues:
      return None
    base = next((item for item in inputs if item.pk == assessment.base_input_id), None)
  if base is None:
    return None
  return base.upstream_target_dataset.target_columns.filter(active=True, target_column_name=name).first()


def persisted_projection_nullability_issue(column, nullable):
  """Apply the same direct contract check when toggling an existing column."""
  dataset = column.target_dataset
  if (nullable or dataset.target_schema.short_name not in {"bizcore", "serving"}
      or column.is_system_managed or column.lineage_origin == "query_derived"
      or column.portable_expression is not None or column.surrogate_expression):
    return None
  links = list(column.input_links.filter(active=True).select_related("upstream_target_column"))
  if not links:
    source = same_name_projection_source(dataset, column.target_column_name)
  elif len(links) == 1 and links[0].portable_expression is None:
    source = links[0].upstream_target_column
  else:
    return None
  return direct_projection_nullability_issue(dataset, source, nullable)
