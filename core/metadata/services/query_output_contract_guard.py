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

from contextlib import contextmanager

from django.core.exceptions import ValidationError
from django.db import IntegrityError, transaction

from metadata.generation.policies import query_tree_allowed_for_dataset
from metadata.generation.query_contract import infer_query_node_contract
from metadata.models import QueryAggregateMeasure, QueryAggregateGroupKey, QueryAggregateNode, QueryWindowColumn, QueryNode, TargetColumn, TargetColumnInput, TargetDataset, TargetDatasetInput
from metadata.rendering.expr import ColumnRef
from metadata.rendering.logical_plan import LogicalSelect, SourceTable
from metadata.rendering.builder import build_logical_select_for_target, _get_plan_output_column_names
from metadata.services.calendar_authoring import calendar_managed_layer
from metadata.services.query_contract_column_sync import QueryContractColumnSyncService
from metadata.services.query_contract_sync_trigger import synchronous_query_contract_sync
from metadata.services.semantic_nullability import NULLABLE_SEMANTIC_REFERENCES, semantic_key_usages
from metadata.services.query_graph_mutation import QueryGraphMutationError


def preserving_query_mutation_block_reason(td) -> str:
  """Authoring eligibility for operations that preserve the output interface."""
  if not query_tree_allowed_for_dataset(td):
    return "Custom query logic is only allowed in bizcore/serving."
  if td.is_system_managed or calendar_managed_layer(td):
    return "This dataset's query logic is managed by elevata and cannot be edited here."
  if not td.active:
    return "Custom query logic cannot be edited on an inactive dataset."
  return ""


def _metadata_contract(td):
  """Include stable identities, inactive definitions and column input mappings.

  Audit attribution is intentionally excluded; synchronization may fill it in.
  An interface-preserving operation must not alter the column contract itself.
  """
  columns = list(TargetColumn.objects.filter(target_dataset=td).order_by("pk").values(
    "pk", "target_column_name", "ordinal_position", "datatype", "nullable",
    "max_length", "decimal_precision", "decimal_scale", "system_role",
    "active", "is_system_managed", "lineage_key", "lineage_origin",
    "former_names", "surrogate_expression", "portable_expression",
  ))
  inputs = list(TargetColumnInput.objects.filter(target_column__target_dataset=td)
    .order_by("pk").values("pk", "target_column_id", "source_column_id",
      "upstream_target_column_id", "ordinal_position", "active", "portable_expression"))
  return columns, inputs


def _output_contract(td):
  head = td.query_head or td.query_root
  if head is not None:
    inferred = infer_query_node_contract(head)
    errors = [str(issue) for issue in inferred.issues if str(issue).startswith("ERROR:")]
    if errors:
      raise QueryGraphMutationError("Invalid query contract: " + "; ".join(errors))
  plan = build_logical_select_for_target(td)
  names = tuple(_get_plan_output_column_names(plan))
  if not names or len({name.lower() for name in names}) != len(names):
    raise QueryGraphMutationError("Query output must have non-empty, unique column names.")
  return names


@contextmanager
def preserve_query_output_contract(dataset, actor=None):
  """Allow a schema-preserving authoring operation with existing consumers.

  For datasets with downstream inputs, compare the actual logical projection
  and persisted column interface before and after the existing reconciliation.
  Reconciliation and graph changes commit together or both roll back.
  Other datasets retain the usual deferred reconciliation path.
  """
  try:
    with transaction.atomic():
      td = TargetDataset.objects.select_for_update().get(pk=dataset.pk)
      reason = preserving_query_mutation_block_reason(td)
      if reason:
        raise QueryGraphMutationError(reason)
      has_consumers = TargetDatasetInput.objects.filter(
        upstream_target_dataset=td, active=True,
      ).exists()
      if not has_consumers:
        yield td
        return

      before_output = _output_contract(td)
      before_metadata = _metadata_contract(td)
      with synchronous_query_contract_sync(td):
        yield td
        td.refresh_from_db()
        # Check the actual projection before allowing column reconciliation.
        if _output_contract(td) != before_output:
          raise QueryGraphMutationError(
            "This query change would alter the output columns used by downstream datasets."
          )
        QueryContractColumnSyncService(actor=actor).sync_for_dataset(td)
        td.refresh_from_db()
        if (_metadata_contract(td) != before_metadata or
            _output_contract(td) != before_output):
          raise QueryGraphMutationError(
            "This query change would alter the existing column contract used by downstream datasets."
          )
  except QueryGraphMutationError:
    raise
  except (ValidationError, IntegrityError, ValueError, TypeError) as exc:
    raise QueryGraphMutationError(f"Query change could not preserve the output contract: {exc}") from exc


def _protected_output_ids(td, columns):
  """Resolve proven direct consumers; keep the full interface for opaque consumers.

  A plain SELECT of column references has an exhaustively inspectable input
  contract. Joins, custom query graphs and opaque expressions are deliberately
  not treated as proof that an attribute is unused.
  """
  protected = {c.pk: "key or system-managed column" for c in columns
               if c.system_role or c.is_system_managed}
  for c in columns:
    for relation in c._meta.related_objects:
      if not (relation.one_to_many or relation.one_to_one):
        continue
      if relation.related_model is TargetColumnInput and relation.field.name == "target_column":
        continue
      if relation.related_model._base_manager.filter(**{relation.field.name: c.pk}).exists():
        protected[c.pk] = f"existing {relation.related_model._meta.verbose_name} reference"
        break
  consumers = TargetDatasetInput.objects.filter(upstream_target_dataset=td, active=True).select_related(
    "target_dataset__target_schema")
  for edge in consumers:
    consumer = edge.target_dataset
    label = f"{consumer.target_schema.short_name}.{consumer.target_dataset_name}"
    plan = build_logical_select_for_target(consumer)
    simple = (not consumer.query_root_id and isinstance(plan, LogicalSelect)
              and isinstance(plan.from_, SourceTable)
              and plan.from_.schema == td.target_schema.schema_name
              and plan.from_.name == td.target_dataset_name
              and not plan.joins and not plan.where and not plan.group_by
              and not plan.order_by and not plan.distinct
              and all(isinstance(item.expr, ColumnRef) and
                      item.expr.table_alias == plan.from_.alias for item in plan.select_list))
    names = {item.expr.column_name.casefold() for item in plan.select_list} if simple else set()
    for c in columns:
      if not simple or c.target_column_name.casefold() in names:
        protected[c.pk] = label
  return protected


def _nullable_consumer_block_reason(column, visiting=None):
  """Explain why widening cannot preserve existing direct consumer contracts."""
  visiting = set() if visiting is None else visiting
  td = column.target_dataset
  label = f"{td.target_schema.short_name}.{td.target_dataset_name}.{column.target_column_name}"
  if column.pk in visiting:
    return f"Cyclic column dependency at {label}."
  if column.system_role or column.is_system_managed:
    return f"{label} has a protected identity or system-managed contract."
  visiting = visiting | {column.pk}
  roles = semantic_key_usages(column)
  if roles:
    return f"{label} is a {', '.join(roles)} and must be declared NOT NULL."
  for relation in column._meta.related_objects:
    if not (relation.one_to_many or relation.one_to_one):
      continue
    if relation.related_model is TargetColumnInput:
      continue
    if (td.target_schema.short_name == "serving" and
        (relation.related_model.__name__, relation.field.name) in NULLABLE_SEMANTIC_REFERENCES):
      continue
    if relation.related_model._base_manager.filter(**{relation.field.name: column.pk}).exists():
      return f"{label} has a protected {relation.related_model._meta.verbose_name} reference."
  links = list(TargetColumnInput.objects.filter(upstream_target_column=column).select_related("target_column"))
  seen_links = set()
  for edge in TargetDatasetInput.objects.filter(upstream_target_dataset=td, active=True).select_related("target_dataset__target_schema"):
    consumer = edge.target_dataset
    consumer_label = f"{consumer.target_schema.short_name}.{consumer.target_dataset_name}"
    if (consumer.query_root_id or consumer.query_head_id or
        consumer.input_links.filter(active=True).count() != 1):
      return f"Cannot establish direct projection compatibility for {consumer_label}."
    try:
      plan = build_logical_select_for_target(consumer)
    except (ValidationError, ValueError, TypeError) as exc:
      return f"Cannot resolve the projection of {consumer_label}: {exc}"
    if not (isinstance(plan, LogicalSelect) and isinstance(plan.from_, SourceTable)
            and plan.from_.schema == td.target_schema.schema_name
            and plan.from_.name == td.target_dataset_name
            and not plan.joins and not plan.where and not plan.group_by
            and not plan.order_by and not plan.distinct
            and all(isinstance(item.expr, ColumnRef) and
                    item.expr.table_alias == plan.from_.alias for item in plan.select_list)):
      return f"Cannot establish direct projection compatibility for {consumer_label}."
    projected = {(item.alias or item.expr.column_name).casefold()
                  for item in plan.select_list
                  if item.expr.column_name.casefold() == column.target_column_name.casefold()}
    mapped = set()
    for link in links:
      output = link.target_column
      if output.target_dataset_id != consumer.pk:
        continue
      output_label = f"{consumer_label}.{output.target_column_name}"
      if not output.nullable:
        return f"{output_label} still declares NOT NULL. Establish a compatible downstream contract first."
      if (not link.active or not output.active or link.portable_expression is not None
          or output.portable_expression is not None or output.surrogate_expression
          or output.input_links.filter(active=True).count() != 1):
        return f"Cannot establish direct column mapping compatibility for {output_label}."
      reason = _nullable_consumer_block_reason(output, visiting)
      if reason:
        return reason
      mapped.add(output.target_column_name.casefold())
      seen_links.add(link.pk)
    if mapped != projected:
      return f"The declared mappings do not match the direct projection in {consumer_label}."
  if seen_links != {link.pk for link in links}:
    return f"Not all column dependencies of {label} could be resolved."
  return None


def _nullable_consumers_compatible(column, visiting=None):
  """Prove widening safe through unchanged, nullable direct projections only."""
  return _nullable_consumer_block_reason(column, visiting) is None


def ordinary_nullable_widening_block_reason(column):
  """Reuse the JOIN widening proof for ordinary columns with structural consumers.

  JOIN authoring already performs the proof in its transactional output guard.
  Semantic key validation is also applied when a Serving column is saved.
  """
  td = column.target_dataset
  if (td.target_schema.short_name not in {"bizcore", "serving"} or column.nullable
      or td.joins.exists()):
    return None
  if (column.downstream_column_inputs.exists() or td.downstream_input_links.filter(active=True).exists()):
    return _nullable_consumer_block_reason(column)
  return None


def _check_evolved_contract(before, after, before_output, after_output, protected, *, allow_nullable_widening=False):
  old_columns, old_inputs = before
  new_columns, new_inputs = after
  current = {c["pk"]: c for c in new_columns}
  output_names = set(after_output)
  old_names = set(before_output)
  old_by_id = {c["pk"]: c for c in old_columns}
  interface_fields = ("target_column_name", "datatype", "nullable", "max_length",
                      "decimal_precision", "decimal_scale", "system_role", "active",
                      "lineage_key", "is_system_managed")
  for pk, reason in protected.items():
    old = old_by_id[pk]
    new = current.get(pk)
    changed = [k for k in interface_fields if new is not None and old[k] != new[k]]
    nullable_block = None
    if (allow_nullable_widening and changed == ["nullable"] and
        old["active"] and old["nullable"] is False and new["nullable"] is True and
        old["portable_expression"] is None and not old["surrogate_expression"] and
        all(old[k] == new[k] for k in old if k != "nullable") and
        [i for i in old_inputs if i["target_column_id"] == pk] ==
        [i for i in new_inputs if i["target_column_id"] == pk]):
      nullable_block = _nullable_consumer_block_reason(TargetColumn.objects.get(pk=pk))
      if nullable_block is None:
        changed = []
    if (new is None or changed or
        (old["target_column_name"] in old_names and old["target_column_name"] not in output_names)):
      details = []
      if new is None:
        details.append("column would be removed")
      else:
        labels = {
          "target_column_name": "name", "datatype": "datatype", "nullable": "nullable",
          "max_length": "maximum length", "decimal_precision": "decimal precision",
          "decimal_scale": "decimal scale", "system_role": "system role", "active": "active",
          "lineage_key": "lineage key", "is_system_managed": "system managed",
        }
        def display(value):
          return "not set" if value is None or value == "" else str(value)
        details.extend(
          f"{labels[k]}: {display(old[k])} -> {display(new[k])}"
          for k in interface_fields if old[k] != new[k]
        )
        if old["target_column_name"] in old_names and old["target_column_name"] not in output_names:
          details.append("existing output name would no longer be projected")
      raise QueryGraphMutationError(
        f"Column '{old['target_column_name']}' cannot change its existing output contract: {reason}. "
        f"Proposed changes (existing -> proposed): {'; '.join(details)}."
        + (f" Reason: {nullable_block}" if nullable_block else "")
      )
    # Key expressions and mappings are identity contracts, not just output types.
    if old["system_role"] or old["is_system_managed"]:
      if (old != new or [i for i in old_inputs if i["target_column_id"] == pk] !=
          [i for i in new_inputs if i["target_column_id"] == pk]):
        raise QueryGraphMutationError(f"Column '{old['target_column_name']}' has a protected identity contract.")
  # Retaining an output name must not silently replace its logical column identity.
  old_by_name = {c["target_column_name"]: c["pk"] for c in old_columns}
  for c in new_columns:
    name = c["target_column_name"]
    if name in old_names and name in output_names and name in old_by_name and old_by_name[name] != c["pk"]:
      raise QueryGraphMutationError(f"Column '{name}' cannot be replaced by a different column identity.")
  if any(c["system_role"] and c["pk"] not in old_by_id for c in new_columns):
    raise QueryGraphMutationError("Adding an identity column requires an explicit identity contract change.")


def _union_output_schema(td):
  from metadata.models import QueryUnionOutputColumn
  return list(QueryUnionOutputColumn.objects.filter(union_node__node__target_dataset=td).order_by("pk").values(
    "pk", "union_node_id", "output_name", "ordinal_position", "datatype", "max_length", "decimal_precision", "decimal_scale",
  ))


@contextmanager
def evolve_query_output_contract(dataset, actor=None, *, allow_window=False, allow_aggregate=False, allow_union=False, allow_nullable_widening=False):
  """Reconcile a supported query interface inside its metadata transaction."""
  try:
    with transaction.atomic():
      td = TargetDataset.objects.select_for_update().get(pk=dataset.pk)
      reason = preserving_query_mutation_block_reason(td)
      if reason:
        raise QueryGraphMutationError(reason)
      allowed = ("select", "filter", "window") if allow_window else ("select", "filter")
      if allow_aggregate:
        allowed += ("aggregate",)
      if allow_union:
        allowed += ("union", "window")
      if td.query_root_id and QueryNode.objects.filter(target_dataset=td, active=True).exclude(node_type__in=allowed).exists():
        raise QueryGraphMutationError(
          "Measure changes currently require a SELECT/FILTER/AGGREGATE query." if allow_aggregate else
          "This output change requires a supported SELECT/FILTER/WINDOW query. Edit other operators through their query editor.")
      if allow_window:
        _protect_window_identity(td)
      if allow_aggregate:
        if QueryNode.objects.filter(target_dataset=td, active=True, node_type="aggregate").count() != 1:
          raise QueryGraphMutationError("Measure evolution requires exactly one active Aggregate step.")
        grouping = _aggregate_grouping_contract(td)
        _protect_aggregate_identity(td)
        _validate_query_graph(td)
      before_output = _output_contract(td)
      before = _metadata_contract(td)
      union_schema = _union_output_schema(td) if allow_union else None
      protected = _protected_output_ids(td, list(TargetColumn.objects.filter(target_dataset=td)))
      with synchronous_query_contract_sync(td):
        yield td
        td.refresh_from_db()
        if allow_window:
          _protect_window_identity(td)
          _validate_query_graph(td)
        if allow_aggregate:
          if _aggregate_grouping_contract(td) != grouping:
            raise QueryGraphMutationError("Aggregate grouping defines the published dataset grain and cannot be changed.")
          _protect_aggregate_identity(td)
          _validate_query_graph(td)
        after_output = _output_contract(td)
        _check_evolved_contract(before, _metadata_contract(td), before_output, after_output, protected,
                                allow_nullable_widening=allow_nullable_widening)
        # The explicit UNION output schema owns the published columns. A
        # branch-only edit does not need reconciliation of TargetColumns and
        # must not derive their types from intermediate branch aliases.
        unchanged_union_schema = allow_union and _union_output_schema(td) == union_schema
        if unchanged_union_schema and _metadata_contract(td) != before:
          raise QueryGraphMutationError("Branch configuration cannot change the existing published dataset interface.")
        if td.query_root_id and not unchanged_union_schema:
          QueryContractColumnSyncService(actor=actor).sync_for_dataset(td)
          td.refresh_from_db()
          _check_evolved_contract(before, _metadata_contract(td), before_output, _output_contract(td), protected,
                                  allow_nullable_widening=allow_nullable_widening)
  except QueryGraphMutationError:
    raise
  except (ValidationError, IntegrityError, ValueError, TypeError) as exc:
    raise QueryGraphMutationError(f"Query output change could not preserve the existing contract: {exc}") from exc


def _protect_window_identity(td):
  # A computed key needs its own identity lifecycle contract. Do not permit
  # window expression or ordering changes to redefine such a key implicitly.
  key_names = {name.casefold() for name in TargetColumn.objects.filter(
    target_dataset=td, active=True, system_role__in=("business_key", "surrogate_key"),
  ).values_list("target_column_name", flat=True)}
  if any(name.casefold() in key_names for name in QueryWindowColumn.objects.filter(
      window_node__node__target_dataset=td, window_node__node__active=True,
    ).values_list("output_name", flat=True)):
    raise QueryGraphMutationError("A window output participates in the dataset identity contract.")


def _validate_query_graph(td):
  from metadata.generation.validators import validate_query_tree_integrity
  errors = [message.removeprefix("ERROR: ") for level, message in validate_query_tree_integrity(
    td, query_node=td.query_head or td.query_root,
  ) if level == "error"]
  if errors:
    raise QueryGraphMutationError("Invalid query contract: " + "; ".join(errors))


@contextmanager
def evolve_window_output_contract(dataset, actor=None):
  """Keep the usual authoring path for datasets without active consumers."""
  with transaction.atomic():
    td = TargetDataset.objects.select_for_update().get(pk=dataset.pk)
    reason = preserving_query_mutation_block_reason(td)
    if reason:
      raise QueryGraphMutationError(reason)
    if TargetDatasetInput.objects.filter(upstream_target_dataset=td, active=True).exists():
      from metadata.generation.window_fn_registry import window_authoring_projection
      head = td.query_head or td.query_root
      if head and head.node_type == "union":
        with evolve_union_branch_contract(td, head.union.pk, actor=actor, allow_branch_steps=True) as guarded:
          yield guarded
      else:
        with window_authoring_projection(), evolve_query_output_contract(td, actor=actor, allow_window=True) as guarded:
          yield guarded
    else:
      yield td


def _aggregate_grouping_contract(td):
  nodes = QueryAggregateNode.objects.filter(node__target_dataset=td).order_by("pk")
  groups = QueryAggregateGroupKey.objects.filter(aggregate_node__node__target_dataset=td).order_by("pk")
  return (list(nodes.values("pk", "node_id", "input_node_id", "mode")),
          list(groups.values("pk", "aggregate_node_id", "input_column_name", "output_name", "ordinal_position")))


def _protect_aggregate_identity(td):
  """Measures contributing to a published identity are not editable here."""
  keys = {name.casefold() for name in TargetColumn.objects.filter(
    target_dataset=td, active=True, system_role__in=("business_key", "surrogate_key"),
  ).values_list("target_column_name", flat=True)}
  if any(name.casefold() in keys for name in QueryAggregateMeasure.objects.filter(
    aggregate_node__node__target_dataset=td, aggregate_node__node__active=True,
  ).values_list("output_name", flat=True)):
    raise QueryGraphMutationError("An aggregate measure participates in the dataset identity contract.")


@contextmanager
def evolve_aggregate_measure_contract(dataset, actor=None):
  """Allow measure-only evolution without changing the published grouping."""
  with evolve_query_output_contract(dataset, actor=actor, allow_aggregate=True) as td:
    yield td


@contextmanager
def preserve_query_step_contract(dataset, actor=None):
  """Preserve the published interface during FILTER authoring, including UNION branches."""
  with transaction.atomic():
    td = TargetDataset.objects.select_for_update().get(pk=dataset.pk)
    head = td.query_head or td.query_root
    if head and head.node_type == "union" and TargetDatasetInput.objects.filter(
      upstream_target_dataset=td, active=True,
    ).exists():
      with evolve_union_branch_contract(td, head.union.pk, actor=actor, allow_branch_steps=True) as guarded:
        yield guarded
    else:
      with preserve_query_output_contract(td, actor=actor) as guarded:
        yield guarded


@contextmanager
def evolve_union_branch_contract(dataset, union_id, actor=None, *, allow_branch_steps=False, allow_branch_removal=False):
  """Allow incremental reconciliation without weakening a published interface.

  Only absent non-key mappings on new or already incomplete branches may
  remain open. Every stored mapping must still resolve, and a complete branch
  cannot become incomplete. SQL execution uses the strict, unscoped contract.
  """
  from metadata.models import QueryUnionNode
  from metadata.generation.query_contract import union_authoring_projection
  from metadata.generation.window_fn_registry import window_authoring_projection
  from metadata.services.query_graph_mutation import (
    _reachable_node_ids, _validate_dataset_graph, _external_query_input_references,
  )
  from metadata.services.union_reconciliation import (
    apply_safe_union_branch_automap, assess_union_branch_reconciliation,
  )
  from metadata.services.bizcore_merge_contract import _trace_passthrough
  from metadata.rendering.builder import _build_plan_for_query_node

  with transaction.atomic(), union_authoring_projection(union_id), window_authoring_projection():
    with evolve_query_output_contract(dataset, actor=actor, allow_union=True) as td:
      union = QueryUnionNode.objects.get(pk=union_id, node__target_dataset=td)
      if td.query_head_id != union.node_id:
        raise QueryGraphMutationError("Published UNION evolution requires the UNION to be the query head.")
      if QueryUnionNode.objects.filter(node__target_dataset=td, node__active=True).count() != 1:
        raise QueryGraphMutationError("Published UNION evolution requires exactly one active UNION step.")
      if _external_query_input_references(td, union.node):
        raise QueryGraphMutationError("This UNION is used directly by another query graph.")
      _validate_dataset_graph(td)
      # A branch removal may repair an invalid branch-local graph. Validate
      # the surviving graph strictly before commit, including every SELECT.
      if not allow_branch_removal:
        _validate_query_graph(td)
      if allow_branch_steps:
        _protect_window_identity(td)
      keys = {name.casefold() for name in TargetColumn.objects.filter(target_dataset=td, active=True,
        system_role__in=("business_key", "surrogate_key"), is_system_managed=False,
      ).values_list("target_column_name", flat=True)}
      outputs = dict(union.output_columns.values_list("pk", "output_name"))
      key_ids = {pk for pk, name in outputs.items() if name.casefold() in keys}
      branches = {b.pk: b.input_node_id for b in union.branches.all()}
      mappings = {b.pk: dict(b.mappings.values_list("output_column_id", "input_column_name"))
                  for b in union.branches.all()}
      missing_before = {pk: set(outputs) - set(mapping) for pk, mapping in mappings.items()}
      was_incomplete = any(missing_before.values())
      before_schema = _union_output_schema(td)

      def origins(branch, mapping):
        names = {mapping[k] for k in key_ids if k in mapping}
        if not names:
          return {}
        plan = _build_plan_for_query_node(branch.input_node, required_input_columns=names)
        result = {}
        for k in key_ids:
          trace = _trace_passthrough(plan, mapping.get(k, ""))
          if trace is not None:
            source, name = trace
            result[k] = (source.schema, source.name, name)
        return result

      old_origins = {b.pk: origins(b, mappings[b.pk]) for b in union.branches.all()}
      yield td
      td.refresh_from_db()
      union.refresh_from_db()
      if td.query_head_id != union.node_id:
        raise QueryGraphMutationError("Edit steps inside the UNION branches to preserve the published UNION output.")
      if allow_branch_steps:
        _protect_window_identity(td)
      current_outputs = dict(union.output_columns.values_list("pk", "output_name"))
      if any(current_outputs.get(k) != outputs[k] for k in key_ids):
        raise QueryGraphMutationError("UNION output columns participating in the dataset identity cannot be replaced or renamed.")
      current = list(union.branches.select_related("input_node").all())
      if not current:
        raise QueryGraphMutationError("A UNION must retain at least one branch.")
      if allow_branch_removal and not {b.pk for b in current} <= set(branches):
        raise QueryGraphMutationError("Branch removal cannot introduce new UNION branches.")
      if allow_branch_steps and {b.pk for b in current} != set(branches):
        raise QueryGraphMutationError("Branch-local steps cannot replace the UNION branch definitions.")
      if (was_incomplete or allow_branch_steps) and _union_output_schema(td) != before_schema:
        raise QueryGraphMutationError("Complete UNION reconciliation before changing the published output schema.")
      complete_count = 0
      incomplete_count = 0
      for branch in current:
        if union.node_id in _reachable_node_ids(branch.input_node):
          raise QueryGraphMutationError("This branch would create a query graph cycle.")
        existing = branch.pk in branches
        if existing and branch.input_node_id != branches[branch.pk] and not allow_branch_steps:
          raise QueryGraphMutationError("Changing an existing published branch input is not supported. Add a compatible branch instead.")
        mapped = dict(branch.mappings.values_list("output_column_id", "input_column_name"))
        if existing and (set(mappings[branch.pk]) & set(current_outputs)) - set(mapped):
          raise QueryGraphMutationError("Existing UNION mappings cannot be removed from the published output. Edit the mapping or remove an unused output column instead.")
        # Safe matches on new branches, new outputs, or a branch being extended
        # are generated in this same transaction, never by a separate sync.
        if not existing or set(current_outputs) - set(outputs) or (allow_branch_steps and missing_before.get(branch.pk)):
          report = apply_safe_union_branch_automap(branch, actor=actor, require_known_types=True)
        else:
          report = assess_union_branch_reconciliation(branch)
        mapped = dict(branch.mappings.values_list("output_column_id", "input_column_name"))
        incomplete = [item for item in report.assessments if item.status != "valid"]
        allowed_missing = (set(current_outputs) - set(key_ids)) if not existing else missing_before[branch.pk]
        hard_errors = [item for item in incomplete if item.output_column_id in mapped
          or item.output_column_id in key_ids or item.output_column_id not in allowed_missing]
        if hard_errors:
          details = "; ".join(f"{item.output_name}: {item.message or 'mapping required'}" for item in hard_errors)
          raise QueryGraphMutationError(f"Branch {branch.ordinal_position} cannot preserve its required mappings: {details.rstrip('.')}.")
        if incomplete:
          incomplete_count += 1
        else:
          complete_count += 1
        if existing:
          if any(mapped.get(k) != mappings[branch.pk].get(k) for k in key_ids):
            raise QueryGraphMutationError("Existing UNION key mappings cannot be changed while downstream datasets depend on this dataset.")
          if allow_branch_steps:
            new_origins = origins(branch, mapped)
            if any(k not in new_origins or old_origins[branch.pk].get(k) != new_origins[k] for k in key_ids):
              raise QueryGraphMutationError("Branch-local query changes must preserve the proven source lineage of existing UNION keys.")
        else:
          new_origins = origins(branch, mapped)
          if any(k not in new_origins or any(old.get(k) != new_origins[k] for old in old_origins.values()) for k in key_ids):
            raise QueryGraphMutationError("The new branch must preserve the proven source lineage of existing UNION keys.")
        # New or changed mappings require a known, matching logical type.
        for item in report.assessments:
          if item.status != "valid":
            continue
          if not existing or mappings[branch.pk].get(item.output_column_id) != mapped.get(item.output_column_id):
            if not item.expected_datatype or item.expected_datatype != item.actual_datatype:
              raise QueryGraphMutationError(f"Branch {branch.ordinal_position}: cannot establish a compatible datatype for '{item.output_name}'.")
      if not complete_count:
        raise QueryGraphMutationError("Retain at least one fully reconciled UNION branch while configuring additional branches.")
      if incomplete_count and _union_output_schema(td) != before_schema:
        raise QueryGraphMutationError("Complete UNION reconciliation before changing the published output schema.")
      _validate_dataset_graph(td, required_node_id=union.node_id)
      _validate_query_graph(td)
