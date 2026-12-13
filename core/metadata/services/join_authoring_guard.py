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
from dataclasses import dataclass

from django.core.exceptions import ValidationError
from django.db import IntegrityError, transaction

from metadata.generation.join_contract import (
  active_join_column_names, assess_join_structure, join_input_aliases,
  direct_projection_requires_nullable,
)
from metadata.models import TargetDataset, TargetColumnInput, target_dataset_dependency_path
from metadata.generation.query_contract import _select_authored_column_names
from metadata.rendering.expr import ColumnRef
from metadata.rendering.portable_expression import predicate_contract_to_ast
from metadata.rendering.builder import (
  _active_input_links, _configured_column_expression, _target_columns_for_base_projection,
  _build_fk_surrogate_expr_map,
)
from metadata.services.grain_analysis import join_grain_change_reason
from metadata.services.query_graph_mutation import QueryGraphMutationError
from metadata.services.query_output_contract_guard import (
  _metadata_contract, _output_contract, preserving_query_mutation_block_reason,
  evolve_query_output_contract,
)
from metadata.services.query_contract_column_sync import QueryContractColumnSyncService
from metadata.services.query_contract_sync_trigger import synchronous_query_contract_sync


_PENDING_CODES = {"missing_joins", "missing_predicates", "uncovered_inputs"}


def has_shared_join_query_nodes(dataset):
  """A foreign graph may consume the dataset definition without a dataset link."""
  from django.db.models import Q
  from metadata.models import (TargetDataset, QueryFilterNode, QueryAggregateNode,
                               QueryWindowNode, QueryUnionBranch)
  nodes = dataset.query_nodes.all()
  if not nodes.exists():
    return False
  if TargetDataset.objects.exclude(pk=dataset.pk).filter(
      Q(query_root__in=nodes) | Q(query_head__in=nodes)).exists():
    return True
  for model in (QueryFilterNode, QueryAggregateNode, QueryWindowNode):
    if model.objects.filter(input_node__in=nodes).exclude(node__target_dataset=dataset).exists():
      return True
  return QueryUnionBranch.objects.filter(input_node__in=nodes).exclude(
    union_node__node__target_dataset=dataset).exists()


def has_join_consumers(dataset):
  """Include dataset, semantic and shared-query consumers of a definition."""
  from metadata.models import TargetColumnInput
  return (dataset.downstream_input_links.filter(active=True).exists()
          or dataset.fact_semantic_models.filter(active=True).exists()
          or dataset.semantic_dimensions.filter(active=True).exists()
          or TargetColumnInput.objects.filter(
            active=True, upstream_target_column__target_dataset=dataset,
          ).exclude(target_column__target_dataset=dataset).exists()
          or has_shared_join_query_nodes(dataset))

def _edge_signature(join):
  return (join.left_input_id, join.right_input_id, join.join_order,
          join.join_type, join.relationship_type,
          tuple((p.pk, p.ordinal_position, p.left_expr, p.operator, p.right_expr, p.right_expr_2)
                for p in sorted(join.predicates.all(), key=lambda p: (p.ordinal_position, p.pk))))


@dataclass
class _Definition:
  inputs: list
  joins: list

  @classmethod
  def capture(cls, td):
    return cls(list(td.input_links.filter(active=True).select_related("upstream_target_dataset")),
               list(td.joins.prefetch_related("predicates").order_by("join_order", "pk")))

  @property
  def signature(self):
    return (tuple(sorted((i.pk, i.upstream_target_dataset_id, i.source_dataset_id) for i in self.inputs)),
            tuple((j.pk, _edge_signature(j)) for j in self.joins))

  @property
  def base_id(self):
    # While the first edge is being authored, the original single input is the
    # oldest active input. Each guarded addition preserves its ID and aliases.
    if self.joins:
      return self.joins[0].left_input_id
    return min((i.pk for i in self.inputs), default=None)

  @property
  def connected(self):
    return assess_join_structure(self.inputs, self.joins).connected_input_ids | {self.base_id}

  def by_id(self):
    return {i.pk: i for i in self.inputs}

  def by_edge(self):
    return {j.pk: j for j in self.joins}

  def visible_before(self, join):
    visible = {self.base_id}
    for item in self.joins:
      if item.pk == join.pk:
        break
      visible.add(item.right_input_id)
    return visible


def _supported_definition(td, *, allow_aggregate=False):
  reason = preserving_query_mutation_block_reason(td)
  if reason:
    raise QueryGraphMutationError(reason)
  if has_shared_join_query_nodes(td):
    raise QueryGraphMutationError(
      "Compatible JOIN changes are not supported while this dataset definition is used by another query graph."
    )
  head = td.query_head or td.query_root
  if head is None:
    return []
  chain = []
  visited = set()
  aggregate_seen = False
  node = head
  while node is not None:
    if node.pk in visited or node.target_dataset_id != td.pk or not node.active:
      raise QueryGraphMutationError(
        "Compatible JOIN changes require a local active, acyclic query chain."
      )
    visited.add(node.pk)
    chain.append(node)
    if node.node_type == "select":
      if node.pk != td.query_root_id:
        raise QueryGraphMutationError("The query chain must end at this dataset's Base SELECT.")
      select = getattr(node, "select", None)
      if select is None:
        raise QueryGraphMutationError("The Base SELECT has no SELECT definition.")
      if not select.use_dataset_definition:
        raise QueryGraphMutationError(
          "Compatible JOIN changes require a Base SELECT that uses the dataset definition directly. "
          "This dataset uses an explicit Base SELECT projection."
        )
      if aggregate_seen and any(n.node_type == "window" for n in chain):
        raise QueryGraphMutationError("Compatible aggregate predicate edits require a local SELECT/FILTER/AGGREGATE chain without WINDOW operators.")
      return list(reversed(chain))
    if node.node_type == "aggregate" and allow_aggregate and not aggregate_seen:
      aggregate_seen = True
    elif node.node_type not in {"filter", "window"}:
      raise QueryGraphMutationError(
        f"Compatible JOIN changes support local SELECT/FILTER/WINDOW chains. "
        f"This query chain contains an unsupported '{node.node_type}' operator."
      )
    detail = getattr(node, node.node_type, None)
    if detail is None:
      raise QueryGraphMutationError(f"Query operator '{node.node_type}' has no definition.")
    node = detail.input_node
  raise QueryGraphMutationError("The query chain has no dataset-defined Base SELECT.")


def _query_input_origins(td, definition, chain, *, track_authored=False):
  """Resolve hidden FILTER/WINDOW inputs without compiling an incomplete JOIN.

  Visible authored columns keep their explicit origins through the common
  projection guard. Window outputs shadow upstream names only after their
  defining operator. For raw pushdown names accept a base match or a unique
  connected match; never guess between multiple non-base inputs.
  """
  if len(chain) < 2:
    return {}
  visible = {name.lower() for name in _select_authored_column_names(td)}
  connected = definition.connected
  available = {i.pk: {n.lower() for n in active_join_column_names(i.upstream_target_dataset)}
               for i in definition.inputs if i.pk in connected and i.upstream_target_dataset_id}
  origins = {}
  authored = {}
  if track_authored:
    authored = {c.target_column_name.lower(): (c.pk, c.active, c.datatype, c.nullable,
                                               c.max_length, c.decimal_precision, c.decimal_scale)
                for c in td.target_columns.exclude(lineage_origin="query_derived")
                if c.target_column_name.lower() in visible}

  def require(name):
    key = (name or "").strip().lower()
    if not key:
      return
    if key in visible:
      if track_authored and key in authored:
        origins[key] = authored[key]
      return
    candidates = [pk for pk, names in available.items() if key in names]
    if definition.base_id in candidates:
      origin = definition.base_id
    elif len(candidates) == 1:
      origin = candidates[0]
    else:
      raise QueryGraphMutationError(
        f"Query input '{name}' must retain an unambiguous connected upstream origin."
      )
    origins[key] = origin

  def resolve(name):
    require(name)
    return ColumnRef(table_alias=None, column_name=name)

  for node in chain[1:]:
    if node.node_type == "filter":
      predicate_contract_to_ast(node.filter.predicate, column_resolver=resolve)
    elif node.node_type == "aggregate":
      aggregate = node.aggregate
      groups = list(aggregate.group_keys.all())
      measures = list(aggregate.measures.all())
      for group in groups:
        require(group.input_column_name)
      for measure in measures:
        require(measure.input_column_name)
        if measure.order_by_id:
          for item in measure.order_by.items.all():
            require(item.input_column_name)
      visible = {(g.output_name or g.input_column_name).strip().lower() for g in groups}
      visible.update(m.output_name.strip().lower() for m in measures)
      # An aggregate is a projection boundary; raw inputs cannot pass it.
      available.clear()
      authored.clear()
    else:
      columns = list(node.window.columns.filter(active=True))
      for column in columns:
        for arg in column.args.filter(arg_type="column"):
          require(arg.column_name)
        for expression in (column.partition_by, column.order_by):
          if expression is not None:
            for item in expression.items.all():
              require(item.input_column_name)
      visible.update(c.output_name.strip().lower() for c in columns)
      for c in columns:
        authored.pop(c.output_name.strip().lower(), None)
  return origins


def _assert_projection_origins(td, definition):
  """No fallback to an unrelated input, including during a pending JOIN edit."""
  connected_ids = definition.connected
  connected = {i: link.upstream_target_dataset for i, link in definition.by_id().items()
               if i in connected_ids and link.upstream_target_dataset_id is not None}
  base = connected.get(definition.base_id)
  if base is None:
    raise QueryGraphMutationError("The existing base input cannot be removed or replaced.")
  available = {d.pk: active_join_column_names(d) for d in connected.values()}
  aliases_by_id = join_input_aliases(definition.inputs)
  aliases = {i.upstream_target_dataset_id: aliases_by_id[i.pk] for i in definition.inputs}
  fk_expressions = _build_fk_surrogate_expr_map(td)
  for column in _target_columns_for_base_projection(
      td, required_input_columns=set(_select_authored_column_names(td)) if td.query_root_id else None):
    if column.surrogate_expression or column.target_column_name in fk_expressions:
      raise QueryGraphMutationError(f"Column '{column.target_column_name}' has an expression whose JOIN origin cannot be established.")
    links = _active_input_links(column)
    for link in links:
      upstream = link.upstream_target_column
      if upstream is None or not upstream.active or upstream.target_column_name not in available.get(upstream.target_dataset_id, ()):
        raise QueryGraphMutationError(f"Column '{column.target_column_name}' would lose its existing input origin.")
    expr = _configured_column_expression(column, selected_input=links[0] if links else None,
      available_links=links, alias_resolver=lambda link: aliases.get(link.upstream_target_column.target_dataset_id)
      if link.upstream_target_column_id else None)
    if expr is None and not links and column.target_column_name not in available[base.pk]:
      raise QueryGraphMutationError(f"Column '{column.target_column_name}' cannot be resolved on the existing base input.")


def _edge_complete(join):
  return join.join_type == "cross" or bool(join.predicates.all())


def _assert_compatible_definition(td, before, after, query_origins, *, aggregate_group_names=()):
  old_inputs, new_inputs = before.by_id(), after.by_id()
  if any(i.upstream_target_dataset_id is None for i in after.inputs):
    raise QueryGraphMutationError("Compatible JOINs require upstream target datasets.")
  if len({i.upstream_target_dataset_id for i in after.inputs}) != len(after.inputs):
    raise QueryGraphMutationError("Compatible JOINs require distinct active upstream datasets.")
  if before.base_id is None or before.base_id != after.base_id:
    raise QueryGraphMutationError("A compatible JOIN must preserve the existing base input.")
  if before.base_id not in new_inputs:
    raise QueryGraphMutationError("The existing base input cannot be removed or deactivated.")
  for i in set(old_inputs) & set(new_inputs):
    if old_inputs[i].upstream_target_dataset_id != new_inputs[i].upstream_target_dataset_id:
      raise QueryGraphMutationError("An existing JOIN input cannot be repointed to a different dataset.")
  for i in set(new_inputs) - set(old_inputs):
    if not new_inputs[i].upstream_target_dataset.active:
      raise QueryGraphMutationError("A compatible JOIN requires an active upstream dataset.")
    if target_dataset_dependency_path(new_inputs[i].upstream_target_dataset_id, td.pk):
      raise QueryGraphMutationError("This upstream dependency would create a dataset cycle.")
  old_aliases, new_aliases = join_input_aliases(before.inputs), join_input_aliases(after.inputs)
  if any(old_aliases[i] != new_aliases[i] for i in set(old_aliases) & set(new_aliases)):
    raise QueryGraphMutationError("This input change would reinterpret existing JOIN aliases. Remove unused inputs in reverse order.")
  structure = assess_join_structure(after.inputs, after.joins)
  hard = [issue.message for issue in structure.issues if issue.code not in _PENDING_CODES]
  if hard:
    raise QueryGraphMutationError(" ".join(hard))
  old_edges, new_edges = before.by_edge(), after.by_edge()
  for pk, old in old_edges.items():
    if not _edge_complete(old):
      continue
    new = new_edges.get(pk)
    if new is None:
      # Only a terminal enrichment can be detached without reinterpreting
      # later predicates (including free SQL expressions).
      if (old.pk != before.joins[-1].pk or old.join_type != "left"
          or join_grain_change_reason(old) is not None):
        raise QueryGraphMutationError(
          f"Join #{old.join_order} cannot be removed: only a terminal LEFT JOIN "
          "with declared n:1 or 1:1 cardinality can be detached from a consumed dataset.")
      if any(j.pk not in old_edges or j.left_input_id == old.right_input_id
             or j.right_input_id == old.right_input_id for j in after.joins):
        raise QueryGraphMutationError(f"Join #{old.join_order} still supplies another JOIN input.")
      # The common projection-origin check below validates all active lineage
      # links against connected inputs and resolves portable expressions using
      # those links. An expression alone is not a dependency on this JOIN.
      continue
    if _edge_signature(old)[:3] != _edge_signature(new)[:3]:
      raise QueryGraphMutationError(f"Join #{old.join_order} is part of the existing consumed JOIN chain. Its endpoints and order cannot change here.")
    if _edge_signature(old) != _edge_signature(new):
      old_sig, new_sig = _edge_signature(old), _edge_signature(new)
      if join_grain_change_reason(old) is not None:
        raise QueryGraphMutationError(f"Join #{old.join_order} has an established grain-changing relationship and cannot be modified compatibly.")
      if not _edge_complete(new):
        raise QueryGraphMutationError(f"Join #{old.join_order} must retain at least one predicate.")
      # A cardinality declaration can change between the two grain-preserving
      # forms without changing the matching semantics. Other edits are limited
      # to terminal joins so later matching conditions cannot be reinterpreted.
      if old_sig[3] != new_sig[3] or old_sig[5] != new_sig[5]:
        if old.pk != before.joins[-1].pk or new.pk != after.joins[-1].pk:
          raise QueryGraphMutationError(f"Join #{old.join_order} has subsequent JOINs; matching changes are not supported here.")
        right_dataset_id = old_inputs[old.right_input_id].upstream_target_dataset_id
        columns, _ = _metadata_contract(td)
        right_column_ids = set(TargetColumnInput.objects.filter(
          target_column__target_dataset=td, active=True,
          upstream_target_column__target_dataset_id=right_dataset_id,
        ).values_list("target_column_id", flat=True))
        for column in columns:
          if not column["active"]:
            continue
          # An unchanged aggregate grouping defines group identity, not the
          # membership of the input rows. A predicate edit may change membership
          # just as a FILTER edit can. Adopted SKs and measure identities remain
          # protected; the normal nullability check still applies to right inputs.
          grouped_bk = (column["system_role"] == "business_key" and
                        column["target_column_name"].casefold() in aggregate_group_names)
          if column["system_role"] and not grouped_bk and (column["pk"] in right_column_ids or
              column["lineage_origin"] == "query_derived"):
            raise QueryGraphMutationError(
              f"Join #{old.join_order} cannot change matching semantics for identity column '{column['target_column_name']}'.")
          if (new.join_type == "left" and column["pk"] in right_column_ids
              and not column["nullable"]):
            raise QueryGraphMutationError(
              f"Join #{old.join_order} may introduce NULLs for non-nullable column '{column['target_column_name']}'.")
        # A hidden right input is already potentially NULL under a LEFT JOIN.
        # Predicate edits change row membership, not that structural property.
        # A transition to LEFT introduces a new null-extension possibility.
        if old.join_type != "left" and new.join_type == "left" and any(
            input_id == old.right_input_id for input_id in query_origins.values()):
          raise QueryGraphMutationError(
            f"Join #{old.join_order} supplies a hidden query input; switching to LEFT cannot establish its nullability contract.")
  for join in after.joins:
    old = old_edges.get(join.pk)
    if old is not None and _edge_signature(old) == _edge_signature(join):
      continue
    reason = join_grain_change_reason(join)
    if reason:
      raise QueryGraphMutationError(reason.message)
  _assert_projection_origins(td, after)


def _aggregate_chain_contract(chain):
  """Capture the unchanged grouping, measures and surrounding filters."""
  contract = []
  for node in chain:
    if node.node_type == "filter":
      detail = node.filter
      contract.append((node.pk, "filter", detail.input_node_id, detail.predicate))
    elif node.node_type == "aggregate":
      detail = node.aggregate
      contract.append((node.pk, "aggregate", detail.input_node_id, detail.mode,
        list(detail.group_keys.order_by("pk").values("pk", "input_column_name", "output_name", "ordinal_position")),
        list(detail.measures.order_by("pk").values("pk", "input_column_name", "output_name", "function",
          "ordinal_position", "distinct", "delimiter", "order_by_id"))))
    else:
      contract.append((node.pk, node.node_type))
  return contract


def _predicate_only_change(before, after):
  old_inputs, old_edges = before.signature
  new_inputs, new_edges = after.signature
  return (old_inputs == new_inputs and
          tuple((pk, sig[:5]) for pk, sig in old_edges) ==
          tuple((pk, sig[:5]) for pk, sig in new_edges))


def _dataset_shape(td):
  return (td.target_schema_id, td.target_dataset_name, td.active, td.manual_model,
          td.distinct_select, td.query_root_id, td.query_head_id, td.combination_mode,
          td.biz_entity_role, td.materialization_type)


def _published_names(metadata):
  return tuple(c["target_column_name"] for c in sorted(metadata[0], key=lambda c: (c["ordinal_position"], c["pk"])) if c["active"])


@contextmanager
def preserve_join_definition_contract(dataset, actor=None):
  """Guard the full authoring transaction, including M2M and cascading deletes.

  A pending JOIN is a persisted but non-executable dataset definition. Never
  synchronize columns from that definition until its structural requirements are
  satisfied. No partial SQL plan or independent persisted draft is needed.
  """
  try:
    with transaction.atomic():
      td = TargetDataset.objects.select_for_update().get(pk=dataset.pk)
      if td.target_schema.short_name not in {"bizcore", "serving"} or not has_join_consumers(td):
        yield td
        return
      before = _Definition.capture(td)
      before_metadata = _metadata_contract(td)
      before_shape = _dataset_shape(td)
      before_pending = bool(assess_join_structure(before.inputs, before.joins).issues)
      expected = _published_names(before_metadata)
      # Validate the starting definition, but do not block unrelated edits to
      # datasets whose query shape is outside compatible JOIN authoring.
      before_error = None
      aggregate_scope = False
      try:
        try:
          chain = _supported_definition(td)
        except QueryGraphMutationError as original:
          try:
            chain = _supported_definition(td, allow_aggregate=True)
          except QueryGraphMutationError:
            raise original
          aggregate_scope = any(n.node_type == "aggregate" for n in chain)
        before_aggregate_chain = _aggregate_chain_contract(chain) if aggregate_scope else None
        before_query_origins = _query_input_origins(td, before, chain)
        _assert_projection_origins(td, before)
        if not before_pending and _output_contract(td) != expected:
          raise QueryGraphMutationError("The current projection does not match the persisted output interface.")
      except (ValidationError, ValueError, TypeError) as exc:
        before_error = str(exc)
      with synchronous_query_contract_sync(td):
        yield td
        td.refresh_from_db()
        after = _Definition.capture(td)
        if before.signature == after.signature:
          if before_pending and (before_metadata != _metadata_contract(td) or before_shape != _dataset_shape(td)):
            raise QueryGraphMutationError("Complete the pending JOIN configuration before changing its existing dataset or column contract.")
          return
        if before_error:
          raise QueryGraphMutationError(before_error)
        if aggregate_scope and (before_pending or not _predicate_only_change(before, after)):
          raise QueryGraphMutationError(
            "Compatible JOIN changes with an aggregate support only predicate edits on a complete existing JOIN definition."
          )
        chain = _supported_definition(td, allow_aggregate=aggregate_scope)
        if aggregate_scope and _aggregate_chain_contract(chain) != before_aggregate_chain:
          raise QueryGraphMutationError("Predicate edits must preserve the existing aggregate query definition.")
        if before_shape != _dataset_shape(td):
          raise QueryGraphMutationError("Change the JOIN inputs separately from other dataset contract settings.")
        if before_metadata != _metadata_contract(td):
          raise QueryGraphMutationError("JOIN authoring cannot change the existing column contract, including its lineage and identity.")
        aggregate_group_names = {
          (g.output_name or g.input_column_name).strip().casefold()
          for n in chain if n.node_type == "aggregate"
          for g in n.aggregate.group_keys.all()
        } if aggregate_scope else set()
        _assert_compatible_definition(td, before, after, before_query_origins,
                                      aggregate_group_names=aggregate_group_names)
        if _query_input_origins(td, after, chain) != before_query_origins:
          raise QueryGraphMutationError("JOIN changes must preserve existing FILTER and WINDOW input origins.")
        assessment = assess_join_structure(after.inputs, after.joins)
        hard = [issue.message for issue in assessment.issues if issue.code not in _PENDING_CODES]
        if hard:
          raise QueryGraphMutationError(" ".join(hard))
        if assessment.issues:
          if aggregate_scope:
            raise QueryGraphMutationError("Predicate edits with an aggregate must retain a complete JOIN definition.")
          return  # Keep all output metadata intact until the JOIN is complete.
        if _output_contract(td) != expected:
          raise QueryGraphMutationError("The compatible JOIN would alter the existing output projection.")
        if td.query_root_id:
          QueryContractColumnSyncService(actor=actor).sync_for_dataset(td)
          td.refresh_from_db()
        if _metadata_contract(td) != before_metadata or _output_contract(td) != expected:
          raise QueryGraphMutationError("The compatible JOIN would alter the existing column contract during synchronization.")
  except QueryGraphMutationError:
    raise
  except (ValidationError, IntegrityError, ValueError, TypeError) as exc:
    raise QueryGraphMutationError(f"JOIN change could not preserve the existing contract: {exc}") from exc


@contextmanager
def evolve_join_column_contract(dataset, actor=None):
  """Evolve non-key attributes without changing an established JOIN projection.

  Use the shared output evolution guard for consumer references and identity.
  Additionally preserve existing input bindings, including hidden query inputs.
  This is an authoring-only check; incomplete JOINs cannot reconcile columns.
  """
  try:
    with transaction.atomic():
      td = TargetDataset.objects.select_for_update().get(pk=dataset.pk)
      definition = _Definition.capture(td)
      if assess_join_structure(definition.inputs, definition.joins).issues:
        raise QueryGraphMutationError("Complete the pending JOIN configuration before editing its output columns.")
      chain = _supported_definition(td)
      before = _metadata_contract(td)
      origins = _query_input_origins(td, definition, chain, track_authored=True)
      _assert_projection_origins(td, definition)

      def validate_columns():
        _assert_projection_origins(td, definition)
        if _query_input_origins(td, definition, chain, track_authored=True) != origins:
          raise QueryGraphMutationError("Column evolution must preserve existing FILTER and WINDOW input origins.")
        old_columns, old_links = before
        new_columns, new_links = _metadata_contract(td)
        old_by_id = {c["pk"]: c for c in old_columns}
        for column in new_columns:
          pk = column["pk"]
          old = old_by_id.get(pk)
          if old is None:
            if column["system_role"] or column["is_system_managed"]:
              raise QueryGraphMutationError("Adding an identity column requires an explicit identity contract change.")
            continue
          if (column["system_role"] != old["system_role"] or
              column["surrogate_expression"] != old["surrogate_expression"]):
            raise QueryGraphMutationError(f"Column '{old['target_column_name']}' has a protected identity contract.")
          previous_links = [i for i in old_links if i["target_column_id"] == pk]
          current_links = [i for i in new_links if i["target_column_id"] == pk]
          if previous_links != current_links:
            raise QueryGraphMutationError(f"Column '{old['target_column_name']}' must retain its existing input binding during JOIN column evolution.")
          if column["portable_expression"] != old["portable_expression"]:
            # A user-authored replacement expression can restore an already
            # declared NOT NULL contract on a nullable input. Do not infer the
            # expression's result or change its established input binding.
            links = list(TargetColumnInput.objects.filter(target_column_id=pk, active=True)
                         .select_related("upstream_target_column"))
            explicit_replacement = (
              not old["system_role"] and not old["is_system_managed"]
              and old["nullable"] is False and column["nullable"] is False
              and column["portable_expression"] is not None
              and old["target_column_name"].lower() not in origins
              and len(links) == 1 and links[0].upstream_target_column_id
              and links[0].portable_expression is None
              and direct_projection_requires_nullable(td, links[0].upstream_target_column)
            )
            if not explicit_replacement:
              raise QueryGraphMutationError(f"Column '{old['target_column_name']}' must retain its existing expression during JOIN column evolution.")

      with evolve_query_output_contract(td, actor=actor, allow_window=True, allow_nullable_widening=True):
        yield td
        td.refresh_from_db()
        validate_columns()
      td.refresh_from_db()
      validate_columns()
  except QueryGraphMutationError:
    raise
  except (ValidationError, IntegrityError, ValueError, TypeError) as exc:
    raise QueryGraphMutationError(f"JOIN column change could not preserve the existing contract: {exc}") from exc
