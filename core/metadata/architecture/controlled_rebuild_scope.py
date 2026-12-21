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

from collections import defaultdict, deque
from dataclasses import asdict, dataclass
import hashlib
import json
from typing import Iterable, Literal

from .controlled_rebuild import RebuildIntent, _key as _validated_plan_key


_SOURCE_LAYERS = frozenset({"raw", "stage", "rawcore"})
_INCREMENTAL_STRATEGIES = frozenset({"append", "merge", "snapshot"})
_EDGE_KINDS = frozenset({
  "lineage", "history", "reference", "source_readiness", "execution_readiness",
})
_MANAGED_TABLES = frozenset({"table", "incremental"})


class ControlledRebuildScopeError(ValueError):
  """A requested rebuild scope cannot be resolved safely."""


def _key(value):
  try:
    return _validated_plan_key(value)
  except ValueError as exc:
    raise ControlledRebuildScopeError(str(exc)) from exc


@dataclass(frozen=True, order=True)
class RebuildSourceInput:
  """Direct modeled source input; the ID is local to the metadata runtime."""

  source_dataset_id: int
  incremental: bool

  def __post_init__(self):
    if type(self.source_dataset_id) is not int or self.source_dataset_id <= 0:
      raise ControlledRebuildScopeError("Source dataset identity must be a positive integer.")
    if type(self.incremental) is not bool:
      raise ControlledRebuildScopeError("Source incremental mode must be known.")


@dataclass(frozen=True)
class RebuildDatasetNode:
  dataset_key: str
  materialization_type: str
  incremental_strategy: str
  historize: bool = False
  source_inputs: tuple[RebuildSourceInput, ...] = ()
  generated_calendar: bool = False

  def __post_init__(self):
    _key(self.dataset_key)
    if self.materialization_type not in {"table", "view", "incremental", "external_passthrough"}:
      raise ControlledRebuildScopeError(f"Unknown materialization for {self.dataset_key}.")
    if self.incremental_strategy not in _INCREMENTAL_STRATEGIES | {"full", "historize"}:
      raise ControlledRebuildScopeError(f"Unknown load strategy for {self.dataset_key}.")
    inputs = tuple(sorted(self.source_inputs))
    if len({item.source_dataset_id for item in inputs}) != len(inputs):
      raise ControlledRebuildScopeError(f"Duplicate source input for {self.dataset_key}.")
    object.__setattr__(self, "source_inputs", inputs)
    if self.is_history and (self.layer != "rawcore" or self.historize):
      raise ControlledRebuildScopeError(f"Invalid history contract for {self.dataset_key}.")

  @property
  def layer(self):
    return self.dataset_key.split(".", 1)[0]

  @property
  def is_history(self):
    return self.incremental_strategy == "historize"

  @property
  def incremental_table(self):
    return (
      self.materialization_type in _MANAGED_TABLES
      and self.incremental_strategy in _INCREMENTAL_STRATEGIES
      and not self.generated_calendar
    )


@dataclass(frozen=True, order=True)
class RebuildDependencyEdge:
  """A modeled dependency, not necessarily an execution-order constraint."""

  upstream_dataset_key: str
  downstream_dataset_key: str
  kind: Literal["lineage", "history", "reference", "source_readiness", "execution_readiness"]

  def __post_init__(self):
    _key(self.upstream_dataset_key)
    _key(self.downstream_dataset_key)
    if self.kind not in _EDGE_KINDS:
      raise ControlledRebuildScopeError(f"Unknown rebuild dependency: {self.kind}.")
    if self.upstream_dataset_key == self.downstream_dataset_key:
      raise ControlledRebuildScopeError("A rebuild graph cannot contain a self dependency.")


@dataclass(frozen=True)
class ControlledRebuildGraph:
  """Complete active modeled inventory for one architecture state snapshot.

  Reference edges describe identity impact, including references which have
  no member-readiness execution dependency. History edges use the canonical
  generated companion contract. No edge authorizes a data mutation.
  """

  nodes: tuple[RebuildDatasetNode, ...]
  edges: tuple[RebuildDependencyEdge, ...]

  def __post_init__(self):
    nodes = tuple(sorted(self.nodes, key=lambda node: node.dataset_key))
    edges = tuple(sorted(set(self.edges)))
    by_key = {node.dataset_key: node for node in nodes}
    if not nodes or len(by_key) != len(nodes):
      raise ControlledRebuildScopeError("Rebuild graph requires a unique active dataset inventory.")
    source_modes = {}
    for node in nodes:
      for source in node.source_inputs:
        old = source_modes.setdefault(source.source_dataset_id, source.incremental)
        if old != source.incremental:
          raise ControlledRebuildScopeError("Conflicting source incremental modes in rebuild graph.")
    companions = defaultdict(set)
    bases = defaultdict(set)
    for edge in edges:
      upstream, downstream = edge.upstream_dataset_key, edge.downstream_dataset_key
      if upstream not in by_key or downstream not in by_key:
        raise ControlledRebuildScopeError(
          f"Dependency outside active dataset inventory: {upstream} -> {downstream}."
        )
      if edge.kind == "history":
        base, history = by_key[upstream], by_key[downstream]
        if (
          base.layer != "rawcore" or base.is_history or not base.historize
          or not history.is_history or downstream != upstream + "_hist"
        ):
          raise ControlledRebuildScopeError(f"Invalid history companion: {upstream} -> {downstream}.")
        companions[upstream].add(downstream)
        bases[downstream].add(upstream)
    for node in nodes:
      if node.historize and len(companions[node.dataset_key]) != 1:
        raise ControlledRebuildScopeError(f"Missing or ambiguous history companion for {node.dataset_key}.")
      if node.is_history and len(bases[node.dataset_key]) != 1:
        raise ControlledRebuildScopeError(f"Missing or ambiguous history base for {node.dataset_key}.")
    # Data cycles cannot be reconstructed. Pure reference cycles, on the other
    # hand, may be valid modeled relationships; their impact is a fixed point.
    _validate_data_graph(by_key, edges)
    object.__setattr__(self, "nodes", nodes)
    object.__setattr__(self, "edges", edges)

  @property
  def by_key(self):
    return {node.dataset_key: node for node in self.nodes}

  @property
  def history_by_base(self):
    return {
      edge.upstream_dataset_key: edge.downstream_dataset_key
      for edge in self.edges if edge.kind == "history"
    }

  @property
  def fingerprint(self):
    payload = {"nodes": [asdict(node) for node in self.nodes],
               "edges": [asdict(edge) for edge in self.edges]}
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _validate_data_graph(by_key, edges):
  outgoing = defaultdict(set)
  incoming = {key: set() for key in by_key}
  for edge in edges:
    if edge.kind in {"lineage", "history"}:
      outgoing[edge.upstream_dataset_key].add(edge.downstream_dataset_key)
      incoming[edge.downstream_dataset_key].add(edge.upstream_dataset_key)
  queue = deque(sorted(key for key, dependencies in incoming.items() if not dependencies))
  visited = set()
  while queue:
    key = queue.popleft()
    visited.add(key)
    for child in sorted(outgoing[key]):
      incoming[child].discard(key)
      if not incoming[child]:
        queue.append(child)
  if len(visited) != len(by_key):
    raise ControlledRebuildScopeError(
      "Cycle in rebuild data dependencies: " + ", ".join(sorted(set(by_key) - visited))
    )


@dataclass(frozen=True)
class ControlledRebuildScopeResolution:
  """Read-only scope proposal, not a load plan or a policy exception.

  Affected datasets are the requested processing/identity-impact scope.
  Prerequisites may be read or verified but are not rebuild instructions.
  Coverage requirements are obligations, not evidence that data is complete.
  No history is reset by scope resolution.
  """

  intent: RebuildIntent
  dependency_graph_fingerprint: str
  root_dataset_keys: tuple[str, ...]
  affected_dataset_keys: tuple[str, ...]
  prerequisite_dataset_keys: tuple[str, ...]
  full_coverage_required_dataset_keys: tuple[str, ...]
  incremental_override_dataset_keys: tuple[str, ...]
  incremental_source_input_dataset_keys: tuple[str, ...]
  affected_history_dataset_keys: tuple[str, ...]
  required_history_reset_dataset_keys: tuple[str, ...]
  history_compatibility_review_dataset_keys: tuple[str, ...]
  manual_review_dataset_keys: tuple[str, ...]

  @property
  def scope_dataset_keys(self):
    return tuple(sorted(set(self.affected_dataset_keys) | set(self.prerequisite_dataset_keys)))


def _keys(values):
  return tuple(sorted(set(values)))


def _walk(graph, roots, *, kinds, downstream, allowed=None, boundaries=()):
  adjacency = defaultdict(set)
  for edge in graph.edges:
    if edge.kind in kinds:
      start, end = edge.upstream_dataset_key, edge.downstream_dataset_key
      if not downstream:
        start, end = end, start
      adjacency[start].add(end)
  boundary_keys = set(boundaries)
  visited = set(roots)
  pending = deque(sorted(visited))
  while pending:
    key = pending.popleft()
    if key in boundary_keys:
      continue
    for other in sorted(adjacency[key]):
      if other in visited or (allowed is not None and other not in allowed):
        continue
      visited.add(other)
      pending.append(other)
  return visited


def _required_full_coverage(graph, affected, coverage_roots, *, configured_boundaries=()):
  by_key = graph.by_key
  # A retained materialized input is a coverage boundary: prove the input
  # itself is authoritative rather than forcing a fresh upstream extraction.
  # This is particularly important for Bizcore-only rebuilds over a complete
  # Rawcore table fed by a delta landing. Persisted history is always a
  # boundary because a current snapshot cannot reproduce past versions.
  coverage_boundaries = {
    key for key, node in by_key.items()
    if node.is_history or node.materialization_type == "external_passthrough"
    or (key not in affected and node.materialization_type in _MANAGED_TABLES)
  }
  # Ordinary materialized upstream loads establish the current H/DWH extent
  # according to their configured semantics. Do not follow them back to a
  # last-delta RAW landing and require an unrequested full source read.
  coverage_boundaries.update(configured_boundaries)
  return _walk(
    graph, coverage_roots, kinds={"lineage"}, downstream=False, boundaries=coverage_boundaries,
  )


def _resolve(
  graph, *, intent, roots, affected, coverage_roots, overrides=(),
  source_overrides=(), mandatory_history_resets=(),
):
  by_key = graph.by_key
  affected = set(affected)
  # Companion membership is mandatory, including preserve-mode processing.
  affected.update(
    history for base, history in graph.history_by_base.items() if base in affected
  )
  prerequisites = _walk(
    graph, affected, kinds=_EDGE_KINDS, downstream=False,
  ) - affected
  coverage = _required_full_coverage(graph, affected, coverage_roots)
  histories = {key for key in affected if by_key[key].is_history}
  required_resets = set(mandatory_history_resets)
  manual = {
    key for key in affected
    if intent == "IDENTITY_REBUILD" and (
      by_key[key].generated_calendar
      or by_key[key].materialization_type == "external_passthrough"
    )
  }
  return ControlledRebuildScopeResolution(
    intent=intent, dependency_graph_fingerprint=graph.fingerprint,
    root_dataset_keys=_keys(roots), affected_dataset_keys=_keys(affected),
    prerequisite_dataset_keys=_keys(prerequisites),
    full_coverage_required_dataset_keys=_keys(coverage),
    incremental_override_dataset_keys=_keys(overrides),
    incremental_source_input_dataset_keys=_keys(source_overrides),
    affected_history_dataset_keys=_keys(histories),
    required_history_reset_dataset_keys=_keys(required_resets),
    history_compatibility_review_dataset_keys=(
      _keys(histories - required_resets) if intent == "IDENTITY_REBUILD" else ()
    ),
    manual_review_dataset_keys=_keys(manual),
  )


def resolve_initial_load_scope(
  graph: ControlledRebuildGraph, *,
  source_dataset_ids: Iterable[int] = (),
  bizcore_dataset_keys: Iterable[str] = (),
  all_datasets: bool = False,
) -> ControlledRebuildScopeResolution:
  """Resolve initial-load intent, not the runtime execution membership.

  Source selection follows active lineage within RAW/STAGE/RAWCORE only.
  Bizcore selection never extends the override to its inputs or consumers.
  Global selection retains configured processing for nonincremental datasets.
  Additional contributors to a consolidated dataset remain prerequisites
  whose full coverage must be established before a rebuild is permitted.
  """
  if isinstance(source_dataset_ids, (str, bytes)) or isinstance(bizcore_dataset_keys, (str, bytes)):
    raise ControlledRebuildScopeError("Dataset selections must be collections.")
  source_ids = set(source_dataset_ids)
  bizcore_keys = set(bizcore_dataset_keys)
  for key in bizcore_keys:
    _key(key)
  if any(type(pk) is not int or pk <= 0 for pk in source_ids):
    raise ControlledRebuildScopeError("Invalid source dataset selection.")
  if all_datasets and (source_ids or bizcore_keys):
    raise ControlledRebuildScopeError("Select specific datasets or all datasets, not both.")
  if not all_datasets and not source_ids and not bizcore_keys:
    raise ControlledRebuildScopeError("Select incremental source or Bizcore datasets.")
  by_key = graph.by_key
  lower = {key for key, node in by_key.items() if node.layer in _SOURCE_LAYERS and not node.is_history}
  source_paths = {
    key for key in lower if by_key[key].materialization_type != "external_passthrough"
  }

  if all_datasets:
    affected = set(by_key)
    source_overrides = {
      key for key in source_paths
      if any(item.incremental for item in by_key[key].source_inputs)
    }
    overrides = {
      key for key, node in by_key.items()
      if node.incremental_table and node.layer in {"rawcore", "bizcore"}
    }
    roots = source_overrides | overrides
  else:
    known_sources = {
      item.source_dataset_id
      for key in source_paths for item in by_key[key].source_inputs if item.incremental
    }
    if source_ids - known_sources:
      raise ControlledRebuildScopeError("Selected source has no active incremental integration path.")
    for key in bizcore_keys:
      node = by_key.get(key)
      if node is None or node.layer != "bizcore" or not node.incremental_table:
        raise ControlledRebuildScopeError(f"Not an eligible incremental Bizcore dataset: {key}.")
    source_overrides = {
      key for key in source_paths if any(
        item.incremental and item.source_dataset_id in source_ids
        for item in by_key[key].source_inputs
      )
    }
    affected = _walk(
      graph, source_overrides, kinds={"lineage"}, downstream=True, allowed=lower,
    ) | bizcore_keys
    overrides = {
      key for key in affected
      if by_key[key].layer in {"rawcore", "bizcore"} and by_key[key].incremental_table
    }
    roots = source_overrides | bizcore_keys
  if not roots:
    raise ControlledRebuildScopeError("No eligible incremental dataset for an initial load.")

  # Full source extraction also feeds configured full-refresh targets in the
  # same source scope. Their complete projections must be established as well.
  coverage_roots = (
    _walk(graph, source_overrides, kinds={"lineage"}, downstream=True, allowed=lower)
    | overrides
  )
  return _resolve(
    graph, intent="ON_DEMAND_INITIAL_LOAD", roots=roots, affected=affected,
    coverage_roots=coverage_roots, overrides=overrides,
    source_overrides=source_overrides,
  )


def resolve_identity_rebuild_scope(
  graph: ControlledRebuildGraph, *, changed_dataset_keys: Iterable[str],
) -> ControlledRebuildScopeResolution:
  """Resolve impact of already identified, incompatible identity contracts.

  Roots must come from the architecture policy assessment. The scope resolver
  neither classifies RECONCILE_COLUMN decisions nor grants an exception.
  Every modeled downstream reference and lineage consumer is included, even
  where no reference-member scheduling dependency exists.
  """
  if isinstance(changed_dataset_keys, (str, bytes)):
    raise ControlledRebuildScopeError("Identity rebuild roots must be a collection.")
  changed = set(changed_dataset_keys)
  for key in changed:
    _key(key)
  if not changed or not changed <= set(graph.by_key):
    raise ControlledRebuildScopeError("Identity rebuild requires known, affected dataset keys.")
  base_by_history = {value: key for key, value in graph.history_by_base.items()}
  roots = changed | {base_by_history[key] for key in changed if key in base_by_history}
  affected = _walk(
    graph, roots, kinds={"lineage", "history", "reference"}, downstream=True,
  )
  # A directly changed identity/history contract cannot retain its old
  # history automatically. Downstream histories need separate compatibility
  # assessment; identity changes are not assumed for every downstream key.
  required_resets = {
    history for base, history in graph.history_by_base.items()
    if base in roots or history in changed
  }
  by_key = graph.by_key
  coverage_roots = {key for key in affected if not by_key[key].is_history}
  return _resolve(
    graph, intent="IDENTITY_REBUILD", roots=roots, affected=affected,
    coverage_roots=coverage_roots, mandatory_history_resets=required_resets,
  )


def identity_execution_dataset_keys(graph, *, changed_dataset_keys):
  """Complete identity impact and prerequisites, including mandatory companions.

  The existing execution graph schedules history for every historized base
  it processes, including bases which are only prerequisites. Close over
  those companions and their own prerequisites, but never include an
  unrelated dataset merely because the Architecture Control scope is broad.
  """
  scope = resolve_identity_rebuild_scope(graph, changed_dataset_keys=changed_dataset_keys)
  keys = set(scope.scope_dataset_keys)
  while True:
    companions = {history for base, history in graph.history_by_base.items() if base in keys}
    expanded = _walk(graph, keys | companions, kinds=_EDGE_KINDS, downstream=False)
    if expanded == keys:
      return _keys(keys)
    keys = expanded


def build_controlled_rebuild_graph(*, current_state) -> ControlledRebuildGraph:
  """Build the complete active runtime graph using authoritative metadata.

  Read only. The caller must bind the result to current state/report and
  revalidate the graph and full source contracts before execution. Retired
  dependencies are not silently omitted. All references are included, not
  solely those that currently enable reference-member scheduling.
  """
  from metadata.execution.load_graph import (
    resolve_execution_dependencies,
    resolve_hist_companion_for_base,
    resolve_hist_base_for_companion,
  )
  from metadata.models import CalendarDefinition, TargetDataset, TargetDatasetInput, TargetDatasetReference

  targets = tuple(TargetDataset.objects.filter(active=True).select_related("target_schema"))
  links = tuple(TargetDatasetInput.objects.filter(target_dataset__active=True, active=True)
                .select_related("source_dataset", "target_dataset__target_schema",
                                "upstream_target_dataset__target_schema"))
  refs = tuple(TargetDatasetReference.objects.filter(referencing_dataset__active=True)
               .select_related("referencing_dataset__target_schema", "referenced_dataset__target_schema"))
  calendars = set(CalendarDefinition.objects.values_list("generated_dataset_id", flat=True))
  return _build_graph(
    targets=targets, links=links, references=refs, calendar_ids=calendars,
    expected_keys=current_state.datasets_by_key,
    dependency_resolver=resolve_execution_dependencies,
    companion_resolver=resolve_hist_companion_for_base,
    history_base_resolver=resolve_hist_base_for_companion,
  )


def _target_key(target):
  return _key(f"{target.target_schema.short_name}.{target.target_dataset_name}")


def _build_graph(
  *, targets, links, references, calendar_ids, expected_keys,
  dependency_resolver, companion_resolver, history_base_resolver,
):
  targets = tuple(targets)
  by_key = {_target_key(target): target for target in targets}
  if len(by_key) != len(targets) or set(by_key) != set(expected_keys):
    raise ControlledRebuildScopeError("Active datasets changed or graph inventory is incomplete.")
  sources = defaultdict(list)
  edges = set()

  def add(upstream, downstream, kind):
    if upstream != downstream:
      edges.add(RebuildDependencyEdge(upstream, downstream, kind))
    elif kind != "reference":
      raise ControlledRebuildScopeError(f"Self dependency for {upstream}.")

  for link in links:
    if not link.active:
      continue
    key = _target_key(link.target_dataset)
    if link.upstream_target_dataset is not None:
      add(_target_key(link.upstream_target_dataset), key, "lineage")
    elif link.source_dataset is not None:
      source = link.source_dataset
      if not getattr(source, "active", True):
        raise ControlledRebuildScopeError(f"Inactive source input for {key}.")
      sources[key].append(RebuildSourceInput(source.pk, source.incremental))
    else:
      raise ControlledRebuildScopeError(f"Unresolved active data input for {key}.")

  for ref in references:
    add(_target_key(ref.referenced_dataset), _target_key(ref.referencing_dataset), "reference")

  nodes = []
  for key, target in sorted(by_key.items()):
    node = RebuildDatasetNode(
      dataset_key=key, materialization_type=target.effective_materialization_type,
      incremental_strategy=target.incremental_strategy, historize=target.historize,
      source_inputs=tuple(sources[key]), generated_calendar=target.pk in calendar_ids,
    )
    nodes.append(node)
    if node.historize:
      companion = companion_resolver(target)
      if companion is None:
        raise ControlledRebuildScopeError(f"Missing canonical history companion for {key}.")
      add(key, _target_key(companion), "history")
    if node.is_history:
      base = history_base_resolver(target)
      if base is None:
        raise ControlledRebuildScopeError(f"Missing canonical history base for {key}.")
      add(_target_key(base), key, "history")

    for dependency in dependency_resolver(target):
      upstream = _target_key(dependency.upstream)
      reason = dependency.reason
      if reason == "source_raw_ready":
        add(upstream, key, "source_readiness")
      elif reason == "hist_base_ready":
        add(upstream, key, "history")
      elif reason in {"lineage_input", "reference_parent_ready"}:
        # Keep scheduler readiness distinct from active modeled lineage or
        # identity propagation (legacy inactive links can still be resolved).
        add(upstream, key, "execution_readiness")
      else:
        raise ControlledRebuildScopeError(f"Unknown execution dependency reason: {reason}.")
  return ControlledRebuildGraph(tuple(nodes), tuple(edges))
