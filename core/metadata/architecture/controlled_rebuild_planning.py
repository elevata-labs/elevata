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
from dataclasses import asdict, dataclass, replace
import hashlib
import json
from typing import Literal

from .controlled_rebuild import (
  ControlledRebuildAction, ControlledRebuildPlan, RebuildExecutionScopeBinding, _keys,
)
from .controlled_rebuild_scope import (
  ControlledRebuildGraph, ControlledRebuildScopeResolution, _required_full_coverage, _walk, _EDGE_KINDS,
  resolve_initial_load_scope, resolve_identity_rebuild_scope, identity_execution_dataset_keys,
)


CoverageProvision = Literal[
  "FULL_EXTRACTION", "CONFIGURED_SOURCE_READ", "RETAINED_SNAPSHOT",
  "RETAINED_HISTORY", "CONFIGURED_MATERIALIZATION", "DERIVED", "EXTERNAL", "UNRESOLVED",
]


@dataclass(frozen=True, order=True)
class RebuildCoverageRequirement:
  """How complete input is to be established, never a statement of completeness."""

  dataset_key: str
  provision: CoverageProvision
  source_dataset_ids: tuple[int, ...] = ()


@dataclass(frozen=True, order=True)
class RebuildReviewRequirement:
  dataset_key: str
  code: str


@dataclass(frozen=True)
class ControlledRebuildProposal:
  """Read-only action and evidence requirements for a single resolved request.

  A proposal is not an approval, SQL execution order, or physical verification.
  Review requirements must be resolved, all coverage and source contracts
  verified, and the complete proposal revalidated before authorization. Even
  an empty review list does not imply that any execution is permitted.
  """

  plan: ControlledRebuildPlan
  scope: ControlledRebuildScopeResolution
  coverage_requirements: tuple[RebuildCoverageRequirement, ...]
  review_requirements: tuple[RebuildReviewRequirement, ...]
  requested_source_dataset_ids: tuple[int, ...] = ()
  requested_bizcore_dataset_keys: tuple[str, ...] = ()
  all_datasets: bool = False

  @property
  def required_execution_dataset_keys(self):
    """Coverage obligations that must be established by a successful task."""
    return frozenset(
      item.dataset_key for item in self.coverage_requirements
      if item.provision in {"DERIVED", "CONFIGURED_MATERIALIZATION", "FULL_EXTRACTION", "CONFIGURED_SOURCE_READ"}
    )

  def to_dict(self):
    return {**self.fingerprint_payload(), "proposal_fingerprint": self.fingerprint}

  def fingerprint_payload(self):
    return {
      "artifact_type": "controlled_rebuild_proposal",
      "artifact_version": 2,
      "plan": self.plan.to_dict(),
      "scope": asdict(self.scope),
      "requested_source_dataset_ids": list(self.requested_source_dataset_ids),
      "requested_bizcore_dataset_keys": list(self.requested_bizcore_dataset_keys),
      "all_datasets": self.all_datasets,
      "coverage_requirements": [asdict(item) for item in self.coverage_requirements],
      "review_requirements": [asdict(item) for item in self.review_requirements],
    }

  @property
  def fingerprint(self):
    payload = json.dumps(
      self.fingerprint_payload(), sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def propose_initial_load(
  graph: ControlledRebuildGraph, *,
  profile_name: str, target_system_short: str, scope_key: str,
  architecture_fingerprint: str, baseline_fingerprint: str, report_fingerprint: str,
  execution_scope_resolution,
  source_dataset_ids=(), bizcore_dataset_keys=(), all_datasets=False,
  reset_history_dataset_keys=(),
) -> ControlledRebuildProposal:
  if isinstance(source_dataset_ids, (str, bytes)) or isinstance(bizcore_dataset_keys, (str, bytes)):
    raise ValueError("Dataset selections must be collections.")
  if type(all_datasets) is not bool:
    raise ValueError("Global initial-load selection must be a boolean.")
  source_dataset_ids = tuple(source_dataset_ids)
  bizcore_dataset_keys = tuple(bizcore_dataset_keys)
  scope = resolve_initial_load_scope(
    graph, source_dataset_ids=source_dataset_ids, bizcore_dataset_keys=bizcore_dataset_keys,
    all_datasets=all_datasets,
  )
  binding = RebuildExecutionScopeBinding.from_resolution(execution_scope_resolution)
  scope, coverage_roots = _bind_initial_load_scope(
    graph, scope, binding, requested_sources=source_dataset_ids, requested_bizcore=bizcore_dataset_keys,
  )
  proposal = _assemble(
    graph, scope, reset_history_dataset_keys=reset_history_dataset_keys,
    execution_scope_binding=binding, initial_coverage_roots=coverage_roots,
    profile_name=profile_name, target_system_short=target_system_short, scope_key=scope_key,
    architecture_fingerprint=architecture_fingerprint, baseline_fingerprint=baseline_fingerprint,
    report_fingerprint=report_fingerprint,
  )
  return replace(
    proposal, requested_source_dataset_ids=tuple(sorted(set(source_dataset_ids))),
    requested_bizcore_dataset_keys=tuple(sorted(set(bizcore_dataset_keys))),
    all_datasets=all_datasets,
  )


def propose_initial_load_for_scope(graph, *, control_scope, no_deps=False, **request):
  """Use the same runtime scope resolver as the existing Architecture Control preview.

  No new scope, dependency switch or execution graph is introduced.
  """
  from .execution_preview import resolve_architecture_execution_scope

  resolved = resolve_architecture_execution_scope(control_scope, no_deps=no_deps)
  return propose_initial_load(
    graph, scope_key=control_scope.key, execution_scope_resolution=resolved, **request,
  )


def _bind_initial_load_scope(graph, scope, binding, *, requested_sources, requested_bizcore):
  """Restrict the load-strategy override to the resolved execution membership."""
  executed = set(binding.execution_dataset_keys)
  nodes = graph.by_key
  if not executed <= set(nodes):
    raise ValueError("Resolved execution scope contains datasets outside the current rebuild graph.")
  if not set(requested_bizcore) <= executed:
    raise ValueError("Selected Bizcore initial-load datasets must be inside the execution scope.")
  source_overrides = set(scope.incremental_source_input_dataset_keys) & executed
  sources_in_scope = {
    source.source_dataset_id for key in source_overrides for source in nodes[key].source_inputs
    if source.incremental
  }
  if not set(requested_sources) <= sources_in_scope:
    raise ValueError(
      "Selected source initial load requires its source acquisition in the execution scope. "
      "Select a scope with the required dependencies."
    )
  overrides = set(scope.incremental_override_dataset_keys) & executed
  roots = set(scope.root_dataset_keys) & executed
  if not roots:
    raise ValueError("The execution scope contains no eligible initial-load override.")
  affected = set(scope.affected_dataset_keys) & executed
  prerequisites = _walk(graph, executed, kinds=_EDGE_KINDS, downstream=False) - affected
  lower = {key for key, node in nodes.items() if node.layer in {"raw", "stage", "rawcore"} and not node.is_history}
  coverage_roots = (
    _walk(graph, source_overrides, kinds={"lineage"}, downstream=True, allowed=lower) & executed
  ) | overrides
  return replace(
    scope, root_dataset_keys=tuple(sorted(roots)), affected_dataset_keys=tuple(sorted(affected)),
    prerequisite_dataset_keys=tuple(sorted(prerequisites)),
    incremental_override_dataset_keys=tuple(sorted(overrides)),
    incremental_source_input_dataset_keys=tuple(sorted(source_overrides)),
    affected_history_dataset_keys=tuple(sorted(set(scope.affected_history_dataset_keys) & executed)),
  ), coverage_roots


def propose_identity_rebuild(
  graph: ControlledRebuildGraph, *,
  profile_name: str, target_system_short: str, scope_key: str,
  architecture_fingerprint: str, baseline_fingerprint: str, report_fingerprint: str,
  changed_dataset_keys, reset_history_dataset_keys=(), execution_scope_resolution=None,
) -> ControlledRebuildProposal:
  """Plan already classified incompatible identities, not arbitrary policy blockers."""
  scope = resolve_identity_rebuild_scope(graph, changed_dataset_keys=changed_dataset_keys)
  binding = None
  coverage_roots = ()
  if execution_scope_resolution is not None:
    binding = RebuildExecutionScopeBinding.from_resolution(execution_scope_resolution)
    executed = set(binding.execution_dataset_keys)
    required = set(identity_execution_dataset_keys(graph, changed_dataset_keys=changed_dataset_keys))
    if not required <= executed:
      raise ValueError("Identity Rebuild requires every affected dataset and prerequisite in the existing execution scope.")
    if executed != required:
      raise ValueError("Identity Rebuild execution includes unrelated datasets.")
    if scope.manual_review_dataset_keys:
      raise ValueError("Identity Rebuild includes datasets requiring manual review.")
    scope = replace(scope, prerequisite_dataset_keys=tuple(sorted(executed - set(scope.affected_dataset_keys))))
    coverage_roots = tuple(key for key in scope.affected_dataset_keys if not graph.by_key[key].is_history)
  return _assemble(
    graph, scope, reset_history_dataset_keys=reset_history_dataset_keys,
    execution_scope_binding=binding, initial_coverage_roots=coverage_roots,
    profile_name=profile_name, target_system_short=target_system_short, scope_key=scope_key,
    architecture_fingerprint=architecture_fingerprint, baseline_fingerprint=baseline_fingerprint,
    report_fingerprint=report_fingerprint,
  )


def _assemble(
  graph, scope, *, reset_history_dataset_keys,
  execution_scope_binding=None, initial_coverage_roots=(), **context,
):
  by_key = graph.by_key
  affected = set(scope.affected_dataset_keys)
  coverage = set(scope.full_coverage_required_dataset_keys)
  reset = set(_keys(reset_history_dataset_keys, "history reset keys"))
  if not reset <= set(scope.affected_history_dataset_keys):
    raise ValueError("A history reset must name an affected history dataset.")

  # A reset needs the complete current base even when it was not itself an
  # incremental override (e.g. global initial load of a configured-full base).
  reset_bases = {base for base, history in graph.history_by_base.items() if history in reset}
  executed = set(execution_scope_binding.execution_dataset_keys) if execution_scope_binding else None
  configured_boundaries = set()
  if executed is not None:
    roots = set(initial_coverage_roots) | reset_bases
    # A configured persisted upstream load is a boundary only when the
    # requested rebuild does not itself require a complete derivation of it.
    configured_boundaries = {
      key for key in executed - roots
      if by_key[key].layer in {"rawcore", "bizcore"}
      and by_key[key].materialization_type in {"table", "incremental"}
    }
    coverage = _required_full_coverage(graph, executed, roots, configured_boundaries=configured_boundaries)
  else:
    # Identity repair is still a review proposal with its mandatory impact
    # closure; unlike an operational override it must not omit consumers.
    coverage.update(_required_full_coverage(graph, affected, reset_bases))
  scope = replace(scope, full_coverage_required_dataset_keys=tuple(sorted(coverage)))
  identity = scope.intent == "IDENTITY_REBUILD"
  override = set(scope.incremental_override_dataset_keys)
  source_override = set(scope.incremental_source_input_dataset_keys)
  lineage_inputs = {edge.downstream_dataset_key for edge in graph.edges if edge.kind == "lineage"}
  review = set()
  actions = {}
  provisions = {}

  def require(key, code):
    review.add(RebuildReviewRequirement(key, code))

  # A required identity reset is never inferred as consent. Keep a proposed
  # preserve action and an unresolved mandatory review until expressly selected.
  for key in set(scope.required_history_reset_dataset_keys) - reset:
    require(key, "HISTORY_RESET_REQUIRED")
  for key in set(scope.history_compatibility_review_dataset_keys) - reset:
    require(key, "HISTORY_COMPATIBILITY_REQUIRED")
  for key in scope.manual_review_dataset_keys:
    require(key, "MANUAL_IDENTITY_REVIEW_REQUIRED")

  # Identity repair may need new RAW input for affected projections. Include
  # the proposed RAW operation explicitly rather than relying on a previous
  # landing or hiding it in prerequisites. Operational initial loads never
  # extend the requested extraction override to additional sources.
  input_raw = {
    key for key in coverage if identity and by_key[key].layer == "raw"
  }
  for key in sorted(executed if executed is not None else affected | input_raw):
    node = by_key[key]
    if node.materialization_type == "external_passthrough":
      if executed is not None:
        actions[key] = "CONFIGURED_LOAD"
      continue
    if key in scope.manual_review_dataset_keys:
      continue
    if node.is_history:
      actions[key] = "RESET_HISTORY" if key in reset else "PRESERVE_HISTORY"
      continue
    full_source = (
      key in source_override or
      (key in input_raw and any(source.incremental for source in node.source_inputs))
    )
    if full_source:
      if (node.layer == "raw" and node.materialization_type == "table"
          and len(node.source_inputs) == 1 and key not in lineage_inputs):
        actions[key] = "FULL_EXTRACT"
      else:
        # In particular, never turn a permanently configured federated view
        # into a full-extraction view or silently omit its increment filter.
        require(key, "FULL_EXTRACTION_PATH_UNSUPPORTED")
    if key in actions:
      continue
    if key in override or (identity and key in affected and node.layer != "raw"
                           and node.materialization_type in {"table", "incremental"}):
      actions[key] = "FULL_REBUILD"
    elif identity and key in affected and node.materialization_type == "view":
      actions[key] = "RECREATE_VIEW"
    else:
      actions[key] = "CONFIGURED_LOAD"

  # Ordinary RAW loading may drop/recreate its table, and a dialect can
  # cascade to dependent views. For a bound operational load, report any
  # missing view rather than adding a task. The identity-impact proposal
  # still identifies mandatory view prerequisites for its eventual scope
  # validation. Physical dependency verification remains an authorization
  # obligation.
  view_dependencies = defaultdict(set)
  for edge in graph.edges:
    if edge.kind in {"lineage", "source_readiness"}:
      view_dependencies[edge.upstream_dataset_key].add(edge.downstream_dataset_key)
  reload_raw = {
    key for key, action in actions.items()
    if by_key[key].layer == "raw" and action in {"CONFIGURED_LOAD", "FULL_EXTRACT"}
  }
  scope_keys = set(scope.scope_dataset_keys)
  visited = set(reload_raw)
  pending = deque(sorted(reload_raw))
  while pending:
    for key in sorted(view_dependencies[pending.popleft()]):
      if key in visited:
        continue
      visited.add(key)
      if by_key[key].materialization_type == "external_passthrough":
        require(key, "RAW_RELOAD_EXTERNAL_DEPENDENCY_REVIEW_REQUIRED")
      if by_key[key].materialization_type != "view":
        continue
      if key not in (executed if executed is not None else scope_keys):
        require(key, "RAW_RELOAD_VIEW_OUTSIDE_SCOPE")
      elif executed is None and key not in scope.manual_review_dataset_keys:
        actions.setdefault(key, "CONFIGURED_LOAD")
      pending.append(key)

  # For each coverage obligation identify the actual data boundary. A
  # configured source read can still be partial (file limits, API paging,
  # unavailable source history, etc.); its completeness requires evidence.
  for key in sorted(coverage):
    node = by_key[key]
    action = actions.get(key)
    ids = tuple(source.source_dataset_id for source in node.source_inputs)
    if node.is_history:
      provision = "RETAINED_HISTORY"
      if key in reset:
        provision = "UNRESOLVED"
        require(key, "RESET_HISTORY_USED_AS_INPUT")
      elif executed is not None and key in executed:
        provision = "CONFIGURED_MATERIALIZATION"
    elif node.materialization_type == "external_passthrough":
      provision = "EXTERNAL"
    elif action == "FULL_EXTRACT":
      provision = "FULL_EXTRACTION"
      # Source/target-specific capability and the complete source contract
      # must be checked before approval; this proposal makes no such claim.
      require(key, "FULL_EXTRACTION_CAPABILITY_REQUIRED")
    elif action is None and node.materialization_type in {"table", "incremental"}:
      provision = "RETAINED_SNAPSHOT"
    elif key in configured_boundaries and action == "CONFIGURED_LOAD":
      provision = "CONFIGURED_MATERIALIZATION"
    elif node.source_inputs:
      if any(source.incremental for source in node.source_inputs):
        provision = "UNRESOLVED"
        require(key, "FULL_SOURCE_COVERAGE_UNRESOLVED")
      else:
        provision = "CONFIGURED_SOURCE_READ"
    elif node.layer == "raw":
      provision = "UNRESOLVED"
      require(key, "RAW_SOURCE_CONTRACT_UNRESOLVED")
    else:
      provision = "DERIVED"
    if (node.layer == "raw" and action is not None
        and (len(ids) != 1 or node.materialization_type != "table"
             or key in lineage_inputs)):
      provision = "UNRESOLVED"
      require(key, "RAW_SOURCE_CONTRACT_UNRESOLVED")
    provisions[key] = RebuildCoverageRequirement(key, provision, ids)

  # Resetting a history consumed by another dataset in the current request
  # changes more than current rows. Require semantic coverage review rather
  # than asserting that a newly initialized history is a complete old history.
  for edge in graph.edges:
    if edge.kind in {"lineage", "reference"} and edge.upstream_dataset_key in reset:
      code = ("RESET_HISTORY_USED_AS_INPUT" if edge.downstream_dataset_key in (executed if executed is not None else affected)
              else "RESET_HISTORY_CONSUMER_OUTSIDE_SCOPE")
      require(edge.upstream_dataset_key, code)

  plan = ControlledRebuildPlan(
    intent=scope.intent, dependency_graph_fingerprint=graph.fingerprint,
    root_dataset_keys=scope.root_dataset_keys, scope_dataset_keys=scope.scope_dataset_keys,
    actions=tuple(ControlledRebuildAction(key, kind) for key, kind in actions.items()),
    full_coverage_required_dataset_keys=tuple(sorted(coverage)), execution_scope_binding=execution_scope_binding, **context,
  )
  return ControlledRebuildProposal(
    plan=plan, scope=scope, coverage_requirements=tuple(sorted(provisions.values())),
    review_requirements=tuple(sorted(review)),
  )
