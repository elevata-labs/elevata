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

from dataclasses import FrozenInstanceError, replace
from types import SimpleNamespace
import unittest

from metadata.architecture.controlled_rebuild_scope import (
  ControlledRebuildGraph, ControlledRebuildScopeError,
  RebuildDatasetNode as Node, RebuildDependencyEdge as Edge,
  RebuildSourceInput as Source, _build_graph,
  resolve_initial_load_scope, resolve_identity_rebuild_scope,
)


RAW = "raw.raw_csv_products"
STAGE = "stage.stg_csv_products"
BASE = "rawcore.rc_csv_products"
HISTORY = BASE + "_hist"
OTHER_RAW = "raw.raw_other"
OTHER_STAGE = "stage.stg_other"
OTHER = "rawcore.rc_other"
OTHER_HISTORY = OTHER + "_hist"
BIZ = "bizcore.bc_products"
FACT = "bizcore.bc_fact"
VIEW = "serving.v_products"
CALENDAR = "bizcore.bc_calendar"
UNRELATED = "bizcore.bc_unrelated"
FEDERATED = "stage.stg_federated"
FEDERATED_BASE = "rawcore.rc_federated"


def _graph(*, extra_nodes=(), extra_edges=()):
  nodes = (
    Node(RAW, "table", "full", source_inputs=(Source(1, True),)),
    Node(STAGE, "view", "full"),
    Node(BASE, "table", "merge", historize=True),
    Node(HISTORY, "table", "historize"),
    Node(OTHER_RAW, "table", "full", source_inputs=(Source(2, True),)),
    Node(OTHER_STAGE, "view", "full"),
    Node(OTHER, "table", "merge", historize=True),
    Node(OTHER_HISTORY, "table", "historize"),
    Node(BIZ, "table", "merge"),
    Node(FACT, "table", "merge"),
    Node(VIEW, "view", "full"),
    Node(CALENDAR, "table", "append", generated_calendar=True),
    Node(UNRELATED, "table", "full"),
    Node(FEDERATED, "view", "full", source_inputs=(Source(3, True),)),
    Node(FEDERATED_BASE, "table", "merge"),
  ) + tuple(extra_nodes)
  edges = (
    Edge(RAW, STAGE, "lineage"),
    Edge(STAGE, BASE, "lineage"),
    Edge(BASE, HISTORY, "history"),
    Edge(OTHER_RAW, OTHER_STAGE, "lineage"),
    Edge(OTHER_STAGE, OTHER, "lineage"),
    Edge(OTHER, OTHER_HISTORY, "history"),
    Edge(BASE, BIZ, "lineage"),
    Edge(BIZ, FACT, "reference"),
    Edge(FACT, VIEW, "lineage"),
    Edge(FEDERATED, FEDERATED_BASE, "lineage"),
  ) + tuple(extra_edges)
  return ControlledRebuildGraph(nodes, edges)


class InitialLoadScopeTests(unittest.TestCase):
  def test_source_scope_stops_at_rawcore_and_preserves_history(self):
    result = resolve_initial_load_scope(_graph(), source_dataset_ids=(1,))
    self.assertEqual(set(result.affected_dataset_keys), {RAW, STAGE, BASE, HISTORY})
    self.assertEqual(result.root_dataset_keys, (RAW,))
    self.assertEqual(result.incremental_source_input_dataset_keys, (RAW,))
    self.assertEqual(result.incremental_override_dataset_keys, (BASE,))
    self.assertEqual(result.affected_history_dataset_keys, (HISTORY,))
    self.assertEqual(result.required_history_reset_dataset_keys, ())
    self.assertEqual(result.history_compatibility_review_dataset_keys, ())
    self.assertEqual(result.prerequisite_dataset_keys, ())
    self.assertEqual(set(result.full_coverage_required_dataset_keys), {RAW, STAGE, BASE})

  def test_federated_source_without_raw_landing_remains_in_scope(self):
    result = resolve_initial_load_scope(_graph(), source_dataset_ids=(3,))
    self.assertEqual(set(result.affected_dataset_keys), {FEDERATED, FEDERATED_BASE})
    self.assertEqual(result.incremental_source_input_dataset_keys, (FEDERATED,))
    self.assertEqual(result.incremental_override_dataset_keys, (FEDERATED_BASE,))

  def test_bizcore_scope_does_not_override_upstream_sources_or_downstream(self):
    result = resolve_initial_load_scope(_graph(), bizcore_dataset_keys=(BIZ,))
    self.assertEqual(result.affected_dataset_keys, (BIZ,))
    self.assertEqual(result.incremental_override_dataset_keys, (BIZ,))
    self.assertEqual(result.incremental_source_input_dataset_keys, ())
    self.assertEqual(set(result.prerequisite_dataset_keys), {RAW, STAGE, BASE})
    self.assertEqual(set(result.full_coverage_required_dataset_keys), {BASE, BIZ})
    self.assertNotIn(HISTORY, result.scope_dataset_keys)
    self.assertNotIn(FACT, result.scope_dataset_keys)

  def test_source_selection_can_combine_independent_sources_and_bizcore(self):
    result = resolve_initial_load_scope(
      _graph(), source_dataset_ids=(1, 2), bizcore_dataset_keys=(FACT,),
    )
    self.assertEqual(set(result.incremental_override_dataset_keys), {BASE, OTHER, FACT})
    self.assertEqual(set(result.incremental_source_input_dataset_keys), {RAW, OTHER_RAW})
    self.assertNotIn(BIZ, result.affected_dataset_keys)
    self.assertIn(BIZ, result.prerequisite_dataset_keys)

  def test_all_scope_does_not_override_full_datasets_calendars_views_or_history(self):
    graph = _graph()
    result = resolve_initial_load_scope(graph, all_datasets=True)
    self.assertEqual(set(result.affected_dataset_keys), set(graph.by_key))
    self.assertEqual(set(result.incremental_override_dataset_keys), {BASE, OTHER, BIZ, FACT, FEDERATED_BASE})
    self.assertEqual(set(result.incremental_source_input_dataset_keys), {RAW, OTHER_RAW, FEDERATED})
    self.assertEqual(set(result.affected_history_dataset_keys), {HISTORY, OTHER_HISTORY})
    self.assertEqual(result.required_history_reset_dataset_keys, ())
    self.assertNotIn(CALENDAR, result.incremental_override_dataset_keys)
    self.assertNotIn(UNRELATED, result.full_coverage_required_dataset_keys)

  def test_shared_stage_requires_coverage_of_all_inputs_without_hidden_overrides(self):
    graph = _graph(extra_edges=(Edge(OTHER_RAW, STAGE, "lineage"),))
    result = resolve_initial_load_scope(graph, source_dataset_ids=(1,))
    self.assertEqual(set(result.affected_dataset_keys), {RAW, STAGE, BASE, HISTORY})
    self.assertEqual(result.prerequisite_dataset_keys, (OTHER_RAW,))
    self.assertIn(OTHER_RAW, result.full_coverage_required_dataset_keys)
    self.assertNotIn(OTHER_RAW, result.incremental_source_input_dataset_keys)
    self.assertNotIn(OTHER, result.scope_dataset_keys)

  def test_nonincremental_source_and_invalid_choices_are_rejected(self):
    nonincremental = Node("raw.full_source", "table", "full", source_inputs=(Source(4, False),))
    graph = _graph(extra_nodes=(nonincremental,))
    cases = (
      {}, {"source_dataset_ids": (99,)}, {"source_dataset_ids": (4,)},
      {"source_dataset_ids": (0,)}, {"bizcore_dataset_keys": (RAW,)},
      {"bizcore_dataset_keys": (UNRELATED,)}, {"bizcore_dataset_keys": (CALENDAR,)},
      {"bizcore_dataset_keys": (VIEW,)}, {"all_datasets": True, "source_dataset_ids": (1,)},
      {"bizcore_dataset_keys": BIZ}, {"bizcore_dataset_keys": (None,)},
    )
    for kwargs in cases:
      with self.subTest(kwargs=kwargs), self.assertRaises(ControlledRebuildScopeError):
        resolve_initial_load_scope(graph, **kwargs)

  def test_external_only_input_is_not_an_owned_extraction_override(self):
    graph = ControlledRebuildGraph((
      Node("stage.external", "external_passthrough", "full", source_inputs=(Source(7, True),)),
    ), ())
    for kwargs in ({"source_dataset_ids": (7,)}, {"all_datasets": True}):
      with self.subTest(kwargs=kwargs), self.assertRaises(ControlledRebuildScopeError):
        resolve_initial_load_scope(graph, **kwargs)

  def test_no_eligible_global_override_is_not_a_rebuild_request(self):
    graph = ControlledRebuildGraph((Node(UNRELATED, "table", "full"),), ())
    with self.assertRaises(ControlledRebuildScopeError):
      resolve_initial_load_scope(graph, all_datasets=True)

  def test_bizcore_view_input_is_traced_to_retained_table_not_delta_landing(self):
    view = "bizcore.bc_projection"
    target = "bizcore.bc_projection_consumer"
    graph = _graph(
      extra_nodes=(Node(view, "view", "full"), Node(target, "table", "merge")),
      extra_edges=(Edge(BASE, view, "lineage"), Edge(view, target, "lineage")),
    )
    result = resolve_initial_load_scope(graph, bizcore_dataset_keys=(target,))
    self.assertEqual(set(result.full_coverage_required_dataset_keys), {BASE, view, target})
    self.assertNotIn(RAW, result.full_coverage_required_dataset_keys)

  def test_history_input_is_coverage_boundary_not_reconstructible_from_current_base(self):
    graph = _graph(extra_nodes=(Node("bizcore.from_history", "table", "merge"),),
                   extra_edges=(Edge(HISTORY, "bizcore.from_history", "lineage"),))
    result = resolve_initial_load_scope(graph, bizcore_dataset_keys=("bizcore.from_history",))
    self.assertIn(HISTORY, result.full_coverage_required_dataset_keys)
    self.assertNotIn(BASE, result.full_coverage_required_dataset_keys)
    self.assertNotIn(RAW, result.full_coverage_required_dataset_keys)
    self.assertEqual(result.affected_history_dataset_keys, ())


class IdentityRebuildScopeTests(unittest.TestCase):
  def test_identity_change_reaches_all_modeled_consumers_even_reference_only(self):
    result = resolve_identity_rebuild_scope(_graph(), changed_dataset_keys=(BASE,))
    self.assertEqual(set(result.affected_dataset_keys), {BASE, HISTORY, BIZ, FACT, VIEW})
    self.assertEqual(set(result.prerequisite_dataset_keys), {RAW, STAGE})
    self.assertEqual(result.required_history_reset_dataset_keys, (HISTORY,))
    self.assertEqual(result.history_compatibility_review_dataset_keys, ())
    self.assertEqual(result.incremental_override_dataset_keys, ())
    self.assertEqual(result.incremental_source_input_dataset_keys, ())
    self.assertEqual(set(result.full_coverage_required_dataset_keys), {RAW, STAGE, BASE, BIZ, FACT, VIEW})
    self.assertNotIn(OTHER, result.scope_dataset_keys)

  def test_bizcore_identity_rebuild_can_use_retained_rawcore_without_reextracting_source(self):
    result = resolve_identity_rebuild_scope(_graph(), changed_dataset_keys=(BIZ,))
    self.assertEqual(set(result.affected_dataset_keys), {BIZ, FACT, VIEW})
    self.assertEqual(set(result.full_coverage_required_dataset_keys), {BASE, BIZ, FACT, VIEW})
    self.assertNotIn(RAW, result.full_coverage_required_dataset_keys)

  def test_history_blocker_resolves_base_and_consumer_scope(self):
    from_history = resolve_identity_rebuild_scope(_graph(), changed_dataset_keys=(HISTORY,))
    self.assertEqual(set(from_history.root_dataset_keys), {BASE, HISTORY})
    self.assertEqual(from_history.required_history_reset_dataset_keys, (HISTORY,))
    self.assertIn(FACT, from_history.affected_dataset_keys)

  def test_downstream_history_requires_review_not_automatic_reset(self):
    graph = _graph(extra_edges=(Edge(BASE, OTHER, "reference"),))
    result = resolve_identity_rebuild_scope(graph, changed_dataset_keys=(BASE,))
    self.assertEqual(set(result.affected_history_dataset_keys), {HISTORY, OTHER_HISTORY})
    self.assertEqual(result.required_history_reset_dataset_keys, (HISTORY,))
    self.assertEqual(result.history_compatibility_review_dataset_keys, (OTHER_HISTORY,))

  def test_reference_cycle_impact_reaches_fixed_point(self):
    graph = _graph(extra_edges=(Edge(FACT, BASE, "reference"),))
    result = resolve_identity_rebuild_scope(graph, changed_dataset_keys=(BASE,))
    self.assertEqual(set(result.affected_dataset_keys), {BASE, HISTORY, BIZ, FACT, VIEW})

  def test_readiness_only_dependency_does_not_propagate_identity(self):
    graph = _graph(extra_edges=(Edge(BASE, OTHER, "execution_readiness"),))
    result = resolve_identity_rebuild_scope(graph, changed_dataset_keys=(BASE,))
    self.assertNotIn(OTHER, result.affected_dataset_keys)

  def test_nonmanaged_affected_relation_requires_manual_review(self):
    key = "serving.external"
    graph = _graph(extra_nodes=(Node(key, "external_passthrough", "full"),),
                   extra_edges=(Edge(BASE, key, "lineage"),))
    result = resolve_identity_rebuild_scope(graph, changed_dataset_keys=(BASE,))
    self.assertEqual(result.manual_review_dataset_keys, (key,))

  def test_unknown_and_empty_identity_selection_fails_closed(self):
    for keys in ((), ("rawcore.unknown",), (BASE, "rawcore.unknown")):
      with self.subTest(keys=keys), self.assertRaises(ControlledRebuildScopeError):
        resolve_identity_rebuild_scope(_graph(), changed_dataset_keys=keys)


class RebuildGraphTests(unittest.TestCase):
  def test_deterministic_normalized_graph_and_scope(self):
    graph = _graph()
    other = ControlledRebuildGraph(graph.nodes[::-1], graph.edges[::-1] + graph.edges[:1])
    self.assertEqual(graph.fingerprint, other.fingerprint)
    self.assertEqual(
      resolve_initial_load_scope(graph, source_dataset_ids=(1, 2)),
      resolve_initial_load_scope(other, source_dataset_ids=(2, 1, 1)),
    )
    with self.assertRaises(FrozenInstanceError):
      graph.nodes = ()

  def test_graph_fingerprint_binds_source_load_mode_and_dependencies(self):
    graph = _graph()
    changed_nodes = tuple(
      replace(node, source_inputs=(Source(1, False),)) if node.dataset_key == RAW else node
      for node in graph.nodes
    )
    self.assertNotEqual(graph.fingerprint, ControlledRebuildGraph(changed_nodes, graph.edges).fingerprint)
    self.assertNotEqual(graph.fingerprint, _graph(extra_edges=(Edge(BASE, OTHER, "reference"),)).fingerprint)

  def test_missing_dependency_is_not_silently_discarded(self):
    with self.assertRaises(ControlledRebuildScopeError):
      _graph(extra_edges=(Edge("raw.missing", STAGE, "lineage"),))

  def test_missing_history_contract_blocks_graph(self):
    graph = _graph()
    for edges in (tuple(edge for edge in graph.edges if edge.downstream_dataset_key != HISTORY),
                  graph.edges + (Edge(OTHER, HISTORY, "history"),)):
      with self.subTest(edges=edges), self.assertRaises(ControlledRebuildScopeError):
        ControlledRebuildGraph(graph.nodes, edges)

  def test_lineage_cycle_fails_closed(self):
    with self.assertRaises(ControlledRebuildScopeError):
      _graph(extra_edges=(Edge(BASE, RAW, "lineage"),))

  def test_duplicate_inventory_and_conflicting_source_modes_fail_closed(self):
    graph = _graph()
    with self.assertRaises(ControlledRebuildScopeError):
      ControlledRebuildGraph(graph.nodes + (graph.nodes[0],), graph.edges)
    with self.assertRaises(ControlledRebuildScopeError):
      _graph(extra_nodes=(Node("stage.conflicting", "view", "full", source_inputs=(Source(1, False),)),))


def _target(key, pk, *, mode="full", materialization="table", historize=False):
  schema, name = key.split(".", 1)
  return SimpleNamespace(
    pk=pk, target_schema=SimpleNamespace(short_name=schema), target_dataset_name=name,
    incremental_strategy=mode, effective_materialization_type=materialization, historize=historize,
  )


class MetadataGraphAdapterTests(unittest.TestCase):
  def setUp(self):
    self.raw = _target(RAW, 1)
    self.stage = _target(STAGE, 2, materialization="view")
    self.base = _target(BASE, 3, mode="merge", historize=True)
    self.history = _target(HISTORY, 4, mode="historize")
    self.fact = _target(FACT, 5, mode="merge")
    self.other = _target(OTHER, 6, mode="full")
    self.targets = (self.raw, self.stage, self.base, self.history, self.fact, self.other)
    self.links = (
      SimpleNamespace(target_dataset=self.raw, source_dataset=SimpleNamespace(pk=11, incremental=True),
                      upstream_target_dataset=None, active=True),
      SimpleNamespace(target_dataset=self.stage, source_dataset=None, upstream_target_dataset=self.raw, active=True),
      SimpleNamespace(target_dataset=self.base, source_dataset=None, upstream_target_dataset=self.stage, active=True),
      SimpleNamespace(target_dataset=self.other, source_dataset=None, upstream_target_dataset=self.base, active=False),
    )
    self.refs = (
      SimpleNamespace(referenced_dataset=self.base, referencing_dataset=self.fact),
    )

  def graph(self, **overrides):
    def deps(td):
      # A canonical scheduler can still return a legacy inactive input link.
      return {
        2: (SimpleNamespace(upstream=self.raw, reason="lineage_input"),),
        3: (SimpleNamespace(upstream=self.stage, reason="lineage_input"),),
        4: (SimpleNamespace(upstream=self.base, reason="hist_base_ready"),),
        6: (SimpleNamespace(upstream=self.base, reason="lineage_input"),),
      }.get(td.pk, ())

    args = dict(
      targets=self.targets, links=self.links, references=self.refs, calendar_ids=(),
      expected_keys=(RAW, STAGE, BASE, HISTORY, FACT, OTHER),
      dependency_resolver=deps,
      companion_resolver=lambda td: self.history,
      history_base_resolver=lambda td: self.base,
    )
    return _build_graph(**(args | overrides))

  def test_metadata_adapter_keeps_reference_impact_distinct_from_scheduling(self):
    graph = self.graph()
    self.assertIn(Edge(BASE, FACT, "reference"), graph.edges)
    self.assertNotIn(Edge(BASE, FACT, "execution_readiness"), graph.edges)
    self.assertNotIn(Edge(BASE, OTHER, "lineage"), graph.edges)
    self.assertIn(Edge(BASE, OTHER, "execution_readiness"), graph.edges)
    result = resolve_identity_rebuild_scope(graph, changed_dataset_keys=(BASE,))
    self.assertIn(FACT, result.affected_dataset_keys)
    self.assertNotIn(OTHER, result.affected_dataset_keys)

  def test_source_selection_uses_metadata_link_not_dataset_name(self):
    graph = self.graph()
    result = resolve_initial_load_scope(graph, source_dataset_ids=(11,))
    self.assertEqual(set(result.affected_dataset_keys), {RAW, STAGE, BASE, HISTORY})

  def test_inventory_mismatch_and_missing_canonical_history_fail_closed(self):
    for overrides in ({"expected_keys": (RAW,)}, {"companion_resolver": lambda td: None},
                      {"history_base_resolver": lambda td: None}):
      with self.subTest(overrides=overrides), self.assertRaises(ControlledRebuildScopeError):
        self.graph(**overrides)

  def test_inactive_source_input_is_not_silently_used(self):
    link = SimpleNamespace(target_dataset=self.raw, upstream_target_dataset=None, active=True,
                           source_dataset=SimpleNamespace(pk=11, incremental=True, active=False))
    with self.assertRaises(ControlledRebuildScopeError):
      self.graph(links=(link,) + self.links[1:])

  def test_unknown_canonical_dependency_is_not_ignored(self):
    with self.assertRaises(ControlledRebuildScopeError):
      self.graph(dependency_resolver=lambda td: (SimpleNamespace(upstream=self.raw, reason="unknown"),))


def test_build_graph_from_actual_metadata(db, source_dataset_sap_customer, target_schemas):
  """The public adapter includes modeled references without readiness flags."""
  from metadata.architecture.controlled_rebuild_scope import build_controlled_rebuild_graph
  from metadata.architecture.service import ArchitectureStateService
  from metadata.models import TargetDataset, TargetDatasetInput, TargetDatasetReference, TargetSchema

  source = source_dataset_sap_customer
  source.incremental = True
  source.save(update_fields=["incremental"])
  bizcore, _ = TargetSchema.objects.get_or_create(
    short_name="bizcore", defaults={"schema_name": "bizcore", "display_name": "Bizcore"},
  )

  def create(key, schema, **fields):
    return TargetDataset.objects.create(
      target_schema=schema, target_dataset_name=key.split(".", 1)[1], **fields,
    )

  raw = create(RAW, target_schemas["raw"], materialization_type="table")
  stage = create(STAGE, target_schemas["stage"], materialization_type="view")
  base = create(BASE, target_schemas["rawcore"], materialization_type="table",
                incremental_strategy="merge", historize=True, lineage_key="generated:scope_test")
  create(HISTORY, target_schemas["rawcore"], materialization_type="table",
         incremental_strategy="historize", lineage_key=base.lineage_key, is_system_managed=True)
  child = create(FACT, bizcore, materialization_type="table", incremental_strategy="merge")
  TargetDatasetInput.objects.create(target_dataset=raw, source_dataset=source, role="primary")
  TargetDatasetInput.objects.create(target_dataset=stage, upstream_target_dataset=raw, role="primary")
  TargetDatasetInput.objects.create(target_dataset=base, upstream_target_dataset=stage, role="primary")
  TargetDatasetReference.objects.create(
    referenced_dataset=base, referencing_dataset=child,
    default_member_fallback_enabled=False, inferred_members_enabled=False,
  )

  state = ArchitectureStateService().build_current_state()
  graph = build_controlled_rebuild_graph(current_state=state)
  assert Edge(BASE, FACT, "reference") in graph.edges
  assert Edge(BASE, FACT, "execution_readiness") not in graph.edges
  result = resolve_initial_load_scope(graph, source_dataset_ids=(source.pk,))
  assert set(result.affected_dataset_keys) == {RAW, STAGE, BASE, HISTORY}
  assert not result.required_history_reset_dataset_keys
  identity = resolve_identity_rebuild_scope(graph, changed_dataset_keys=(BASE,))
  assert set(identity.affected_dataset_keys) == {BASE, HISTORY, FACT}
  assert identity.required_history_reset_dataset_keys == (HISTORY,)


if __name__ == "__main__":
  unittest.main()
