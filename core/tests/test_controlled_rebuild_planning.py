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

from dataclasses import replace
import unittest
from types import SimpleNamespace

from metadata.architecture.controlled_rebuild_planning import (
  propose_identity_rebuild, propose_initial_load,
)
from metadata.architecture.controlled_rebuild_scope import (
  ControlledRebuildGraph, RebuildDatasetNode as Node,
  RebuildDependencyEdge as Edge, RebuildSourceInput as Source, resolve_initial_load_scope,
)

RAW = "raw.raw_csv_products"
STAGE = "stage.stg_csv_products"
BASE = "rawcore.rc_csv_products"
HIST = BASE + "_hist"
OTHER_RAW = "raw.raw_other"
OTHER = "rawcore.rc_other"
OTHER_HIST = OTHER + "_hist"
BIZ = "bizcore.bc_products"
FACT = "bizcore.bc_fact"
VIEW = "serving.v_products"
FULL = "bizcore.bc_full"


def graph(*, incremental=True, extra_nodes=(), extra_edges=()):
  return ControlledRebuildGraph(
    (
      Node(RAW, "table", "full", source_inputs=(Source(1, incremental),)),
      Node(STAGE, "view", "full"),
      Node(BASE, "table", "merge" if incremental else "full", historize=True),
      Node(HIST, "table", "historize"),
      Node(OTHER_RAW, "table", "full", source_inputs=(Source(2, True),)),
      Node(OTHER, "table", "merge", historize=True),
      Node(OTHER_HIST, "table", "historize"),
      Node(BIZ, "table", "merge"),
      Node(FACT, "table", "merge"),
      Node(VIEW, "view", "full"),
      Node(FULL, "table", "full"),
    ) + tuple(extra_nodes),
    (
      Edge(RAW, STAGE, "lineage"), Edge(STAGE, BASE, "lineage"),
      Edge(BASE, HIST, "history"), Edge(OTHER_RAW, OTHER, "lineage"),
      Edge(OTHER, OTHER_HIST, "history"), Edge(BASE, BIZ, "lineage"),
      Edge(BIZ, FACT, "reference"), Edge(FACT, VIEW, "lineage"),
      Edge(BASE, FULL, "lineage"),
    ) + tuple(extra_edges),
  )


def context(**overrides):
  return dict(profile_name="dev", target_system_short="pgdwh", scope_key="all",
              architecture_fingerprint="a" * 64, baseline_fingerprint="b" * 64,
              report_fingerprint="c" * 64) | overrides


def execution_resolution(*keys, roots=None, target_only=False):
  """Test double for the existing runtime resolver; production uses Architecture Control."""
  return SimpleNamespace(
    dependency_mode="target_only" if target_only else "with_dependencies",
    root_dataset_keys=tuple(roots if roots is not None else keys),
    execution_dataset_keys=tuple(keys),
  )


def initial_fixture_resolution(g, *, source_dataset_ids=(), bizcore_dataset_keys=(), all_datasets=False, **ignored):
  # Legacy intent examples supply a fixed synthetic scope matching their
  # selected paths. Separate tests below use exact, differing runtime scopes.
  if bizcore_dataset_keys and len(bizcore_dataset_keys) == 1 and not source_dataset_ids and not all_datasets:
    return execution_resolution(*bizcore_dataset_keys, target_only=True)
  intent = resolve_initial_load_scope(
    g, source_dataset_ids=source_dataset_ids, bizcore_dataset_keys=bizcore_dataset_keys, all_datasets=all_datasets,
  )
  return execution_resolution(*intent.affected_dataset_keys, roots=intent.root_dataset_keys)


def initial(g=None, *, execution_scope_resolution=None, **selection):
  g = g or graph()
  resolution = execution_scope_resolution or initial_fixture_resolution(g, **selection)
  return propose_initial_load(g, **context(), execution_scope_resolution=resolution, **selection)


def identity(g=None, **selection):
  return propose_identity_rebuild(g or graph(), **context(), **selection)


def actions(proposal):
  return {x.dataset_key: x.kind for x in proposal.plan.actions}


def coverage(proposal):
  return {x.dataset_key: x.provision for x in proposal.coverage_requirements}


def reviews(proposal):
  return {(x.dataset_key, x.code) for x in proposal.review_requirements}


class RebuildPlanningTests(unittest.TestCase):
  def test_source_full_extract_and_rebuild_stop_at_rawcore_preserving_history(self):
    proposal = initial(source_dataset_ids=(1,))
    self.assertEqual(actions(proposal), {
      RAW: "FULL_EXTRACT", STAGE: "CONFIGURED_LOAD", BASE: "FULL_REBUILD",
      HIST: "PRESERVE_HISTORY",
    })
    self.assertEqual(coverage(proposal), {
      RAW: "FULL_EXTRACTION", STAGE: "DERIVED", BASE: "DERIVED",
    })
    self.assertIn((RAW, "FULL_EXTRACTION_CAPABILITY_REQUIRED"), reviews(proposal))
    self.assertFalse(proposal.plan.requires_history_reset_approval)

  def test_bizcore_only_does_not_reload_or_override_prerequisites(self):
    proposal = initial(bizcore_dataset_keys=(BIZ,))
    self.assertEqual(actions(proposal), {BIZ: "FULL_REBUILD"})
    self.assertEqual(coverage(proposal), {BASE: "RETAINED_SNAPSHOT", BIZ: "DERIVED"})
    self.assertNotIn(RAW, coverage(proposal))

  def test_bizcore_with_dependencies_keeps_upstream_configured(self):
    resolution = execution_resolution(RAW, STAGE, BASE, HIST, BIZ, roots=(BIZ,))
    proposal = initial(bizcore_dataset_keys=(BIZ,), execution_scope_resolution=resolution)
    self.assertEqual(actions(proposal), {
      RAW: "CONFIGURED_LOAD", STAGE: "CONFIGURED_LOAD", BASE: "CONFIGURED_LOAD",
      HIST: "PRESERVE_HISTORY", BIZ: "FULL_REBUILD",
    })
    self.assertEqual(coverage(proposal), {BASE: "CONFIGURED_MATERIALIZATION", BIZ: "DERIVED"})
    self.assertEqual(proposal.plan.execution_scope_binding.execution_dataset_keys,
                     resolution.execution_dataset_keys)
    self.assertEqual(proposal.plan.execution_scope_binding.root_dataset_keys, (BIZ,))
    self.assertEqual(proposal.plan.execution_scope_binding.dependency_mode, "with_dependencies")
    target_only = initial(bizcore_dataset_keys=(BIZ,))
    self.assertNotEqual(proposal.fingerprint, target_only.fingerprint)
    self.assertEqual(coverage(target_only)[BASE], "RETAINED_SNAPSHOT")

  def test_selected_source_changes_only_its_path_inside_the_existing_scope(self):
    resolution = execution_resolution(RAW, STAGE, BASE, HIST, OTHER_RAW, OTHER, OTHER_HIST, BIZ,
                                      roots=(BIZ, OTHER))
    proposal = initial(source_dataset_ids=(1,), execution_scope_resolution=resolution)
    self.assertEqual(actions(proposal), {
      RAW: "FULL_EXTRACT", STAGE: "CONFIGURED_LOAD", BASE: "FULL_REBUILD", HIST: "PRESERVE_HISTORY",
      OTHER_RAW: "CONFIGURED_LOAD", OTHER: "CONFIGURED_LOAD", OTHER_HIST: "PRESERVE_HISTORY",
      BIZ: "CONFIGURED_LOAD",
    })
    self.assertEqual(coverage(proposal), {RAW: "FULL_EXTRACTION", STAGE: "DERIVED", BASE: "DERIVED"})

  def test_all_eligible_datasets_is_still_limited_by_existing_scope(self):
    proposal = initial(all_datasets=True, execution_scope_resolution=execution_resolution(BIZ, target_only=True))
    self.assertEqual(actions(proposal), {BIZ: "FULL_REBUILD"})
    self.assertEqual(coverage(proposal), {BASE: "RETAINED_SNAPSHOT", BIZ: "DERIVED"})

  def test_explicit_selection_does_not_expand_execution_scope(self):
    with self.assertRaisesRegex(ValueError, "source acquisition"):
      initial(source_dataset_ids=(1,), execution_scope_resolution=execution_resolution(BASE, target_only=True))
    with self.assertRaisesRegex(ValueError, "inside the execution scope"):
      initial(bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(FACT, target_only=True))
    with self.assertRaisesRegex(ValueError, "affected history"):
      initial(source_dataset_ids=(1,), reset_history_dataset_keys=(HIST,),
              execution_scope_resolution=execution_resolution(RAW, STAGE, BASE, roots=(BASE,)))
    proposal = initial(source_dataset_ids=(1,), execution_scope_resolution=execution_resolution(RAW, target_only=True))
    self.assertEqual(actions(proposal), {RAW: "FULL_EXTRACT"})
    self.assertIn((STAGE, "RAW_RELOAD_VIEW_OUTSIDE_SCOPE"), reviews(proposal))

  def test_fingerprint_binds_canonical_execution_order_and_dependency_mode(self):
    first = initial(source_dataset_ids=(1,), execution_scope_resolution=execution_resolution(
      RAW, OTHER_RAW, STAGE, BASE, HIST, OTHER, roots=(BASE, OTHER),
    ))
    second = initial(source_dataset_ids=(1,), execution_scope_resolution=execution_resolution(
      OTHER_RAW, RAW, STAGE, BASE, HIST, OTHER, roots=(BASE, OTHER),
    ))
    self.assertEqual(actions(first), actions(second))
    self.assertNotEqual(first.plan.fingerprint, second.plan.fingerprint)
    one = initial(bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(BIZ))
    target_only = initial(bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(BIZ, target_only=True))
    self.assertEqual(actions(one), actions(target_only))
    self.assertNotEqual(one.plan.fingerprint, target_only.plan.fingerprint)

  def test_invalid_or_stale_scope_cannot_form_operational_plan(self):
    for resolution in (
      execution_resolution(BIZ, BIZ, roots=(BIZ,)),
      execution_resolution(BASE, BIZ, roots=(BIZ,), target_only=True),
      execution_resolution(BIZ, "raw.unknown", roots=(BIZ,)),
      execution_resolution(BIZ, roots=(BASE,)),
    ):
      with self.subTest(resolution=resolution), self.assertRaises(ValueError):
        initial(bizcore_dataset_keys=(BIZ,), execution_scope_resolution=resolution)

  def test_shared_source_not_implicitly_overridden(self):
    g = graph(extra_edges=(Edge(OTHER_RAW, STAGE, "lineage"),))
    proposal = initial(g, source_dataset_ids=(1,), execution_scope_resolution=execution_resolution(
      RAW, OTHER_RAW, STAGE, BASE, HIST, roots=(BASE,),
    ))
    self.assertEqual(actions(proposal)[OTHER_RAW], "CONFIGURED_LOAD")
    self.assertEqual(coverage(proposal)[OTHER_RAW], "UNRESOLVED")
    self.assertNotIn(OTHER, proposal.plan.scope_dataset_keys)

  def test_global_retains_configured_actions_for_full_datasets(self):
    proposal = initial(all_datasets=True)
    self.assertEqual(actions(proposal)[FULL], "CONFIGURED_LOAD")
    self.assertEqual(actions(proposal)[VIEW], "CONFIGURED_LOAD")
    self.assertEqual(actions(proposal)[HIST], "PRESERVE_HISTORY")
    self.assertEqual(actions(proposal)[OTHER_HIST], "PRESERVE_HISTORY")
    self.assertEqual(actions(proposal)[FACT], "FULL_REBUILD")

  def test_global_history_reset_of_full_base_adds_full_coverage(self):
    # No incremental downstream processing needs this full base. A history
    # reset adds its obligation even in an otherwise configured-full path.
    full_raw, full_base = "raw.full_source", "rawcore.rc_full_source"
    full_hist = full_base + "_hist"
    g = graph(extra_nodes=(
      Node(full_raw, "table", "full", source_inputs=(Source(7, False),)),
      Node(full_base, "table", "full", historize=True),
      Node(full_hist, "table", "historize"),
    ), extra_edges=(Edge(full_raw, full_base, "lineage"), Edge(full_base, full_hist, "history")))
    before = initial(g, all_datasets=True)
    after = initial(g, all_datasets=True, reset_history_dataset_keys=(full_hist,))
    self.assertNotIn(full_base, coverage(before))
    self.assertEqual(coverage(after)[full_raw], "CONFIGURED_SOURCE_READ")
    self.assertEqual(coverage(after)[full_base], "DERIVED")
    self.assertEqual(actions(after)[full_hist], "RESET_HISTORY")
    self.assertEqual(after.scope.full_coverage_required_dataset_keys,
                     after.plan.full_coverage_required_dataset_keys)

  def test_csv_identity_rebuild_proposes_configured_source_refresh_not_fake_native_override(self):
    proposal = identity(graph(incremental=False), changed_dataset_keys=(BASE,))
    self.assertEqual(actions(proposal), {
      RAW: "CONFIGURED_LOAD", STAGE: "CONFIGURED_LOAD", BASE: "FULL_REBUILD", HIST: "PRESERVE_HISTORY",
      BIZ: "FULL_REBUILD", FACT: "FULL_REBUILD", FULL: "FULL_REBUILD",
      VIEW: "RECREATE_VIEW",
    })
    self.assertEqual(coverage(proposal)[RAW], "CONFIGURED_SOURCE_READ")
    self.assertIn(RAW, proposal.scope.prerequisite_dataset_keys)
    self.assertEqual(actions(proposal)[STAGE], "CONFIGURED_LOAD")
    self.assertIn((HIST, "HISTORY_RESET_REQUIRED"), reviews(proposal))
    self.assertEqual(proposal.plan.history_reset_dataset_keys, ())

  def test_identity_reset_is_explicit_and_plan_specific(self):
    before = identity(changed_dataset_keys=(BASE,))
    after = identity(changed_dataset_keys=(BASE,), reset_history_dataset_keys=(HIST,))
    self.assertEqual(actions(after)[HIST], "RESET_HISTORY")
    self.assertEqual(after.plan.history_reset_dataset_keys, (HIST,))
    self.assertTrue(after.plan.requires_history_reset_approval)
    self.assertNotIn((HIST, "HISTORY_RESET_REQUIRED"), reviews(after))
    self.assertEqual(actions(after)[RAW], "FULL_EXTRACT")
    self.assertNotEqual(before.plan.fingerprint, after.plan.fingerprint)
    self.assertNotEqual(before.fingerprint, after.fingerprint)

  def test_other_histories_need_review_not_automatic_reset(self):
    g = graph(extra_edges=(Edge(BASE, OTHER, "reference"),))
    proposal = identity(g, changed_dataset_keys=(BASE,), reset_history_dataset_keys=(HIST,))
    self.assertEqual(actions(proposal)[OTHER_HIST], "PRESERVE_HISTORY")
    self.assertIn((OTHER_HIST, "HISTORY_COMPATIBILITY_REQUIRED"), reviews(proposal))

  def test_operational_reset_cannot_extend_scope(self):
    for keys in ((OTHER_HIST,), (BASE,), (HIST, HIST), HIST):
      with self.subTest(keys=keys), self.assertRaises(ValueError):
        initial(source_dataset_ids=(1,), reset_history_dataset_keys=keys)

  def test_history_used_as_input_requires_review_after_reset(self):
    g = graph(extra_edges=(Edge(HIST, BIZ, "lineage"),))
    identity_plan = identity(g, changed_dataset_keys=(BASE,), reset_history_dataset_keys=(HIST,))
    self.assertEqual(coverage(identity_plan)[HIST], "UNRESOLVED")
    self.assertIn((HIST, "RESET_HISTORY_USED_AS_INPUT"), reviews(identity_plan))
    scoped = initial(g, source_dataset_ids=(1,), reset_history_dataset_keys=(HIST,))
    self.assertIn((HIST, "RESET_HISTORY_CONSUMER_OUTSIDE_SCOPE"), reviews(scoped))
    self.assertNotIn(BIZ, actions(scoped))

  def test_federated_full_source_override_cannot_be_satisfied_by_configured_view(self):
    g = ControlledRebuildGraph(
      (Node(STAGE, "view", "full", source_inputs=(Source(1, True),)),
       Node(BASE, "table", "merge")),
      (Edge(STAGE, BASE, "lineage"),),
    )
    proposal = initial(g, source_dataset_ids=(1,))
    self.assertEqual(coverage(proposal)[STAGE], "UNRESOLVED")
    self.assertIn((STAGE, "FULL_EXTRACTION_PATH_UNSUPPORTED"), reviews(proposal))
    self.assertNotIn("FULL_EXTRACT", actions(proposal).values())

  def test_ambiguous_raw_source_does_not_propose_native_extraction(self):
    g = graph()
    nodes = tuple(replace(node, source_inputs=(Source(1, True), Source(3, True)))
                  if node.dataset_key == RAW else node for node in g.nodes)
    proposal = initial(ControlledRebuildGraph(nodes, g.edges), source_dataset_ids=(1,))
    self.assertEqual(coverage(proposal)[RAW], "UNRESOLVED")
    self.assertNotEqual(actions(proposal)[RAW], "FULL_EXTRACT")
    self.assertIn((RAW, "RAW_SOURCE_CONTRACT_UNRESOLVED"), reviews(proposal))

  def test_identity_bizcore_uses_retained_rawcore(self):
    proposal = identity(changed_dataset_keys=(BIZ,))
    self.assertEqual(actions(proposal), {
      BIZ: "FULL_REBUILD", FACT: "FULL_REBUILD", VIEW: "RECREATE_VIEW",
    })
    self.assertEqual(coverage(proposal)[BASE], "RETAINED_SNAPSHOT")

  def test_proposal_fingerprint_canonical_and_target_bound(self):
    g = graph()
    first = initial(g, source_dataset_ids=(1, 2))
    second = initial(ControlledRebuildGraph(g.nodes[::-1], g.edges[::-1]),
                     source_dataset_ids=(2, 1))
    self.assertEqual(first.to_dict(), second.to_dict())
    self.assertEqual(first.to_dict()["proposal_fingerprint"], first.fingerprint)
    third = propose_initial_load(g, source_dataset_ids=(1, 2),
                                 execution_scope_resolution=initial_fixture_resolution(g, source_dataset_ids=(1, 2)),
                                 **context(target_system_short="dwh"))
    self.assertNotEqual(first.fingerprint, third.fingerprint)


  def test_fingerprint_binds_exact_selected_source_even_on_shared_path(self):
    g = ControlledRebuildGraph(
      (Node(STAGE, "view", "full", source_inputs=(Source(1, True), Source(2, True))),
       Node(BASE, "table", "merge")),
      (Edge(STAGE, BASE, "lineage"),),
    )
    first = initial(g, source_dataset_ids=(1,))
    second = initial(g, source_dataset_ids=(2,))
    self.assertEqual(first.plan.fingerprint, second.plan.fingerprint)
    self.assertNotEqual(first.fingerprint, second.fingerprint)


  def test_normal_raw_reload_does_not_assume_out_of_scope_views_survive(self):
    direct_view = "bizcore.direct_raw"
    child_view = "serving.direct_raw_projection"
    g = graph(
      extra_nodes=(Node(direct_view, "view", "full"), Node(child_view, "view", "full")),
      extra_edges=(Edge(RAW, direct_view, "lineage"), Edge(direct_view, child_view, "lineage")),
    )
    for proposal in (
      initial(g, source_dataset_ids=(1,)),
      identity(g, changed_dataset_keys=(BASE,)),
    ):
      self.assertEqual(actions(proposal)[STAGE], "CONFIGURED_LOAD")
      for key in (direct_view, child_view):
        self.assertNotIn(key, actions(proposal))
        self.assertIn((key, "RAW_RELOAD_VIEW_OUTSIDE_SCOPE"), reviews(proposal))

  def test_raw_view_dependency_check_stops_at_materialized_table(self):
    g = graph(extra_edges=(Edge(BASE, VIEW, "lineage"),))
    proposal = initial(g, source_dataset_ids=(1,))
    self.assertNotIn((VIEW, "RAW_RELOAD_VIEW_OUTSIDE_SCOPE"), reviews(proposal))
