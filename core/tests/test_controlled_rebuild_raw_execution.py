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
from types import SimpleNamespace
import unittest

from metadata.architecture.controlled_rebuild_raw_execution import (
  ControlledRebuildRawExecution, ControlledRebuildRawExecutionError,
)
from metadata.architecture.controlled_rebuild_planning import propose_initial_load, propose_identity_rebuild
from metadata.architecture.controlled_rebuild_scope import (
  ControlledRebuildGraph, RebuildDatasetNode as Node, RebuildDependencyEdge as Edge,
  RebuildSourceInput as Source,
)
from metadata.architecture.controlled_rebuild_source_coverage import _prepare
from tests.test_rebuild_source_coverage import (
  RAW, STAGE, BASE, BIZ, OTHER_RAW, PLAN_CONTEXT,
  graph, prepared, source_target, result_for, source_resolution, execution_resolution,
)


class RunFixture:
  def __init__(self, *, csv=False, bizcore=False, counts=(100, 100), shared=False):
    self.graph = graph(incremental=not csv, shared=shared)
    self.source, self.target = source_target(kind="csv" if csv else "mssql", incremental=not csv)
    if csv:
      self.proposal = propose_identity_rebuild(self.graph, changed_dataset_keys=(BASE,), **PLAN_CONTEXT)
    elif bizcore:
      self.proposal = propose_initial_load(self.graph, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(BIZ, target_only=True), **PLAN_CONTEXT)
    else:
      self.proposal = propose_initial_load(self.graph, source_dataset_ids=(1,), execution_scope_resolution=source_resolution(self.graph), **PLAN_CONTEXT)
    self.preparation = prepared(self.proposal, self.graph, self.source, self.target)
    self.profile = SimpleNamespace(name="dev")
    self.system = SimpleNamespace(short_name="pgdwh", type="postgres")
    self.counts = counts
    self.calls = []
    self.dialect = SimpleNamespace(render_raw_coverage_counts=lambda **kw: "count")
    self.engine = SimpleNamespace(fetch_all=self.fetch)
    self.context = dict(profile=self.profile, target_system=self.system, engine=self.engine, batch_run_id="batch")

  def fetch(self, sql):
    self.calls.append(("count", sql))
    return [self.counts]

  def create(self, **overrides):
    return ControlledRebuildRawExecution(**(dict(
      proposal=self.proposal, graph=self.graph,
      preparation=self.preparation, current_preparation=self.preparation, **self.context,
    ) | overrides))

  def ingest(self, mode, load_run_id="load"):
    self.calls.append(("ingest", mode))
    c, = self.preparation.raw_contracts
    result = result_for(c, 100)
    if c.acquisition_kind == "RELATIONAL":
      result["load_run_id"] = load_run_id
    return result

  def run(self, gate, *, load_run_id="load", **overrides):
    return gate.execute_raw(**(dict(
      source_dataset=self.source, target_dataset=self.target,
      load_run_id=load_run_id, dialect=self.dialect,
      ingest=lambda mode: self.ingest(mode, load_run_id),
      reload_metadata=lambda: (self.source, self.target),
    ) | overrides))


class ControlledRebuildRawExecutionTests(unittest.TestCase):
  def test_only_successful_fresh_raw_releases_its_downstream_checks(self):
    f = RunFixture()
    gate = f.create()
    for key in (STAGE, BASE):
      with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "Fresh RAW validation required"):
        gate.require_raw_inputs(key)
    f.run(gate)
    self.assertEqual(f.calls, [("ingest", "full"), ("count", "count")])
    for key in (STAGE, BASE):
      gate.require_raw_inputs(key)
    evidence = gate.evidence_for(RAW)
    self.assertEqual(evidence.rows, 100)
    self.assertEqual(evidence.batch_run_id, "batch")
    self.assertEqual(evidence.load_run_id, "load")
    self.assertEqual(len(f.calls), 2)  # No per-consumer count.

  def test_existing_csv_read_is_configured_not_a_full_mode_override(self):
    f = RunFixture(csv=True)
    gate = f.create()
    f.run(gate)
    self.assertEqual(f.calls, [("ingest", "configured"), ("count", "count")])
    gate.require_raw_inputs(BASE)

  def test_wrong_count_never_produces_evidence(self):
    f = RunFixture(counts=(100, 97))
    gate = f.create()
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "Fresh RAW validation failed"):
      f.run(gate)
    self.assertIsNone(gate.evidence_for(RAW))
    with self.assertRaises(ControlledRebuildRawExecutionError):
      gate.require_raw_inputs(BASE)
    self.assertEqual(f.calls, [("ingest", "full"), ("count", "count")])

  def test_original_ingestion_exception_is_not_retried_or_replaced(self):
    f = RunFixture()
    gate = f.create()
    error = RuntimeError("native ingestion failure")
    def fail(mode):
      f.calls.append(("ingest", mode))
      raise error
    with self.assertRaises(RuntimeError) as caught:
      f.run(gate, ingest=fail)
    self.assertIs(caught.exception, error)
    self.assertEqual(f.calls, [("ingest", "full")])
    self.assertIsNone(gate.evidence_for(RAW))

  def test_metadata_drift_before_ingestion_blocks_native_call(self):
    f = RunFixture()
    gate = f.create()
    f.source.portable_static_filter = {"expression": {"value": 2}}
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "no longer valid"):
      f.run(gate)
    self.assertEqual(f.calls, [])

  def test_metadata_drift_after_ingestion_prevents_landing_validation(self):
    f = RunFixture()
    gate = f.create()
    def refresh():
      f.source.portable_static_filter = {"expression": {"value": 2}}
      return f.source, f.target
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "Fresh RAW validation failed"):
      f.run(gate, reload_metadata=refresh)
    self.assertEqual(f.calls, [("ingest", "full")])
    self.assertIsNone(gate.evidence_for(RAW))

  def test_retry_invalidates_earlier_evidence_and_needs_fresh_run_id(self):
    f = RunFixture()
    gate = f.create()
    f.run(gate)
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "fresh load-run ID"):
      f.run(gate)
    self.assertIsNone(gate.evidence_for(RAW))
    self.assertEqual(len(f.calls), 2)
    f.run(gate, load_run_id="new-load")
    self.assertEqual(gate.evidence_for(RAW).load_run_id, "new-load")
    gate.begin_raw_attempt(f.target)
    self.assertIsNone(gate.evidence_for(RAW))

  def test_preparation_drift_or_missing_contract_is_rejected(self):
    f = RunFixture()
    for override in (
      {"current_preparation": replace(f.preparation, proposal_fingerprint="other")},
      {"preparation": replace(f.preparation, raw_contracts=()), "current_preparation": replace(f.preparation, raw_contracts=())},
    ):
      with self.subTest(override=override), self.assertRaises(ControlledRebuildRawExecutionError):
        f.create(**override)
    self.assertEqual(f.calls, [])

  def test_unresolved_shared_raw_input_blocks_before_the_first_read(self):
    f = RunFixture(shared=True)
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "Resolve all source coverage"):
      f.create()
    self.assertEqual(f.calls, [])

  def test_context_and_unplanned_datasets_are_not_interchangeable(self):
    f = RunFixture()
    gate = f.create()
    gate.check_context(**f.context)
    for kwargs in (
      dict(batch_run_id="another"), dict(profile=SimpleNamespace(name="dev")),
      dict(target_system=SimpleNamespace(short_name="pgdwh")), dict(engine=object()),
    ):
      with self.subTest(kwargs=kwargs), self.assertRaises(ControlledRebuildRawExecutionError):
        gate.check_context(**(f.context | kwargs))
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "outside"):
      gate.require_raw_inputs(BIZ)
    f.target.pk = 987
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "identity changed"):
      gate.begin_raw_attempt(f.target)

  def test_bizcore_only_requires_retained_validation_but_does_not_query_raw(self):
    f = RunFixture(bizcore=True)
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "Retained input validation"):
      f.create()
    self.assertEqual(f.calls, [])

  def test_history_reset_checks_base_fresh_raw_dependency(self):
    f = RunFixture(csv=True)
    hist = BASE + "_hist"
    g = ControlledRebuildGraph(
      tuple(replace(node, historize=True) if node.dataset_key == BASE else node for node in f.graph.nodes)
      + (Node(hist, "table", "historize"),),
      f.graph.edges + (Edge(BASE, hist, "history"),),
    )
    proposal = propose_identity_rebuild(
      g, changed_dataset_keys=(BASE,), reset_history_dataset_keys=(hist,), **PLAN_CONTEXT,
    )
    prep = prepared(proposal, g, f.source, f.target)
    gate = f.create(proposal=proposal, graph=g, preparation=prep, current_preparation=prep)
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, RAW):
      gate.require_raw_inputs(hist)
    f.run(gate)
    gate.require_raw_inputs(hist)
    # This gate checks only the fresh RAW input, not authorization of a
    # reset or success of the intervening base load.
    self.assertEqual(len(f.calls), 2)

  def test_independent_source_scope_does_not_require_unrelated_raw(self):
    f = RunFixture()
    other_base = "rawcore.other"
    g = ControlledRebuildGraph(
      f.graph.nodes + (Node(OTHER_RAW, "table", "full", source_inputs=(Source(2, True),)),
                       Node(other_base, "table", "merge")),
      f.graph.edges + (Edge(OTHER_RAW, other_base, "lineage"),),
    )
    other_source, other_target = source_target(name="other", pk=2)
    proposal = propose_initial_load(g, source_dataset_ids=(1, 2), execution_scope_resolution=execution_resolution(
      RAW, OTHER_RAW, STAGE, BASE, other_base, roots=(BASE, other_base),
    ), **PLAN_CONTEXT)
    prep = _prepare(
      proposal=proposal, graph=g, targets_by_key={RAW: f.target, OTHER_RAW: other_target},
      sources_by_id={1: f.source, 2: other_source},
    )
    gate = f.create(proposal=proposal, graph=g, preparation=prep, current_preparation=prep)
    def ingest(mode):
      f.calls.append(("ingest", mode))
      c = gate.raw_contract_for(f.target)
      return result_for(c, 100)
    f.run(gate, ingest=ingest)
    gate.require_raw_inputs(BASE)
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, OTHER_RAW):
      gate.require_raw_inputs(other_base)


def _command_fixture(monkeypatch, f):
  from metadata.management.commands import elevata_load as mod

  stage = SimpleNamespace(pk=233, id=233, target_schema=SimpleNamespace(short_name="stage"),
                          target_dataset_name="orders")
  by_id = {f.target.pk: f.target, stage.pk: stage}
  reads = []
  class Manager:
    def select_related(self, *args):
      return self
    def prefetch_related(self, *args):
      return self
    def get(self, *, pk):
      reads.append(pk)
      return by_id[pk]
  monkeypatch.setattr(mod, "TargetDataset", SimpleNamespace(objects=Manager()))
  monkeypatch.setattr(mod, "calendar_for_dataset", lambda td: None)
  monkeypatch.setattr(mod, "resolve_single_source_dataset_for_raw", lambda td: f.source)
  monkeypatch.setattr(mod, "get_active_dialect", lambda name: f.dialect)

  calls = []
  def ingest(**kwargs):
    calls.append(kwargs)
    return f.ingest(kwargs.get("extraction_mode", "configured"), kwargs["load_run_id"])
  monkeypatch.setattr(mod, "ingest_raw_for_source_dataset", ingest)
  kwargs = dict(
    stdout=None, style=None, target_system=f.system, target_system_engine=f.engine,
    profile=f.profile, dialect=f.dialect, execute=True, no_print=True, debug_plan=False,
    batch_run_id="batch", load_run_id="load",
  )
  return mod, stage, calls, reads, kwargs


def test_command_ordinary_raw_remains_configured_and_does_not_query_coverage(monkeypatch):
  f = RunFixture()
  mod, _, calls, reads, kwargs = _command_fixture(monkeypatch, f)
  # Normal ingestion result must not contain a full-read marker.
  monkeypatch.setattr(mod, "ingest_raw_for_source_dataset",
                      lambda **kw: calls.append(kw) or {"status": "success", "rows_affected": 100})
  result = mod.run_single_target_dataset(target_dataset=f.target, **kwargs)
  assert result["status"] == "success"
  assert "raw_rebuild_coverage" not in result
  assert len(calls) == 1 and "extraction_mode" not in calls[0]
  assert reads == [f.target.pk]
  assert f.calls == []


def test_command_controlled_uses_native_result_before_normalizing(monkeypatch):
  for csv in (False, True):
    f = RunFixture(csv=csv)
    gate = f.create()
    mod, stage, calls, reads, kwargs = _command_fixture(monkeypatch, f)
    blocked = mod.run_single_target_dataset(target_dataset=stage, controlled_rebuild_raw_execution=gate, **kwargs)
    assert blocked["status"] == "error"
    assert not calls and not f.calls
    result = mod.run_single_target_dataset(target_dataset=f.target, controlled_rebuild_raw_execution=gate, **kwargs)
    assert result["status"] == "success"
    assert result["raw_rebuild_coverage"]["rows"] == 100
    assert len(calls) == 1
    if csv:
      assert "extraction_mode" not in calls[0]
    else:
      assert calls[0]["extraction_mode"] == "full"
    assert f.calls == [("ingest", "configured" if csv else "full"), ("count", "count")]
    assert reads == [stage.pk, f.target.pk, f.target.pk]
    gate.require_raw_inputs(BASE)


def test_failed_raw_validation_uses_existing_executor_dependency_failure(monkeypatch):
  import logging
  from metadata.execution.executor import ExecutionPlan, ExecutionPolicy, ExecutionStep, execute_plan
  f = RunFixture(counts=(100, 99))
  gate = f.create()
  mod, stage, calls, reads, kwargs = _command_fixture(monkeypatch, f)
  plan = ExecutionPlan(batch_run_id="batch", steps=[
    ExecutionStep(f.target.pk, RAW, ()), ExecutionStep(stage.pk, STAGE, (RAW,)),
  ])
  attempted = []
  def run_dataset(**step):
    attempted.append(step["target_dataset"].pk)
    return mod.run_single_target_dataset(
      **(kwargs | step), controlled_rebuild_raw_execution=gate,
    )
  results, had_error = execute_plan(
    plan=plan, execution_order=[f.target, stage], policy=ExecutionPolicy(True, 2),
    execute=True, root_td=f.target, root_load_run_id="load", root_load_plan=None,
    run_dataset_fn=run_dataset, logger=logging.getLogger(__name__),
  )
  assert had_error
  assert attempted == [f.target.pk]  # No retry or invocation of the downstream step.
  assert len(calls) == 1
  assert results[0]["status"] == "error"
  assert results[0]["status_reason"] == "controlled_rebuild_raw_validation"
  assert results[1]["status_reason"] == "blocked_by_dependency"
  assert gate.evidence_for(RAW) is None
