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
from unittest.mock import patch

from metadata.architecture.controlled_rebuild_planning import (
  propose_initial_load, propose_initial_load_for_scope, propose_identity_rebuild,
)
from metadata.architecture.controlled_rebuild_scope import (
  RebuildDatasetNode as Node, RebuildDependencyEdge as Edge,
)
from metadata.architecture.controlled_rebuild_retained_coverage import (
  RetainedCoverageError, RetainedCoveragePreparation, retained_requirements, _prepare, _verify,
)
from metadata.architecture.controlled_rebuild_raw_execution import (
  ControlledRebuildRawExecution, ControlledRebuildRawExecutionError,
)
from metadata.architecture.controlled_rebuild_source_coverage import _prepare as prepare_source
from tests.test_controlled_rebuild_planning import (
  RAW, BASE, HIST, OTHER, OTHER_RAW, BIZ, FACT, graph, context, initial_fixture_resolution, execution_resolution,
)
from tests.test_controlled_rebuild_policy import state


def change_dataset(snapshot, key, **overrides):
  return replace(snapshot, datasets=tuple(
    replace(ds, **overrides) if ds.dataset_key == key else ds for ds in snapshot.datasets
  ))


class Fixture:
  def __init__(self, *, g=None, selection=None, previous=None, current=None, identity=False):
    self.graph = g or graph()
    self.current = current if current is not None else state(self.graph)
    self.previous = previous if previous is not None else self.current
    plan_context = context(
      architecture_fingerprint=self.current.fingerprint, baseline_fingerprint=self.previous.fingerprint,
    )
    propose = propose_identity_rebuild if identity else propose_initial_load
    selection = dict(selection or {"bizcore_dataset_keys": (BIZ,)})
    if not identity and "execution_scope_resolution" not in selection:
      selection["execution_scope_resolution"] = initial_fixture_resolution(self.graph, **selection)
    self.proposal = propose(self.graph, **selection, **plan_context)
    self.targets = {
      node.dataset_key: SimpleNamespace(
        pk=index+1, target_dataset_name=node.dataset_key.split(".", 1)[1], active=True,
        target_schema=SimpleNamespace(short_name=node.layer, schema_name="physical_" + node.layer),
        effective_materialization_type=node.materialization_type,
      )
      for index, node in enumerate(self.graph.nodes)
    }
    self.profile = SimpleNamespace(name="dev")
    self.system = SimpleNamespace(short_name="pgdwh", type="postgres")
    self.engine = object()
    self.runtime = dict(profile=self.profile, target_system=self.system, engine=self.engine, batch_run_id="batch")
    self.verified_keys = []
    self.dialect = object()

  def prepare(self, **overrides):
    return _prepare(**(dict(
      proposal=self.proposal, graph=self.graph, current_state=self.current, recorded_state=self.previous,
      targets_by_key=self.targets, target_states_by_key=self.current.datasets_by_key,
    ) | overrides))

  def verify_structure(self, *, target_dataset, dialect, exec_engine):
    assert dialect is self.dialect
    assert exec_engine is self.engine
    self.verified_keys.append(f"{target_dataset.target_schema.short_name}.{target_dataset.target_dataset_name}")

  def verify(self, preparation=None, **overrides):
    preparation = preparation if preparation is not None else self.prepare()
    return _verify(**(dict(
      proposal=self.proposal, preparation=preparation, current_preparation=self.prepare(),
      targets_by_key=self.targets, dialect=self.dialect, verify_structure=self.verify_structure, **self.runtime,
    ) | overrides))

  def raw_preparation(self):
    return prepare_source(proposal=self.proposal, graph=self.graph, targets_by_key={}, sources_by_id={})


class RetainedCoverageTests(unittest.TestCase):
  def test_bizcore_only_accepts_current_applied_rawcore_extent_no_data_reads(self):
    f = Fixture()
    prep = f.prepare()
    self.assertEqual(retained_requirements(f.proposal), {BASE: "RETAINED_SNAPSHOT"})
    self.assertEqual(prep.unresolved_retained_requirements, ())
    contract, = prep.retained_contracts
    self.assertEqual(contract.dataset_key, BASE)
    self.assertEqual(contract.schema_name, "physical_rawcore")
    self.assertEqual(contract.dataset_fingerprint, f.current.datasets_by_key[BASE].fingerprint)
    self.assertEqual(f.verified_keys, [])  # Planning is metadata-only.
    evidence = f.verify(prep)
    self.assertEqual(f.verified_keys, [BASE])
    self.assertEqual(evidence.verified_contracts, (contract,))
    self.assertEqual(evidence.to_dict()["batch_run_id"], "batch")
    self.assertNotIn("engine", evidence.to_dict())
    evidence.require_for_execution(proposal=f.proposal, **f.runtime)
    # No row count is needed (including an empty but valid retained table).
    # Our target engine deliberately provides no data-query API.

  def test_two_retained_inputs_both_checked_exactly_once(self):
    g = graph(extra_edges=(Edge(OTHER, BIZ, "lineage"), Edge(BIZ, FACT, "lineage")))
    f = Fixture(g=g, selection={"bizcore_dataset_keys": (BIZ,)})
    self.assertEqual(retained_requirements(f.proposal), {BASE: "RETAINED_SNAPSHOT", OTHER: "RETAINED_SNAPSHOT"})
    f.verify()
    self.assertEqual(f.verified_keys, sorted((BASE, OTHER)))

  def test_persisted_bizcore_itself_can_be_a_retained_input(self):
    g = graph(extra_edges=(Edge(BIZ, FACT, "lineage"),))
    f = Fixture(g=g, selection={"bizcore_dataset_keys": (FACT,)})
    self.assertEqual(retained_requirements(f.proposal), {BIZ: "RETAINED_SNAPSHOT"})
    f.verify()
    self.assertEqual(f.verified_keys, [BIZ])

  def test_retained_history_is_a_distinct_persisted_boundary(self):
    g = graph(extra_edges=(Edge(HIST, BIZ, "lineage"),))
    f = Fixture(g=g)
    self.assertEqual(retained_requirements(f.proposal)[HIST], "RETAINED_HISTORY")
    f.verify()
    self.assertEqual(f.verified_keys, sorted((BASE, HIST)))

  def test_preserved_history_as_input_can_be_checked_but_not_reset_as_retained(self):
    g = graph(extra_edges=(Edge(HIST, BIZ, "lineage"),))
    f = Fixture(g=g, selection={"changed_dataset_keys": (BASE,)}, identity=True)
    self.assertEqual(retained_requirements(f.proposal), {HIST: "RETAINED_HISTORY"})
    self.assertEqual([a.kind for a in f.proposal.plan.actions if a.dataset_key == HIST], ["PRESERVE_HISTORY"])
    f.verify()
    self.assertEqual(f.verified_keys, [HIST])
    reset = Fixture(g=g, selection={"changed_dataset_keys": (BASE,), "reset_history_dataset_keys": (HIST,)},
                    identity=True)
    self.assertNotIn(HIST, retained_requirements(reset.proposal))

  def test_no_retained_obligation_for_simple_source_scope(self):
    f = Fixture(selection={"source_dataset_ids": (1,)})
    prep = f.prepare(recorded_state=None)
    self.assertEqual(prep.retained_contracts, ())
    self.assertEqual(prep.unresolved_retained_requirements, ())
    f.verify(prep)
    self.assertEqual(f.verified_keys, [])

  def test_missing_baseline_is_not_replaced_by_physical_discovery(self):
    f = Fixture()
    prep = f.prepare(recorded_state=None)
    issue, = prep.unresolved_retained_requirements
    self.assertEqual((issue.dataset_key, issue.code), (BASE, "RECORDED_BASELINE_REQUIRED"))
    self.assertEqual(prep.retained_contracts, ())
    with self.assertRaises(RetainedCoverageError):
      f.verify(prep, current_preparation=prep)
    self.assertEqual(f.verified_keys, [])

  def test_not_applied_and_changed_contract_are_not_retained(self):
    g = graph()
    current = state(g)
    absent = replace(current, datasets=tuple(ds for ds in current.datasets if ds.dataset_key != BASE))
    changed = change_dataset(current, BASE, column_states=())
    for baseline, code in ((absent, "RETAINED_CONTRACT_NOT_APPLIED"), (changed, "RETAINED_CONTRACT_CHANGED")):
      with self.subTest(code=code):
        f = Fixture(g=g, previous=baseline, current=current)
        prep = f.prepare()
        self.assertEqual(prep.unresolved_retained_requirements[0].code, code)
        with self.assertRaises(RetainedCoverageError):
          f.verify(prep)
        self.assertEqual(f.verified_keys, [])

  def test_unknown_legacy_column_contract_blocks(self):
    g = graph()
    current = state(g)
    col, = current.datasets_by_key[BASE].column_states
    current = change_dataset(current, BASE, column_states=(replace(col, unknown_contract_fields=("max_length",)),))
    f = Fixture(g=g, current=current)
    self.assertEqual(f.prepare().unresolved_retained_requirements[0].code, "RETAINED_CONTRACT_UNVERIFIED")

  def test_stale_recorded_state_or_current_state_fingerprint_fails_closed(self):
    f = Fixture()
    for override in (
      {"recorded_state": change_dataset(f.previous, OTHER, active=False)},
      {"current_state": change_dataset(f.current, OTHER, active=False)},
    ):
      with self.subTest(override=override), self.assertRaisesRegex(RetainedCoverageError, "changed"):
        f.prepare(**override)

  def test_physical_mapping_changes_between_review_and_verification(self):
    f = Fixture()
    prep = f.prepare()
    f.targets[BASE].target_schema.schema_name = "unexpected_schema"
    with self.assertRaisesRegex(RetainedCoverageError, "changed"):
      f.verify(prep)
    self.assertEqual(f.verified_keys, [])

  def test_target_metadata_matches_current_state_not_just_name(self):
    f = Fixture()
    stale = dict(f.current.datasets_by_key)
    stale[BASE] = replace(stale[BASE], active=False)
    self.assertEqual(f.prepare(target_states_by_key=stale).unresolved_retained_requirements[0].code,
                     "RETAINED_METADATA_CHANGED_OR_UNAVAILABLE")
    f.targets[BASE].effective_materialization_type = "view"
    self.assertEqual(f.prepare().unresolved_retained_requirements[0].code,
                     "RETAINED_METADATA_CHANGED_OR_UNAVAILABLE")

  def test_retained_raw_or_stage_delta_is_not_a_persisted_business_extent(self):
    stage_table = "stage.table_input"
    g = graph(extra_nodes=(Node(stage_table, "table", "full"),),
              extra_edges=(Edge(stage_table, BIZ, "lineage"), Edge(OTHER_RAW, BIZ, "lineage")))
    f = Fixture(g=g)
    prep = f.prepare()
    self.assertEqual({issue.dataset_key: issue.code for issue in prep.unresolved_retained_requirements},
                     {OTHER_RAW: "UNSUPPORTED_RETAINED_INPUT", stage_table: "UNSUPPORTED_RETAINED_INPUT"})
    with self.assertRaises(RetainedCoverageError):
      f.verify(prep)
    self.assertEqual(f.verified_keys, [])  # Do not partially verify an unresolved plan.

  def test_physical_failure_returns_no_evidence(self):
    f = Fixture()
    def physical_failure(**kwargs):
      raise ValueError("table unavailable")
    with self.assertRaisesRegex(RetainedCoverageError, "table unavailable"):
      f.verify(verify_structure=physical_failure)

  def test_incomplete_preparation_is_rejected_even_when_fingerprints_match(self):
    f = Fixture()
    forged = RetainedCoveragePreparation(f.proposal.fingerprint, (), ())
    with self.assertRaisesRegex(RetainedCoverageError, "all required inputs"):
      f.verify(forged, current_preparation=forged)

  def test_runtime_evidence_cannot_be_replayed_on_other_engine_or_batch(self):
    f = Fixture()
    evidence = f.verify()
    for override in (
      {"engine": object()}, {"batch_run_id": "other"},
      {"target_system": SimpleNamespace(short_name="other", type="postgres")},
      {"target_system": SimpleNamespace(short_name="pgdwh", type="mssql")},
      {"profile": SimpleNamespace(name="other")},
    ):
      with self.subTest(override=override), self.assertRaisesRegex(RetainedCoverageError, "does not belong"):
        evidence.require_for_execution(proposal=f.proposal, **(f.runtime | override))
    missing = replace(evidence, verified_contracts=())
    with self.assertRaises(RetainedCoverageError):
      missing.require_for_execution(proposal=f.proposal, **f.runtime)

  def test_combined_gate_requires_retained_evidence_before_raw_or_dataset_activity(self):
    f = Fixture()
    prep = f.raw_preparation()
    args = dict(proposal=f.proposal, graph=f.graph, preparation=prep, current_preparation=prep, **f.runtime)
    with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "Retained input validation"):
      ControlledRebuildRawExecution(**args)
    evidence = f.verify()
    gate = ControlledRebuildRawExecution(**args, retained_evidence=evidence)
    self.assertIs(gate.retained_evidence, evidence)
    gate.require_raw_inputs(BIZ)
    self.assertIsNone(gate.evidence_for(RAW))
    with self.assertRaises(ControlledRebuildRawExecutionError):
      ControlledRebuildRawExecution(**(args | {"batch_run_id": "another"}), retained_evidence=evidence)

  def test_scope_change_blocks_before_source_or_retained_verification(self):
    f = Fixture()
    module = "metadata.architecture.controlled_rebuild_raw_execution"
    args = dict(proposal=f.proposal, graph=f.graph, preparation=f.raw_preparation(), **f.runtime)
    with patch(module + ".prepare_rebuild_source_coverage") as source, patch(
      module + ".verify_retained_rebuild_coverage",
    ) as retained:
      with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "scope changed"):
        ControlledRebuildRawExecution.from_current_metadata(
          **args, execution_scope_resolution=execution_resolution(BASE, BIZ, roots=(BIZ,)),
        )
      with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "requires the existing"):
        ControlledRebuildRawExecution.from_current_metadata(**args)
      source.assert_not_called()
      retained.assert_not_called()

  def test_factory_verifies_retained_inputs_before_returning_gate(self):
    f = Fixture()
    raw = f.raw_preparation()
    retained = f.prepare()
    args = dict(proposal=f.proposal, graph=f.graph, preparation=raw,
                execution_scope_resolution=f.proposal.plan.execution_scope_binding, **f.runtime)
    module = "metadata.architecture.controlled_rebuild_raw_execution"
    with patch(module + ".prepare_rebuild_source_coverage", return_value=raw), patch(
      module + ".verify_retained_rebuild_coverage", side_effect=lambda **kw: f.verify(kw["preparation"]),
    ) as verify:
      with self.assertRaisesRegex(ControlledRebuildRawExecutionError, "preparation is required"):
        ControlledRebuildRawExecution.from_current_metadata(**args)
      gate = ControlledRebuildRawExecution.from_current_metadata(**args, retained_preparation=retained)
      verify.assert_called_once()
      self.assertEqual(f.verified_keys, [BASE])
      self.assertEqual(gate.retained_evidence.verified_contracts, retained.retained_contracts)


def test_retained_input_reads_target_specific_recorded_state_and_existing_catalog(db, monkeypatch, target_schemas):
  import pytest
  from metadata.architecture.controlled_rebuild_scope import build_controlled_rebuild_graph
  from metadata.architecture.control import ArchitectureControlScope
  from metadata.architecture.execution_preview import resolve_architecture_execution_scope
  from metadata.architecture.controlled_rebuild_retained_coverage import (
    prepare_retained_rebuild_coverage, verify_retained_rebuild_coverage,
  )
  from metadata.architecture.paths import ArchitectureArtifactContext
  from metadata.architecture.service import ArchitectureStateService
  from metadata.architecture.store import ArchitectureStateStore
  from metadata.models import TargetColumn, TargetDataset, TargetDatasetInput, TargetSchema
  from metadata.rendering.dialects.mssql import MssqlDialect
  import metadata.rendering.dialects as dialects

  bizcore, _ = TargetSchema.objects.get_or_create(
    short_name="bizcore", defaults={"schema_name": "bizcore", "display_name": "Bizcore"},
  )
  base = TargetDataset.objects.create(
    target_schema=target_schemas["rawcore"], target_dataset_name="retained_base",
    materialization_type="table", incremental_strategy="merge", historize=False,
  )
  biz = TargetDataset.objects.create(
    target_schema=bizcore, target_dataset_name="retained_consumer",
    materialization_type="table", incremental_strategy="merge",
  )
  for td in (base, biz):
    TargetColumn.objects.create(
      target_dataset=td, target_column_name="id", datatype="INTEGER", nullable=False,
      ordinal_position=1, active=True,
    )
  TargetDatasetInput.objects.create(target_dataset=biz, upstream_target_dataset=base, role="primary")

  current = ArchitectureStateService().build_current_state()
  g = build_controlled_rebuild_graph(current_state=current)
  runtime = ArchitectureArtifactContext("dev", "pgdwh")
  store = ArchitectureStateStore(context=runtime)
  store.save(current)
  before = store.state_file_path().read_bytes()
  control_scope = ArchitectureControlScope.from_target_dataset(biz)
  ctx = context(architecture_fingerprint=current.fingerprint, baseline_fingerprint=current.fingerprint)
  ctx.pop("scope_key")
  proposal = propose_initial_load_for_scope(
    g, control_scope=control_scope, no_deps=True, bizcore_dataset_keys=("bizcore.retained_consumer",),
    **ctx,
  )
  with_dependencies = propose_initial_load_for_scope(
    g, control_scope=control_scope, no_deps=False, bizcore_dataset_keys=("bizcore.retained_consumer",),
    **ctx,
  )
  canonical = resolve_architecture_execution_scope(control_scope, no_deps=False)
  assert with_dependencies.plan.execution_scope_binding.execution_dataset_keys == canonical.execution_dataset_keys
  assert with_dependencies.plan.execution_scope_binding.root_dataset_keys == canonical.root_dataset_keys
  assert {action.dataset_key: action.kind for action in with_dependencies.plan.actions} == {
    "rawcore.retained_base": "CONFIGURED_LOAD", "bizcore.retained_consumer": "FULL_REBUILD",
  }
  assert retained_requirements(with_dependencies) == {}
  assert prepare_retained_rebuild_coverage(
    proposal=with_dependencies, graph=g, current_state=current,
  ).retained_contracts == ()
  prep = prepare_retained_rebuild_coverage(proposal=proposal, graph=g, current_state=current)
  assert prep.unresolved_retained_requirements == ()
  contract, = prep.retained_contracts
  assert contract.dataset_key == "rawcore.retained_base" and contract.target_dataset_id == base.pk

  # A different target context cannot adopt the first target's baseline.
  other = propose_initial_load_for_scope(
    g, control_scope=control_scope, no_deps=True,
    bizcore_dataset_keys=("bizcore.retained_consumer",), **(ctx | {"target_system_short": "other"}),
  )
  missing = prepare_retained_rebuild_coverage(proposal=other, graph=g, current_state=current)
  assert missing.unresolved_retained_requirements[0].code == "RECORDED_BASELINE_REQUIRED"

  dialect = MssqlDialect()
  calls = []
  catalog = {
    "table_exists": True, "physical_object_type": "table",
    "actual_cols_by_norm_name": {"id": {"name": "id", "type": "int", "nullable": False}},
  }
  def introspect(**kwargs):
    calls.append(kwargs)
    return catalog
  monkeypatch.setattr(dialect, "introspect_external_landing", introspect)
  monkeypatch.setattr(dialects, "get_active_dialect", lambda name: dialect)
  engine = object()  # Metadata verification must not attempt data queries.
  kwargs = dict(
    proposal=proposal, preparation=prep, profile=SimpleNamespace(name="dev"),
    target_system=SimpleNamespace(short_name="pgdwh", type="mssql"), engine=engine, batch_run_id="batch",
  )
  evidence = verify_retained_rebuild_coverage(**kwargs)
  assert len(calls) == 1 and calls[0]["exec_engine"] is engine
  assert calls[0]["table_name"] == base.target_dataset_name
  assert evidence.verified_contracts == prep.retained_contracts
  assert store.state_file_path().read_bytes() == before
  for change in ({"table_exists": False}, {"physical_object_type": "view"},
                 {"actual_cols_by_norm_name": {}}):
    with monkeypatch.context() as m:
      m.setattr(dialect, "introspect_external_landing", lambda **kw: catalog | change)
      with pytest.raises(RetainedCoverageError, match="Retained input verification failed"):
        verify_retained_rebuild_coverage(**kwargs)
  assert store.state_file_path().read_bytes() == before
