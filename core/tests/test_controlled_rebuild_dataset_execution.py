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

from metadata.architecture.controlled_rebuild_dataset_execution import (
  ControlledRebuildDatasetExecution, ControlledRebuildDatasetExecutionError,
)
from metadata.architecture.controlled_rebuild_history_reset import (
  _prepare as prepare_history, ControlledRebuildHistoryResetError,
)
from metadata.architecture.controlled_rebuild_raw_execution import ControlledRebuildRawExecution
from metadata.architecture.controlled_rebuild_source_coverage import _prepare as prepare_source
from tests.test_controlled_rebuild_planning import RAW, STAGE, BASE, HIST, BIZ, execution_resolution
from tests.test_controlled_rebuild_review import ReviewFixture
from tests.test_rebuild_source_coverage import source_target, result_for


class Fixture:
  def __init__(self, *, reset=True):
    self.f = ReviewFixture(selection={
      "source_dataset_ids": (1,), "reset_history_dataset_keys": (HIST,) if reset else (),
      "execution_scope_resolution": execution_resolution(RAW, STAGE, BASE, HIST, roots=(BASE, HIST)),
    })
    self.source, self.target = source_target(name=RAW.split(".", 1)[1])
    self.f.f.targets[RAW] = self.target
    self.f.source = prepare_source(
      proposal=self.f.proposal, graph=self.f.f.graph, targets_by_key={RAW: self.target},
      sources_by_id={self.source.pk: self.source},
    )
    self.review = self.f.review()
    self.calls = []
    self.verified = []
    self.structure_error = None
    self.drop_error = None
    self.create_error = None
    self.recreation_structure_error = None
    self.dependency_error = None
    self.probe_rows = []
    self.engine = SimpleNamespace(execute=self.execute, fetch_all=self.fetch)
    self.dialect = SimpleNamespace(
      render_raw_coverage_counts=lambda **kwargs: "RAW_COUNT",
      render_drop_table_if_exists=self.render_drop,
      render_create_table_if_not_exists=self.render_create,
      render_truncate_table=lambda **kwargs: self.unexpected_truncate(),
      render_quality_row_presence_statement=lambda **kwargs: "PROBE " + kwargs["schema_name"] + "." + kwargs["table_name"],
    )
    self.runtime = dict(profile=self.f.f.profile, target_system=self.f.f.system,
                        engine=self.engine, batch_run_id="batch")
    self.raw = ControlledRebuildRawExecution(
      proposal=self.f.proposal, graph=self.f.f.graph, preparation=self.f.source,
      current_preparation=self.f.source, **self.runtime,
    )
    self.guard = ControlledRebuildDatasetExecution(
      review=self.review, graph=self.f.f.graph, current_history_preparation=self.f.history,
      raw_execution=self.raw, state_reader=lambda td: self.f.f.current.datasets_by_key[
        f"{td.target_schema.short_name}.{td.target_dataset_name}"
      ], verify_structure=self.verify_structure, **self.runtime,
    )

  def verify_structure(self, *, target_dataset, dialect, exec_engine):
    assert dialect is self.dialect and exec_engine is self.engine
    self.verified.append(f"{target_dataset.target_schema.short_name}.{target_dataset.target_dataset_name}")
    if self.structure_error:
      raise self.structure_error
    if len(self.verified) == 3 and self.recreation_structure_error:
      raise self.recreation_structure_error

  def unexpected_truncate(self):
    raise AssertionError("History reset must not truncate or delete rows.")

  def render_drop(self, *, schema, table, cascade):
    assert cascade is False
    return "DROP " + schema + "." + table

  def render_create(self, td):
    return "CREATE " + td.target_schema.schema_name + "." + td.target_dataset_name

  def recreate_table(self, *, target_dataset, execution_dataset_keys):
    assert target_dataset is self.target_for(HIST)
    assert execution_dataset_keys == {RAW, STAGE, BASE, HIST}
    if self.dependency_error:
      raise self.dependency_error
    self.execute(self.render_drop(schema=target_dataset.target_schema.schema_name,
                                 table=target_dataset.target_dataset_name, cascade=False))
    self.execute(self.render_create(target_dataset))

  def prepare(self):
    return prepare_history(
      proposal=self.f.proposal, graph=self.f.f.graph, current_state=self.f.f.current,
      targets_by_key=self.f.f.targets, target_states_by_key=self.f.f.current.datasets_by_key,
    )

  def execute(self, sql):
    self.calls.append(sql)
    if sql.startswith("DROP") and self.drop_error:
      raise self.drop_error
    if sql.startswith("CREATE") and self.create_error:
      raise self.create_error
    return 0

  def fetch(self, sql):
    self.calls.append(sql)
    return [(100, 100)] if sql == "RAW_COUNT" else self.probe_rows

  def target_for(self, key):
    return self.f.f.targets[key]

  def run(self, key, *, status="success", no_reset=False, no_check=False, no_raw=False, wrong_run=False):
    target = self.target_for(key)
    decision = self.review.execution_selection.effective_decisions_by_key[key]
    def invoke(load_id):
      if not no_check:
        self.guard.check_active_attempt(
          target_dataset=target, load_run_id=load_id, impact_decision=decision, **self.runtime,
        )
      self.calls.append(("load", key))
      if key == RAW and status == "success" and not no_raw:
        contract, = self.f.source.raw_contracts
        self.raw.execute_raw(
          source_dataset=self.source, target_dataset=self.target, load_run_id=load_id,
          dialect=self.dialect, ingest=lambda mode: result_for(contract, 100) | {"load_run_id": load_id},
          reload_metadata=lambda: (self.source, self.target),
        )
      if key == HIST and status in {"success", "error"}:
        if self.guard.requires_history_reset(key) and not no_reset:
          self.guard.reset_history_before_load(
            target_dataset=target, load_run_id=load_id, dialect=self.dialect,
            engine=self.engine, resolve_base=lambda target: self.target_for(BASE),
            recreate_table=self.recreate_table,
          )
        self.calls.append("SCD2")
      return {"dataset": key, "status": status, "load_run_id": "wrong" if wrong_run else load_id}
    return self.guard.run_dataset(
      target_dataset=target, impact_decision=decision, load_run_id=key + "-load", run=invoke,
    )

  def run_base(self):
    for key in (RAW, STAGE, BASE):
      outcome = self.run(key)
      assert outcome["status"] == "success", outcome


class ControlledRebuildDatasetExecutionTests(unittest.TestCase):
  def test_explicit_reset_clears_only_history_immediately_before_ordinary_scd2(self):
    f = Fixture()
    f.run_base()
    with self.assertRaisesRegex(ControlledRebuildDatasetExecutionError, HIST):
      f.guard.require_complete()
    result = f.run(HIST)
    f.guard.require_complete()
    self.assertEqual(result["status"], "success")
    self.assertEqual(result["history_reset"]["status"], "cleared")
    self.assertEqual(result["history_reset"]["base_load_run_id"], BASE + "-load")
    self.assertEqual(result["controlled_rebuild_action"], "RESET_HISTORY")
    self.assertEqual(result["history_reset"]["operation"], "DROP_CREATE")
    self.assertEqual(f.review.history_reset_preparation.to_dict()["reset_method"], "DROP_CREATE")
    self.assertEqual(f.verified, [BASE, HIST, HIST])
    self.assertEqual(f.calls, [
      ("load", RAW), "RAW_COUNT", ("load", STAGE), ("load", BASE), ("load", HIST),
      "DROP physical_rawcore." + HIST.split(".", 1)[1],
      "CREATE physical_rawcore." + HIST.split(".", 1)[1],
      "PROBE physical_rawcore." + HIST.split(".", 1)[1], "SCD2",
    ])

  def test_preserve_is_the_existing_scd2_without_any_history_clear_or_probe(self):
    f = Fixture(reset=False)
    self.assertEqual(f.review.history_reset_preparation.reset_contracts, ())
    f.run_base()
    result = f.run(HIST)
    self.assertEqual(result["status"], "success")
    self.assertNotIn("history_reset", result)
    self.assertEqual(result["controlled_rebuild_action"], "PRESERVE_HISTORY")
    self.assertEqual(f.verified, [])
    self.assertEqual(f.calls, [("load", RAW), "RAW_COUNT", ("load", STAGE), ("load", BASE), ("load", HIST), "SCD2"])

  def test_required_derived_load_must_succeed_before_rebuilding_base_or_resetting_history(self):
    for status in ("error", "skipped", "blocked"):
      with self.subTest(status=status):
        f = Fixture()
        f.run(RAW)
        self.assertEqual(f.run(STAGE, status=status)["status"], "error")
        self.assertEqual(f.run(BASE)["status"], "error")
        self.assertEqual(f.run(HIST)["status"], "error")
        self.assertEqual(f.calls, [("load", RAW), "RAW_COUNT", ("load", STAGE)])

  def test_success_without_current_raw_evidence_or_correct_attempt_is_not_coverage(self):
    for options in ({"no_raw": True}, {"no_check": True}, {"wrong_run": True}):
      with self.subTest(options=options):
        f = Fixture()
        self.assertEqual(f.run(RAW, **options)["status"], "error")
        self.assertEqual(f.run(STAGE)["status"], "error")
        self.assertNotIn(("load", STAGE), f.calls)

  def test_history_reset_failure_never_invokes_scd2_or_retries_clear(self):
    f = Fixture()
    f.run_base()
    f.drop_error = RuntimeError("drop failed")
    result = f.run(HIST)
    self.assertEqual(result["status"], "error")
    self.assertEqual(result["history_reset"]["status"], "attempted_unverified")
    self.assertNotIn("SCD2", f.calls)
    before = list(f.calls)
    self.assertEqual(f.run(HIST)["status"], "error")
    self.assertEqual(f.calls, before)

  def test_create_failure_after_drop_is_audited_never_retried(self):
    f = Fixture()
    f.run_base()
    f.create_error = RuntimeError("create failed")
    result = f.run(HIST)
    self.assertEqual(result["status"], "error")
    self.assertEqual(result["history_reset"]["status"], "attempted_unverified")
    self.assertIn("create failed", result["message"])
    self.assertNotIn("SCD2", f.calls)
    self.assertEqual(f.calls[-2:], [
      "DROP physical_rawcore." + HIST.split(".", 1)[1],
      "CREATE physical_rawcore." + HIST.split(".", 1)[1],
    ])
    before = list(f.calls)
    self.assertEqual(f.run(HIST)["status"], "error")
    self.assertEqual(f.calls, before)

  def test_recreation_requires_positive_post_create_catalog_verification(self):
    f = Fixture()
    f.run_base()
    f.recreation_structure_error = ValueError("table not recreated")
    result = f.run(HIST)
    self.assertEqual(result["status"], "error")
    self.assertEqual(result["history_reset"]["status"], "attempted_unverified")
    self.assertIn("recreation verification failed", result["message"])
    self.assertNotIn("SCD2", f.calls)
    self.assertFalse(any(str(c).startswith("PROBE") for c in f.calls))

  def test_dependency_rejection_blocks_drop_create_and_scd2(self):
    f = Fixture()
    f.run_base()
    f.dependency_error = RuntimeError("out-of-scope dependent view")
    result = f.run(HIST)
    self.assertEqual(result["status"], "error")
    self.assertIn("out-of-scope dependent view", result["message"])
    self.assertFalse(any(str(c).startswith(("DROP", "CREATE")) for c in f.calls))
    self.assertNotIn("SCD2", f.calls)

  def test_positive_physical_table_evidence_is_required_before_any_clear(self):
    f = Fixture()
    f.run_base()
    f.structure_error = ValueError("not a managed table")
    result = f.run(HIST)
    self.assertEqual(result["status"], "error")
    self.assertIn("physical verification failed", result["message"])
    self.assertNotIn("history_reset", result)
    self.assertFalse(any(str(c).startswith("DROP") for c in f.calls))
    self.assertNotIn("SCD2", f.calls)

  def test_nonempty_or_missing_probe_blocks_scd2(self):
    for rows in ([(1,)], None):
      with self.subTest(rows=rows):
        f = Fixture()
        f.run_base()
        f.probe_rows = rows
        result = f.run(HIST)
        self.assertEqual(result["status"], "error")
        self.assertEqual(result["history_reset"]["status"], "attempted_unverified")
        self.assertNotIn("SCD2", f.calls)

  def test_scd2_failure_after_clear_is_audited_and_reset_not_repeated(self):
    f = Fixture()
    f.run_base()
    result = f.run(HIST, status="error")
    self.assertEqual(result["status"], "error")
    self.assertEqual(result["history_reset"]["status"], "cleared")
    before = list(f.calls)
    self.assertEqual(f.run(HIST)["status"], "error")
    self.assertEqual(f.calls, before)

  def test_reset_cannot_be_omitted_or_applied_outside_the_active_attempt(self):
    f = Fixture()
    with self.assertRaisesRegex(ControlledRebuildDatasetExecutionError, "Unplanned"):
      f.guard.reset_history_before_load(
        target_dataset=f.target_for(HIST), load_run_id="wrong",
        dialect=f.dialect, engine=f.engine, resolve_base=lambda td: f.target_for(BASE),
        recreate_table=f.recreate_table,
      )
    self.assertEqual(f.calls, [])
    f.run_base()
    self.assertEqual(f.run(HIST, no_reset=True)["status"], "error")
    self.assertTrue(all(not str(call).startswith("DROP") for call in f.calls))

  def test_review_binds_physical_history_base_mapping_and_stale_target_refused(self):
    f = Fixture()
    f.run_base()
    history = f.target_for(HIST)
    history.target_schema.schema_name = "unexpected"
    with self.assertRaises(ControlledRebuildHistoryResetError):
      f.prepare()
    result = f.run(HIST)
    self.assertEqual(result["status"], "error")
    self.assertNotIn(("load", HIST), f.calls)

  def test_physical_base_mapping_changed_after_base_load_blocks_before_clear(self):
    f = Fixture()
    f.run_base()
    f.target_for(BASE).target_schema.schema_name = "unexpected"
    result = f.run(HIST)
    self.assertEqual(result["status"], "error")
    self.assertNotIn("SCD2", f.calls)
    self.assertFalse(any(str(c).startswith("DROP") for c in f.calls))

  def test_bizcore_rebuild_requires_successful_configured_upstream_without_raw_reads(self):
    f = ReviewFixture(selection={"bizcore_dataset_keys": (BIZ,), "execution_scope_resolution":
                                execution_resolution(BASE, BIZ, roots=(BIZ,))})
    review = f.review()
    raw = ControlledRebuildRawExecution(
      proposal=f.proposal, graph=f.f.graph, preparation=f.source,
      current_preparation=f.source, **f.f.runtime,
    )
    guard = ControlledRebuildDatasetExecution(
      review=review, graph=f.f.graph, current_history_preparation=f.history, raw_execution=raw,
      state_reader=lambda td: self.fail("No history metadata read is required"),
      verify_structure=lambda **kwargs: self.fail("No history physical check is required"), **f.f.runtime,
    )
    calls = []
    def run(key, status):
      td = f.f.targets[key]
      decision = review.execution_selection.effective_decisions_by_key[key]
      def invoke(load_id):
        guard.check_active_attempt(target_dataset=td, load_run_id=load_id,
                                   impact_decision=decision, **f.f.runtime)
        calls.append(key)
        return {"dataset": key, "status": status, "load_run_id": load_id}
      return guard.run_dataset(target_dataset=td, impact_decision=decision, load_run_id=None, run=invoke)
    self.assertEqual(run(BIZ, "success")["status"], "error")
    self.assertEqual(run(BASE, "skipped")["status"], "error")
    self.assertEqual(run(BIZ, "success")["status"], "error")
    self.assertEqual(calls, [BASE])
    self.assertEqual(run(BASE, "success")["status"], "success")
    self.assertEqual(run(BIZ, "success")["status"], "success")
    guard.require_complete()
    self.assertEqual(calls, [BASE, BASE, BIZ])

  def test_bad_history_order_rejected_before_review(self):
    with self.assertRaisesRegex(ControlledRebuildHistoryResetError, "processed first"):
      ReviewFixture(selection={"source_dataset_ids": (1,), "reset_history_dataset_keys": (HIST,),
                               "execution_scope_resolution": execution_resolution(RAW, STAGE, HIST, BASE, roots=(BASE, HIST))})

  def test_prepared_reset_contract_change_invalidates_review(self):
    f = Fixture()
    before = f.review
    # Both physical targets change together: logical architecture fingerprint
    # alone would not reveal this, the reset preparation must bind it.
    f.target_for(BASE).target_schema.schema_name = "new_schema"
    f.target_for(HIST).target_schema.schema_name = "new_schema"
    f.f.history = f.prepare()
    current = f.f.review()
    self.assertNotEqual(before.fingerprint, current.fingerprint)
    with self.assertRaisesRegex(ControlledRebuildDatasetExecutionError, "evidence changed"):
      ControlledRebuildDatasetExecution(
        review=before, graph=f.f.f.graph, current_history_preparation=f.f.history,
        raw_execution=f.raw, state_reader=lambda td: None, verify_structure=f.verify_structure, **f.runtime,
      )


def test_existing_single_dataset_runner_resets_before_existing_history_sql(monkeypatch):
  from unittest.mock import Mock
  from metadata.management.commands import elevata_load as mod
  from metadata.execution import load_graph
  from metadata.materialization.policy import MaterializationPolicy

  f = Fixture()
  f.run_base()
  td = f.target_for(HIST)
  td.materialization_type = "table"
  class Manager:
    def select_related(self, *args):
      return self
    def prefetch_related(self, *args):
      return self
    def get(self, *, pk):
      assert pk == td.pk
      return td
  monkeypatch.setattr(mod, "TargetDataset", SimpleNamespace(objects=Manager()))
  monkeypatch.setattr(mod, "calendar_for_dataset", lambda td: None)
  monkeypatch.setattr(mod, "AUTO_PROVISION_TABLES", True)
  monkeypatch.setattr(mod, "load_materialization_policy", lambda: MaterializationPolicy(
    sync_schema_shorts=set(), allow_auto_drop_columns=False, allow_type_alter=False,
  ))
  monkeypatch.setattr(mod, "build_load_run_summary", lambda *args: {
    "mode": "historize", "handle_deletes": False, "historize": False,
  })
  monkeypatch.setattr(mod, "_ensure_target_schema_for_batch", lambda **kw: None)
  monkeypatch.setattr(mod, "ensure_target_table", lambda **kw: None)
  def check_dependencies(**kwargs):
    assert kwargs["td"] is td
    assert kwargs["execution_dataset_keys"] == {RAW, STAGE, BASE, HIST}
    f.calls.append("dependent views checked")
  monkeypatch.setattr(mod, "drop_managed_dependent_views_before_full_refresh", check_dependencies)
  monkeypatch.setattr(mod, "_ensure_load_run_log_table_for_batch", lambda **kw: None)
  monkeypatch.setattr(mod, "warn_if_stage_exec_without_raw", lambda td: None)
  monkeypatch.setattr(mod, "_looks_like_cross_system_sql", lambda *args: False)
  monkeypatch.setattr(mod, "render_load_sql_for_target", lambda *args, **kw: "SCD2 SQL")
  monkeypatch.setattr(mod, "apply_runtime_placeholders", lambda sql, **kw: sql)
  monkeypatch.setattr(mod, "render_controlled_reference_member_sql_for_target", lambda *args: ())
  monkeypatch.setattr(mod, "validate_physical_schema_before_load", lambda **kw: f.calls.append("schema checked"))
  monkeypatch.setattr(load_graph, "resolve_hist_base_for_companion", lambda td: f.target_for(BASE))
  decision = f.review.execution_selection.effective_decisions_by_key[HIST]
  result = f.guard.run_dataset(
    target_dataset=td, impact_decision=decision, load_run_id="history-load",
    run=lambda load_id: mod.run_single_target_dataset(
      stdout=Mock(), style=Mock(), target_dataset=td, target_system=f.runtime["target_system"],
      target_system_engine=f.engine, profile=f.runtime["profile"], dialect=f.dialect,
      execute=True, no_print=True, debug_plan=False, batch_run_id="batch", load_run_id=load_id,
      impact_decision=decision, controlled_rebuild_dataset_execution=f.guard,
    ),
  )
  assert result["status"] == "success", result
  assert result["history_reset"]["status"] == "cleared"
  assert f.calls[-6:] == [
    "schema checked", "dependent views checked",
    "DROP physical_rawcore." + HIST.split(".", 1)[1],
    "CREATE physical_rawcore." + HIST.split(".", 1)[1],
    "PROBE physical_rawcore." + HIST.split(".", 1)[1], "SCD2 SQL",
  ]


def test_strict_history_recreation_preflights_both_ddl_statements_and_never_uses_fallback(monkeypatch):
  from unittest.mock import Mock
  from metadata.management.commands import elevata_load as mod

  f = Fixture()
  td = f.target_for(HIST)
  guard = Mock()
  monkeypatch.setattr(mod, "drop_managed_dependent_views_before_full_refresh", guard)
  monkeypatch.setattr(mod, "AUTO_PROVISION_TABLES", True)
  options = dict(td=td, dialect=f.dialect, exec_engine=f.engine,
                 execution_dataset_keys={RAW, STAGE, BASE, HIST}, require_drop_create=True)
  for attribute in ("render_drop_table_if_exists", "render_create_table_if_not_exists"):
    before = getattr(f.dialect, attribute)
    for value in (None, lambda *args, **kwargs: ""):
      setattr(f.dialect, attribute, value)
      with unittest.TestCase().assertRaises(mod.CommandError):
        mod.recreate_managed_table_for_full_refresh(**options)
      guard.assert_not_called()
      assert f.calls == []
    setattr(f.dialect, attribute, before)

  monkeypatch.setattr(mod, "AUTO_PROVISION_TABLES", False)
  with unittest.TestCase().assertRaises(mod.CommandError):
    mod.recreate_managed_table_for_full_refresh(**options)
  guard.assert_not_called()
  assert f.calls == []
  monkeypatch.setattr(mod, "AUTO_PROVISION_TABLES", True)
  guard.side_effect = mod.CommandError("unmanaged dependent view")
  with unittest.TestCase().assertRaises(mod.CommandError):
    mod.recreate_managed_table_for_full_refresh(**options)
  assert f.calls == []


def test_ordinary_full_refresh_retains_legacy_fallback(monkeypatch):
  from unittest.mock import Mock
  from metadata.management.commands import elevata_load as mod

  f = Fixture()
  dialect = SimpleNamespace(render_truncate_table=lambda **kwargs: "LEGACY REFRESH")
  guard = Mock()
  monkeypatch.setattr(mod, "drop_managed_dependent_views_before_full_refresh", guard)
  mod.recreate_managed_table_for_full_refresh(
    td=f.target_for(BASE), dialect=dialect, exec_engine=f.engine,
    execution_dataset_keys={BASE},
  )
  guard.assert_called_once()
  assert f.calls == ["LEGACY REFRESH"]
