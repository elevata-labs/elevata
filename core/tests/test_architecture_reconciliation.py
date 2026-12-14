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

from io import StringIO
from types import SimpleNamespace
import json

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError

from metadata.architecture import reconciliation as rec
from metadata.architecture.paths import ArchitectureArtifactContext
from metadata.architecture.state import ArchitectureState, DatasetState, ColumnState
from metadata.architecture.store import ArchitectureStateStore, ArchitectureStateConflict
from metadata.architecture.physical_state import verify_reconciliation_structure, PhysicalArchitectureDiscoveryError
from metadata.rendering.dialects.mssql import MssqlDialect


def _dataset(name, role=""):
  return DatasetState(
    dataset_key=f"raw.{name}", schema_short_name="raw", dataset_name=name,
    materialization_type="table", incremental_strategy="full", historize=False,
    is_hist=False, active=True, column_states=(ColumnState("id", "INTEGER", False, True, system_role=role),),
  )


def _states():
  a, b, c = _dataset("a"), _dataset("b"), _dataset("c")
  return (ArchitectureState(datasets=(a, b), semantic_contract=({"kind": "grain", "dataset": "raw.b"},)),
          ArchitectureState(datasets=(_dataset("a", "business_key"), _dataset("b", "business_key"), c)))


def _review(previous, current, scope):
  return rec.reconciliation_payload(context=ArchitectureArtifactContext("dev", "tstdwh"), previous=previous,
                                    current=current, scope=scope, verified_metadata_fingerprint="evidence")


def test_scope_and_merge_preserve_unselected_contracts_and_semantics():
  previous, current = _states()
  scope = rec.reconciliation_scope(current=current, previous=previous, dataset_keys=["raw.a"])
  result = rec.reconciled_state(previous=previous, current=current, scope=scope)
  assert result.datasets_by_key["raw.a"] == current.datasets_by_key["raw.a"]
  assert result.datasets_by_key["raw.b"] == previous.datasets_by_key["raw.b"]
  assert "raw.c" not in result.datasets_by_key
  assert result.semantic_contract == previous.semantic_contract
  assert rec.reconciliation_scope(current=current, previous=previous, dataset_keys=[], all_recorded=True) == ("raw.a", "raw.b")


def test_confirmation_changes_with_scope_baseline_runtime_or_metadata():
  previous, current = _states()
  review = _review(previous, current, ("raw.a",))
  for alternative in (_review(previous, current, ("raw.b",)), _review(current, current, ("raw.a",)),
                      _review(previous, previous, ("raw.a",)),
                      rec.reconciliation_payload(context=ArchitectureArtifactContext("prod", "tstdwh"),
                        previous=previous, current=current, scope=("raw.a",), verified_metadata_fingerprint="evidence"),
                      rec.reconciliation_payload(context=ArchitectureArtifactContext("dev", "tstdwh"),
                        previous=previous, current=current, scope=("raw.a",), verified_metadata_fingerprint="different")):
    assert review["reconciliation_fingerprint"] != alternative["reconciliation_fingerprint"]


def test_commit_is_scoped_and_audited_and_stale_review_cannot_write(tmp_path, monkeypatch):
  previous, current = _states()
  store = ArchitectureStateStore(tmp_path)
  store.save(previous)
  monkeypatch.setattr(rec.ArchitectureStateService, "build_current_state", lambda self: current)
  scope = ("raw.a",)
  review = _review(previous, current, scope)
  receipt = rec.commit_reconciliation(store=store, previous=previous, current=current,
                                      scope=scope, review=review, reason="Migration independently verified")
  assert receipt.is_file()
  assert json.loads(receipt.read_text(encoding="utf-8"))["operator_reason"] == "Migration independently verified"
  assert store.load() == rec.reconciled_state(previous=previous, current=current, scope=scope)
  saved = store.state_file_path().read_bytes()
  with pytest.raises(ArchitectureStateConflict, match="Recorded Architecture State changed"):
    rec.commit_reconciliation(store=store, previous=previous, current=current,
                              scope=scope, review=review, reason="Stale")
  assert store.state_file_path().read_bytes() == saved


def test_noop_does_not_write_state_or_receipt(tmp_path, monkeypatch):
  previous, _ = _states()
  store = ArchitectureStateStore(tmp_path)
  store.save(previous)
  monkeypatch.setattr(rec.ArchitectureStateService, "build_current_state", lambda self: previous)
  mtime = store.state_file_path().stat().st_mtime_ns
  assert rec.commit_reconciliation(store=store, previous=previous, current=previous,
                                   scope=("raw.a",), review=_review(previous, previous, ("raw.a",)), reason="Verified") is None
  assert store.state_file_path().stat().st_mtime_ns == mtime
  assert not (tmp_path / "reconciliations").exists()


def _physical_target(materialization="table"):
  return SimpleNamespace(target_schema=SimpleNamespace(short_name="rawcore", schema_name="rawcore"),
    target_dataset_name="a", effective_materialization_type=materialization, target_columns=[
      SimpleNamespace(target_column_name="id", datatype="INTEGER", active=True, nullable=False,
        ordinal_position=1, max_length=None, decimal_precision=None, decimal_scale=None, surrogate_expression=None),
      SimpleNamespace(target_column_name="name", datatype="STRING", active=True, nullable=True,
        ordinal_position=2, max_length=50, decimal_precision=None, decimal_scale=None, surrogate_expression=None),
    ])


@pytest.mark.parametrize("kind,materialization,actual_type,nullable,success", [
  ("table", "table", "nvarchar(50)", True, True),
  ("table", "table", "nvarchar(5)", True, False),
  ("table", "table", "nvarchar(50)", None, False),
  ("view", "table", "nvarchar(50)", True, False),
  ("view", "view", "nvarchar(5)", None, True),
  ("view", "view", "int", True, False),
])
def test_positive_catalog_evidence_required(monkeypatch, kind, materialization, actual_type, nullable, success):
  dialect = MssqlDialect()
  monkeypatch.setattr(dialect, "introspect_external_landing", lambda **kw: {
    "table_exists": True, "physical_object_type": kind, "actual_cols_by_norm_name": {
      "id": {"name": "id", "type": "int", "nullable": False},
      "name": {"name": "name", "type": actual_type, "nullable": nullable},
    },
  })
  if success:
    verify_reconciliation_structure(target_dataset=_physical_target(materialization), dialect=dialect, exec_engine=object())
  else:
    with pytest.raises(PhysicalArchitectureDiscoveryError):
      verify_reconciliation_structure(target_dataset=_physical_target(materialization), dialect=dialect, exec_engine=object())


def test_missing_baseline_rejects_existing_relation_outside_scope(monkeypatch):
  _, current = _states()
  td = _physical_target()
  dialect = SimpleNamespace(get_execution_engine=lambda system: object(),
                            introspect_external_landing=lambda **kw: {"table_exists": True})
  monkeypatch.setattr(rec, "_target_dataset_for_state", lambda state: td)
  with pytest.raises(ValueError, match="outside the reconciliation scope"):
    rec.verify_reconciliation_scope(current=current, scope=("raw.a",), dialect=dialect,
                                    target_system=object(), missing_baseline=True)


def test_cli_requires_review_and_exact_confirmation(tmp_path, monkeypatch):
  from metadata.management.commands import elevata_state as cmd
  previous, current = _states()
  store = ArchitectureStateStore(tmp_path)
  store.save(previous)
  monkeypatch.setattr(cmd, "ArchitectureStateStore", lambda **kw: store)
  monkeypatch.setattr(cmd, "load_profile", lambda arg: SimpleNamespace(name="dev"))
  monkeypatch.setattr(cmd, "get_target_system", lambda arg: SimpleNamespace(short_name="tstdwh", type="mssql"))
  monkeypatch.setattr(cmd, "get_active_dialect", lambda arg: object())
  monkeypatch.setattr(cmd, "verify_reconciliation_scope", lambda **kw: "evidence")
  monkeypatch.setattr(rec.ArchitectureStateService, "build_current_state", lambda self: current)
  saved = store.state_file_path().read_bytes()
  out = StringIO()
  call_command("elevata_state", "--reconcile-dataset", "raw.a", stdout=out)
  review, _ = json.JSONDecoder().raw_decode(out.getvalue())
  assert review["reconciliation_fingerprint"] == _review(previous, current, ("raw.a",))["reconciliation_fingerprint"]
  assert store.state_file_path().read_bytes() == saved
  with pytest.raises(CommandError, match="fingerprint changed"):
    call_command("elevata_state", "--reconcile-dataset", "raw.a", "--confirm-reconciliation", "stale", "--reason", "Verified")
  assert store.state_file_path().read_bytes() == saved
  call_command("elevata_state", "--reconcile-dataset", "raw.a", "--confirm-reconciliation",
               review["reconciliation_fingerprint"], "--reason", "Verified", stdout=StringIO())
  assert store.load() == rec.reconciled_state(previous=previous, current=current, scope=("raw.a",))


def test_unsafe_store_option_is_rejected():
  with pytest.raises(CommandError, match="Direct baseline writes"):
    call_command("elevata_state", "--store")
