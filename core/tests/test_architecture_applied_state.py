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

from metadata.architecture.applied_state import (
  applied_dataset_keys, merge_applied_architecture_state,
)
from metadata.architecture.state import ArchitectureState, DatasetState
from metadata.architecture.diff import diff_architecture_states


def _dataset(key, strategy="full"):
  schema, name = key.split(".", 1)
  return DatasetState(
    dataset_key=key, schema_short_name=schema, dataset_name=name,
    materialization_type="view" if schema == "serving" else "table",
    incremental_strategy=strategy, historize=False, is_hist=False, active=True,
  )


def test_scoped_calendar_execution_preserves_pending_serving_addition():
  prior = ArchitectureState(datasets=(_dataset("bizcore.existing"),))
  current = ArchitectureState(datasets=(
    _dataset("bizcore.existing"), _dataset("bizcore.calendar", "append"),
    _dataset("serving.Calendar"),
  ))
  saved = merge_applied_architecture_state(
    previous_state=prior, current_state=current, dataset_keys={"bizcore.calendar"},
  )
  assert set(saved.datasets_by_key) == {"bizcore.existing", "bizcore.calendar"}
  changes = diff_architecture_states(saved, current).dataset_changes
  assert [(c.dataset_key, c.change_type) for c in changes] == [
    ("serving.Calendar", "DATASET_ADDED"),
  ]


def test_scoped_execution_preserves_unrelated_changes_and_retirements():
  prior = ArchitectureState(datasets=(
    _dataset("bizcore.a"), _dataset("bizcore.b"), _dataset("serving.retired"),
  ))
  current = ArchitectureState(datasets=(
    _dataset("bizcore.a", "merge"), _dataset("bizcore.b", "merge"),
  ))
  saved = merge_applied_architecture_state(
    previous_state=prior, current_state=current, dataset_keys={"bizcore.a"},
  )
  assert saved.datasets_by_key["bizcore.a"].incremental_strategy == "merge"
  assert saved.datasets_by_key["bizcore.b"].incremental_strategy == "full"
  assert "serving.retired" in saved.datasets_by_key


def test_applied_keys_exclude_unexecuted_outcomes():
  assert applied_dataset_keys([
    {"dataset": "bizcore.a", "status": "success"},
    {"dataset": "serving.b", "status": "skipped", "kind": "impact_reuse",
     "status_reason": "execution_impact_reuse"},
    {"dataset": "serving.c", "status": "error"},
    {"dataset": "serving.d", "status": "skipped", "kind": "blocked"},
  ]) == {"bizcore.a", "serving.b"}


def _calendar_contract(key):
  return {"kind": "calendar", "key": key, "dataset": key}


def test_approved_retirements_are_independent_of_full_physical_outcome_coverage():
  retired = {"bizcore.test_calendar", "serving.Test Calendar"}
  prior = ArchitectureState(datasets=(
    _dataset("bizcore.a"), _dataset("raw.external"),
    _dataset("bizcore.test_calendar"), _dataset("serving.Test Calendar"),
  ), semantic_contract=(_calendar_contract("bizcore.test_calendar"),))
  current = ArchitectureState(datasets=(
    _dataset("bizcore.a", "merge"), _dataset("raw.external"),
  ))
  saved = merge_applied_architecture_state(
    previous_state=prior, current_state=current, dataset_keys={"bizcore.a"},
    complete_scope=True, retired_dataset_keys=retired,
  )
  assert saved == current
  assert not diff_architecture_states(saved, current).has_changes()


def test_retirement_does_not_advance_unapplied_contracts_or_unrelated_retirement():
  prior = ArchitectureState(datasets=(
    _dataset("bizcore.a"), _dataset("bizcore.b"),
    _dataset("bizcore.retired"), _dataset("serving.retired"),
  ), semantic_contract=(_calendar_contract("bizcore.retired"),))
  current = ArchitectureState(datasets=(
    _dataset("bizcore.a", "merge"), _dataset("bizcore.b", "merge"),
    _dataset("serving.added"),
  ))
  saved = merge_applied_architecture_state(
    previous_state=prior, current_state=current, dataset_keys={"bizcore.a"},
    retired_dataset_keys={"bizcore.retired"},
  )
  assert saved.datasets_by_key["bizcore.a"].incremental_strategy == "merge"
  assert saved.datasets_by_key["bizcore.b"].incremental_strategy == "full"
  assert set(saved.datasets_by_key) == {"bizcore.a", "bizcore.b", "serving.retired"}
  assert saved.semantic_contract == ()


def test_full_dataset_coverage_does_not_implicitly_apply_retirement():
  prior = ArchitectureState(datasets=(_dataset("bizcore.a"), _dataset("serving.retired")))
  current = ArchitectureState(datasets=(_dataset("bizcore.a", "merge"),))
  saved = merge_applied_architecture_state(
    previous_state=prior, current_state=current, dataset_keys={"bizcore.a"},
    complete_scope=True,
  )
  assert "serving.retired" in saved.datasets_by_key
  assert saved.datasets_by_key["bizcore.a"] == current.datasets_by_key["bizcore.a"]


def test_retirement_rejects_nonremoved_dataset():
  import pytest
  state = ArchitectureState(datasets=(_dataset("bizcore.a"),))
  with pytest.raises(ValueError, match="not a removed dataset"):
    merge_applied_architecture_state(
      previous_state=state, current_state=state, dataset_keys={"bizcore.a"},
      retired_dataset_keys={"bizcore.a"},
    )


def test_approved_retirement_binds_both_architecture_and_semantic_snapshots():
  from dataclasses import replace
  from types import SimpleNamespace
  import pytest
  from metadata.architecture.applied_state import approved_retirement_selection

  previous = ArchitectureState(datasets=(_dataset("bizcore.a"), _dataset("bizcore.retired")))
  current = ArchitectureState(datasets=(_dataset("bizcore.a"),))
  report = SimpleNamespace(
    migration_actions=(SimpleNamespace(action_type="RETIRE_DATASET", strategy="METADATA_ONLY",
                                        dataset_key="bizcore.retired"),),
    policy_decisions=(SimpleNamespace(action_type="RETIRE_DATASET", status="METADATA_ONLY",
                                       dataset_key="bizcore.retired"),),
    previous_fingerprint=previous.fingerprint,
    current_fingerprint=current.fingerprint,
  )
  with pytest.raises(ValueError, match="requires a matching approved"):
    approved_retirement_selection(report=report, previous_state=previous,
                                  current_state=current, approval_id=None)
  selection = approved_retirement_selection(report=report, previous_state=previous,
                                            current_state=current, approval_id="approved")
  assert selection.dataset_keys == ("bizcore.retired",)
  selection.validate(previous_state=previous, current_state=current)
  with pytest.raises(ValueError, match="changed since retirement approval"):
    selection.validate(previous_state=previous, current_state=replace(
      current, semantic_contract=(_calendar_contract("bizcore.a"),),
    ))
  with pytest.raises(ValueError, match="changed since retirement approval"):
    selection.validate(previous_state=None, current_state=current)



def test_first_scoped_execution_records_only_successful_contracts(tmp_path):
  from metadata.architecture.store import ArchitectureStateStore

  calendar_key = "bizcore.calendar"
  serving_key = "serving.Calendar"
  unrelated_key = "bizcore.unrelated"
  calendar = _calendar_contract(calendar_key)
  dimension = {"kind": "dimension", "key": "dim-calendar", "dataset": serving_key,
               "calendar": calendar_key}
  current = ArchitectureState(datasets=(
    _dataset(calendar_key, "append"), _dataset(unrelated_key), _dataset(serving_key),
  ), semantic_contract=(calendar, dimension))
  store = ArchitectureStateStore(base_path=tmp_path)
  assert store.load() is None
  saved = merge_applied_architecture_state(
    previous_state=store.load(), current_state=current,
    dataset_keys=applied_dataset_keys([{"dataset": calendar_key, "status": "success"}]),
  )
  store.save(saved)
  recorded = store.load()
  assert recorded == saved
  assert set(recorded.datasets_by_key) == {calendar_key}
  assert recorded.semantic_contract == (calendar,)
  assert recorded.fingerprint != current.fingerprint
  assert {(c.dataset_key, c.change_type) for c in
          diff_architecture_states(recorded, current).dataset_changes} == {
    (serving_key, "DATASET_ADDED"), (unrelated_key, "DATASET_ADDED"),
  }
  next_state = merge_applied_architecture_state(
    previous_state=recorded, current_state=current, dataset_keys={serving_key},
  )
  assert set(next_state.datasets_by_key) == {calendar_key, serving_key}
  assert next_state.semantic_contract == (calendar, dimension)
  assert [(c.dataset_key, c.change_type) for c in
          diff_architecture_states(next_state, current).dataset_changes] == [
    (unrelated_key, "DATASET_ADDED"),
  ]
  final_state = merge_applied_architecture_state(
    previous_state=next_state, current_state=current, dataset_keys={unrelated_key},
  )
  assert final_state == current


def test_first_full_execution_with_external_skip_does_not_claim_external_contract():
  current = ArchitectureState(datasets=(
    _dataset("bizcore.a"), _dataset("raw.external"),
  ))
  keys = applied_dataset_keys([
    {"dataset": "bizcore.a", "status": "success"},
    {"dataset": "raw.external", "status": "skipped", "kind": "ingestion",
     "status_reason": "external_ingest"},
  ])
  saved = merge_applied_architecture_state(
    previous_state=None, current_state=current, dataset_keys=keys, complete_scope=True,
  )
  assert set(saved.datasets_by_key) == {"bizcore.a"}
  assert [(c.dataset_key, c.change_type) for c in
          diff_architecture_states(saved, current).dataset_changes] == [
    ("raw.external", "DATASET_ADDED"),
  ]


def test_first_scoped_fact_load_does_not_adopt_unapplied_dimension_or_model():
  fact_key = "serving.Fact"
  dim_key = "serving.Dimension"
  dimension = {"kind": "dimension", "key": "dimension", "dataset": dim_key}
  domain = {"kind": "domain", "key": "domain"}
  model = {"kind": "model", "key": "model", "fact_dataset": fact_key,
           "domain": "domain", "relationships": [{"dimension": "dimension"}]}
  current = ArchitectureState(datasets=(_dataset(dim_key), _dataset(fact_key)),
                              semantic_contract=(dimension, domain, model))
  first = merge_applied_architecture_state(
    previous_state=None, current_state=current, dataset_keys={fact_key},
  )
  assert set(first.datasets_by_key) == {fact_key}
  assert first.semantic_contract == ()
  second = merge_applied_architecture_state(
    previous_state=first, current_state=current, dataset_keys={dim_key},
  )
  assert second.semantic_contract == (dimension,)
  final = merge_applied_architecture_state(
    previous_state=second, current_state=current, dataset_keys={fact_key},
  )
  assert final == current


def test_concurrent_disjoint_applied_scopes_merge_against_reviewed_baseline(tmp_path):
  from concurrent.futures import ThreadPoolExecutor
  from threading import Barrier
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateStore

  a, b = "rawcore.a", "rawcore.b"
  initial = ArchitectureState(datasets=(_dataset(a), _dataset(b)))
  desired = ArchitectureState(datasets=(_dataset(a, "merge"), _dataset(b, "merge")))
  store = ArchitectureStateStore(tmp_path)
  store.save(initial)
  barrier = Barrier(2)

  def apply(key):
    barrier.wait(timeout=10)
    persist_applied_architecture_state(
      store=ArchitectureStateStore(tmp_path), expected_state=initial,
      current_state=desired, dataset_keys={key}, relevant_dataset_keys={key},
    )

  with ThreadPoolExecutor(max_workers=2) as pool:
    futures = [pool.submit(apply, key) for key in (a, b)]
    for future in futures:
      future.result(timeout=40)
  assert store.load() == desired


def test_concurrent_applied_scope_rejects_stale_dependency(tmp_path):
  import pytest
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateConflict, ArchitectureStateStore

  a, b = "rawcore.a", "rawcore.b"
  initial = ArchitectureState(datasets=(_dataset(a), _dataset(b)))
  latest = ArchitectureState(datasets=(_dataset(a, "merge"), _dataset(b)))
  desired = ArchitectureState(datasets=(_dataset(a), _dataset(b, "merge")))
  store = ArchitectureStateStore(tmp_path)
  store.save(latest)
  before = store.state_file_path().read_bytes()
  with pytest.raises(ArchitectureStateConflict, match="rawcore.a"):
    persist_applied_architecture_state(
      store=store, expected_state=initial, current_state=desired,
      dataset_keys={b}, relevant_dataset_keys={a, b},
    )
  assert store.state_file_path().read_bytes() == before


def test_concurrent_applied_scope_rejects_overlapping_change(tmp_path):
  import pytest
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateConflict, ArchitectureStateStore

  key = "rawcore.a"
  initial = ArchitectureState(datasets=(_dataset(key),))
  latest = ArchitectureState(datasets=(_dataset(key, "merge"),))
  store = ArchitectureStateStore(tmp_path)
  store.save(latest)
  with pytest.raises(ArchitectureStateConflict, match=key):
    persist_applied_architecture_state(
      store=store, expected_state=initial, current_state=latest,
      dataset_keys={key}, relevant_dataset_keys={key},
    )
  assert store.load() == latest


def test_applied_state_cannot_recreate_disappeared_baseline(tmp_path):
  import pytest
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateConflict, ArchitectureStateStore

  key = "rawcore.a"
  initial = ArchitectureState(datasets=(_dataset(key),))
  store = ArchitectureStateStore(tmp_path)
  with pytest.raises(ArchitectureStateConflict, match="disappeared"):
    persist_applied_architecture_state(
      store=store, expected_state=initial, current_state=initial,
      dataset_keys={key}, relevant_dataset_keys={key},
    )
  assert not store.state_file_path().exists()


def test_applied_state_does_not_overwrite_unreadable_baseline(tmp_path):
  import pytest
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateConflict, ArchitectureStateStore

  key = "rawcore.a"
  store = ArchitectureStateStore(tmp_path)
  store.state_file_path().write_text("{invalid", encoding="utf-8")
  with pytest.raises(ArchitectureStateConflict, match="unreadable"):
    persist_applied_architecture_state(
      store=store, expected_state=None,
      current_state=ArchitectureState(datasets=(_dataset(key),)),
      dataset_keys={key}, relevant_dataset_keys={key}, initial_scope_verified=True,
    )
  assert store.state_file_path().read_text(encoding="utf-8") == "{invalid"


def test_verified_initial_disjoint_scopes_preserve_first_contract(tmp_path):
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateStore

  a, b = "rawcore.a", "rawcore.b"
  desired = ArchitectureState(datasets=(_dataset(a), _dataset(b)))
  store = ArchitectureStateStore(tmp_path)
  for key in (a, b):
    persist_applied_architecture_state(
      store=store, expected_state=None, current_state=desired,
      dataset_keys={key}, relevant_dataset_keys={key}, initial_scope_verified=True,
    )
  assert store.load() == desired


def test_applied_state_rejects_concurrent_semantic_change(tmp_path):
  import pytest
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateConflict, ArchitectureStateStore

  a, b = "bizcore.a", "bizcore.b"
  initial = ArchitectureState(datasets=(_dataset(a), _dataset(b)))
  latest = ArchitectureState(datasets=initial.datasets, semantic_contract=(_calendar_contract(a),))
  desired = ArchitectureState(datasets=(_dataset(a), _dataset(b, "merge")))
  store = ArchitectureStateStore(tmp_path)
  store.save(latest)
  with pytest.raises(ArchitectureStateConflict, match="changed during execution"):
    persist_applied_architecture_state(
      store=store, expected_state=initial, current_state=desired,
      dataset_keys={b}, relevant_dataset_keys={b},
    )
  assert store.load() == latest


def test_applied_state_idempotent_commit_does_not_write(tmp_path, monkeypatch):
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateStore

  key = "rawcore.a"
  initial = ArchitectureState(datasets=(_dataset(key),))
  store = ArchitectureStateStore(tmp_path)
  store.save(initial)

  def unexpected_write(*args, **kwargs):
    raise AssertionError("An unchanged applied contract must not rewrite the baseline.")

  monkeypatch.setattr(store, "save_file", unexpected_write)
  assert persist_applied_architecture_state(
    store=store, expected_state=initial, current_state=initial,
    dataset_keys={key}, relevant_dataset_keys={key},
  ) == (initial, initial)

def test_identity_rebuild_preserves_pending_semantic_review(tmp_path):
  from dataclasses import replace
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.report_builder import build_architecture_change_report
  from metadata.architecture.store import ArchitectureStateStore
  from tests.test_controlled_rebuild_policy import BASE, HIST, OTHER, graph, csv_states, policy

  old, new = csv_states(graph())
  old = replace(old, semantic_contract=({"kind": "grain", "dataset": OTHER, "name": "Before"},))
  new = replace(new, semantic_contract=({"kind": "grain", "dataset": OTHER, "name": "After"},))
  store = ArchitectureStateStore(tmp_path)
  for complete_scope, keys in (
      (True, set(new.datasets_by_key)), (False, {BASE, HIST}),
  ):
    store.save(old)
    _, applied = persist_applied_architecture_state(
      store=store, expected_state=old, current_state=new, dataset_keys=keys,
      relevant_dataset_keys=keys, complete_scope=complete_scope, allow_rebase=False,
      preserve_semantic_contract=True,
    )
    assert applied == store.load()
    assert applied.datasets_by_key[BASE] == new.datasets_by_key[BASE]
    assert applied.datasets_by_key[HIST] == new.datasets_by_key[HIST]
    assert applied.semantic_contract == old.semantic_contract
    report = build_architecture_change_report(
      previous_state=applied, current_state=new, policy=policy(),
    )
    assert report.semantic_has_changes
    assert report.has_changes
    assert not report.is_blocked
    assert not report.column_changes

  # A subsequent ordinary approved load can apply the pending semantic state.
  prior = store.load()
  _, applied = persist_applied_architecture_state(
    store=store, expected_state=prior, current_state=new,
    dataset_keys=set(new.datasets_by_key), relevant_dataset_keys=set(new.datasets_by_key),
    complete_scope=True,
  )
  assert applied == new


def test_identity_semantic_preservation_does_not_allow_stale_baseline(tmp_path):
  import pytest
  from dataclasses import replace
  from metadata.architecture.applied_state import persist_applied_architecture_state
  from metadata.architecture.store import ArchitectureStateConflict, ArchitectureStateStore

  key = "rawcore.a"
  old = ArchitectureState(datasets=(_dataset(key),))
  new = ArchitectureState(datasets=(_dataset(key, "merge"),))
  latest = replace(old, semantic_contract=({"kind": "grain", "dataset": key, "name": "Concurrent"},))
  store = ArchitectureStateStore(tmp_path)
  store.save(latest)
  with pytest.raises(ArchitectureStateConflict):
    persist_applied_architecture_state(
      store=store, expected_state=old, current_state=new, dataset_keys={key},
      relevant_dataset_keys={key}, allow_rebase=False, preserve_semantic_contract=True,
    )
  assert store.load() == latest
