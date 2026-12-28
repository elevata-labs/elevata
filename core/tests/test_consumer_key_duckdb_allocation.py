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

import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

from metadata.architecture.store import ArchitectureStateStore
from metadata.architecture.service import ArchitectureStateService
from metadata.architecture.consumer_key_serving import (
  ConsumerKeyServingContractError, qualified_consumer_key_state_bindings,
  project_consumer_key_serving_state, published_mapping_keys,
)
from metadata.rendering.dialects.dialect_factory import get_active_dialect
from metadata.rendering.dialects.duckdb_consumer_keys import DuckDBConsumerKeyAllocator
from metadata.services.consumer_key_allocation import (
  ConsumerKeyAllocationError, allocate_duckdb_consumer_keys, refresh_duckdb_consumer_keys_for_owner,
)
from metadata.services.consumer_key_allocation_state import ConsumerKeyAllocationStateStore
from metadata.services.consumer_key_physical import build_consumer_key_physical_preview
from tests.test_consumer_key_planning import (
  graph, configured, register_current, direct_key, dimension_for, relate, column,
)


@pytest.fixture
def warehouse(graph, tmp_path, monkeypatch):
  duckdb = pytest.importorskip("duckdb")
  monkeypatch.setenv("ELEVATA_KEYMAP_SCHEMA_NAME", "keymap")
  monkeypatch.setenv("ELEVATA_META_SCHEMA_NAME", "meta")
  register_current()
  dialect = get_active_dialect("duckdb")
  physical = build_consumer_key_physical_preview(dialect=dialect)
  mapping = physical["mappings"][0]
  path = tmp_path / "warehouse.duckdb"
  engine = dialect.get_execution_engine(SimpleNamespace(short_name="cktest", security={"connection_string": str(path)}))
  q = dialect.quote_ident
  owner = mapping["owner"]
  owner_sql = f"{q(mapping['owner_schema_name'])}.{q(owner['dataset_name'])}"
  key_sql = q(owner["column_name"])
  target_sql = f"{q(mapping['schema_name'])}.{q(mapping['table_name'])}"
  with duckdb.connect(str(path)) as conn:
    conn.execute(f"CREATE SCHEMA {q(mapping['owner_schema_name'])}")
    conn.execute(f"CREATE TABLE {owner_sql} ({key_sql} VARCHAR)")
    conn.executemany(f"INSERT INTO {owner_sql} VALUES (?)", [("b" * 64,), ("d" * 64,)])
  state_path = tmp_path / "allocation_state.json"

  def sql(statement, params=()):
    with duckdb.connect(str(path)) as conn:
      return conn.execute(statement, list(params)).fetchall()

  def preflight(*, initialize=False):
    return allocate_duckdb_consumer_keys(dialect=dialect, engine=engine,
      target_system_short="cktest", initialize=initialize, state_path=state_path)

  def execute(report, *, initialize=False):
    return allocate_duckdb_consumer_keys(dialect=dialect, engine=engine,
      target_system_short="cktest", initialize=initialize, execute=True,
      expected_fingerprint=report["fingerprint"], state_path=state_path)

  def exists():
    return sql("SELECT count(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
      (mapping["schema_name"], mapping["table_name"]))[0][0] == 1

  def rows():
    return sql(f"SELECT hash_key, consumer_key FROM {target_sql} ORDER BY consumer_key")

  try:
    yield SimpleNamespace(dialect=dialect, engine=engine, mapping=mapping, physical=physical,
      path=path, state_path=state_path, owner_sql=owner_sql, key_sql=key_sql, target_sql=target_sql,
      architecture_store=ArchitectureStateStore(base_path=tmp_path / "architecture"),
      owner_dataset_id=graph[1].target_dataset_id,
      sql=sql, preflight=preflight, execute=execute, exists=exists, rows=rows)
  finally:
    engine.close()


def initialize(w):
  report = w.preflight(initialize=True)
  assert report["status"] == "ready", report
  assert report["new_hash_count"] == 2
  result = w.execute(report, initialize=True)
  assert result["status"] == "applied", result
  return result


def test_preflight_initialize_append_retain_and_idempotent(warehouse):
  w = warehouse
  report = w.preflight()
  assert report["status"] == "blocked"
  assert not w.exists()
  assert not w.state_path.exists()
  report = w.preflight(initialize=True)
  assert report["status"] == "ready", report
  assert not w.exists()
  assert not w.state_path.exists()
  result = w.execute(report, initialize=True)
  assert result["allocated_count"] == 2
  assert w.rows() == [("b" * 64, 1), ("d" * 64, 2)]
  state = json.loads(w.state_path.read_text())
  assert state["pending"] is None
  assert state["mappings"][w.mapping["mapping_key"]]["evidence"]["max_consumer_key"] == "2"
  # A lexicographically earlier hash must not renumber old rows.
  w.sql(f"INSERT INTO {w.owner_sql} VALUES (?), (?)", ("a" * 64, "c" * 64))
  report = w.preflight()
  assert report["status"] == "ready", report
  assert report["new_hash_count"] == 2
  result = w.execute(report)
  assert result["allocated_count"] == 2
  assert w.rows() == [("b" * 64, 1), ("d" * 64, 2), ("a" * 64, 3), ("c" * 64, 4)]
  # No longer published owner values retain their already allocated IDs.
  w.sql(f"DELETE FROM {w.owner_sql} WHERE {w.key_sql} = ?", ("b" * 64,))
  report = w.preflight()
  assert report["status"] == "no_changes"
  assert w.execute(report)["status"] == "no_changes"
  assert len(w.rows()) == 4
  configured(False)
  assert w.preflight()["status"] == "disabled"
  assert len(w.rows()) == 4
  configured()
  assert w.preflight()["status"] == "no_changes"


def test_stale_review_does_not_create_mapping(warehouse):
  w = warehouse
  report = w.preflight(initialize=True)
  w.sql(f"INSERT INTO {w.owner_sql} VALUES (?)", ("a" * 64,))
  with pytest.raises(ConsumerKeyAllocationError, match="plan changed"):
    w.execute(report, initialize=True)
  assert not w.exists()
  assert not w.state_path.exists()


@pytest.mark.parametrize("damage", ["drop", "truncate", "edit"])
def test_lost_or_changed_mapping_blocks_even_with_initialize(warehouse, damage):
  w = warehouse
  initialize(w)
  if damage == "drop":
    w.sql(f"DROP TABLE {w.target_sql}")
  elif damage == "truncate":
    w.sql(f"DELETE FROM {w.target_sql}")
  else:
    # Preserve both row count and high water: the content digest must detect it.
    w.sql(f"UPDATE {w.target_sql} SET hash_key = ? WHERE consumer_key=1", ("a" * 64,))
  report = w.preflight(initialize=True)
  assert report["status"] == "blocked", report
  assert "recover" in report["issues"][0]["reason"].lower()
  assert w.execute(report, initialize=True)["status"] == "blocked"
  if damage == "drop":
    assert not w.exists()


def test_unknown_existing_mapping_must_not_be_adopted(warehouse):
  w = warehouse
  w.sql(w.physical["schema_creation_ddl"])
  w.sql(w.mapping["table_creation_ddl"])
  result = w.preflight(initialize=True)
  assert result["status"] == "blocked"
  assert "no matching allocation evidence" in result["issues"][0]["reason"]
  assert w.rows() == []


@pytest.mark.parametrize("bad_value", [None, "invalid", "b" * 64])
def test_invalid_or_duplicate_source_identity_stops_before_writes(warehouse, bad_value):
  w = warehouse
  w.sql(f"INSERT INTO {w.owner_sql} VALUES (?)", (bad_value,))
  report = w.preflight(initialize=True)
  assert report["status"] == "blocked"
  assert not w.exists()
  assert not w.state_path.exists()


def test_exception_after_warehouse_mutation_rolls_back_and_marks_pending(warehouse, monkeypatch):
  w = warehouse
  preview = w.preflight(initialize=True)
  original = DuckDBConsumerKeyAllocator.apply_mapping
  def fail_after_write(self, *args, **kwargs):
    original(self, *args, **kwargs)
    raise RuntimeError("simulated failure prior to commit")
  monkeypatch.setattr(DuckDBConsumerKeyAllocator, "apply_mapping", fail_after_write)
  with pytest.raises(RuntimeError, match="simulated failure"):
    w.execute(preview, initialize=True)
  assert not w.exists()
  assert json.loads(w.state_path.read_text())["pending"] is not None
  assert w.preflight(initialize=True)["status"] == "blocked"


def test_recorded_state_is_bound_to_physical_target_and_tamper_evident(tmp_path):
  path = tmp_path / "state.json"
  store = ConsumerKeyAllocationStateStore(path, context_label="dev/target", target_binding="original")
  data = store.empty()
  store.save(data)
  assert store.load() == data
  from metadata.services.consumer_key_allocation_state import ConsumerKeyAllocationStateError
  with pytest.raises(ConsumerKeyAllocationStateError):
    ConsumerKeyAllocationStateStore(path, context_label="dev/target", target_binding="different").load()
  artifact = json.loads(path.read_text())
  artifact["pending"] = {}
  path.write_text(json.dumps(artifact))
  with pytest.raises(ConsumerKeyAllocationStateError):
    store.load()


def refresh_owner(w, owner_dataset_id=None):
  return refresh_duckdb_consumer_keys_for_owner(
    dialect=w.dialect, engine=w.engine, target_system_short="cktest",
    owner_dataset_id=w.owner_dataset_id if owner_dataset_id is None else owner_dataset_id,
    state_path=w.state_path, architecture_state_store=w.architecture_store,
  )


def test_owner_refresh_defers_initialization_without_ddl(warehouse):
  w = warehouse
  report = refresh_owner(w)
  assert report["status"] == "initialization_required", report
  assert report["mapping_count"] == 0
  assert len(report["deferred_initializations"]) == 1
  assert not w.exists()
  assert not w.state_path.exists()


def test_owner_refresh_appends_reuses_and_respects_disabled_demand(warehouse):
  w = warehouse
  initialize(w)
  original = w.rows()
  # Keep the existing execution engine connection open as it would be
  # immediately after a normal owner load.
  w.engine.execute(f"INSERT INTO {w.owner_sql} VALUES ('{'a' * 64}')")
  report = refresh_owner(w)
  assert report["status"] == "applied", report
  assert report["execution_mode"] == "owner_refresh"
  assert report["allocated_count"] == 1
  assert w.rows() == original + [("a" * 64, 3)]
  before = w.state_path.read_bytes()
  assert refresh_owner(w)["status"] == "no_changes"
  assert w.state_path.read_bytes() == before
  configured(False)
  w.engine.execute(f"INSERT INTO {w.owner_sql} VALUES ('{'c' * 64}')")
  assert refresh_owner(w) is None
  assert w.state_path.read_bytes() == before
  configured()
  assert refresh_owner(w)["allocated_count"] == 1
  # Remove and restore an owner identity; its previously allocated ID is retained.
  w.sql(f"DELETE FROM {w.owner_sql} WHERE {w.key_sql} = ?", ("b" * 64,))
  assert refresh_owner(w)["status"] == "no_changes"
  w.sql(f"INSERT INTO {w.owner_sql} VALUES (?)", ("b" * 64,))
  assert refresh_owner(w)["status"] == "no_changes"
  assert w.rows() == original + [("a" * 64, 3), ("c" * 64, 4)]


def test_owner_refresh_isolated_from_unrelated_registration_and_owner(warehouse, graph):
  w = warehouse
  initialize(w)
  root, owner, serving, dimension, fact, fk, model, role = graph
  second_owner = direct_key(root, "bizcore", "bc_secondary_company", "secondary_identity")
  alternate = direct_key(second_owner, "serving", "sv_secondary_company", "member")
  second_fk = column(fact, "other_employer")
  relate(model, dimension_for(alternate, "Secondary Company"), second_fk, alternate)
  # The unrelated new relationship needs registration and has no physical owner.
  # It cannot prevent updating the already allocated current owner.
  assert w.preflight()["status"] == "registration_required"
  w.sql(f"INSERT INTO {w.owner_sql} VALUES (?)", ("a" * 64,))
  assert refresh_owner(w)["allocated_count"] == 1
  register_current()
  physical = build_consumer_key_physical_preview(dialect=w.dialect)
  second = next(item for item in physical["mappings"] if item["mapping_key"] != w.mapping["mapping_key"])
  q = w.dialect.quote_ident
  other_sql = f"{q(second['owner_schema_name'])}.{q(second['owner']['dataset_name'])}"
  other_target = f"{q(second['schema_name'])}.{q(second['table_name'])}"
  w.sql(f"CREATE TABLE {other_sql} ({q(second['owner']['column_name'])} VARCHAR)")
  w.sql(f"INSERT INTO {other_sql} VALUES (?)", ("e" * 64,))
  report = w.preflight(initialize=True)
  assert w.execute(report, initialize=True)["allocated_count"] == 1
  state_before = json.loads(w.state_path.read_text())["mappings"][second["mapping_key"]]
  w.sql(f"INSERT INTO {other_sql} VALUES (?)", ("f" * 64,))
  w.sql(f"INSERT INTO {w.owner_sql} VALUES (?)", ("c" * 64,))
  assert refresh_owner(w)["allocated_count"] == 1
  assert w.sql(f"SELECT count(*) FROM {other_target}")[0][0] == 1
  assert json.loads(w.state_path.read_text())["mappings"][second["mapping_key"]] == state_before
  assert refresh_owner(w, second_owner.target_dataset_id)["allocated_count"] == 1
  assert w.sql(f"SELECT count(*) FROM {other_target}")[0][0] == 2


def test_owner_refresh_stops_on_lost_or_unknown_existing_mapping(warehouse):
  w = warehouse
  w.sql(w.physical["schema_creation_ddl"])
  w.sql(w.mapping["table_creation_ddl"])
  assert refresh_owner(w)["status"] == "blocked"
  assert not w.state_path.exists()
  w.sql(f"DROP TABLE {w.target_sql}")
  initialize(w)
  w.sql(f"DROP TABLE {w.target_sql}")
  assert refresh_owner(w)["status"] == "blocked"
  assert not w.exists()


def record_projection(w, graph, *, legacy=False):
  for td in (graph[2].target_dataset, graph[4]):
    td.materialization_type = "view"
    td.save(update_fields=["materialization_type"])
  declared = ArchitectureStateService().build_declared_state()
  state = project_consumer_key_serving_state(state=declared,
    bindings=qualified_consumer_key_state_bindings())
  if legacy:
    state = replace(state, datasets=tuple(replace(ds, column_states=tuple(
      replace(col, consumer_key_mapping_key=None, consumer_key_source_column_key=None)
      if col.system_role == "consumer_key" else col for col in ds.column_states
    )) for ds in state.datasets))
  w.architecture_store.save(state)
  assert w.architecture_store.load() == state
  return state


@pytest.mark.parametrize("legacy", [False, True])
def test_published_owner_is_refreshed_after_disable_or_relationship_removal(warehouse, graph, legacy):
  w = warehouse
  initialize(w)
  original = w.rows()
  state = record_projection(w, graph, legacy=legacy)
  assert published_mapping_keys(state) == {w.mapping["mapping_key"]}
  before = w.architecture_store.state_file_path().read_bytes()
  configured(False)
  w.sql(f"INSERT INTO {w.owner_sql} VALUES (?)", ("a" * 64,))
  result = refresh_owner(w)
  assert result["status"] == "applied", result
  assert result["allocated_count"] == 1
  assert result["published_mapping_keys"] == [w.mapping["mapping_key"]]
  assert w.rows() == original + [("a" * 64, 3)]
  configured()
  graph[-1].delete()  # No semantic relationship remains.
  w.sql(f"INSERT INTO {w.owner_sql} VALUES (?)", ("c" * 64,))
  assert refresh_owner(w)["allocated_count"] == 1
  assert w.rows() == original + [("a" * 64, 3), ("c" * 64, 4)]
  assert refresh_owner(w)["status"] == "no_changes"
  assert w.architecture_store.state_file_path().read_bytes() == before


def test_published_mapping_missing_allocation_evidence_cannot_be_deferred(warehouse, graph):
  w = warehouse
  record_projection(w, graph)
  configured(False)
  report = refresh_owner(w)
  assert report["status"] == "blocked", report
  assert not report["deferred_initializations"]
  assert not w.exists()
  assert not w.state_path.exists()


def test_published_binding_preimage_is_integrity_checked(warehouse, graph):
  w = warehouse
  state = record_projection(w, graph)
  bad = replace(state, datasets=tuple(replace(ds, column_states=tuple(
    replace(col, consumer_key_source_column_key="incorrect")
    if col.system_role == "consumer_key" else col for col in ds.column_states
  )) for ds in state.datasets))
  assert bad.fingerprint == state.fingerprint  # Alias is the fingerprinted contract.
  with pytest.raises(ConsumerKeyServingContractError, match="does not match"):
    published_mapping_keys(bad)


def test_published_unknown_legacy_alias_fails_closed(warehouse, graph):
  w = warehouse
  state = record_projection(w, graph, legacy=True)
  unknown = replace(state, datasets=tuple(replace(ds, column_states=tuple(
    replace(col, column_name="ck_unresolvable")
    if col.system_role == "consumer_key" else col for col in ds.column_states
  )) for ds in state.datasets))
  with pytest.raises(ConsumerKeyServingContractError, match="cannot be uniquely resolved"):
    published_mapping_keys(unknown)
