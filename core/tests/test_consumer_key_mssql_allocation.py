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

from contextlib import contextmanager
from hashlib import sha256
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from metadata.architecture.store import ArchitectureStateStore
from metadata.rendering.dialects import mssql
from metadata.rendering.dialects.consumer_keys.mssql import (
  MssqlConsumerKeyAllocator, MssqlConsumerKeyAllocationError,
)
from metadata.services import consumer_key_allocation


EMPTY_DIGEST = sha256(b"").hexdigest()
MAPPING = {
  "mapping_key": "f099a19b-bdae-4961-8f9a-1b808615d7b3",
  "schema_name": "keymap", "table_name": "ck_f099a19bbdae49618f9a1b808615d7b3",
  "owner_schema_name": "bizcore",
  "owner": {"dataset_name": "bc_dim_customer", "column_name": "bc_dim_customer_key"},
  "logical_name": "keymap.ck_f099a19bbdae49618f9a1b808615d7b3",
  "hash_contract_fingerprint": "contract",
  "table_creation_ddl": "CREATE TABLE ...",
}


def allocator():
  return MssqlConsumerKeyAllocator(mssql.MssqlDialect(), Mock())


def engine_and_connection(monkeypatch, results):
  cursor = Mock()
  cursor.execute.return_value = cursor
  cursor.fetchone.side_effect = results
  conn = Mock()
  conn.cursor.return_value = cursor
  connect = Mock(return_value=conn)
  monkeypatch.setattr(mssql.pyodbc, "connect", connect)
  engine = mssql.MssqlExecutionEngine(SimpleNamespace(short_name="msdwh", security={"connection_string": "private"}))
  return engine, conn, cursor, connect


def test_transaction_binds_target_and_checks_writer_lock(monkeypatch):
  engine, conn, cursor, connect = engine_and_connection(monkeypatch, [
    ("instance", "warehouse", 7), (0, 1, 1), (1, 1),
  ])
  with engine.consumer_key_allocation_transaction() as actual:
    assert actual is cursor
    conn.commit.assert_not_called()
  connect.assert_called_once_with("private", autocommit=False)
  conn.commit.assert_called_once_with()
  conn.rollback.assert_not_called()
  cursor.close.assert_called_once_with()
  conn.close.assert_called_once_with()
  sql = "\n".join(call.args[0] for call in cursor.execute.call_args_list)
  assert "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE" in sql
  assert "sp_getapplock" in sql and "@LockOwner = 'Transaction'" in sql
  assert "BEGIN TRANSACTION" not in sql


@pytest.mark.parametrize("lock_result", [(-1, 1, 1), (-3, 1, 1), (0, -1, 1), (0, 0, 0)])
def test_failed_or_doomed_native_lock_never_yields(monkeypatch, lock_result):
  engine, conn, _, _ = engine_and_connection(monkeypatch, [("instance", "warehouse", 7), lock_result])
  with pytest.raises(ValueError, match="writer lock"):
    with engine.consumer_key_allocation_transaction():
      pytest.fail("must not yield")
  conn.rollback.assert_called_once_with()
  conn.commit.assert_not_called()
  conn.close.assert_called_once_with()


@pytest.mark.parametrize("body_fails", [True, False])
def test_failed_body_or_lost_transaction_rolls_back(monkeypatch, body_fails):
  engine, conn, _, _ = engine_and_connection(monkeypatch, [
    ("instance", "warehouse", 7), (0, 1, 1), (-1, 1),
  ])
  with pytest.raises((RuntimeError, ValueError)):
    with engine.consumer_key_allocation_transaction():
      if body_fails:
        raise RuntimeError("write failed")
  conn.rollback.assert_called_once_with()
  conn.commit.assert_not_called()
  conn.close.assert_called_once_with()


def test_mismatched_target_binding_never_yields(monkeypatch):
  engine, conn, cursor, _ = engine_and_connection(monkeypatch, [("instance", "other", 8)])
  with pytest.raises(ValueError, match="warehouse changed"):
    with engine.consumer_key_allocation_transaction(expected_target_binding="reviewed-binding"):
      pytest.fail("must not yield")
  assert all("sp_getapplock" not in call.args[0] for call in cursor.execute.call_args_list)
  conn.rollback.assert_called_once_with()
  conn.commit.assert_not_called()


def test_binding_is_actual_warehouse_not_connection_string(monkeypatch):
  engine, conn, _, connect = engine_and_connection(monkeypatch, [
    ("instance", "warehouse", 7), ("instance", "warehouse", 7), ("instance", "other", 8),
  ])
  first = engine.consumer_key_target_binding()
  engine.conn_str = "another alias and different credentials"
  assert engine.consumer_key_target_binding() == first
  assert engine.consumer_key_target_binding() != first
  assert len(first) == 64
  assert all(call.kwargs == {"autocommit": True} for call in connect.call_args_list)
  assert conn.close.call_count == 3


def test_invalid_or_duplicate_owner_fails_before_allocation(monkeypatch):
  a = allocator()
  monkeypatch.setattr(a, "_object_type", Mock(return_value="U"))
  monkeypatch.setattr(a, "_lock_table", Mock())
  monkeypatch.setattr(a, "_columns", Mock(return_value=[
    ("bc_dim_customer_key", "nvarchar", 128, False, "SQL_Latin1_General_CP1_CI_AS", False, False, 231, 231),
  ]))
  q = Mock(side_effect=[(2, 2, 2, 1), (2, 2, 1, 0), (2, 1, 1, 0), (2, 2, 2, 0)])
  monkeypatch.setattr(a, "_one", q)
  with pytest.raises(MssqlConsumerKeyAllocationError, match="invalid SHA-256"):
    a.validate_owner(MAPPING)
  for _ in range(2):
    with pytest.raises(MssqlConsumerKeyAllocationError, match="not unique"):
      a.validate_owner(MAPPING)
  assert a.validate_owner(MAPPING) == 2
  sql = q.call_args.args[0]
  assert "DATALENGTH" in sql and "TRY_CONVERT(varbinary(32)" in sql
  assert "COUNT_BIG(DISTINCT" in sql and "COLLATE Latin1_General_100_BIN2" in sql
  assert "TABLOCK, HOLDLOCK" in sql


def test_mapping_contract_rejects_wrong_collation_or_composite_index(monkeypatch):
  a = allocator()
  monkeypatch.setattr(a, "mapping_exists", Mock(return_value=True))
  monkeypatch.setattr(a, "_lock_table", Mock())
  columns = [
    ("hash_key", "nvarchar", 128, False, "Latin1_General_100_BIN2", False, False, 231, 231),
    ("consumer_key", "bigint", 8, False, None, False, False, 127, 127),
  ]
  keys = [("PK", 2, "hash_key", 1), ("UQ", 1, "consumer_key", 1)]
  monkeypatch.setattr(a, "_columns", Mock(return_value=columns))
  monkeypatch.setattr(a, "_rows", Mock(side_effect=[keys, [("([consumer_key]>(0))",)]]))
  monkeypatch.setattr(a, "_one", Mock(return_value=(0,)))
  a.validate_mapping_shape(MAPPING)
  assert "is_not_trusted = 0" in a._rows.call_args.args[0]
  a._rows.side_effect = [keys + [("PK", 2, "consumer_key", 2)], [("([consumer_key]>(0))",)]]
  with pytest.raises(MssqlConsumerKeyAllocationError, match="native key"):
    a.validate_mapping_shape(MAPPING)
  a._columns.return_value = [("hash_key", "nvarchar", 128, False, "SQL_Latin1_General_CP1_CI_AS", False, False, 231, 231), columns[1]]
  with pytest.raises(MssqlConsumerKeyAllocationError, match="binary-collation"):
    a.validate_mapping_shape(MAPPING)


def test_native_digest_is_versioned_ordered_bounded_and_parameterized(monkeypatch):
  a = allocator()
  queries = Mock(side_effect=[(2, 2, 2, 2, 0), (EMPTY_DIGEST,), (0, EMPTY_DIGEST)])
  monkeypatch.setattr(a, "_one", queries)
  evidence = a.mapping_evidence(MAPPING, through_key=2**40)
  assert evidence == {"row_count": 2, "max_consumer_key": "2", "content_fingerprint": EMPTY_DIGEST,
    "digest_version": "mssql_sha256_ascii_chunk8192_v1"}
  for call in queries.call_args_list[:2]:
    assert "consumer_key <= CAST(? AS bigint)" in call.args[0]
    assert call.args[1] == (2**40,)
  digest_sql = queries.call_args_list[1].args[0]
  assert "HASHBYTES('SHA2_256'" in digest_sql and "STRING_AGG(CONVERT(varchar(max)" in digest_sql
  assert "WITHIN GROUP (ORDER BY consumer_key)" in digest_sql and "% 8192" in digest_sql
  assert a.appended_hash_evidence(MAPPING, old_max=2**40) == {
    "new_hash_count": 0, "new_hash_fingerprint": EMPTY_DIGEST,
  }
  assert queries.call_args.args[1] == (2**40,)
  assert "consumer_key > CAST(? AS bigint)" in queries.call_args.args[0]


def test_native_append_uses_exact_existing_key_lookup_and_bigint_parameter():
  a = allocator()
  a.append_missing(MAPPING, old_max=2**40)
  sql, old_max = a.conn.execute.call_args.args
  assert old_max == 2**40
  n = "Latin1_General_100_BIN2"
  assert f"COLLATE {n}" in sql and f"ORDER BY hash_key COLLATE {n}" in sql
  assert "NOT EXISTS" in sql and "m.hash_key = CONVERT(nvarchar(64)" in sql
  assert "CAST(? AS bigint) + ROW_NUMBER()" in sql
  assert "INSERT INTO" in sql and all(token not in sql for token in ("MERGE ", "UPDATE ", "DELETE "))


def test_common_sql_server_preflight_and_execution_reuse_target_bound_state(tmp_path, monkeypatch):
  physical = {"status": "preview", "dialect": "mssql", "fingerprint": "physical", "mappings": [MAPPING],
    "schema_creation_ddl": "CREATE SCHEMA keymap", "issues": []}
  monkeypatch.setattr(consumer_key_allocation, "build_consumer_key_physical_preview", Mock(return_value=physical))
  operation = {"mapping_key": MAPPING["mapping_key"], "logical_name": MAPPING["logical_name"],
    "owner": "bc_dim_customer", "action": "initialize", "before": {"row_count": 0, "max_consumer_key": "0",
      "content_fingerprint": EMPTY_DIGEST, "digest_version": "mssql_sha256_ascii_chunk8192_v1"},
    "new_hash_count": 1, "new_hash_fingerprint": "a" * 64, "source_row_count": 1}
  native = Mock()
  native.preview_mapping.return_value = operation
  native.apply_mapping.return_value = {**operation["before"], "row_count": 1, "max_consumer_key": "1", "content_fingerprint": "b" * 64}
  dialect = Mock(DIALECT_NAME="mssql")
  dialect.get_consumer_key_allocator.return_value = native
  cursor = object()

  @contextmanager
  def transaction(*, expected_target_binding):
    assert expected_target_binding == "target-binding"
    yield cursor

  engine = SimpleNamespace(dialect_name="mssql", consumer_key_target_binding=lambda: "target-binding",
    consumer_key_allocation_transaction=transaction)
  state_path = tmp_path / "consumer_key_allocation_state.json"
  kwargs = dict(dialect=dialect, engine=engine, target_system_short="msdwh", profile_name="dev",
    initialize=True, state_path=state_path)
  report = consumer_key_allocation.allocate_mssql_consumer_keys(**kwargs)
  assert report["status"] == "ready" and report["dialect"] == "mssql"
  assert report["target_context"] == "dev/msdwh" and report["target_binding"] == "target-binding"
  native.apply_mapping.assert_not_called()
  assert not state_path.exists()
  result = consumer_key_allocation.allocate_mssql_consumer_keys(**kwargs, execute=True, expected_fingerprint=report["fingerprint"])
  assert result["status"] == "applied" and not result["serving_ready"]
  assert result["allocated_count"] == 1 and state_path.exists()
  native.apply_mapping.assert_called_once_with(MAPPING, operation, schema_creation_ddl=physical["schema_creation_ddl"])


  # The ordinary owner refresh must use the exact same persisted evidence,
  # without granting first initialization or requesting a manual fingerprint.
  initial_evidence = native.apply_mapping.return_value
  owner_physical = {**physical, "fingerprint": "owner-physical", "published_mapping_keys": []}
  owner_plan = Mock(return_value=owner_physical)
  monkeypatch.setattr(consumer_key_allocation, "build_consumer_key_owner_physical_preview", owner_plan)
  architecture_store = ArchitectureStateStore(base_path=tmp_path / "architecture")
  refresh_kwargs = dict(dialect=dialect, engine=engine, target_system_short="msdwh", profile_name="dev",
    owner_dataset_id=17, state_path=state_path, architecture_state_store=architecture_store)
  unchanged = {**operation, "action": "unchanged", "before": initial_evidence,
    "new_hash_count": 0, "new_hash_fingerprint": EMPTY_DIGEST}
  native.preview_mapping.return_value = unchanged
  original_state = state_path.read_bytes()
  report = consumer_key_allocation.refresh_consumer_keys_for_owner(**refresh_kwargs)
  assert report["status"] == "no_changes" and report["execution_mode"] == "owner_refresh"
  assert state_path.read_bytes() == original_state
  assert native.apply_mapping.call_count == 1
  assert native.preview_mapping.call_args.kwargs["allow_initialize"] is False
  owner_plan.assert_called_with(dialect=dialect, owner_dataset_id=17, recorded=None)

  append = {**operation, "action": "append", "before": initial_evidence, "source_row_count": 2}
  native.preview_mapping.return_value = append
  native.apply_mapping.return_value = {**initial_evidence, "row_count": 2, "max_consumer_key": "2",
    "content_fingerprint": "c" * 64}
  report = consumer_key_allocation.refresh_consumer_keys_for_owner(**refresh_kwargs)
  assert report["status"] == "applied" and report["allocated_count"] == 1
  assert report["mappings"][0]["before"] == initial_evidence
  assert report["mappings"][0]["after"]["max_consumer_key"] == "2"
  assert native.apply_mapping.call_count == 2
  assert native.preview_mapping.call_args.kwargs["allow_initialize"] is False


def test_sql_server_owner_refresh_never_initializes_or_opens_unneeded_target(tmp_path, monkeypatch):
  physical = {"status": "preview", "dialect": "mssql", "fingerprint": "owner-physical",
    "mappings": [MAPPING], "schema_creation_ddl": "CREATE SCHEMA keymap", "issues": [],
    "published_mapping_keys": []}
  plan = Mock(return_value=None)
  monkeypatch.setattr(consumer_key_allocation, "build_consumer_key_owner_physical_preview", plan)
  native = Mock()
  native.mapping_exists.return_value = False
  dialect = Mock(DIALECT_NAME="mssql")
  dialect.get_consumer_key_allocator.return_value = native
  @contextmanager
  def transaction(*, expected_target_binding):
    assert expected_target_binding == "target-binding"
    yield object()
  engine = SimpleNamespace(dialect_name="mssql", consumer_key_target_binding=Mock(return_value="target-binding"),
    consumer_key_allocation_transaction=transaction)
  state_path = tmp_path / "consumer_key_allocation_state.json"
  kwargs = dict(dialect=dialect, engine=engine, target_system_short="msdwh", profile_name="dev",
    owner_dataset_id=17, state_path=state_path, architecture_state_store=ArchitectureStateStore(base_path=tmp_path / "architecture"))
  assert consumer_key_allocation.refresh_consumer_keys_for_owner(**kwargs) is None
  engine.consumer_key_target_binding.assert_not_called()
  plan.return_value = physical
  report = consumer_key_allocation.refresh_consumer_keys_for_owner(**kwargs)
  assert report["status"] == "initialization_required" and report["mapping_count"] == 0
  assert report["deferred_initializations"][0]["mapping_key"] == MAPPING["mapping_key"]
  native.preview_mapping.assert_not_called()
  native.apply_mapping.assert_not_called()
  assert not state_path.exists()
