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
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from django.core.exceptions import ValidationError

from metadata.rendering.dialects import (
  bigquery, databricks, duckdb, fabric_warehouse, mssql, postgres, snowflake,
)
from metadata.rendering.dialects.duckdb import DuckDBDialect
from metadata.services.atomic_merge import (
  build_atomic_merge_plan, build_atomic_merge_script, execute_atomic_merge,
)


def make_plan(dialect, **overrides):
  args = dict(
    dialect=dialect, target_sql="bizcore.dim",
    source_select_sql="SELECT sk, bk, payload FROM rawcore.source_data",
    columns=("sk", "bk", "payload"), match_keys=("sk",),
    immutable_columns=("sk", "bk"), alternate_identity_keys=(("bk",),),
  )
  args.update(overrides)
  return build_atomic_merge_plan(**args)


@pytest.mark.parametrize("dialect_cls", [mssql.MssqlDialect, postgres.PostgresDialect])
def test_atomic_merge_snapshot_and_immutable_columns(dialect_cls):
  dialect = dialect_cls()
  plan = make_plan(dialect)
  second = make_plan(dialect)
  assert plan.snapshot_sql != second.snapshot_sql
  lock, create, populate = plan.setup_sql
  assert "bizcore.dim" in lock
  assert "bizcore.dim" in create
  assert "rawcore.source_data" in populate
  assert "rawcore.source_data" not in create + plan.merge_sql
  assert plan.snapshot_sql in plan.merge_sql
  assert plan.snapshot_sql in plan.cleanup_sql
  assert "payload" in plan.merge_sql
  assert "sk =" not in plan.merge_sql.split("SET")[-1].split("WHERE")[0].split("WHEN NOT MATCHED")[0]
  assert "bk =" not in plan.merge_sql.split("SET")[-1].split("WHERE")[0].split("WHEN NOT MATCHED")[0]
  if dialect.DIALECT_NAME == "mssql":
    assert "TABLOCKX, HOLDLOCK" in lock
    assert "TOP (0)" in create
    assert "CROSS JOIN" in create
  else:
    assert "SHARE ROW EXCLUSIVE" in lock
    assert "ON COMMIT DROP" in create
    assert "WITH NO DATA" in create


@pytest.mark.parametrize("overrides", [
  {"columns": ()}, {"columns": ("sk", "sk")}, {"match_keys": ()},
  {"immutable_columns": ("bk",)}, {"immutable_columns": ("sk", "missing")},
  {"alternate_identity_keys": (("missing",),)}, {"source_select_sql": " "},
])
def test_invalid_contract_fails_before_execution(overrides):
  with pytest.raises(ValueError):
    make_plan(mssql.MssqlDialect(), **overrides)


def test_unsupported_dialect_cannot_render_atomic_merge():
  with pytest.raises(NotImplementedError):
    from metadata.rendering.dialects.base import SqlDialect
    SqlDialect.render_atomic_merge_snapshot(
      mssql.MssqlDialect(), target_sql="bizcore.dim", snapshot_name="snapshot",
      source_select_sql="SELECT sk FROM rawcore.source_data", columns=("sk",),
    )


@pytest.mark.parametrize("dialect_cls", [mssql.MssqlDialect, postgres.PostgresDialect])
@pytest.mark.parametrize("failure", [None, "source", "target", "identity", "merge", "cleanup", "missing"])
def test_single_transaction_execution_order_and_fail_closed(dialect_cls, failure):
  dialect = dialect_cls()
  plan = make_plan(dialect)
  events = []
  class Cursor:
    rowcount = 3
    checks = 0
    description = None
    def execute(self, sql):
      # A real SQL Server lock probe returns at most one row.
      self.description = ("probe",) if sql == plan.setup_sql[0] else None
      events.append(sql)
      if sql == plan.merge_sql and failure == "merge":
        raise RuntimeError("merge failed")
      if sql == plan.cleanup_sql and failure == "cleanup":
        raise RuntimeError("cleanup failed")
    def fetchall(self):
      assert self.description == ("probe",)
      events.append("lock probe consumed")
      return [(1,)]
    def fetchone(self):
      self.checks += 1
      if failure == "missing" and self.checks == 1:
        return None
      return (int(self.checks == {"source": 1, "target": 2, "identity": 5}.get(failure)),)
  class Engine:
    dialect_name = dialect.DIALECT_NAME
    supports_atomic_merge = True
    def atomic_merge_rowcount(self, cursor):
      return 3
    @contextmanager
    def atomic_merge_transaction(self, *, target_sql=None):
      assert target_sql == plan.target_sql
      events.append("begin")
      try:
        yield Cursor()
      except BaseException:
        events.append("rollback")
        raise
      else:
        events.append("commit")
  timings = []
  def run():
    return execute_atomic_merge(dialect=dialect, engine=Engine(), plan=plan, timings=timings)
  if failure in ("source", "target", "identity", "missing"):
    with pytest.raises(ValidationError):
      run()
    assert plan.merge_sql not in events
    assert plan.cleanup_sql not in events
  elif failure:
    with pytest.raises(RuntimeError):
      run()
  else:
    assert run() == 3
    assert events[-3:] == [plan.merge_sql, plan.cleanup_sql, "commit"]
  assert events[:5] == ["begin", plan.setup_sql[0], "lock probe consumed", *plan.setup_sql[1:]]
  if failure:
    assert events[-1] == "rollback"
    assert "commit" not in events
  assert timings[-1].phase.startswith("Atomic merge total")
  assert timings[-1].succeeded is (failure is None)
  assert all(t.elapsed_ms >= 0 for t in timings)
  identity_timings = [t for t in timings if t.phase.startswith("Identity check:")]
  if failure is None:
    assert len(identity_timings) == 6
    assert all(t.succeeded for t in identity_timings)
    assert any(t.phase == "Merge execution" and t.succeeded for t in timings)
  if failure in ("source", "target", "identity", "missing"):
    assert not identity_timings[-1].succeeded
    assert not any(t.phase == "Merge execution" for t in timings)


@pytest.mark.parametrize("identity,capability", [
  ("postgres", True), (None, True), ("mssql", False), ("mssql", None),
])
def test_unsupported_or_mismatched_engine_fails_before_opening_connection(identity, capability):
  dialect = mssql.MssqlDialect()
  engine = Mock(dialect_name=identity, supports_atomic_merge=capability)
  with pytest.raises(NotImplementedError):
    execute_atomic_merge(dialect=dialect, engine=engine, plan=make_plan(dialect))
  engine.atomic_merge_transaction.assert_not_called()


@pytest.mark.parametrize("module,engine_cls,driver_name", [
  (mssql, mssql.MssqlExecutionEngine, "pyodbc"),
  (postgres, postgres.PostgresExecutionEngine, "psycopg2"),
])
@pytest.mark.parametrize("failure", [None, "body", "commit"])
def test_engine_transaction_lifecycle(monkeypatch, module, engine_cls, driver_name, failure):
  connection = Mock()
  driver = Mock()
  driver.connect.return_value = connection
  monkeypatch.setattr(module, driver_name, driver)
  engine = engine_cls(SimpleNamespace(security={"connection_string": "fake"}))
  if failure == "commit":
    connection.commit.side_effect = RuntimeError("commit failed")
  def run():
    with engine.atomic_merge_transaction() as cursor:
      assert cursor is connection.cursor.return_value
      if failure == "body":
        raise RuntimeError("body failed")
  if failure:
    with pytest.raises(RuntimeError):
      run()
    connection.rollback.assert_called_once()
  else:
    run()
    connection.rollback.assert_not_called()
  if failure == "body":
    connection.commit.assert_not_called()
  else:
    connection.commit.assert_called_once()
  driver.connect.assert_called_once()
  connection.cursor.assert_called_once()
  connection.cursor.return_value.close.assert_called_once()
  connection.close.assert_called_once()


@pytest.mark.parametrize("module,dialect_cls,engine_cls,supported", [
  (mssql, mssql.MssqlDialect, mssql.MssqlExecutionEngine, True),
  (postgres, postgres.PostgresDialect, postgres.PostgresExecutionEngine, True),
  (duckdb, duckdb.DuckDBDialect, duckdb.DuckDbExecutionEngine, True),
  (bigquery, bigquery.BigQueryDialect, bigquery.BigQueryExecutionEngine, False),
  (databricks, databricks.DatabricksDialect, databricks.DatabricksExecutionEngine, False),
  (snowflake, snowflake.SnowflakeDialect, snowflake.SnowflakeExecutionEngine, False),
  (fabric_warehouse, fabric_warehouse.FabricWarehouseDialect,
   fabric_warehouse.FabricWarehouseExecutionEngine, True),
])
def test_factory_binds_dialect_identity_without_redeclaring_it(
  monkeypatch, module, dialect_cls, engine_cls, supported,
):
  assert getattr(engine_cls, "supports_atomic_merge", False) is supported
  engine = object.__new__(engine_cls)
  assert getattr(engine, "dialect_name", None) is None
  constructor = Mock(return_value=engine)
  monkeypatch.setattr(module, engine_cls.__name__, constructor)
  if module is bigquery:
    monkeypatch.setattr(module, "bigquery", Mock())
  dialect = dialect_cls()
  system = SimpleNamespace(project="test-project")
  assert dialect.get_execution_engine(system) is engine
  assert engine.dialect_name == dialect.DIALECT_NAME
  constructor.assert_called_once()


def test_duckdb_snapshot_sql():
  plan = make_plan(DuckDBDialect())
  create, populate = plan.setup_sql
  assert "CREATE TEMP TABLE" in create
  assert "bizcore.dim" in create and "LIMIT 0" in create
  assert "rawcore.source_data" in populate
  assert plan.snapshot_sql.startswith("temp.main.")
  assert plan.snapshot_sql in plan.merge_sql
  assert plan.snapshot_sql in plan.cleanup_sql


def test_duckdb_merge_locks_are_target_scoped(tmp_path):
  database = str(tmp_path / "test.duckdb")
  first = duckdb._merge_target_lock(database, "bizcore.dim")
  assert first is duckdb._merge_target_lock(database, "BIZCORE.DIM")
  assert first is not duckdb._merge_target_lock(database, "bizcore.fact")
  assert first is not duckdb._merge_target_lock(database + "2", "bizcore.dim")


@pytest.mark.parametrize("failure", [None, "body", "commit"])
def test_duckdb_transaction_lifecycle(monkeypatch, tmp_path, failure):
  connection = Mock()
  driver = Mock()
  driver.connect.return_value = connection
  monkeypatch.setattr(duckdb, "duckdb", driver)
  engine = duckdb.DuckDbExecutionEngine(SimpleNamespace(
    security=str(tmp_path / "test.duckdb"), short_name="test",
  ))
  if failure == "commit":
    connection.commit.side_effect = RuntimeError("commit failed")
  def run():
    with engine.atomic_merge_transaction(target_sql="bizcore.dim") as cursor:
      assert cursor is connection
      if failure == "body":
        raise RuntimeError("body failed")
  if failure:
    with pytest.raises(RuntimeError):
      run()
    connection.rollback.assert_called_once()
  else:
    run()
    connection.rollback.assert_not_called()
  connection.execute.assert_called_once_with("BEGIN TRANSACTION")
  connection.close.assert_called_once()
  if failure == "body":
    connection.commit.assert_not_called()
  else:
    connection.commit.assert_called_once()


def test_duckdb_native_merge_and_validation_rollback(tmp_path):
  driver = pytest.importorskip("duckdb")
  database = str(tmp_path / "merge.duckdb")
  with driver.connect(database) as conn:
    conn.execute("CREATE SCHEMA bizcore; CREATE SCHEMA rawcore")
    conn.execute("CREATE TABLE bizcore.dim (sk BIGINT, bk VARCHAR, payload VARCHAR)")
    conn.execute("CREATE TABLE rawcore.source_data (sk BIGINT, bk VARCHAR, payload VARCHAR)")
    conn.execute("INSERT INTO bizcore.dim VALUES (1, 'A', 'old'), (3, 'C', 'retain')")
    conn.execute("INSERT INTO rawcore.source_data VALUES (1, 'A', 'new'), (2, 'B', 'insert')")
  dialect = DuckDBDialect()
  engine = dialect.get_execution_engine(SimpleNamespace(security=database, short_name="test"))
  plan = make_plan(dialect)
  execute_atomic_merge(dialect=dialect, engine=engine, plan=plan)
  execute_atomic_merge(dialect=dialect, engine=engine, plan=make_plan(dialect))
  expected = [(1, 'A', 'new'), (2, 'B', 'insert'), (3, 'C', 'retain')]
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == expected
    conn.execute("INSERT INTO rawcore.source_data VALUES (2, 'B', 'duplicate')")
  with pytest.raises(ValidationError):
    execute_atomic_merge(dialect=dialect, engine=engine, plan=make_plan(dialect))
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == expected


def test_databricks_native_snapshot():
  dialect = databricks.DatabricksDialect()
  plan = make_plan(dialect)
  create, populate = plan.setup_sql
  assert "USING DELTA AS SELECT" in create
  assert "FROM bizcore.dim WHERE 1 = 0" in create
  assert "rawcore.source_data" in populate
  assert "rawcore.source_data" not in plan.merge_sql
  assert plan.snapshot_sql.startswith("bizcore.")
  assert plan.snapshot_sql in plan.merge_sql
  assert plan.cleanup_sql == f"DROP TABLE IF EXISTS {plan.snapshot_sql}"


@pytest.mark.parametrize("failure", [None, "create", "populate", "validation", "merge", "cleanup"])
def test_databricks_native_merge_execution(failure, caplog):
  dialect = databricks.DatabricksDialect()
  engine = dialect.get_execution_engine(SimpleNamespace(security={
    "server_hostname": "example.test", "http_path": "/sql/test",
    "access_token": "test", "catalog": "test",
  }))
  plan = make_plan(dialect)
  cursor = Mock()
  engine._ensure_cursor = Mock(return_value=cursor)
  cursor.fetchone.return_value = (1 if failure == "validation" else 0,)
  events = []
  def execute(sql):
    events.append(sql)
    if sql == {"create": plan.setup_sql[0], "populate": plan.setup_sql[1],
               "merge": plan.merge_sql, "cleanup": plan.cleanup_sql}.get(failure):
      raise RuntimeError(failure)
  cursor.execute.side_effect = execute
  def run():
    return execute_atomic_merge(dialect=dialect, engine=engine, plan=plan)
  if failure == "validation":
    with pytest.raises(ValidationError):
      run()
  elif failure in ("create", "populate", "merge"):
    with pytest.raises(RuntimeError):
      run()
  else:
    assert run() is None
  assert (plan.merge_sql in events) == (failure in (None, "merge", "cleanup"))
  assert (plan.cleanup_sql in events) == (failure != "create")
  if failure == "cleanup":
    assert "Could not remove merge snapshot" in caplog.text
  assert engine.supports_atomic_merge is False
  assert engine.supports_native_merge is True


def test_bigquery_script_snapshot_and_validation_order():
  dialect = bigquery.BigQueryDialect()
  plan = make_plan(dialect)
  lock, create, populate = plan.setup_sql
  assert lock == "DELETE FROM bizcore.dim WHERE FALSE"
  assert plan.snapshot_sql.startswith("_SESSION.")
  assert "CREATE TEMP TABLE" in create and "FROM bizcore.dim WHERE FALSE" in create
  assert plan.snapshot_sql in populate and plan.snapshot_sql in plan.merge_sql
  script = build_atomic_merge_script(dialect=dialect, plan=plan)
  assert script.startswith("BEGIN TRANSACTION;")
  assert script.endswith("END;")
  assert script.count("rawcore.source_data") == 1
  assert script.count("ASSERT (") == 6
  assert script.index(lock) < script.index(create) < script.index(populate)
  assert script.index(populate) < script.index("ASSERT (")
  assert script.rindex("ASSERT (") < script.index(plan.merge_sql)
  assert plan.cleanup_sql == f"DROP TABLE IF EXISTS {plan.snapshot_sql}"
  assert script.index(plan.merge_sql) < script.index("COMMIT TRANSACTION;")
  assert script.index("COMMIT TRANSACTION;") < script.index(plan.cleanup_sql)
  assert script.count("COMMIT TRANSACTION;") == 1
  assert script.count(plan.cleanup_sql) == 1
  assert script.endswith(
    f"BEGIN\n  {plan.cleanup_sql};\n"
    "EXCEPTION WHEN ERROR THEN\n"
    "  SELECT @@error.message AS elevata_merge_cleanup_warning;\nEND;"
  )
  assert "Merge source contains NULL or duplicate keys" in script


@pytest.mark.parametrize("failure", [False, True])
def test_bigquery_executes_one_script_and_propagates_job_failure(failure):
  dialect = bigquery.BigQueryDialect()
  client = Mock(project="test-project")
  engine = dialect._bind_execution_engine(bigquery.BigQueryExecutionEngine(client))
  plan = make_plan(dialect)
  job = client.query.return_value
  if failure:
    job.result.side_effect = RuntimeError("Transaction failed")
    with pytest.raises(RuntimeError, match="Transaction failed"):
      execute_atomic_merge(dialect=dialect, engine=engine, plan=plan)
  else:
    assert execute_atomic_merge(dialect=dialect, engine=engine, plan=plan) is None
  client.query.assert_called_once_with(build_atomic_merge_script(dialect=dialect, plan=plan), location="EU")
  job.result.assert_called_once()


def test_bigquery_merge_cleanup_warning_does_not_fail_committed_merge(caplog):
  dialect = bigquery.BigQueryDialect()
  client = Mock(project="test-project")
  engine = dialect._bind_execution_engine(bigquery.BigQueryExecutionEngine(client))
  plan = make_plan(dialect)

  class WarningResult:
    schema = [SimpleNamespace(name="elevata_merge_cleanup_warning")]
    total_rows = 1

    def __iter__(self):
      return iter([("snapshot cleanup failed",)])

  client.query.return_value.result.return_value = WarningResult()
  assert execute_atomic_merge(dialect=dialect, engine=engine, plan=plan) is None
  assert "BigQuery merge committed, but snapshot cleanup failed: snapshot cleanup failed" in caplog.text
  client.query.assert_called_once_with(build_atomic_merge_script(dialect=dialect, plan=plan), location="EU")


def test_bigquery_merge_delete_validation_stays_inside_transaction():
  dialect = bigquery.BigQueryDialect()
  plan = make_plan(dialect, delete_missing=True, source_complete=True, protected_flags=())
  script = build_atomic_merge_script(dialect=dialect, plan=plan)
  assert "Delete detection refused an empty source snapshot" in script
  assert script.rindex("ASSERT (") < script.index(plan.merge_sql)
  assert script.index(plan.merge_sql) < script.index("COMMIT TRANSACTION;")
  assert script.index("COMMIT TRANSACTION;") < script.index("EXCEPTION WHEN ERROR THEN")



def test_bigquery_script_rejects_mismatched_dialect():
  with pytest.raises(ValueError, match="matching dialect"):
    build_atomic_merge_script(dialect=mssql.MssqlDialect(), plan=make_plan(bigquery.BigQueryDialect()))



def test_snowflake_native_snapshot():
  plan = make_plan(snowflake.SnowflakeDialect())
  create, populate = plan.setup_sql
  assert "CREATE TEMPORARY TABLE" in create
  assert "FROM bizcore.dim WHERE 1 = 0" in create
  assert "rawcore.source_data" in populate
  assert "rawcore.source_data" not in plan.merge_sql
  assert plan.snapshot_sql.startswith("bizcore.")
  assert plan.snapshot_sql in plan.merge_sql
  assert plan.cleanup_sql == f"DROP TABLE IF EXISTS {plan.snapshot_sql}"


@pytest.mark.parametrize("failure", [None, "session", "create", "populate", "validation", "merge", "cleanup"])
def test_snowflake_native_merge_session(failure, caplog):
  dialect = snowflake.SnowflakeDialect()
  engine = dialect.get_execution_engine(SimpleNamespace(security={
    "account": "test", "user": "test", "password": "test",
    "warehouse": "test", "database": "test",
  }))
  plan = make_plan(dialect)
  conn = Mock()
  cursor = conn.cursor.return_value
  engine._connect = Mock(return_value=conn)
  cursor.fetchone.return_value = (1 if failure == "validation" else 0,)
  events = []
  session_sql = "ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_MERGE = TRUE"
  def execute(sql):
    events.append(sql)
    if sql == {"session": session_sql, "create": plan.setup_sql[0],
               "populate": plan.setup_sql[1], "merge": plan.merge_sql,
               "cleanup": plan.cleanup_sql}.get(failure):
      raise RuntimeError(failure)
  cursor.execute.side_effect = execute
  def run():
    return execute_atomic_merge(dialect=dialect, engine=engine, plan=plan)
  if failure == "validation":
    with pytest.raises(ValidationError):
      run()
  elif failure in ("session", "create", "populate", "merge"):
    with pytest.raises(RuntimeError, match=failure):
      run()
  else:
    assert run() is None
  assert events[0] == session_sql
  assert (plan.merge_sql in events) == (failure in (None, "merge", "cleanup"))
  assert (plan.cleanup_sql in events) == (failure not in ("session", "create"))
  if failure == "cleanup":
    assert "Could not remove merge snapshot" in caplog.text
  engine._connect.assert_called_once()
  conn.autocommit.assert_called_once_with(True)
  conn.cursor.assert_called_once()
  cursor.close.assert_called_once()
  conn.close.assert_called_once()
  assert engine.supports_native_merge is True
  assert engine.supports_atomic_merge is False



def test_fabric_snapshot():
  plan = make_plan(fabric_warehouse.FabricWarehouseDialect())
  create, populate = plan.setup_sql
  assert "#elevata_merge_" in plan.snapshot_sql
  assert "SELECT TOP (0)" in create
  assert "FROM bizcore.dim AS t" in create
  assert "CROSS JOIN" in create
  assert "TABLOCKX" not in create and "HOLDLOCK" not in create
  assert "rawcore.source_data" in populate
  assert "rawcore.source_data" not in plan.merge_sql
  assert plan.snapshot_sql in plan.merge_sql
  assert plan.cleanup_sql == f"DROP TABLE {plan.snapshot_sql}"


@pytest.mark.parametrize("failure", [None, "create", "populate", "validation", "merge", "cleanup", "commit"])
def test_fabric_transaction_execution(failure):
  dialect = fabric_warehouse.FabricWarehouseDialect()
  engine = dialect._bind_execution_engine(object.__new__(fabric_warehouse.FabricWarehouseExecutionEngine))
  engine.conn_str = "test"
  engine._pyodbc = Mock()
  conn = engine._pyodbc.connect.return_value
  cursor = conn.cursor.return_value
  cursor.description = None
  cursor.fetchone.return_value = (int(failure == "validation"),)
  plan = make_plan(dialect)
  events = []

  def execute(sql):
    events.append(sql)
    if sql == {"create": plan.setup_sql[0], "populate": plan.setup_sql[1],
               "merge": plan.merge_sql, "cleanup": plan.cleanup_sql}.get(failure):
      raise RuntimeError(failure)

  cursor.execute.side_effect = execute
  if failure == "commit":
    conn.commit.side_effect = RuntimeError("commit")

  def run():
    return execute_atomic_merge(dialect=dialect, engine=engine, plan=plan)

  if failure == "validation":
    with pytest.raises(ValidationError):
      run()
  elif failure:
    with pytest.raises(RuntimeError, match=failure):
      run()
  else:
    assert run() is None
  assert (plan.merge_sql in events) == (failure in (None, "merge", "cleanup", "commit"))
  assert (plan.cleanup_sql in events) == (failure in (None, "cleanup", "commit"))
  assert conn.commit.call_count == int(failure in (None, "commit"))
  assert conn.rollback.call_count == int(failure is not None)
  engine._pyodbc.connect.assert_called_once_with("test", autocommit=False)
  conn.cursor.assert_called_once()
  cursor.close.assert_called_once()
  conn.close.assert_called_once()


@pytest.mark.parametrize("dialect_cls", [
  mssql.MssqlDialect, postgres.PostgresDialect, duckdb.DuckDBDialect,
  databricks.DatabricksDialect, bigquery.BigQueryDialect,
  fabric_warehouse.FabricWarehouseDialect, snowflake.SnowflakeDialect,
])
@pytest.mark.parametrize("delete_missing", [False, True])
def test_design_merge_sql_is_stable_and_uses_canonical_source(dialect_cls, delete_missing):
  dialect = dialect_cls()
  args = dict(delete_missing=delete_missing, source_complete=delete_missing,
              protected_flags=() if delete_missing else None)
  plan = make_plan(dialect, **args)
  second = make_plan(dialect, **args)
  assert plan.design_sql == second.design_sql
  assert "rawcore.source_data" in plan.design_sql
  assert plan.snapshot_sql not in plan.design_sql
  assert plan.snapshot_sql in plan.merge_sql
  assert ("DELETE" in plan.design_sql.upper()) is delete_missing


def test_bigquery_operation_safety_script_keeps_key_assertions():
  dialect = bigquery.BigQueryDialect()
  plan = make_plan(dialect, validate_identity_consistency=False)
  script = build_atomic_merge_script(dialect=dialect, plan=plan)
  assert script.count("ASSERT (") == 4
  assert "not validated" in script
  assert "Merge identity changed" not in script
  assert script.rindex("ASSERT (") < script.index(plan.merge_sql)
