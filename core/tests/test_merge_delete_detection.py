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

from types import SimpleNamespace
from contextlib import contextmanager
from unittest.mock import Mock

import pytest
from django.core.exceptions import ValidationError

from metadata.rendering.dialects import (
  bigquery, databricks, duckdb, fabric_warehouse, mssql, postgres, snowflake,
)
from metadata.services.atomic_merge import (
  build_atomic_merge_plan, build_atomic_merge_script, execute_atomic_merge,
)


DIALECTS = [mssql.MssqlDialect, postgres.PostgresDialect, duckdb.DuckDBDialect,
            databricks.DatabricksDialect, bigquery.BigQueryDialect,
            snowflake.SnowflakeDialect, fabric_warehouse.FabricWarehouseDialect]


def plan_for(dialect, **overrides):
  args = dict(dialect=dialect, target_sql="bizcore.dim",
              source_select_sql="SELECT sk, payload, member_flag FROM rawcore.source_data",
              columns=("sk", "payload", "member_flag"), match_keys=("sk",),
              immutable_columns=("sk",), delete_missing=True, source_complete=True,
              protected_flags=("member_flag",))
  args.update(overrides)
  return build_atomic_merge_plan(**args)


@pytest.mark.parametrize("dialect_cls", DIALECTS)
def test_full_source_merge_renders_delete_from_snapshot(dialect_cls):
  dialect = dialect_cls()
  plan = plan_for(dialect)
  assert plan.delete_missing
  assert plan.snapshot_sql in plan.merge_sql
  assert "rawcore.source_data" not in plan.merge_sql
  assert "DELETE" in plan.merge_sql
  assert dialect.render_identifier("member_flag") in plan.merge_sql
  assert dialect.render_literal(False) in plan.merge_sql
  if dialect_cls == snowflake.SnowflakeDialect:
    assert "UNION ALL" in plan.merge_sql
    assert "WHEN NOT MATCHED BY SOURCE" not in plan.merge_sql
    assert "WHEN NOT MATCHED AND" in plan.merge_sql
  elif dialect_cls == postgres.PostgresDialect:
    assert "DELETE FROM" in plan.merge_sql and "NOT EXISTS" in plan.merge_sql
  else:
    assert "WHEN NOT MATCHED BY SOURCE" in plan.merge_sql
  assert "DELETE" not in plan_for(dialect, delete_missing=False).merge_sql


@pytest.mark.parametrize("overrides", [
  {"source_complete": False}, {"protected_flags": None},
  {"protected_flags": ("missing",)}, {"protected_flags": ("member_flag", "member_flag")},
])
def test_delete_contract_fails_closed(overrides):
  with pytest.raises(ValueError):
    plan_for(mssql.MssqlDialect(), **overrides)


@pytest.mark.parametrize("dialect_cls,native", [(mssql.MssqlDialect, False), (snowflake.SnowflakeDialect, True)])
@pytest.mark.parametrize("result", [1, None])
def test_empty_or_unknown_source_prevents_dml(dialect_cls, native, result):
  dialect = dialect_cls()
  plan = plan_for(dialect)
  cursor = Mock()
  cursor.description = None
  cursor.fetchone.side_effect = lambda: (result if cursor.execute.call_args.args[0] ==
    dialect.render_merge_empty_source_violation(source_sql=plan.snapshot_sql) else 0,)

  @contextmanager
  def session(**kwargs):
    yield cursor

  engine = SimpleNamespace(dialect_name=dialect.DIALECT_NAME,
    supports_atomic_merge=not native, supports_native_merge=native,
    atomic_merge_transaction=session, native_merge_session=session)
  with pytest.raises(ValidationError):
    execute_atomic_merge(dialect=dialect, engine=engine, plan=plan)
  assert plan.merge_sql not in [call.args[0] for call in cursor.execute.call_args_list]


def test_bigquery_empty_check_before_merge():
  dialect = bigquery.BigQueryDialect()
  plan = plan_for(dialect)
  script = build_atomic_merge_script(dialect=dialect, plan=plan)
  assert script.index("Delete detection refused an empty source snapshot") < script.index(plan.merge_sql)


def test_duckdb_delete_protection_repeat_and_empty_rollback(tmp_path):
  driver = pytest.importorskip("duckdb")
  database = str(tmp_path / "delete.duckdb")
  with driver.connect(database) as conn:
    conn.execute("CREATE SCHEMA bizcore; CREATE SCHEMA rawcore")
    conn.execute("CREATE TABLE bizcore.dim (sk BIGINT, payload VARCHAR, member_flag BOOLEAN)")
    conn.execute("CREATE TABLE rawcore.source_data (sk BIGINT, payload VARCHAR, member_flag BOOLEAN)")
    conn.execute("INSERT INTO bizcore.dim VALUES (1,'old',FALSE),(3,'delete',FALSE),(4,'protected',TRUE),(5,'unknown',NULL)")
    conn.execute("INSERT INTO rawcore.source_data VALUES (1,'new',FALSE),(2,'insert',FALSE)")
  dialect = duckdb.DuckDBDialect()
  engine = dialect.get_execution_engine(SimpleNamespace(security=database, short_name="test"))
  for _ in range(2):
    execute_atomic_merge(dialect=dialect, engine=engine, plan=plan_for(dialect))
  expected = [(1,'new',False),(2,'insert',False),(4,'protected',True),(5,'unknown',None)]
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == expected
    conn.execute("DELETE FROM rawcore.source_data")
  with pytest.raises(ValidationError):
    execute_atomic_merge(dialect=dialect, engine=engine, plan=plan_for(dialect))
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == expected


@pytest.mark.parametrize("dialect_cls", DIALECTS)
def test_ordinary_source_guard_uses_same_snapshot(dialect_cls):
  dialect = dialect_cls()
  plan = plan_for(dialect)
  sql = dialect.render_merge_no_ordinary_source_violation(
    source_sql=plan.snapshot_sql, protected_flags=plan.protected_flags,
  )
  assert plan.snapshot_sql in sql
  assert dialect.render_identifier("member_flag") in sql
  assert dialect.render_literal(False) in sql


def test_bigquery_protected_only_guard_precedes_merge():
  dialect = bigquery.BigQueryDialect()
  plan = plan_for(dialect)
  script = build_atomic_merge_script(dialect=dialect, plan=plan)
  assert script.index("without ordinary members") < script.index(plan.merge_sql)


def test_duckdb_system_only_source_does_not_delete_ordinary_rows(tmp_path):
  driver = pytest.importorskip("duckdb")
  database = str(tmp_path / "protected_only.duckdb")
  with driver.connect(database) as conn:
    conn.execute("CREATE SCHEMA bizcore; CREATE SCHEMA rawcore")
    conn.execute("CREATE TABLE bizcore.dim (sk BIGINT, payload VARCHAR, member_flag BOOLEAN)")
    conn.execute("CREATE TABLE rawcore.source_data (sk BIGINT, payload VARCHAR, member_flag BOOLEAN)")
    conn.execute("INSERT INTO bizcore.dim VALUES (1,'ordinary',FALSE),(2,'default',TRUE)")
    conn.execute("INSERT INTO rawcore.source_data VALUES (2,'default',TRUE),(3,'unknown',NULL)")
  dialect = duckdb.DuckDBDialect()
  engine = dialect.get_execution_engine(SimpleNamespace(security=database, short_name="test"))
  with pytest.raises(ValidationError, match="without ordinary members"):
    execute_atomic_merge(dialect=dialect, engine=engine, plan=plan_for(dialect))
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == [(1,'ordinary',False),(2,'default',True)]


@pytest.mark.parametrize("resolved", [True, False])
def test_duckdb_inferred_members_have_no_special_delete_protection(tmp_path, resolved):
  driver = pytest.importorskip("duckdb")
  database = str(tmp_path / "inferred_members.duckdb")
  with driver.connect(database) as conn:
    conn.execute("CREATE SCHEMA bizcore; CREATE SCHEMA rawcore")
    for table in ("bizcore.dim", "rawcore.source_data"):
      conn.execute(f"CREATE TABLE {table} (sk BIGINT, payload VARCHAR, default_flag BOOLEAN, inferred_flag BOOLEAN)")
    conn.execute("INSERT INTO bizcore.dim VALUES (1,'placeholder',FALSE,TRUE),"
                 "(2,'obsolete inferred',FALSE,TRUE),(3,'default',TRUE,FALSE),"
                 "(4,'obsolete regular',FALSE,FALSE)")
    conn.execute("INSERT INTO rawcore.source_data VALUES (5,'new inferred',FALSE,TRUE)")
    if resolved:
      conn.execute("INSERT INTO rawcore.source_data VALUES (1,'resolved',FALSE,FALSE)")
  dialect = duckdb.DuckDBDialect()
  engine = dialect.get_execution_engine(SimpleNamespace(security=database, short_name="test"))
  plan = plan_for(dialect,
    source_select_sql="SELECT sk, payload, default_flag, inferred_flag FROM rawcore.source_data",
    columns=("sk", "payload", "default_flag", "inferred_flag"),
    protected_flags=("default_flag",),
  )
  expected = [(3,'default',True,False),(5,'new inferred',False,True)]
  if resolved:
    expected.insert(0, (1,'resolved',False,False))
  for _ in range(2):
    execute_atomic_merge(dialect=dialect, engine=engine, plan=plan)
    with driver.connect(database) as conn:
      assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == expected


def guarded_plan(dialect, *, filtered=False):
  q = dialect.render_identifier
  flag = q("default_flag")
  guard = q("elevata_merge_default_status")
  false = dialect.render_literal(False)
  true = dialect.render_literal(True)
  source = (f"SELECT sk, payload, CASE WHEN {flag} = {true} THEN 1 "
            f"WHEN {flag} = {false} THEN 0 ELSE -1 END AS {guard} FROM rawcore.source_data")
  if filtered:
    source += f" WHERE {flag} = {false}"
  return plan_for(dialect, source_select_sql=source, columns=("sk", "payload"),
    protected_flags=(), snapshot_guard_column="elevata_merge_default_status")


@pytest.mark.parametrize("dialect_cls", DIALECTS)
@pytest.mark.parametrize("filtered", [False, True])
def test_snapshot_guard_is_not_a_target_column(dialect_cls, filtered):
  dialect = dialect_cls()
  plan = guarded_plan(dialect, filtered=filtered)
  guard = dialect.render_identifier(plan.snapshot_guard_column)
  assert guard in " ".join(plan.setup_sql)
  assert f"0 AS {guard}" in " ".join(plan.setup_sql)
  assert guard not in plan.merge_sql
  assert plan.protected_flags == ()
  if dialect_cls == bigquery.BigQueryDialect:
    script = build_atomic_merge_script(dialect=dialect, plan=plan)
    assert script.index("only default members") < script.index(plan.merge_sql)


@pytest.mark.parametrize("statuses,violation", [
  ([1, 0], 0), ([0], 0), ([1], 1), ([], 1),
  ([1, 1], 1), ([1, 1, 0], 0), ([1, 0, -1], 0),
  ([1, 0, None], 0), ([0, 1], 0), ([-1], 0), ([None], 0),
])
def test_default_status_guard_relational_data(statuses, violation):
  import sqlite3
  dialect = duckdb.DuckDBDialect()
  sql = dialect.render_merge_default_status_violation(source_sql="snapshot",
    guard_column="status")
  with sqlite3.connect(":memory:") as conn:
    conn.execute("CREATE TABLE snapshot (status INTEGER)")
    conn.executemany("INSERT INTO snapshot VALUES (?)", [(value,) for value in statuses])
    assert conn.execute(sql).fetchone() == (violation,)


@pytest.mark.parametrize("overrides", [
  {"snapshot_guard_column": "sk"},
  {"snapshot_guard_column": "SK"},
  {"snapshot_guard_column": ""},
  {"snapshot_guard_column": "status", "delete_missing": False},
])
def test_invalid_snapshot_guard_contract(overrides):
  with pytest.raises(ValueError, match="guard contract"):
    plan_for(duckdb.DuckDBDialect(), **overrides)


def test_duckdb_default_filter_and_unfiltered_guard(tmp_path):
  driver = pytest.importorskip("duckdb")
  database = str(tmp_path / "default_scope.duckdb")
  with driver.connect(database) as conn:
    conn.execute("CREATE SCHEMA bizcore; CREATE SCHEMA rawcore")
    conn.execute("CREATE TABLE bizcore.dim (sk BIGINT, payload VARCHAR)")
    conn.execute("CREATE TABLE rawcore.source_data (sk BIGINT, payload VARCHAR, default_flag BOOLEAN)")
    conn.execute("INSERT INTO bizcore.dim VALUES (1,'old'),(3,'obsolete'),(-1,'default')")
    conn.execute("INSERT INTO rawcore.source_data VALUES (1,'new',FALSE),(-1,'default',TRUE)")
  dialect = duckdb.DuckDBDialect()
  engine = dialect.get_execution_engine(SimpleNamespace(security=database, short_name="test"))
  unfiltered = guarded_plan(dialect)
  filtered = guarded_plan(dialect, filtered=True)
  execute_atomic_merge(dialect=dialect, engine=engine, plan=unfiltered)
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == [(-1,'default'),(1,'new')]
  execute_atomic_merge(dialect=dialect, engine=engine, plan=filtered)
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == [(1,'new')]
    conn.execute("DELETE FROM rawcore.source_data WHERE default_flag = TRUE")
  execute_atomic_merge(dialect=dialect, engine=engine, plan=unfiltered)
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == [(1,'new')]
    conn.execute("DELETE FROM rawcore.source_data")
    conn.execute("INSERT INTO rawcore.source_data VALUES (-1,'default',TRUE)")
  for plan in (unfiltered, filtered):
    with pytest.raises(ValidationError):
      execute_atomic_merge(dialect=dialect, engine=engine, plan=plan)
  with driver.connect(database) as conn:
    assert conn.execute("SELECT * FROM bizcore.dim ORDER BY sk").fetchall() == [(1,'new')]
