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

from metadata.rendering.dialects.mssql import MssqlDialect
from metadata.rendering.dialects.consumer_keys.base import NativeConsumerKeyServingError
from metadata.services import consumer_key_serving_preview as serving_preview
from metadata.services import consumer_key_serving_publication as publication


BINDING = {"source_field": {"column_name": "Customer ID", "dataset_name": "Sales Facts"},
  "mapping_schema": "keymap", "mapping_table": "ck_example", "proposed_field": "ck_customer",
  "owner": "bc_dim_customer", "roles": ["fact"]}
BASE = "SELECT customer AS [Customer ID] FROM bizcore.sales"
ORIGINAL = (1, "Customer ID", "nvarchar(64)", 128, 0, 0, "SQL_Latin1_General_CP1_CI_AS", False, None, False, None)
GENERATED = (2, "ck_customer", "bigint", 8, 19, 0, None, True, None, False, None)


def native_cursor(*, shapes=(), counts=()):
  conn = Mock()
  conn.execute.return_value = conn
  conn.fetchall.side_effect = shapes
  conn.fetchone.side_effect = counts
  return conn


def test_native_projection_uses_exact_hash_comparison_without_changing_original_projection():
  dialect = MssqlDialect()
  sql = dialect.render_consumer_key_serving_projection(select_sql=BASE, bindings=[BINDING])
  assert f"FROM (\n{BASE}\n) AS [ck_source]" in sql
  assert "[ck_source].*" in sql
  assert "LEFT JOIN" in sql and "[ck_map_1].[consumer_key] AS [ck_customer]" in sql
  assert "COLLATE Latin1_General_100_BIN2" in sql
  assert "DATALENGTH(CONVERT(nvarchar(max), [ck_source].[Customer ID])) = 128" in sql
  assert dialect.render_create_or_replace_view(schema="serving", view="Sales Facts", select_sql=sql).startswith("CREATE OR ALTER VIEW")


def test_native_result_shape_checks_length_collation_and_nullability():
  dialect = MssqlDialect()
  conn = native_cursor(shapes=[[ORIGINAL], [ORIGINAL, GENERATED]])
  native = dialect.get_consumer_key_serving_inspector(conn)
  base, candidate = native.inspect_projection_shape(base=BASE, select="candidate query", bindings=[BINDING])
  assert candidate[:1] == base and candidate[-1][1] == "BIGINT"
  assert all("sys.dm_exec_describe_first_result_set" in call.args[0] for call in conn.execute.call_args_list)
  assert [call.args[1] for call in conn.execute.call_args_list] == [BASE, "candidate query"]
  changed_collation = (*ORIGINAL[:6], "Latin1_General_100_BIN2", *ORIGINAL[7:])
  conn = native_cursor(shapes=[[ORIGINAL], [changed_collation, GENERATED]])
  with pytest.raises(NativeConsumerKeyServingError, match="preserve the original"):
    dialect.get_consumer_key_serving_inspector(conn).inspect_projection_shape(base=BASE, select="candidate", bindings=[BINDING])


@pytest.mark.parametrize("invalid, native_distinct, expected_issue", [(0, 2, None),
  (1, 2, "invalid_non_null_hashes"), (0, 1, "native_hash_equality_changed")])
def test_native_projection_uses_shared_coverage_rules(invalid, native_distinct, expected_issue):
  dialect = MssqlDialect()
  candidate = {"base": BASE, "select": "candidate", "bindings": [BINDING]}
  conn = native_cursor(shapes=[[ORIGINAL], [ORIGINAL, GENERATED]],
    counts=[(4,), (4, 1, 2, 0, 0, 2, 0, invalid, native_distinct)])
  evidence, coverage, issues = serving_preview._inspect_rendered_candidate(conn=conn, dialect=dialect, candidate=candidate)
  assert evidence["base_row_count"] == evidence["candidate_row_count"] == 4
  assert evidence["original_projection_preserved"] and evidence["generated_datatypes"] == {"ck_customer": "BIGINT"}
  assert coverage["ck_customer"]["null_source_rows"] == 1
  assert coverage["ck_customer"]["invalid_non_null_hash_rows"] == invalid
  assert evidence["inspection_status"] == ("gaps_detected" if expected_issue else "checked")
  assert [issue["code"] for issue in issues] == ([expected_issue] if expected_issue else [])
  sql = conn.execute.call_args.args[0]
  assert "COUNT_BIG" in sql and "COLLATE Latin1_General_100_BIN2" in sql
  assert "TRY_CONVERT(varbinary(32)" in sql and "FILTER (WHERE" not in sql


def test_native_relationship_probe_compares_original_membership_and_consumer_membership():
  dialect = MssqlDialect()
  conn = native_cursor(counts=[(4, 1, 0, 0, 0, 0, 0, 3, 3)])
  dimension = {**BINDING, "source_field": {"column_name": "Member ID", "dataset_name": "Customer"},
    "proposed_field": "ck_member", "roles": ["dimension"]}
  counts = serving_preview._inspect_candidate_relationship(conn=conn, dialect=dialect,
    fact={"select": "SELECT fact_data"}, dimension={"select": "SELECT dim_data"},
    fact_binding=BINDING, dimension_binding=dimension)
  assert counts["fact_rows"] == 4 and counts["original_matched_rows"] == counts["consumer_matched_rows"] == 3
  assert not counts["different_member_rows"] and not counts["changed_membership_rows"]
  sql = conn.execute.call_args.args[0]
  assert "OUTER APPLY" not in sql and "TOP (1)" not in sql
  assert sql.count("SELECT DISTINCT") == 3
  assert "SELECT DISTINCT d.[Member ID] AS hash_value, 1 AS matched" in sql
  assert "SELECT DISTINCT d.[ck_member] AS consumer_value, 1 AS matched" in sql
  assert "SELECT DISTINCT d.[Member ID] AS hash_value, d.[ck_member] AS consumer_value, 1 AS matched" in sql
  assert "LEFT JOIN dimension_hashes AS hm ON hm.hash_value = f.[Customer ID]" in sql
  assert "LEFT JOIN dimension_keys AS cm ON cm.consumer_value = f.[ck_customer]" in sql
  assert "LEFT JOIN dimension_pairs AS sm ON sm.hash_value = f.[Customer ID] AND sm.consumer_value = f.[ck_customer]" in sql
  assert "hash_match = 1 AND consumer_match = 1 AND same_member = 0" in sql
  assert "COLLATE" not in sql  # original relationship comparison is not silently normalized


def test_native_existing_view_checks_catalog_type_shape_and_full_row_multiset():
  dialect = MssqlDialect()
  offset = (3, "Observed At", "datetimeoffset(7)", 10, 34, 7, None, True, None, False, None)
  shape = [ORIGINAL, GENERATED, offset]
  conn = native_cursor(shapes=[[(42, 1)], shape, shape, [(42, 1)]], counts=[None])
  assert dialect.get_consumer_key_serving_inspector(conn).verify_existing_view(
    schema="serving", name="Sales Facts", expected=BASE) == 42
  calls = conn.execute.call_args_list
  assert "sys.views" in calls[0].args[0] and calls[0].args[1:] == ("serving", "Sales Facts")
  assert calls[1].args[1] == "SELECT * FROM [serving].[Sales Facts]"
  assert calls[2].args[1] == BASE
  sql = calls[3].args[0]
  assert "UNION ALL" in sql and "EXCEPT" not in sql
  assert "CAST(1 AS bigint)" in sql and "CAST(-1 AS bigint)" in sql
  assert "GROUP BY value_0, value_1, value_2, value_3, value_4 HAVING SUM(row_delta) <> 0" in sql
  assert "CONVERT(varbinary(128), r.[Customer ID])" in sql and "DATALENGTH(r.[Customer ID])" in sql
  assert "r.[ck_customer]" in sql and "DATEPART(TZOFFSET, r.[Observed At])" in sql


@pytest.mark.parametrize("reason, shapes, counts, expected_calls", [
  ("existing managed view", [[]], [], 1),
  ("unsupported options", [[(42, 0)]], [], 1),
  ("view shape differs", [[(42, 1)], [ORIGINAL], [ORIGINAL, GENERATED]], [], 3),
  ("canonical projection", [[(42, 1)], [ORIGINAL], [ORIGINAL]], [(1,)], 4),
  ("without a supported exact", [[(42, 1)], *[[(1, "Value", "xml", -1, 0, 0, None, True, None, False, None)]] * 2], [], 3),
  ("identity changed", [[(42, 1)], [ORIGINAL], [ORIGINAL], [(43, 1)]], [None], 5),
])
def test_native_existing_view_fails_closed(reason, shapes, counts, expected_calls):
  dialect = MssqlDialect()
  conn = native_cursor(shapes=shapes, counts=counts)
  with pytest.raises(NativeConsumerKeyServingError, match=reason):
    dialect.get_consumer_key_serving_inspector(conn).verify_existing_view(
      schema="serving", name="Sales Facts", expected=BASE)
  assert conn.execute.call_count == expected_calls


@pytest.mark.parametrize("physical_match", [True, False])
def test_publication_review_requires_native_view_and_replayed_evidence(tmp_path, monkeypatch, physical_match):
  dialect = Mock(DIALECT_NAME="mssql")
  engine = Mock()
  state_store = Mock()
  state_store.state_file_path.return_value = tmp_path / "architecture_state.json"
  recorded = SimpleNamespace(fingerprint="applied")
  monkeypatch.setattr(publication, "read_applied_consumer_key_baseline", Mock(return_value=recorded))
  plan = Mock()
  plan.to_payload.return_value = {"fingerprint": "semantic"}
  monkeypatch.setattr(publication, "build_consumer_key_plan", Mock(return_value=plan))
  monkeypatch.setattr(publication, "review_applied_identity_contracts", Mock(return_value=([], [])))
  service = Mock()
  service.build_desired_state.return_value = SimpleNamespace(fingerprint="desired")
  monkeypatch.setattr(publication, "ArchitectureStateService", Mock(return_value=service))
  monkeypatch.setattr(publication, "project_consumer_key_serving_state", Mock(return_value=SimpleNamespace(fingerprint="projected")))
  render = {"semantic_plan_fingerprint": "semantic", "demanded_state_fingerprint": "desired",
    "serving_schema": "serving", "bindings": []}
  candidates = {"Sales Facts": {"previous_select": BASE}}
  monkeypatch.setattr(publication, "build_consumer_key_serving_render_preview", Mock(return_value=(render, candidates)))
  inspected = {"fingerprint": "candidate-review", "allocation_preflight_fingerprint": "allocation",
    "target_binding": "target", "target_context": "dev/msdwh", "issues": [], "bindings": [], "deployment_preflight": "verified_for_review",
    "architecture_preview": {"projected_state_fingerprint": "projected", "affected_dataset_count": 1, "column_changes": [{}]},
    "views": [{"dataset_name": "Sales Facts", "publication_action": "extend", "new_field_count": 1}]}
  inspect = Mock(return_value=inspected)
  monkeypatch.setattr(publication, "inspect_mssql_serving_candidates", inspect)
  conn = Mock()
  @contextmanager
  def bound_transaction(**kwargs):
    assert kwargs["allocation"] == {"target_binding": "target", "fingerprint": "allocation"}
    assert kwargs["target_system_short"] == "msdwh"
    yield conn
  monkeypatch.setattr(publication, "_candidate_inspection_transaction", bound_transaction)
  verify = dialect.get_consumer_key_serving_inspector.return_value.verify_existing_view
  if not physical_match:
    verify.side_effect = NativeConsumerKeyServingError("The existing view differs from the canonical projection.")
  report = publication.review_consumer_key_serving_publication(dialect=dialect, engine=engine,
    state_store=state_store, target_system_short="msdwh", profile_name="dev")
  assert report["status"] == ("ready" if physical_match else "blocked")
  assert report["preflight_fingerprint"] == "candidate-review"
  assert report["target_context"] == "dev/msdwh" and report["target_binding"] == "target"
  assert report["views"][0]["existing_view_status"] == ("checked" if physical_match else "failed")
  assert report["execution_supported"] is True
  verify.assert_called_once_with(schema="serving", name="Sales Facts", expected=BASE)
  state_store.update.assert_not_called()
  conn.execute.assert_not_called()  # only the dialect inspector owns the native probe


@pytest.mark.parametrize("dialect, fingerprint", [(Mock(DIALECT_NAME="postgres"), "review"), (MssqlDialect(), "")])
def test_publication_requires_supported_target_and_review(dialect, fingerprint):
  state_store = Mock()
  with pytest.raises(publication.ConsumerKeyServingPublicationError, match="requires a reviewed"):
    publication.publish_consumer_key_serving(expected_fingerprint=fingerprint, dialect=dialect,
      engine=Mock(), state_store=state_store, target_system_short="msdwh")
  assert not state_store.mock_calls


def test_native_publication_alters_only_the_reviewed_existing_view():
  dialect = MssqlDialect()
  conn = native_cursor(shapes=[[(42, 1)], [(42, 1)]])
  native = dialect.get_consumer_key_serving_inspector(conn)
  native.alter_existing_view(schema="serving", name="Sales Facts", select=BASE, expected_object_id=42)
  calls = conn.execute.call_args_list
  assert "sys.views" in calls[0].args[0] and "sys.indexes" in calls[0].args[0]
  assert "sys.triggers" in calls[0].args[0] and "is_schema_bound" in calls[0].args[0]
  assert calls[1].args[0] == "SET ANSI_NULLS ON; SET QUOTED_IDENTIFIER ON;"
  assert calls[2].args[0] == f"ALTER VIEW [serving].[Sales Facts] AS\n{BASE}"
  assert "sys.views" in calls[3].args[0]


@pytest.mark.parametrize("rows", [[], [(42, 0)], [(43, 1)]])
def test_native_publication_never_alters_missing_unsupported_or_replaced_view(rows):
  dialect = MssqlDialect()
  conn = native_cursor(shapes=[rows])
  with pytest.raises(NativeConsumerKeyServingError):
    dialect.get_consumer_key_serving_inspector(conn).alter_existing_view(
      schema="serving", name="Sales Facts", select=BASE, expected_object_id=42)
  assert conn.execute.call_count == 1



def test_sql_server_candidate_rechecks_evidence_on_same_bound_connection(tmp_path, monkeypatch):
  cursor = object()
  dialect = Mock(DIALECT_NAME="mssql")
  @contextmanager
  def transaction(*, expected_target_binding):
    assert expected_target_binding == "target"
    yield cursor
  engine = SimpleNamespace(consumer_key_allocation_transaction=transaction)
  monkeypatch.setattr(serving_preview, "build_consumer_key_physical_preview", Mock(return_value={"status": "preview"}))
  replay = Mock(return_value={"status": "no_changes", "fingerprint": "reviewed"})
  monkeypatch.setattr(serving_preview, "_allocation_plan", replay)
  kwargs = dict(dialect=dialect, engine=engine, target_system_short="msdwh", profile_name="dev",
    state_path=tmp_path / "allocation.json", allocation={"target_binding": "target", "fingerprint": "reviewed"},
    retained=None, retained_keys=[])
  with serving_preview._candidate_inspection_transaction(**kwargs) as actual:
    assert actual is cursor
  dialect.get_consumer_key_allocator.assert_called_once_with(cursor)
  assert replay.call_args.kwargs["target_binding"] == "target"
  assert replay.call_args.kwargs["initialize"] is False
  replay.return_value = {"status": "no_changes", "fingerprint": "different"}
  with pytest.raises(serving_preview.ConsumerKeyServingPreviewError, match="evidence changed"):
    with serving_preview._candidate_inspection_transaction(**kwargs):
      pytest.fail("must not inspect on changed evidence")


@pytest.mark.parametrize("outcome", ["published", "mapping_changed", "commit_failed"])
def test_mssql_publication_replays_evidence_and_scopes_state_advancement(tmp_path, monkeypatch, outcome):
  from dataclasses import replace
  from metadata.architecture.state import ArchitectureState, DatasetState, ColumnState
  from metadata.architecture.store import ArchitectureStateStore

  def dataset(name):
    return DatasetState(dataset_key=f"serving.{name}", schema_short_name="serving",
      dataset_name=name, materialization_type="view", incremental_strategy=None,
      historize=False, is_hist=False, active=True)

  customer = dataset("Customer")
  unchanged = dataset("Sales Facts")
  original = ArchitectureState(datasets=(customer, unchanged))
  projected = replace(original, datasets=(replace(customer, column_states=(
    ColumnState(column_name="ck_customer", datatype="BIGINT", nullable=True, active=True,
      is_system_managed=True, system_role="consumer_key"),)), unchanged))
  store = ArchitectureStateStore(base_path=tmp_path / "architecture")
  store.save(original)
  marker = publication.publication_pending_path(store)
  dialect = Mock(DIALECT_NAME="mssql")
  native = dialect.get_consumer_key_serving_inspector.return_value
  native.verify_existing_view.side_effect = lambda *, schema, name, expected: {"Customer": 42, "Sales Facts": 43}[name]
  conn = Mock()

  @contextmanager
  def transaction(*, expected_target_binding):
    assert expected_target_binding == "bound"
    yield conn
    if outcome == "commit_failed":
      raise ValueError("commit failed")

  def alter(**kwargs):
    assert marker.exists()
    assert kwargs == {"schema": "serving", "name": "Customer", "select": "new", "expected_object_id": 42}

  native.alter_existing_view.side_effect = alter
  candidates = {"Customer": {"previous_select": "old", "select": "new"},
    "Sales Facts": {"previous_select": "same", "select": "same"}}
  views = [{"dataset_name": "Customer", "publication_action": "extend"},
    {"dataset_name": "Sales Facts", "publication_action": "unchanged"}]
  architecture = {"declared_state_fingerprint": original.fingerprint,
    "projected_state_fingerprint": projected.fingerprint,
    "reviewed_recorded_state_fingerprint": original.fingerprint,
    "datasets": [{"dataset_key": customer.dataset_key}, {"dataset_key": unchanged.dataset_key}]}
  inspected = {"architecture_preview": architecture, "serving_schema": "serving",
    "target_binding": "bound", "target_context": "dev/msdwh", "bindings": [], "views": views,
    "relationships": [], "semantic_plan_fingerprint": "semantic",
    "allocation_preflight_fingerprint": "allocation"}
  monkeypatch.setattr(publication, "_review", Mock(return_value=(
    {"status": "ready", "fingerprint": "review", "views": views}, candidates, inspected)))
  service = Mock()
  service.build_declared_state.return_value = original
  monkeypatch.setattr(publication, "ArchitectureStateService", Mock(return_value=service))
  monkeypatch.setattr(publication, "project_consumer_key_serving_state", Mock(return_value=projected))
  monkeypatch.setattr(publication, "resolve_architecture_artifact_context", Mock(return_value=SimpleNamespace(label="dev/msdwh")))
  allocation_store = Mock()
  from contextlib import nullcontext
  allocation_store.locked.side_effect = nullcontext
  monkeypatch.setattr(publication, "ConsumerKeyAllocationStateStore", Mock(return_value=allocation_store))
  monkeypatch.setattr(publication, "build_consumer_key_physical_preview", Mock(return_value={"status": "preview"}))
  replay = Mock(return_value={"status": "no_changes",
    "fingerprint": "changed" if outcome == "mapping_changed" else "allocation"})
  monkeypatch.setattr(publication, "_allocation_plan", replay)
  monkeypatch.setattr(publication, "_inspect_rendered_candidate", Mock(return_value=({}, {}, [])))
  monkeypatch.setattr(publication, "_inspect_candidate_relationships", Mock(return_value=([], [], "checked")))
  monkeypatch.setattr(publication, "build_consumer_key_serving_render_preview", Mock(return_value=(
    {"render_status": "rendered", "semantic_plan_fingerprint": "semantic", "architecture_preview": architecture}, candidates)))
  kwargs = dict(expected_fingerprint="review", dialect=dialect,
    engine=SimpleNamespace(consumer_key_allocation_transaction=transaction),
    state_store=store, target_system_short="msdwh", profile_name="dev", state_path=tmp_path / "allocation.json")
  if outcome == "published":
    result = publication.publish_consumer_key_serving(**kwargs)
    assert result["status"] == "published" and result["views"] == views[:1]
    assert store.load().fingerprint == projected.fingerprint and not marker.exists()
    assert native.verify_existing_view.call_count == 4
    native.alter_existing_view.assert_called_once()
  else:
    with pytest.raises(publication.ConsumerKeyServingPublicationError):
      publication.publish_consumer_key_serving(**kwargs)
    assert store.load().fingerprint == original.fingerprint
    assert marker.exists() == (outcome == "commit_failed")
    assert native.alter_existing_view.call_count == (1 if outcome == "commit_failed" else 0)
  assert replay.call_args.kwargs["target_binding"] == "bound"
  assert replay.call_args.kwargs["initialize"] is False
  conn.execute.assert_not_called()


@pytest.mark.parametrize("rows, expected, blocked", [
  ([("V", "ck_" + "a" * 32, "bigint", True, 127, 127)], True, False),
  ([("V", "ck_" + "a" * 32, "bigint", True, 127, 127)], False, True),
  ([("V", "ck_" + "a" * 32, "bigint", False, 127, 127)], True, True),
  ([("V", "ck_" + "a" * 32, "int", True, 56, 56)], True, True),
  ([("V", "ck_" + "a" * 32, "bigint", True, 500, 127)], True, True),
  ([("V", "Customer ID", "nvarchar", True, 231, 231)], True, True),
  ([], True, False),
  (None, True, True),
])
def test_sql_server_ordinary_load_guards_applied_generated_fields(rows, expected, blocked):
  from metadata.architecture.physical_state import (
    verify_applied_consumer_key_view, PhysicalArchitectureDiscoveryError,
  )
  from contextlib import nullcontext
  target = SimpleNamespace(target_schema=SimpleNamespace(schema_name="serving"),
    target_dataset_name="Customer")
  engine = Mock()
  engine.fetch_all.return_value = rows
  applied = SimpleNamespace(dataset_key="serving.Customer", column_states=[
    SimpleNamespace(column_name="ck_" + "a" * 32, system_role="consumer_key")] if expected else [])
  with pytest.raises(PhysicalArchitectureDiscoveryError) if blocked else nullcontext():
    verify_applied_consumer_key_view(target_dataset=target, dialect=MssqlDialect(),
      exec_engine=engine, operational=applied)


def test_native_retirement_preserves_exact_remaining_shape_and_row_multiplicities():
  dialect = MssqlDialect()
  alias = "ck_" + "a" * 32
  retained = "ck_" + "b" * 32
  old_shape = [ORIGINAL, (2, alias, *GENERATED[2:]), (3, retained, *GENERATED[2:])]
  new_shape = [ORIGINAL, (2, retained, *GENERATED[2:])]
  conn = native_cursor(shapes=[[(42, 1)], old_shape, old_shape, [(42, 1)],
    old_shape, new_shape, [(42, 1)]], counts=[None, None, (19,)])
  native = dialect.get_consumer_key_serving_inspector(conn)
  assert native.verify_retirement_candidate(schema="serving", name="Sales Facts",
    previous="previous query", select="candidate query", removed=[alias]) == (19, 42)
  sql = [call.args[0] for call in conn.execute.call_args_list]
  row_comparisons = [statement for statement in sql if "HAVING SUM(row_delta) <> 0" in statement]
  assert len(row_comparisons) == 2
  assert f"SELECT [Customer ID], [{retained}] FROM [serving].[Sales Facts]" in row_comparisons[1]
  assert f"r.[{alias}]" not in row_comparisons[1]
  assert "CONVERT(varbinary(128), r.[Customer ID])" in row_comparisons[1]
  assert "UNION ALL" in row_comparisons[1] and "EXCEPT" not in row_comparisons[1]
  assert any("COUNT_BIG(*)" in statement for statement in sql)
  assert not any("ALTER VIEW" in statement for statement in sql)


@pytest.mark.parametrize("reason", ["unexpected_column", "non_consumer", "changed_values", "changed_identity"])
def test_native_retirement_blocks_non_removal_changes(reason, monkeypatch):
  dialect = MssqlDialect()
  alias = "ck_" + "a" * 32
  conn = native_cursor(counts=[(19,)])
  native = dialect.get_consumer_key_serving_inspector(conn)
  shape = [("Customer ID", "NVARCHAR(64)", 128, 0, 0, "SQL_Latin1_General_CP1_CI_AS", False, None),
    (alias, "BIGINT", 8, 19, 0, None, True, None)]
  monkeypatch.setattr(native, "verify_existing_view", Mock(return_value=42))
  monkeypatch.setattr(native, "candidate_shape", Mock(side_effect=[
    shape, shape if reason == "unexpected_column" else shape[:1]]))
  compare = Mock(return_value=(reason == "changed_values"))
  monkeypatch.setattr(native, "_row_multiset_differs", compare)
  monkeypatch.setattr(native, "_managed_view_id", Mock(return_value=43 if reason == "changed_identity" else 42))
  with pytest.raises(NativeConsumerKeyServingError):
    native.verify_retirement_candidate(schema="serving", name="Sales Facts", previous="old", select="new",
      removed=["Customer ID"] if reason == "non_consumer" else [alias])
  if reason in {"unexpected_column", "non_consumer"}:
    compare.assert_not_called()
  assert not any("ALTER VIEW" in call.args[0] for call in conn.execute.call_args_list)


@pytest.mark.parametrize("outcome", ["retired", "stale_evidence", "changed_identity", "commit_failed"])
def test_sql_server_retirement_rechecks_bound_evidence_and_recovers_atomically(tmp_path, monkeypatch, outcome):
  from contextlib import nullcontext
  from dataclasses import replace
  from metadata.architecture.state import ArchitectureState, DatasetState, ColumnState
  from metadata.architecture.store import ArchitectureStateStore
  alias = "ck_" + "a" * 32
  def dataset(name, columns=()):
    return DatasetState(dataset_key=f"serving.{name}", schema_short_name="serving", dataset_name=name,
      materialization_type="view", incremental_strategy=None, historize=False, is_hist=False,
      active=True, column_states=columns)
  affected = dataset("Customer", (ColumnState(column_name=alias, datatype="BIGINT", nullable=True,
    active=True, is_system_managed=True, system_role="consumer_key"),))
  unaffected = dataset("Unchanged")
  original = ArchitectureState(datasets=(affected, unaffected))
  merged = replace(original, datasets=(dataset("Customer"), unaffected))
  store = ArchitectureStateStore(base_path=tmp_path / "architecture")
  store.save(original)
  marker = publication.publication_pending_path(store)
  dialect = Mock(DIALECT_NAME="mssql")
  native = dialect.get_consumer_key_serving_inspector.return_value
  native.verify_retirement_candidate.return_value = (19, 42)
  native.verify_existing_view.return_value = 43 if outcome == "changed_identity" else 42
  conn = Mock()
  executing = False

  @contextmanager
  def transaction(*, expected_target_binding):
    assert expected_target_binding == "bound"
    yield conn
    if executing and outcome == "commit_failed":
      raise ValueError("commit failed")

  engine = SimpleNamespace(consumer_key_target_binding=lambda: "bound",
    consumer_key_allocation_transaction=transaction)
  candidates = {"Customer": {"schema": "serving", "previous": "old", "select": "new", "removed": [alias]}}
  body = {"status": "ready", "mapping_keys": ["mapping"], "retired_field_count": 1,
    "views": [{"dataset_name": "Customer", "retired_fields": [alias]}]}
  monkeypatch.setattr(publication, "_retirement_candidates", Mock(return_value=(body, candidates, merged)))
  allocation_store = Mock()
  allocation_store.locked.side_effect = nullcontext
  monkeypatch.setattr(publication, "ConsumerKeyAllocationStateStore", Mock(return_value=allocation_store))
  monkeypatch.setattr(publication, "build_consumer_key_applied_physical_preview", Mock(return_value={"status": "preview"}))
  replay = Mock(return_value={"status": "no_changes", "fingerprint": "allocation"})
  monkeypatch.setattr(publication, "_allocation_plan", replay)

  def alter(**kwargs):
    assert marker.exists()
    assert kwargs == {"schema": "serving", "name": "Customer", "select": "new", "expected_object_id": 42}
  native.alter_existing_view.side_effect = alter
  kwargs = dict(dialect=dialect, engine=engine, state_store=store,
    target_system_short="msdwh", profile_name="dev", state_path=tmp_path / "allocation.json")
  review = publication.review_consumer_key_serving_retirement(**kwargs)
  assert review["status"] == "ready" and review["target_binding"] == "bound"
  assert review["views"][0]["candidate_row_count"] == 19
  native.alter_existing_view.assert_not_called()
  assert not marker.exists() and store.load().fingerprint == original.fingerprint
  executing = True
  if outcome == "stale_evidence":
    replay.return_value = {"status": "no_changes", "fingerprint": "changed"}
  if outcome == "retired":
    result = publication.retire_consumer_key_serving(expected_fingerprint=review["fingerprint"], **kwargs)
    assert result["status"] == "retired" and result["retired_field_count"] == 1
    assert store.load().fingerprint == merged.fingerprint and not marker.exists()
    native.alter_existing_view.assert_called_once()
  else:
    with pytest.raises(publication.ConsumerKeyServingPublicationError):
      publication.retire_consumer_key_serving(expected_fingerprint=review["fingerprint"], **kwargs)
    assert store.load().fingerprint == original.fingerprint
    assert marker.exists() == (outcome != "stale_evidence")
    assert native.alter_existing_view.call_count == (0 if outcome == "stale_evidence" else 1)
  assert replay.call_args.kwargs["target_binding"] == "bound"
  assert replay.call_args.kwargs["initialize"] is False
  assert native.verify_retirement_candidate.call_count == 2
  conn.execute.assert_not_called()
