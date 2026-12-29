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

import pytest

from metadata.architecture.paths import resolve_architecture_artifact_context
from metadata.architecture.service import ArchitectureStateService
from metadata.architecture.store import ArchitectureStateStore
from metadata.architecture.consumer_key_serving import (
  project_consumer_key_serving_state, preview_consumer_key_serving_architecture,
)
from metadata.models import TargetColumnInput, TargetDatasetInput
from metadata.rendering.dialects.dialect_factory import get_active_dialect
from metadata.services import consumer_key_serving_preview as serving_preview
from tests.test_consumer_key_planning import graph, configured, dataset, column, register_current
from tests.test_consumer_key_duckdb_allocation import warehouse, initialize


def test_native_projection_preserves_aggregate_and_independent_mapping_namespaces():
  duckdb = pytest.importorskip("duckdb")
  dialect = get_active_dialect("duckdb")
  bindings = [
    {"source_field": {"column_name": "Customer ID"}, "mapping_schema": "keymap",
      "mapping_table": "ck_first", "proposed_field": "ck_first_key"},
    {"source_field": {"column_name": "Customer ID"}, "mapping_schema": "keymap",
      "mapping_table": "ck_second", "proposed_field": "ck_second_key"},
  ]
  base = """SELECT customer AS "Customer ID", sum(amount) AS total
    FROM upstream WHERE amount > 0 GROUP BY customer"""
  sql = dialect.render_consumer_key_serving_projection(select_sql=base, bindings=bindings)
  assert sql.count("LEFT JOIN") == 2
  with duckdb.connect(":memory:") as conn:
    conn.execute("CREATE TABLE upstream(customer VARCHAR, amount INTEGER)")
    conn.execute("INSERT INTO upstream VALUES ('a', 2), ('a', 3), ('b', 5), (NULL, 7), ('c', -1)")
    conn.execute("CREATE SCHEMA keymap")
    conn.execute("CREATE TABLE keymap.ck_first(hash_key VARCHAR PRIMARY KEY, consumer_key BIGINT UNIQUE)")
    conn.execute("CREATE TABLE keymap.ck_second(hash_key VARCHAR PRIMARY KEY, consumer_key BIGINT UNIQUE)")
    conn.execute("INSERT INTO keymap.ck_first VALUES ('a', 1), ('b', 2)")
    conn.execute("INSERT INTO keymap.ck_second VALUES ('a', 9)")
    rows = conn.execute(f'SELECT * FROM ({sql}) AS result ORDER BY "Customer ID" NULLS LAST').fetchall()
    assert rows == [("a", 5, 1, 9), ("b", 5, 2, None), (None, 7, None, None)]
    assert [str(c[1]) for c in conn.description[-2:]] == ["BIGINT", "BIGINT"]


@pytest.mark.parametrize("with_gaps, fail_publication", [(False, False), (True, False), (False, True)])
def test_render_and_inspect_canonical_serving_selects_without_publication(warehouse, graph, with_gaps, fail_publication, monkeypatch, tmp_path):
  w = warehouse
  _, owner, serving, _, fact, fk, model, _ = graph
  # Supply actual upstream metadata and data to the existing logical renderer.
  # The candidate path must work before published Serving views exist.
  source = dataset("bizcore", "bc_sales_source")
  source_fk = column(source, "source_hash")
  source_amount = column(source, "source_amount", datatype="INTEGER", max_length=None)
  amount = column(fact, "Amount", datatype="INTEGER", max_length=None)
  from metadata.models import SemanticMetric
  SemanticMetric.objects.create(semantic_model=model, name="Total Amount", source_column=amount,
    base_aggregation="sum", format="integer")
  TargetDatasetInput.objects.create(target_dataset=fact, upstream_target_dataset=source, role="primary")
  TargetColumnInput.objects.create(target_column=fk, upstream_target_column=source_fk)
  TargetColumnInput.objects.create(target_column=amount, upstream_target_column=source_amount)
  for td in (serving.target_dataset, fact):
    td.materialization_type = "view"
    td.save(update_fields=["materialization_type"])
  q = w.dialect.quote_ident
  physical_source = f"{q(source.target_schema.schema_name)}.{q(source.target_dataset_name)}"
  w.sql(f"CREATE TABLE {physical_source} (source_hash VARCHAR, source_amount INTEGER)")
  values = [("b" * 64, 5), ("b" * 64, 8), (None, 2),
    ("a" * 64 if with_gaps else "d" * 64, 9)]
  for value in values:
    w.sql(f"INSERT INTO {physical_source} VALUES (?, ?)", value)
  initialize(w)
  mapping_before = w.rows()
  state_before = w.state_path.read_bytes()
  monkeypatch.setenv("ELEVATA_ARCH_STATE_DIR", str(tmp_path / "architecture"))
  context = resolve_architecture_artifact_context(target_system_short="cktest")
  store = ArchitectureStateStore(context=context)
  declared = ArchitectureStateService().build_declared_state()
  store.save(declared)
  architecture_before = store.state_file_path().read_bytes()
  from metadata.rendering.load_sql import render_load_sql_for_target
  base_state, base_bindings = serving_preview.resolve_applied_serving_dataset(
    dataset=fact, dialect=w.dialect, state_store=store)
  assert not base_bindings
  assert "keymap" not in render_load_sql_for_target(fact, w.dialect, consumer_key_bindings=base_bindings)
  preview, candidates = serving_preview.build_consumer_key_serving_render_preview(dialect=w.dialect)
  assert preview["render_status"] == "rendered", preview
  assert preview["view_count"] == 2
  assert preview["coverage_source"] == "candidate_select"
  assert all("CREATE OR REPLACE VIEW" in view["view_sql"] for view in preview["views"])
  assert all("LEFT JOIN" in view["view_sql"] for view in preview["views"])
  assert preview["coverage_status"] == "not_inspected"
  architecture = preview["architecture_preview"]
  assert architecture["status"] == "planned", architecture
  assert architecture["affected_dataset_count"] == 2
  assert len(architecture["column_changes"]) == 2
  assert all(action["strategy"] == "CREATE_OR_REPLACE_VIEW" for action in architecture["migration_actions"])
  phases = {}
  inspected = serving_preview.inspect_duckdb_serving_candidates(preview=preview, candidates=candidates,
    dialect=w.dialect, engine=w.engine, target_system_short="cktest", state_path=w.state_path,
    report_timing=phases.__setitem__)
  assert {"Allocation preflight", "Inspection transaction and evidence recheck", "Relationship coverage",
    "Architecture State baseline"} <= phases.keys()
  assert sum(name.startswith("Candidate coverage: ") for name in phases) == 2
  assert all(seconds >= 0 for seconds in phases.values())
  if not with_gaps and not fail_publication:
    untimed = serving_preview.inspect_duckdb_serving_candidates(preview=preview, candidates=candidates,
      dialect=w.dialect, engine=w.engine, target_system_short="cktest", state_path=w.state_path)
    assert untimed == inspected  # Wall-clock timings are not part of review evidence.
  assert inspected["coverage_status"] == ("gaps_detected" if with_gaps else "checked"), inspected
  fact_view = next(view for view in inspected["views"] if view["dataset_name"] == fact.target_dataset_name)
  assert fact_view["base_row_count"] == fact_view["candidate_row_count"] == 4
  assert fact_view["original_field_count"] == 2
  assert fact_view["row_count_preserved"] and fact_view["original_projection_preserved"]
  assert set(fact_view["generated_datatypes"].values()) == {"BIGINT"}
  fact_binding = next(binding for binding in inspected["bindings"] if "fact" in binding["roles"])
  assert fact_binding["coverage"]["unmapped_non_null_rows"] == int(with_gaps)
  assert fact_binding["coverage"]["null_source_rows"] == 1
  assert fact_binding["coverage"]["unexpected_keys_for_null_hash"] == 0
  assert inspected["relationship_coverage_status"] == ("gaps_detected" if with_gaps else "checked")
  reference = next(item["reference_coverage"] for item in inspected["relationships"] if item["state"] == "planned")
  assert reference["original_hash_orphan_rows"] == int(with_gaps)
  assert reference["missing_mapping_rows"] == int(with_gaps)
  assert reference["changed_membership_rows"] == 0
  assert reference["original_matched_rows"] == reference["consumer_matched_rows"]
  assert inspected["architecture_preview"]["recorded_baseline_status"] == "matched", inspected
  assert inspected["deployment_preflight"] == ("blocked" if with_gaps else "verified_for_review")
  assert store.state_file_path().read_bytes() == architecture_before
  assert w.sql("SELECT count(*) FROM information_schema.views WHERE table_schema=?", (preview["serving_schema"],))[0][0] == 0
  assert w.rows() == mapping_before
  assert w.state_path.read_bytes() == state_before
  assert not inspected["serving_changed"] and not inspected["export_changed"]
  # Publication additionally requires existing, canonical managed views.
  from metadata.services.consumer_key_serving_publication import (
    review_consumer_key_serving_publication, publish_consumer_key_serving,
    ConsumerKeyServingPublicationError,
  )
  from metadata.architecture.consumer_key_serving import (
    publication_pending_path, require_matching_published_projection, ConsumerKeyServingContractError,
  )
  from metadata.rendering.load_sql import render_load_sql_for_target
  kwargs = dict(dialect=w.dialect, engine=w.engine, state_store=store,
    target_system_short="cktest", state_path=w.state_path)
  assert review_consumer_key_serving_publication(**kwargs)["status"] == "blocked"
  # Exercise the actual export gate against this native target, not a
  # fabricated publication receipt. The client DSN remains deliberately local.
  from types import SimpleNamespace
  from metadata.services.semantic_consumer_contract import build_semantic_consumer_contract
  from metadata.services.semantic_tmdl_consumer_keys import prepare_tmdl_consumer_keys
  from metadata.services.semantic_tmdl import render_semantic_tmdl, TMDLCompatibilityError
  from metadata.services.semantic_tmdl_binding import DuckDBODBCTMDLBinding
  contract = build_semantic_consumer_contract(model)
  target = SimpleNamespace(type="duckdb", short_name="cktest", active=True,
    security={"connection_string": str(w.path)})
  def export_contract():
    with monkeypatch.context() as m:
      m.setattr("metadata.config.profiles.load_profile", lambda _: SimpleNamespace(name=context.profile_name))
      m.setattr("metadata.config.targets.get_target_system", lambda _: target)
      return prepare_tmdl_consumer_keys(contract, target=target, profile_name=context.profile_name, state_path=w.state_path)
  with pytest.raises(TMDLCompatibilityError, match="publication is not currently verified"):
    export_contract()
  with pytest.raises(TMDLCompatibilityError, match="modeled DuckDB or SQL Server target"):
    prepare_tmdl_consumer_keys(contract)
  with pytest.raises(TMDLCompatibilityError, match="modeled DuckDB or SQL Server target"):
    prepare_tmdl_consumer_keys(contract, target=SimpleNamespace(type="postgres"))
  if not with_gaps:
    w.sql(f"CREATE SCHEMA {q(preview['serving_schema'])}")
    for name, candidate in candidates.items():
      w.sql(w.dialect.render_create_or_replace_view(schema=preview["serving_schema"],
        view=name, select_sql=candidate["base"]))
    review = review_consumer_key_serving_publication(**kwargs)
    assert review["status"] == "ready", review
    assert store.state_file_path().read_bytes() == architecture_before
    desired = ArchitectureStateService().build_desired_state()
    keys = {row["dataset_key"] for row in architecture["datasets"]}
    with pytest.raises(ConsumerKeyServingContractError):
      require_matching_published_projection(current=desired, recorded=declared, dataset_keys=keys)
    with pytest.raises(ConsumerKeyServingPublicationError, match="review changed"):
      publish_consumer_key_serving(expected_fingerprint="stale", **kwargs)
    assert not publication_pending_path(store).exists()
    if fail_publication:
      from metadata.services import consumer_key_serving_publication as publication
      verify = publication._verify_view
      def fail_after_ddl(conn, dialect, schema, name, expected):
        if expected in {item["select"] for item in candidates.values()}:
          raise ConsumerKeyServingPublicationError("Simulated post-DDL verification failure.")
        return verify(conn, dialect, schema, name, expected)
      with monkeypatch.context() as m:
        m.setattr(publication, "_verify_view", fail_after_ddl)
        with pytest.raises(ConsumerKeyServingPublicationError, match="Simulated"):
          publish_consumer_key_serving(expected_fingerprint=review["fingerprint"], **kwargs)
      assert publication_pending_path(store).exists()
      assert store.state_file_path().read_bytes() == architecture_before
      for name, candidate in candidates.items():
        fields = {row[0] for row in w.sql(
          "SELECT column_name FROM information_schema.columns WHERE table_schema=? AND table_name=?",
          (preview["serving_schema"], name))}
        assert not fields.intersection(item["proposed_field"] for item in candidate["bindings"])
      assert review_consumer_key_serving_publication(**kwargs)["status"] == "blocked"
      assert w.rows() == mapping_before
      return
    result = publish_consumer_key_serving(expected_fingerprint=review["fingerprint"], **kwargs)
    assert result["status"] == "published"
    assert not publication_pending_path(store).exists()
    assert store.load().fingerprint == desired.fingerprint
    assert store.load().semantic_contract == declared.semantic_contract
    require_matching_published_projection(current=desired, recorded=store.load(), dataset_keys=keys)
    assert w.rows() == mapping_before
    assert w.state_path.read_bytes() == state_before
    for name, candidate in candidates.items():
      relation = f"{q(preview['serving_schema'])}.{q(name)}"
      assert w.sql(f"SELECT count(*) FROM {relation}") == w.sql(f"SELECT count(*) FROM ({candidate['base']})")
      for binding in candidate["bindings"]:
        assert w.sql(f"SELECT DISTINCT typeof({q(binding['proposed_field'])}) FROM {relation}") == [("BIGINT",)]
    assert review_consumer_key_serving_publication(**kwargs)["status"] == "published"
    exported, evidence = export_contract()
    assert evidence["relationship_count"] == 1
    assert build_semantic_consumer_contract(model) == contract
    script = render_semantic_tmdl(exported, binding=DuckDBODBCTMDLBinding(),
      binding_values={"dsn": "cktest_client"})
    assert f"column '{fk.target_column_name}'\n\t\t\tdataType: int64" in script
    assert f"column '{serving.target_column_name}'\n\t\t\tdataType: int64" in script
    for binding in inspected["bindings"]:
      assert f"sourceColumn: {binding['proposed_field']}" in script
    assert str(w.path) not in script
    assert store.load().fingerprint == desired.fingerprint
    # The operational state and normal view renderer use the selected target,
    # not a prospective global demand or an implicit default target.
    from metadata.architecture.physical_state import (
      verify_applied_consumer_key_view, PhysicalArchitectureDiscoveryError,
    )
    from metadata.services.consumer_key_allocation import verify_applied_consumer_keys
    from metadata.management.commands.elevata_load import _looks_like_cross_system_sql
    service = ArchitectureStateService(state_store=store)
    assert service.build_current_state().fingerprint == desired.fingerprint
    expected, bindings = serving_preview.resolve_applied_serving_dataset(
      dataset=fact, dialect=w.dialect, state_store=store)
    assert expected.fingerprint == service.build_dataset_state(fact).fingerprint
    verify_applied_consumer_key_view(target_dataset=fact, dialect=w.dialect, exec_engine=w.engine,
      operational=expected)
    sql = render_load_sql_for_target(fact, w.dialect, consumer_key_bindings=bindings)
    assert fact_binding["proposed_field"] in sql and "LEFT JOIN" in sql
    assert _looks_like_cross_system_sql(sql, fact.target_schema.schema_name,
      applied_mapping_relations=[(binding["mapping_schema"], binding["mapping_table"]) for binding in bindings]) is False
    w.sql(sql)
    assert review_consumer_key_serving_publication(**kwargs)["status"] == "published"
    configured(False)
    original, disabled_evidence = export_contract()
    assert original == contract and disabled_evidence is None
    with pytest.raises(ConsumerKeyServingContractError):
      require_matching_published_projection(current=ArchitectureStateService().build_desired_state(),
        recorded=store.load(), dataset_keys=keys)
    assert service.build_current_state().fingerprint == desired.fingerprint
    disabled_state, disabled_bindings = serving_preview.resolve_applied_serving_dataset(
      dataset=fact, dialect=w.dialect, state_store=store)
    assert disabled_state.fingerprint == expected.fingerprint
    assert disabled_bindings == bindings
    assert render_load_sql_for_target(fact, w.dialect, consumer_key_bindings=disabled_bindings) == sql
    missing_baseline = ArchitectureStateStore(base_path=tmp_path / "other-target")
    empty_operational, empty_bindings = serving_preview.resolve_applied_serving_dataset(
      dataset=fact, dialect=w.dialect, state_store=missing_baseline)
    assert not empty_bindings
    # A missing baseline cannot silently strip an existing published projection.
    with pytest.raises(PhysicalArchitectureDiscoveryError, match="differs from applied"):
      verify_applied_consumer_key_view(target_dataset=fact, dialect=w.dialect, exec_engine=w.engine,
        operational=empty_operational)
    assert verify_applied_consumer_keys(dialect=w.dialect, engine=w.engine,
      target_system_short="cktest", mapping_keys=[w.mapping["mapping_key"]],
      state_path=w.state_path)["status"] == "no_changes"
    # Actually replace the existing managed view while disabled.
    w.sql(render_load_sql_for_target(fact, w.dialect, consumer_key_bindings=disabled_bindings))
    verify_applied_consumer_key_view(target_dataset=fact, dialect=w.dialect, exec_engine=w.engine,
      operational=disabled_state)
    # Published views are still serving existing reports. Add a new native
    # identity and fact while disabled and refresh the owner without DDL.
    from metadata.services.consumer_key_allocation import refresh_consumer_keys_for_owner
    architecture_before_refresh = store.state_file_path().read_bytes()
    w.sql(f"INSERT INTO {w.owner_sql} VALUES (?)", ("a" * 64,))
    w.sql(f"INSERT INTO {physical_source} VALUES (?, ?)", ("a" * 64, 17))
    refresh = refresh_consumer_keys_for_owner(dialect=w.dialect, engine=w.engine,
      target_system_short="cktest", owner_dataset_id=owner.target_dataset_id,
      state_path=w.state_path, architecture_state_store=store)
    assert refresh["status"] == "applied", refresh
    assert refresh["allocated_count"] == 1
    assert refresh["published_mapping_keys"] == [w.mapping["mapping_key"]]
    assert w.rows() == mapping_before + [("a" * 64, 3)]
    for name, candidate in candidates.items():
      relation = f"{q(preview['serving_schema'])}.{q(name)}"
      for binding in candidate["bindings"]:
        assert w.sql(f"SELECT {q(binding['proposed_field'])} FROM {relation}"
          f" WHERE {q(binding['source_field']['column_name'])} = ?", ("a" * 64,)) == [(3,)]
    assert store.state_file_path().read_bytes() == architecture_before_refresh
    configured()
    assert review_consumer_key_serving_publication(**kwargs)["status"] == "published"


def test_render_preview_withholds_resolved_pepper(graph, monkeypatch):
  _, _, serving, _, fact, _, _, _ = graph
  register_current()
  for td in (serving.target_dataset, fact):
    td.materialization_type = "view"
    td.save(update_fields=["materialization_type"])
  monkeypatch.setattr(serving_preview, "get_runtime_pepper", lambda: "private'pepper")
  monkeypatch.setattr(serving_preview, "render_select_for_target",
    lambda *args: "SELECT 'private''pepper' AS secret")
  preview, candidates = serving_preview.build_consumer_key_serving_render_preview(dialect=get_active_dialect("duckdb"))
  assert preview["render_status"] == "rendered"
  assert all(view["sql_withheld"] and view["view_sql"] is None for view in preview["views"])
  assert "private" not in json.dumps(preview)
  assert candidates  # Unredacted queries remain internal only.


def test_render_disabled_and_unregistered_demand(graph):
  dialect = get_active_dialect("duckdb")
  preview, candidates = serving_preview.build_consumer_key_serving_render_preview(dialect=dialect)
  assert preview["render_status"] == "registration_required" and not candidates
  configured(False)
  preview, candidates = serving_preview.build_consumer_key_serving_render_preview(dialect=dialect)
  assert preview["render_status"] == "disabled" and not candidates


def test_retained_mapping_does_not_prove_current_dimension_membership():
  duckdb = pytest.importorskip("duckdb")
  dialect = get_active_dialect("duckdb")
  fact = {"select": "SELECT * FROM (VALUES ('a', 1), ('b', 2), (NULL, NULL)) AS f(h, ck)"}
  dimension = {"select": "SELECT * FROM (VALUES ('a', 1)) AS d(h, ck)"}
  binding = {"source_field": {"column_name": "h"}, "proposed_field": "ck"}
  with duckdb.connect(":memory:") as conn:
    coverage = serving_preview._inspect_candidate_relationship(conn=conn, dialect=dialect,
      fact=fact, dimension=dimension, fact_binding=binding, dimension_binding=binding)
  assert coverage["fact_rows"] == 3
  assert coverage["null_hash_rows"] == 1
  assert coverage["missing_mapping_rows"] == 0
  assert coverage["original_hash_orphan_rows"] == 1
  assert coverage["consumer_key_orphan_rows"] == 1
  assert coverage["changed_membership_rows"] == 0
  # The retained integer value for b is allocated but no longer has a member.


def test_relationship_probe_detects_changed_membership_and_wrong_member():
  duckdb = pytest.importorskip("duckdb")
  dialect = get_active_dialect("duckdb")
  fact = {"select": "SELECT * FROM (VALUES ('a', 2), ('b', 9)) AS f(h, ck)"}
  dimension = {"select": "SELECT * FROM (VALUES ('a', 1), ('b', 2)) AS d(h, ck)"}
  binding = {"source_field": {"column_name": "h"}, "proposed_field": "ck"}
  with duckdb.connect(":memory:") as conn:
    coverage = serving_preview._inspect_candidate_relationship(conn=conn, dialect=dialect,
      fact=fact, dimension=dimension, fact_binding=binding, dimension_binding=binding)
  assert coverage["changed_membership_rows"] == 1
  assert coverage["different_member_rows"] == 1


def test_architecture_projection_is_idempotent_and_removes_only_generated_fields(graph):
  _, _, serving, _, fact, _, _, _ = graph
  register_current()
  for td in (serving.target_dataset, fact):
    td.materialization_type = "view"
    td.save(update_fields=["materialization_type"])
  declared = ArchitectureStateService().build_declared_state()
  fingerprint = declared.fingerprint
  plan = serving_preview.build_consumer_key_serving_preview(dialect=get_active_dialect("duckdb"))
  projected = project_consumer_key_serving_state(state=declared, bindings=plan["bindings"])
  assert projected.fingerprint != fingerprint
  assert declared.fingerprint == fingerprint
  assert project_consumer_key_serving_state(state=projected, bindings=plan["bindings"]) == projected
  assert project_consumer_key_serving_state(state=projected, bindings=[]) == declared
  retirement = preview_consumer_key_serving_architecture(state=projected, bindings=[])
  assert {change["change_type"] for change in retirement["column_changes"]} == {"COLUMN_REMOVED"}
  assert len(retirement["column_changes"]) == 2
  assert len(retirement["migration_actions"]) == 2
  assert all(action["strategy"] == "CREATE_OR_REPLACE_VIEW" for action in retirement["migration_actions"])


@pytest.mark.parametrize("fact_rows, expected_status", [(3, "checked"), (4, "incomplete")])
def test_relationship_probe_reuses_physical_pair_and_leaves_calendar_unchanged(monkeypatch, fact_rows, expected_status):
  from unittest.mock import Mock

  fact = {"source_field": {"dataset_name": "Sales", "column_name": "hash"}, "proposed_field": "ck_fact"}
  dim = {"source_field": {"dataset_name": "Customer", "column_name": "hash"}, "proposed_field": "ck_dim"}
  shared = {"state": "planned", "fact_dataset": "Sales", "fact_field": "ck_fact",
    "dimension_dataset": "Customer", "dimension_field": "ck_dim"}
  calendar = {"state": "unchanged", "model_name": "Report", "relationship_name": "Order Date"}
  preview = {"bindings": [fact, dim], "relationships": [
    {**shared, "model_name": "Report", "relationship_name": "Customer"},
    {**shared, "model_name": "Other Report", "relationship_name": "Ship-to"},
    calendar,
  ]}
  probe = Mock(return_value={"fact_rows": fact_rows, "original_hash_orphan_rows": 0, "missing_mapping_rows": 0,
    "consumer_key_orphan_rows": 0, "changed_membership_rows": 0, "different_member_rows": 0})
  monkeypatch.setattr(serving_preview, "_inspect_candidate_relationship", probe)
  rows, issues, status = serving_preview._inspect_candidate_relationships(
    conn=Mock(), dialect=Mock(), preview=preview, candidates={"Sales": {}, "Customer": {}},
    inspected_views=[{"dataset_name": name, "inspection_status": "checked", "candidate_row_count": 3}
      for name in ("Sales", "Customer")])
  probe.assert_called_once()
  assert status == expected_status
  assert rows[0]["reference_status"] == rows[1]["reference_status"] == expected_status
  assert [issue["code"] for issue in issues] == (
    ["relationship_fact_row_count_changed"] * 2 if fact_rows != 3 else [])
  assert rows[2] == calendar



def test_applied_runtime_state_is_target_specific_and_never_implicitly_publishes(graph, tmp_path):
  from dataclasses import replace
  from metadata.architecture.consumer_key_serving import (
    ConsumerKeyServingContractError, publication_pending_path, projection_signature,
  )
  from metadata.models import TargetColumn
  from tests.test_consumer_key_planning import relate

  _, _, serving, dimension, fact, fk, model, original_relationship = graph
  # The same Dimension will later be used by a second Relationship in this
  # Model. Both usages must have explicit, distinct business roles.
  original_relationship.role = "Employer"
  original_relationship.full_clean()
  original_relationship.save(update_fields=["role"])
  for td in (serving.target_dataset, fact):
    td.materialization_type = "view"
    td.save(update_fields=["materialization_type"])
  register_current()
  dialect = get_active_dialect("duckdb")
  store = ArchitectureStateStore(base_path=tmp_path / "published")
  fresh_store = ArchitectureStateStore(base_path=tmp_path / "unpublished")
  service = ArchitectureStateService(state_store=store)
  fresh_service = ArchitectureStateService(state_store=fresh_store)
  def applied():
    return serving_preview.build_consumer_key_applied_serving_preview(dialect=dialect, state_store=store)

  assert applied()["status"] == "no_recorded_state"
  desired = service.build_desired_state()
  declared = service.build_declared_state()
  assert service.build_current_state() == declared
  store.save(declared)
  assert applied()["status"] == "no_published_fields"
  # Simulated applied evidence for metadata-side tests only.
  store.save(desired)
  before = store.state_file_path().read_bytes()
  enabled = applied()
  assert enabled["status"] == "resolved"
  assert enabled["binding_count"] == 2 and enabled["mapping_count"] == 1
  assert enabled["operational_state_fingerprint"] == desired.fingerprint
  assert not enabled["warehouse_inspected"] and not enabled["serving_changed"]
  assert service.build_current_state().fingerprint == desired.fingerprint
  assert fresh_service.build_current_state() == declared
  assert not projection_signature(fresh_service.build_dataset_state(fact))

  configured(False)
  disabled = applied()
  assert disabled["bindings"] == enabled["bindings"]
  assert disabled["datasets"] == enabled["datasets"]
  assert service.build_current_state().fingerprint == desired.fingerprint
  assert not projection_signature(service.build_desired_state().datasets_by_key[f"serving.{fact.target_dataset_name}"])
  assert store.state_file_path().read_bytes() == before

  configured()
  other = column(fact, "another_employer")
  relate(model, dimension, other, serving, role="Other Employer")
  key = f"serving.{fact.target_dataset_name}"
  assert len(projection_signature(service.build_desired_state().datasets_by_key[key])) == 2
  assert len(projection_signature(service.build_current_state().datasets_by_key[key])) == 1
  assert len(projection_signature(service.build_dataset_state(fact))) == 1
  assert applied()["bindings"] == enabled["bindings"]

  legacy = replace(desired, datasets=tuple(replace(ds, column_states=tuple(
    replace(col, consumer_key_mapping_key=None, consumer_key_source_column_key=None)
    if col.system_role == "consumer_key" else col for col in ds.column_states))
    for ds in desired.datasets))
  store.save(legacy)
  assert applied()["bindings"] == enabled["bindings"]
  assert len(projection_signature(service.build_current_state().datasets_by_key[key])) == 1
  TargetColumn.objects.filter(pk=fk.pk).update(datatype="BIGINT", max_length=None)
  with pytest.raises(ConsumerKeyServingContractError, match="hash source contract changed"):
    service.build_current_state()
  TargetColumn.objects.filter(pk=fk.pk).update(datatype="STRING", max_length=64)
  assert applied()["bindings"] == enabled["bindings"]
  publication_pending_path(store).write_text("{}")
  with pytest.raises(ConsumerKeyServingContractError, match="requires recovery"):
    service.build_current_state()
  publication_pending_path(store).unlink()
  store.state_file_path().write_text("not JSON")
  with pytest.raises(ConsumerKeyServingContractError, match="unreadable"):
    service.build_current_state()
  assert fresh_service.build_current_state() == service.build_declared_state()


def test_additive_bindings_preserve_applied_order_and_leave_other_views_out():
  def binding(dataset, alias, mapping="mapping"):
    return {"source_field": {"dataset_name": dataset}, "proposed_field": alias,
      "mapping_key": mapping, "datatype": "BIGINT", "mapping_schema": "keymap", "mapping_table": mapping,
      "roles": ["fact"]}
  old = [binding("Fact", "z"), binding("Fact", "b"), binding("Old Dimension", "old")]
  demanded = [binding("Fact", "a"), binding("Fact", "b"), binding("New Dimension", "new", "second")]
  union, previous = serving_preview.additive_serving_bindings(demanded=demanded, applied=old)
  assert [(b["proposed_field"], b["publication_state"]) for b in union] == [
    ("z", "retained"), ("b", "existing"), ("a", "new"), ("new", "new")]
  assert [b["proposed_field"] for b in previous["Fact"]] == ["z", "b"]
  assert "Old Dimension" not in previous
  assert union[0]["roles"] == [] and old[0]["roles"] == ["fact"]
  with pytest.raises(serving_preview.ConsumerKeyServingPreviewError, match="conflicts"):
    serving_preview.additive_serving_bindings(
      demanded=[binding("Fact", "b", "wrong")], applied=old)


def test_native_publication_and_retirement_preserve_existing_fields_and_mapping_rows(warehouse, graph, tmp_path, monkeypatch):
  from metadata.architecture.consumer_key_serving import projection_signature
  from metadata.models import SemanticModel
  from metadata.services.consumer_key_serving_publication import (
    review_consumer_key_serving_publication, publish_consumer_key_serving,
    ConsumerKeyServingPublicationError,
  )
  from metadata.services.consumer_key_planning import build_consumer_key_plan
  from tests.test_consumer_key_planning import direct_key, dimension_for, relate

  w = warehouse
  root, _, serving, dimension, fact, fk, model, original_relationship = graph
  # Predeclare the original warehouse contracts. Subsequent steps change only
  # semantic demand; no ordinary dataset reconciliation is smuggled into DDL.
  source = dataset("bizcore", "bc_sales_source_additive")
  source_fk = column(source, "source_hash")
  second_fk = column(fact, "another_employer")
  third_fk = column(fact, "alternate_employer")
  TargetDatasetInput.objects.create(target_dataset=fact, upstream_target_dataset=source, role="primary")
  for field in (fk, second_fk, third_fk):
    TargetColumnInput.objects.create(target_column=field, upstream_target_column=source_fk)
  alternate_owner = direct_key(root, "bizcore", "bc_company_alt", "alternate_identity")
  alternate = direct_key(alternate_owner, "serving", "sv_company_alt", "member")
  alternate_dimension = dimension_for(alternate, "Alternate Company")
  for td in (serving.target_dataset, fact, alternate.target_dataset):
    td.materialization_type = "view"
    td.save(update_fields=["materialization_type"])
  q = w.dialect.quote_ident
  physical_source = f"{q(source.target_schema.schema_name)}.{q(source.target_dataset_name)}"
  w.sql(f"CREATE TABLE {physical_source} (source_hash VARCHAR)")
  w.sql(f"INSERT INTO {physical_source} VALUES (?), (?), (?)", ("b" * 64, "d" * 64, "b" * 64))
  w.sql(f"CREATE TABLE {q(alternate_owner.target_dataset.target_schema.schema_name)}."
    f"{q(alternate_owner.target_dataset.target_dataset_name)} ({q(alternate_owner.target_column_name)} VARCHAR)")
  w.sql(f"INSERT INTO {q(alternate_owner.target_dataset.target_schema.schema_name)}."
    f"{q(alternate_owner.target_dataset.target_dataset_name)} VALUES (?), (?)", ("b" * 64, "d" * 64))
  initialize(w)
  monkeypatch.setenv("ELEVATA_ARCH_STATE_DIR", str(tmp_path / "architecture"))
  context = resolve_architecture_artifact_context(target_system_short="cktest")
  store = ArchitectureStateStore(context=context)
  store.save(ArchitectureStateService().build_declared_state())
  schema = fact.target_schema.schema_name
  w.sql(f"CREATE SCHEMA {q(schema)}")
  from metadata.rendering.renderer import render_select_for_target
  for td in (serving.target_dataset, fact, alternate.target_dataset):
    base = render_select_for_target(td, w.dialect).strip().removesuffix(";").rstrip()
    w.sql(w.dialect.render_create_or_replace_view(schema=schema, view=td.target_dataset_name, select_sql=base))
  kwargs = dict(dialect=w.dialect, engine=w.engine, state_store=store,
    target_system_short="cktest", state_path=w.state_path)

  def review():
    return review_consumer_key_serving_publication(**kwargs)

  def publish(report):
    return publish_consumer_key_serving(expected_fingerprint=report["fingerprint"], **kwargs)

  def view_sql(td):
    return w.sql("SELECT sql FROM duckdb_views() WHERE schema_name=? AND view_name=?",
      (schema, td.target_dataset_name))[0][0]

  def snapshot_rows(td, fields):
    return w.sql(f"SELECT {', '.join(q(field) for field in fields)} "
      f"FROM {q(schema)}.{q(td.target_dataset_name)} ORDER BY ALL")

  initial = review()
  assert initial["status"] == "ready", initial
  assert initial["changed_view_count"] == 2 and initial["new_field_count"] == 2
  publish(initial)
  first = review()
  assert first["status"] == "published", first
  old_mapping = w.rows()
  allocation_before = w.state_path.read_bytes()
  fact_key = f"serving.{fact.target_dataset_name}"
  dim_key = f"serving.{serving.target_dataset.target_dataset_name}"
  fact_state = store.load().datasets_by_key[fact_key]
  dim_state = store.load().datasets_by_key[dim_key]
  old_names = [c.column_name for c in fact_state.column_states]
  original_rows = snapshot_rows(fact, old_names)
  old_dim_sql = view_sql(serving.target_dataset)
  old_state_bytes = store.state_file_path().read_bytes()

  # A second Model reuses both bindings: publication is already complete.
  other_model = SemanticModel.objects.create(name="Another Sales", fact_dataset=fact)
  reused_relationship = relate(other_model, dimension, fk, serving)
  assert review()["status"] == "published"
  assert store.state_file_path().read_bytes() == old_state_bytes
  # Add a new fact-side alias, deliberately sorted before the existing one.
  original_relationship.role = "Employer"
  original_relationship.full_clean()
  original_relationship.save(update_fields=["role"])
  second_relationship = relate(model, dimension, second_fk, serving, role="Other Employer")
  pending = review()
  assert pending["status"] == "ready", pending
  assert pending["changed_view_count"] == 1 and pending["new_field_count"] == 1
  assert {v["dataset_name"]: v["publication_action"] for v in pending["views"]} == {
    fact.target_dataset_name: "extend", serving.target_dataset.target_dataset_name: "unchanged"}
  assert store.state_file_path().read_bytes() == old_state_bytes
  assert snapshot_rows(fact, old_names) == original_rows
  with pytest.raises(ConsumerKeyServingPublicationError, match="review changed"):
    publish(initial)
  result = publish(pending)
  assert [v["dataset_name"] for v in result["views"]] == [fact.target_dataset_name]
  assert view_sql(serving.target_dataset) == old_dim_sql
  assert store.load().datasets_by_key[dim_key] == dim_state
  assert snapshot_rows(fact, old_names) == original_rows
  extended = store.load().datasets_by_key[fact_key]
  assert projection_signature(extended)[:1] == projection_signature(fact_state)
  assert len(projection_signature(extended)) == 2
  assert w.rows() == old_mapping and w.state_path.read_bytes() == allocation_before
  assert review()["status"] == "published"

  # Remove all current demand for the old mapping; the old dimension must
  # remain untouched and its two fact aliases must survive another extension.
  for relationship in (original_relationship, second_relationship, reused_relationship):
    relationship.delete()
  relate(model, alternate_dimension, third_fk, alternate)
  demand = build_consumer_key_plan().to_payload()
  assert len(demand["mappings"]) == 1
  register_current()
  allocation = w.preflight(initialize=True)
  assert allocation["status"] == "ready", allocation
  assert allocation["new_hash_count"] == 2
  assert w.execute(allocation, initialize=True)["status"] == "applied"
  before = w.state_path.read_bytes()
  pending = review()
  assert pending["status"] == "ready", pending
  assert pending["changed_view_count"] == 2 and pending["new_field_count"] == 2
  assert sum(v["retained_field_count"] for v in pending["views"]) == 2
  assert serving.target_dataset.target_dataset_name not in {v["dataset_name"] for v in pending["views"]}
  # Losing an undemanded but still published mapping is a hard block.
  retained_state = json.loads(before)
  detached = dict(retained_state["mappings"])
  detached.pop(w.mapping["mapping_key"])
  from metadata.promotion.canonical import canonical_sha256
  retained_state.pop("fingerprint")
  damaged = {**retained_state, "mappings": detached}
  w.state_path.write_text(json.dumps({**damaged, "fingerprint": canonical_sha256(damaged)}))
  blocked = review()
  assert blocked["status"] == "blocked", blocked
  assert any("Previously published mappings" in issue["reason"] for issue in blocked["issues"])
  w.state_path.write_bytes(before)
  assert review()["fingerprint"] == pending["fingerprint"]
  publish(pending)
  state = store.load()
  assert state.datasets_by_key[dim_key] == dim_state
  assert view_sql(serving.target_dataset) == old_dim_sql
  assert snapshot_rows(fact, old_names) == original_rows
  assert projection_signature(state.datasets_by_key[fact_key])[:2] == projection_signature(extended)
  assert len(projection_signature(state.datasets_by_key[fact_key])) == 3
  assert w.rows() == old_mapping and w.state_path.read_bytes() == before
  assert review()["status"] == "published"
  # Explicit retirement covers both the retained fields on a demanded fact
  # and an entire previously published view outside today's demand.
  from metadata.services.consumer_key_serving_publication import (
    review_consumer_key_serving_retirement, retire_consumer_key_serving,
  )
  def retirement():
    return review_consumer_key_serving_retirement(**kwargs)
  def retire(report):
    return retire_consumer_key_serving(expected_fingerprint=report["fingerprint"], **kwargs)

  unused = retirement()
  assert unused["status"] == "ready", unused
  assert unused["retired_field_count"] == 3
  assert {v["dataset_name"] for v in unused["views"]} == {fact.target_dataset_name, serving.target_dataset.target_dataset_name}
  alternate_sql = view_sql(alternate.target_dataset)
  remaining_names = [c.column_name for c in state.datasets_by_key[fact_key].column_states
    if c.column_name not in {b["proposed_field"] for b in unused["bindings"]}]
  preserved = snapshot_rows(fact, remaining_names)
  state_before_retire = store.state_file_path().read_bytes()
  # A connection or new consumer review cannot remove a key merely by
  # disabling the setting. No action occurs until explicit confirmation.
  with pytest.raises(ConsumerKeyServingPublicationError, match="review changed"):
    retire_consumer_key_serving(expected_fingerprint="stale", **kwargs)
  assert store.state_file_path().read_bytes() == state_before_retire
  # Native rollback and the durable recovery marker also protect retirement.
  from metadata.services import consumer_key_serving_publication as publication
  from metadata.architecture.consumer_key_serving import publication_pending_path
  prior_fact_sql = view_sql(fact)
  retired_fact_alias = next(b["proposed_field"] for b in unused["bindings"] if b["dataset_name"] == fact.target_dataset_name)
  verify = publication._verify_view
  def fail_after_retirement_ddl(conn, dialect, schema, name, expected):
    if name == fact.target_dataset_name and retired_fact_alias not in expected:
      raise ConsumerKeyServingPublicationError("Simulated retirement verification failure.")
    return verify(conn, dialect, schema, name, expected)
  with monkeypatch.context() as m:
    m.setattr(publication, "_verify_view", fail_after_retirement_ddl)
    with pytest.raises(ConsumerKeyServingPublicationError, match="Simulated retirement"):
      retire(unused)
  assert publication_pending_path(store).exists()
  assert store.state_file_path().read_bytes() == state_before_retire
  assert view_sql(fact) == prior_fact_sql and view_sql(serving.target_dataset) == old_dim_sql
  assert retirement()["status"] == "blocked"
  # Test-only recovery after verifying the native rollback and unchanged state.
  publication_pending_path(store).unlink()
  assert retirement()["fingerprint"] == unused["fingerprint"]
  result = retire(unused)
  assert result["status"] == "retired" and result["retired_field_count"] == 3
  assert len(projection_signature(store.load().datasets_by_key[fact_key])) == 1
  assert not projection_signature(store.load().datasets_by_key[dim_key])
  assert view_sql(alternate.target_dataset) == alternate_sql
  assert snapshot_rows(fact, remaining_names) == preserved
  assert w.rows() == old_mapping and w.state_path.read_bytes() == before
  assert retirement()["status"] == "no_retained_fields"
  assert review()["status"] == "published"

  # Reintroducing demand republishes the same aliases and uses the old keys.
  relate(model, dimension, fk, serving)
  assert w.preflight()["status"] == "no_changes"
  pending = review()
  assert pending["status"] == "ready", pending
  assert pending["new_field_count"] == 2
  publish(pending)
  assert w.rows() == old_mapping and w.state_path.read_bytes() == before
  assert snapshot_rows(fact, old_names) == original_rows
  assert review()["status"] == "published"
  configured(False)
  all_unused = retirement()
  assert all_unused["status"] == "ready", all_unused
  assert all_unused["retired_field_count"] == 4
  assert len(projection_signature(ArchitectureStateService(state_store=store).build_dataset_state(fact))) == 2
  configured()
  with pytest.raises(ConsumerKeyServingPublicationError, match="review changed"):
    retire(all_unused)
  configured(False)
  retire(retirement())
  assert retirement()["status"] == "no_retained_fields"
  assert all(not projection_signature(ds) for ds in store.load().datasets)
  assert w.rows() == old_mapping and w.state_path.read_bytes() == before
