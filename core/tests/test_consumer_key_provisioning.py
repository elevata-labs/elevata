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
from types import SimpleNamespace

import pytest

from metadata.architecture.execution_record import ArchitectureExecutionRecordStore
from metadata.architecture.paths import ArchitectureArtifactContext, resolve_architecture_state_dir
from metadata.architecture.service import ArchitectureStateService
from metadata.architecture.store import ArchitectureStateStore
from metadata.models import ConsumerKeyMapping
from metadata.rendering.dialects.dialect_factory import get_active_dialect
from metadata.services.consumer_key_provisioning import ConsumerKeyProvisioning, ConsumerKeyProvisioningError
from tests.test_consumer_key_planning import graph, configured, register_current


@pytest.fixture
def provisioning(graph, tmp_path, monkeypatch):
  duckdb = pytest.importorskip("duckdb")
  monkeypatch.setenv("ELEVATA_ARCH_STATE_DIR", str(tmp_path / "state"))
  monkeypatch.setenv("ELEVATA_KEYMAP_SCHEMA_NAME", "keymap")
  monkeypatch.setenv("ELEVATA_META_SCHEMA_NAME", "meta")
  context = ArchitectureArtifactContext("ckreview", "cktarget")
  path = tmp_path / "warehouse.duckdb"
  target = SimpleNamespace(type="duckdb", active=True, short_name=context.target_system_short,
    security={"connection_string": str(path)})
  dialect = get_active_dialect("duckdb")
  owner = graph[1]
  q = dialect.quote_ident
  schema = owner.target_dataset.target_schema.schema_name
  owner_sql = f"{q(schema)}.{q(owner.target_dataset.target_dataset_name)}"
  with duckdb.connect(str(path)) as conn:
    conn.execute(f"CREATE SCHEMA {q(schema)}")
    conn.execute(f"CREATE TABLE {owner_sql} ({q(owner.target_column_name)} VARCHAR)")
    conn.executemany(f"INSERT INTO {owner_sql} VALUES (?)", [("b" * 64,), ("d" * 64,)])
  service = ConsumerKeyProvisioning(
    target=target, profile=SimpleNamespace(name=context.profile_name), context=context, dialect=dialect,
    state_store=ArchitectureStateStore(context=context),
    record_store=ArchitectureExecutionRecordStore(base_path=tmp_path / "executions"), authoring=True,
  )

  def sql(statement, params=()):
    with duckdb.connect(str(path)) as conn:
      return conn.execute(statement, list(params)).fetchall()

  def mapping_count():
    return sql("SELECT count(*) FROM information_schema.tables WHERE table_schema='keymap'")[0][0]

  try:
    yield SimpleNamespace(service=service, sql=sql, owner_sql=owner_sql, mapping_count=mapping_count,
      state_path=resolve_architecture_state_dir(context=context) / "consumer_key_allocation_state.json")
  finally:
    service.close()


def test_controlled_first_registration_review_and_provisioning(provisioning):
  p = provisioning
  review = p.service.review()
  assert review["status"] == "registration_required"
  assert not ConsumerKeyMapping.objects.exists()
  assert p.mapping_count() == 0
  with pytest.raises(ConsumerKeyProvisioningError, match="review changed"):
    p.service.confirm(phase="register", expected_fingerprint="stale", actor="tester")
  assert not ConsumerKeyMapping.objects.exists()
  record = p.service.confirm(phase="register", expected_fingerprint=review["fingerprint"], actor="tester")
  assert record.status == "success"
  assert ConsumerKeyMapping.objects.count() == 1
  assert p.mapping_count() == 0
  assert not p.state_path.exists()
  assert p.service.review()["status"] == "blocked"  # not yet an applied identity contract
  p.service.state_store.save(ArchitectureStateService().build_declared_state())
  review = p.service.review()
  assert review["status"] == "ready", review
  assert review["allocation"]["new_hash_count"] == 2
  assert p.mapping_count() == 0
  record = p.service.confirm(phase="allocate", expected_fingerprint=review["fingerprint"], actor="tester")
  assert record.status == "success"
  assert p.mapping_count() == 1
  assert json.loads(p.state_path.read_text())["pending"] is None
  assert p.service.record_store.load_payload(record.execution_id)["status"] == "success"
  table = review["allocation"]["mappings"][0]["logical_name"]
  assert p.sql(f"SELECT hash_key, consumer_key FROM {table} ORDER BY consumer_key") == [
    ("b" * 64, 1), ("d" * 64, 2)]
  assert p.service.review()["status"] == "no_changes"


def test_changed_candidate_set_requires_new_review(provisioning):
  p = provisioning
  register_current()
  p.service.state_store.save(ArchitectureStateService().build_declared_state())
  review = p.service.review()
  assert review["status"] == "ready", review
  p.sql(f"INSERT INTO {p.owner_sql} VALUES (?)", ("a" * 64,))
  with pytest.raises(ConsumerKeyProvisioningError, match="review changed"):
    p.service.confirm(phase="allocate", expected_fingerprint=review["fingerprint"], actor="tester")
  assert p.mapping_count() == 0
  assert not p.state_path.exists()


def test_disabled_and_non_authoring_never_inspect_warehouse(provisioning):
  p = provisioning
  configured(False)
  assert p.service.review()["status"] == "disabled"
  assert p.service.engine is None
  configured()
  p.service.authoring = False
  assert p.service.review()["status"] == "unsupported"
  assert p.service.engine is None
  assert not ConsumerKeyMapping.objects.exists()


@pytest.mark.parametrize("target_type", ["duckdb", "mssql"])
def test_disabled_retirement_action_requires_review_and_records_exact_fields(provisioning, graph, monkeypatch, target_type):
  from unittest.mock import Mock
  from metadata.services import consumer_key_provisioning as service_module
  p = provisioning
  if target_type == "mssql":
    p.service.target.type = target_type
    p.service.dialect = Mock(DIALECT_NAME=target_type)
    p.service.engine = Mock()
  register_current()
  _, _, serving, _, fact, _, _, _ = graph
  for td in (serving.target_dataset, fact):
    td.materialization_type = "view"
    td.save(update_fields=["materialization_type"])
  desired = ArchitectureStateService().build_desired_state()
  p.service.state_store.save(desired)
  configured(False)
  # This is an orchestration test; the native DDL proof is exercised in the
  # Serving publication/retirement integration test.
  review_native = Mock(return_value={"status": "ready", "fingerprint": "retirement-review",
    "views": [], "bindings": [], "retired_field_count": 1})
  execute_native = Mock(return_value={"status": "retired", "fingerprint": "retirement-result",
    "retired_field_count": 1, "views": [{"schema_name": "serving", "dataset_name": fact.target_dataset_name,
      "retired_fields": ["ck_test"]}]})
  monkeypatch.setattr(service_module, "review_consumer_key_serving_retirement", review_native)
  monkeypatch.setattr(service_module, "retire_consumer_key_serving", execute_native)
  review = p.service.review()
  assert review["status"] == "disabled"
  assert review["serving_retirement"]["status"] == "ready"
  assert review["allocation"] is None
  with pytest.raises(ConsumerKeyProvisioningError, match="review changed"):
    p.service.confirm(phase="retire", expected_fingerprint="stale", actor="tester")
  execute_native.assert_not_called()
  record = p.service.confirm(phase="retire", expected_fingerprint=review["fingerprint"], actor="tester")
  execute_native.assert_called_once()
  assert execute_native.call_args.kwargs["expected_fingerprint"] == "retirement-review"
  assert execute_native.call_args.kwargs["dialect"] is p.service.dialect
  assert review_native.call_args.kwargs["dialect"] is p.service.dialect
  assert record.status == "success" and record.command_name == "consumer_key_retire"
  assert record.execution_outcomes[0]["retired_fields"] == ["ck_test"]
  assert p.service.record_store.load_payload(record.execution_id)["status"] == "success"


def test_mssql_provisioning_dispatches_native_review_and_confirm(provisioning, monkeypatch):
  from unittest.mock import Mock
  from metadata.services import consumer_key_provisioning as service_module
  p = provisioning
  register_current()
  p.service.state_store.save(ArchitectureStateService().build_declared_state())
  p.service.target.type = "mssql"
  p.service.dialect = Mock(DIALECT_NAME="mssql")
  p.service.engine = Mock()
  allocate = Mock(return_value={"status": "no_changes", "issues": []})
  view = {"schema_name": "serving", "dataset_name": "Customer", "generated_field_count": 1}
  publication_review = Mock(return_value={"status": "ready", "fingerprint": "review", "views": [view]})
  publish = Mock(return_value={"status": "published", "fingerprint": "published", "views": [view]})
  retirement = Mock()
  monkeypatch.setattr(service_module, "allocate_mssql_consumer_keys", allocate)
  monkeypatch.setattr(service_module, "review_consumer_key_serving_publication", publication_review)
  monkeypatch.setattr(service_module, "publish_consumer_key_serving", publish)
  monkeypatch.setattr(p.service, "_retirement_review", retirement)
  review = p.service.review()
  assert review["status"] == "no_changes" and review["serving_publication"]["status"] == "ready"
  assert review["serving_retirement"] is None
  assert allocate.call_args.kwargs["initialize"] is True
  record = p.service.confirm(phase="publish", expected_fingerprint=review["fingerprint"], actor="tester")
  assert record.status == "success"
  assert publish.call_args.kwargs["expected_fingerprint"] == "review"
  assert publish.call_args.kwargs["dialect"] is p.service.dialect
  retirement.assert_not_called()
