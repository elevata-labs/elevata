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
import json

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.db import connection
from django.test.utils import CaptureQueriesContext

from metadata.rendering.dialects.dialect_factory import get_active_dialect, get_available_dialect_names
from metadata.rendering.dialects.duckdb import DuckDBDialect
from metadata.services.consumer_key_physical import (
  build_physical_preview, mapping_table_name, MAX_CONSUMER_KEY,
)
from metadata.services.consumer_key_planning import (
  ConsumerKeyPlan, FieldReference, MappingDemand, RelationshipDecision, RetainedMapping,
)
from tests.test_consumer_key_planning import graph, register_current, configured


MAPPING_UUID = "f099a19b-bdae-4961-8f9a-1b808615d7b3"
TABLE = "ck_f099a19bbdae49618f9a1b808615d7b3"


def demand():
  owner = FieldReference(
    dataset_key="dataset", column_key="column", layer="bizcore",
    dataset_name="bc_customer", column_name="bc_customer_key",
    datatype="STRING", max_length=64, nullable=False, has_stable_lineage=False,
  )
  return MappingDemand(
    owner=owner, hash_origin=owner, hash_contract_fingerprint="fixture-hash-contract",
    dimension_bindings=(), fact_fields=(), relationship_keys=(),
    mapping_key=MAPPING_UUID, mapping_state="registered",
  )


def preview(plan, dialect="duckdb", schema="keymap"):
  return build_physical_preview(plan, dialect=get_active_dialect(dialect),
    schema_name=schema, owner_schema_name="bizcore",
    reserved_schema_names=("raw", "stage", "rawcore", "bizcore", "serving", "meta"))


def test_mapping_name_uses_full_registered_uuid_and_survives_rename():
  assert mapping_table_name(MAPPING_UUID) == TABLE
  item = demand()
  original = preview(ConsumerKeyPlan(True, mappings=(item,)))
  renamed = replace(item, owner=replace(item.owner, dataset_name="bc_customer_renamed",
    column_name="customer_new_identity", dataset_key="renamed", column_key="renamed"))
  changed = preview(ConsumerKeyPlan(True, mappings=(renamed,)))
  assert original["mappings"][0]["table_name"] == changed["mappings"][0]["table_name"] == TABLE
  assert original["fingerprint"] != changed["fingerprint"]
  assert original["mappings"][0]["columns"] == [
    {"name": "hash_key", "datatype": "STRING", "max_length": 64, "nullable": False},
    {"name": "consumer_key", "datatype": "BIGINT", "max_length": None, "nullable": False},
  ]
  assert original["mappings"][0]["allocation_max"] == str(MAX_CONSUMER_KEY)
  assert original["mappings"][0]["allocation_start"] == 1
  assert original["mappings"][0]["retention"] == "append_only_no_automatic_drop_or_truncate"
  assert original == preview(ConsumerKeyPlan(True, mappings=(item,)))


@pytest.mark.parametrize("dialect_name", get_available_dialect_names())
def test_mapping_contract_renders_across_registered_dialects(dialect_name):
  result = preview(ConsumerKeyPlan(True, mappings=(demand(),)), dialect=dialect_name)
  assert result["status"] == "preview"
  assert result["preview_only"] and not result["execution_ready"] and not result["warehouse_inspected"]
  assert result["mapping_count"] == 1
  assert result["schema_creation_ddl"]
  mapping = result["mappings"][0]
  assert mapping["schema_name"] == "keymap"
  assert mapping["table_name"] == TABLE
  assert [column["name"] for column in mapping["physical_columns"]] == ["hash_key", "consumer_key"]
  assert not any(column["nullable"] for column in mapping["physical_columns"])
  assert TABLE in mapping["table_creation_ddl"]
  assert "hash_key_unique" in mapping["required_invariants"]
  assert "consumer_key_unique" in mapping["required_invariants"]
  if dialect_name in {"duckdb", "postgres", "mssql"}:
    assert set(mapping["native_constraints_previewed"]) == {
      "hash_key_unique", "consumer_key_unique", "consumer_key_positive",
    }
    assert "PRIMARY KEY" in mapping["table_creation_ddl"]
    assert "UNIQUE" in mapping["table_creation_ddl"]
    assert "CHECK" in mapping["table_creation_ddl"]
    assert mapping["constraint_strategy"] == "native_constraints_plus_runtime_validation"
  else:
    assert not mapping["native_constraints_previewed"]
    assert mapping["constraint_strategy"] == "runtime_validation_required"
  if dialect_name == "mssql":
    assert "PRIMARY KEY NONCLUSTERED" in mapping["table_creation_ddl"]
    assert "UNIQUE CLUSTERED" in mapping["table_creation_ddl"]
    assert "COLLATE Latin1_General_100_BIN2" in mapping["table_creation_ddl"]
    assert mapping["table_creation_ddl"].startswith("CREATE TABLE ")
  if dialect_name == "bigquery":
    assert mapping["physical_columns"][1]["type"] == "INT64"


@pytest.mark.parametrize("schema", ["raw", "meta", "bizcore", "key_map", "keymap;drop", "KEYMAP"])
def test_invalid_or_layer_colliding_namespace_is_blocked(schema):
  result = preview(ConsumerKeyPlan(True, mappings=(demand(),)), schema=schema)
  assert result["status"] == "blocked"
  assert not result["mappings"]
  assert result["schema_creation_ddl"] is None


def test_configured_namespace_is_separate_and_part_of_fingerprint():
  plan = ConsumerKeyPlan(True, mappings=(demand(),))
  a, b = preview(plan), preview(plan, schema="ckmaps")
  assert b["status"] == "preview"
  assert b["schema_name"] == "ckmaps"
  assert b["mappings"][0]["table_name"] == a["mappings"][0]["table_name"]
  assert b["fingerprint"] != a["fingerprint"]


def test_disabled_and_unused_mappings_never_request_schema_or_table_creation():
  item = demand()
  retained = (RetainedMapping(MAPPING_UUID, item.owner, "not_required"),)
  for enabled, expected in ((False, "disabled"), (True, "no_demand")):
    result = preview(ConsumerKeyPlan(enabled, retained_mappings=retained))
    assert result["status"] == expected
    assert result["retained_mapping_count"] == 1
    assert result["mapping_count"] == 0
    assert result["schema_creation_ddl"] is None


@pytest.mark.parametrize("state", ["unregistered", "retired"])
def test_no_partial_physical_preview_for_unregistered_or_retired_demand(state):
  pending = replace(demand(), mapping_state=state,
    mapping_key=None if state == "unregistered" else MAPPING_UUID)
  result = preview(ConsumerKeyPlan(True, mappings=(demand(), pending)))
  assert result["status"] == "registration_required"
  assert result["schema_creation_ddl"] is None
  assert not result["mappings"]


def test_blocked_semantics_do_not_allow_partial_physical_preview():
  blocked = RelationshipDecision(
    model_key="model", model_name="Model", relationship_key="relationship",
    relationship_name="Dimension", dimension_key="dimension", dimension_name="Dimension",
    state="blocked", code="unproven_hash_identity", reason="fixture",
  )
  result = preview(ConsumerKeyPlan(True, mappings=(demand(),), relationships=(blocked,)))
  assert result["status"] == "blocked"
  assert result["schema_creation_ddl"] is None
  assert not result["mappings"]


def test_duplicate_physical_mapping_identity_fails_closed():
  duplicate = replace(demand(), owner=replace(demand().owner, column_key="other"))
  result = preview(ConsumerKeyPlan(True, mappings=(demand(), duplicate)))
  assert result["status"] == "blocked"
  assert result["schema_creation_ddl"] is None
  assert not result["mappings"]


def test_physical_command_is_metadata_read_only_and_uses_registered_mapping(graph, tmp_path, monkeypatch):
  monkeypatch.setenv("ELEVATA_KEYMAP_SCHEMA_NAME", "keymap")
  monkeypatch.setenv("ELEVATA_META_SCHEMA_NAME", "meta")
  def refuse_warehouse(*args, **kwargs):
    raise AssertionError("Physical preview must not open a warehouse connection.")
  monkeypatch.setattr(DuckDBDialect, "get_execution_engine", refuse_warehouse)
  registered = register_current()
  path = tmp_path / "keymap_preview.json"
  with CaptureQueriesContext(connection) as queries:
    call_command("elevata_consumer_key", "physical-plan", "--dialect", "duckdb", "--output", str(path))
  assert not any(q["sql"].lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE", "CREATE", "ALTER", "DROP"))
                 for q in queries.captured_queries)
  result = json.loads(path.read_text(encoding="utf-8"))
  assert result["status"] == "preview"
  assert result["mappings"][0]["mapping_key"] == registered.mappings[0].mapping_key
  with pytest.raises(CommandError):
    call_command("elevata_consumer_key", "physical-plan", "--dialect", "duckdb", "--output", str(path))
  configured(False)
  disabled = tmp_path / "disabled.json"
  call_command("elevata_consumer_key", "physical-plan", "--dialect", "duckdb", "--output", str(disabled))
  result = json.loads(disabled.read_text(encoding="utf-8"))
  assert result["status"] == "disabled"
  assert result["retained_mapping_count"] == 1
  assert result["schema_creation_ddl"] is None
