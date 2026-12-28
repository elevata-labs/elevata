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

from metadata.rendering.dialects.dialect_factory import get_active_dialect
from metadata.services.consumer_key_serving_preview import (
  build_consumer_key_serving_preview, inspect_duckdb_serving_coverage,
)
from tests.test_consumer_key_planning import graph, configured, register_current, direct_key, dimension_for, relate, column
from tests.test_consumer_key_duckdb_allocation import warehouse, initialize


def test_same_fact_column_can_use_distinct_mapping_identities(graph):
  root, owner, serving, dimension, fact, fk, model, role = graph
  second_owner = direct_key(root, "bizcore", "bc_secondary_company", "secondary_identity")
  alternate = direct_key(second_owner, "serving", "sv_secondary_company", "member")
  relate(model, dimension_for(alternate, "Secondary Company"), fk, alternate)
  register_current()
  plan = build_consumer_key_serving_preview(dialect=get_active_dialect("duckdb"))
  assert plan["status"] == "preview", plan
  assert plan["binding_count"] == 4
  facts = [item for item in plan["bindings"] if "fact" in item["roles"]]
  assert len(facts) == 2
  assert len({item["proposed_field"] for item in facts}) == 2
  assert len({item["mapping_key"] for item in facts}) == 2
  assert len({item["source_field"]["column_key"] for item in facts}) == 1
  assert plan == build_consumer_key_serving_preview(dialect=get_active_dialect("duckdb"))
  for relationship in plan["relationships"]:
    match = next(item for item in facts if item["mapping_key"] == relationship["mapping_key"])
    assert relationship["fact_field"] == match["proposed_field"]


def test_generated_alias_does_not_overwrite_declared_field(graph):
  _, _, _, _, fact, _, _, _ = graph
  register_current()
  dialect = get_active_dialect("duckdb")
  plan = build_consumer_key_serving_preview(dialect=dialect)
  binding = next(item for item in plan["bindings"] if "fact" in item["roles"])
  column(fact, binding["proposed_field"], datatype="BIGINT")
  plan = build_consumer_key_serving_preview(dialect=dialect)
  assert plan["status"] == "blocked"
  assert any(issue["code"] == "generated_field_collision" for issue in plan["issues"])


def test_disabled_and_unregistered_demand_do_not_project_fields(graph):
  dialect = get_active_dialect("duckdb")
  assert build_consumer_key_serving_preview(dialect=dialect)["status"] == "registration_required"
  configured(False)
  plan = build_consumer_key_serving_preview(dialect=dialect)
  assert plan["status"] == "disabled"
  assert plan["bindings"] == []


def test_native_coverage_distinguishes_null_from_unmapped_hash(warehouse):
  w = warehouse
  initialize(w)
  plan = build_consumer_key_serving_preview(dialect=w.dialect)
  assert plan["status"] == "preview", plan
  q = w.dialect.quote_ident
  w.sql(f"CREATE SCHEMA {q(plan['serving_schema'])}")
  for item in plan["bindings"]:
    field = item["source_field"]
    source = f"{q(plan['serving_schema'])}.{q(field['dataset_name'])}"
    w.sql(f"CREATE TABLE {source} ({q(field['column_name'])} VARCHAR)")
    values = ["b" * 64, "d" * 64] if "dimension" in item["roles"] else ["b" * 64, None, "a" * 64, "a" * 64]
    for value in values:
      w.sql(f"INSERT INTO {source} VALUES (?)", (value,))
  inspected = inspect_duckdb_serving_coverage(preview=plan, dialect=w.dialect, engine=w.engine,
    target_system_short="cktest", state_path=w.state_path)
  assert inspected["coverage_status"] == "gaps_detected", inspected
  fact = next(item for item in inspected["bindings"] if "fact" in item["roles"])
  dim = next(item for item in inspected["bindings"] if "dimension" in item["roles"])
  assert fact["coverage"]["rows"] == 4
  assert fact["coverage"]["null_source_rows"] == 1
  assert fact["coverage"]["unmapped_non_null_rows"] == 2
  assert fact["coverage"]["unmapped_distinct_hashes"] == 1
  assert dim["coverage"]["unmapped_non_null_rows"] == 0
  assert dim["coverage"]["duplicate_non_null_rows"] == 0
  assert not inspected["serving_changed"] and not inspected["export_changed"]
