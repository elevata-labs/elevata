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

from copy import deepcopy
from unittest import TestCase

from metadata.services.semantic_tmdl import render_semantic_tmdl, TMDLCompatibilityError
from metadata.services.semantic_tmdl_binding import DuckDBODBCTMDLBinding
from metadata.services.semantic_tmdl_consumer_keys import project_tmdl_consumer_keys


def fixture():
  from tests.test_semantic_tmdl import SemanticTMDLTests
  helper = SemanticTMDLTests()
  helper.setUp()
  helper.add_dimension()
  contract = helper.contract
  contract["model"]["key"] = "model"
  for field in (contract["datasets"][0]["fields"][1], contract["datasets"][1]["fields"][0]):
    field.update(datatype="STRING", max_length=64)
  role = contract["relationships"][0]
  a, b = "ck_" + "a" * 32, "ck_" + "b" * 32
  def binding(ds, col, alias, mapping="mapping"):
    return {"mapping_key": mapping, "datatype": "BIGINT", "proposed_field": alias,
      "source_field": {"dataset_key": ds["key"], "dataset_name": ds["name"],
        "column_key": col["key"], "column_name": col["name"], "layer": "serving"}}
  plan = {"deployment_preflight": "already_projected", "serving_schema": "serving",
    "relationships": [{"model_key": "model", "relationship_key": role["key"], "state": "planned",
      "fact_dataset": "Sales", "fact_field": a, "dimension_dataset": "Customers", "dimension_field": b,
      "mapping_key": "mapping"}],
    "bindings": [binding(contract["datasets"][0], contract["datasets"][0]["fields"][1], a),
      binding(contract["datasets"][1], contract["datasets"][1]["fields"][0], b)]}
  return contract, plan, a, b


def render(contract, *, dsn="elevata_duckdb"):
  return render_semantic_tmdl(contract, binding=DuckDBODBCTMDLBinding(), binding_values={"dsn": dsn})


class TMDLConsumerKeyTests(TestCase):
  def test_relationship_only_fields_substitute_source_not_model_names(self):
    contract, plan, a, b = fixture()
    before = deepcopy(contract)
    projected, count = project_tmdl_consumer_keys(contract, plan)
    self.assertEqual(contract, before)
    self.assertEqual(count, 1)
    script = render(projected)
    self.assertIn("fromColumn: 'Sales'.'Customer ID'", script)
    self.assertIn("toColumn: 'Customer'.'Customer ID'", script)
    self.assertEqual(script.count("column 'Customer ID'\n\t\t\tdataType: int64\n\t\t\tisHidden"), 2)
    self.assertIn(f"sourceColumn: {a}", script)
    self.assertIn(f"sourceColumn: {b}", script)
    self.assertIn(f'Table.SelectColumns(Fact, {{"Quantity", "{a}"}})', script)
    self.assertIn(f'Table.SelectColumns(Fact, {{"{b}", "Customer Name"}})', script)
    self.assertEqual(script.count('Odbc.Query('), 2)
    self.assertEqual(script.count('Odbc.Query("dsn=elevata_duckdb;access_mode=read_only",'), 2)
    self.assertIn('SELECT ""Quantity"", ""' + a + '"" FROM ""serving"".""Sales""', script)
    self.assertNotIn('""Customer ID""', script)
    self.assertEqual(script, render(project_tmdl_consumer_keys(contract, plan)[0]))

  def test_attribute_label_hierarchy_and_identity_counts_share_one_consumer_key(self):
    contract, plan, a, b = fixture()
    dimension = contract["dimensions"][0]
    dimension["attributes"].append("customer_id")
    dimension["label_field"] = "customer_id"
    dimension["hierarchies"] = [{
      "key": "path", "name": "Customer Path", "calendar_kind": "", "levels": [
        {"key": "leaf", "name": "Customer Id", "position": 1, "calendar_period": "",
         "key_fields": ["customer_id"], "label_field": "customer_id"},
        {"key": "group", "name": "Customer Name", "position": 2, "calendar_period": "",
         "key_fields": ["label"], "label_field": "label"},
      ],
    }]
    for key, name, aggregation in [
      ("distinct", "Distinct Customers", "count_distinct"),
      ("customer_count", "Customer Count", "count"),
    ]:
      metric = deepcopy(contract["metrics"][0])
      metric.update(key=key, name=name, source_field="fk", base_aggregation=aggregation)
      contract["metrics"].append(metric)
    before = deepcopy(contract)
    projected, count = project_tmdl_consumer_keys(contract, plan)
    self.assertEqual(contract, before)
    self.assertEqual(count, 1)
    # The canonical field identities and all their references survive intact.
    self.assertEqual(projected["dimensions"], contract["dimensions"])
    self.assertEqual(projected["relationships"], contract["relationships"])
    self.assertEqual(projected["metrics"], contract["metrics"])
    for dataset, alias, identity in zip(projected["datasets"], (a, b), ("fk", "customer_id")):
      fields = {field["name"]: field for field in dataset["fields"]}
      self.assertEqual(fields["Customer ID"]["datatype"], "BIGINT")
      self.assertEqual(fields["Customer ID"]["key"], identity)
      self.assertEqual(fields["Customer ID"]["_tmdl_source_column"], alias)
      self.assertNotIn(alias, fields)
    script = render(projected)
    self.assertEqual(script.count("column 'Customer ID'\n\t\t\tdataType: int64"), 2)
    self.assertIn("column 'Customer ID'\n\t\t\tdataType: int64\n\t\t\tisHidden", script)
    self.assertIn("column 'Customer ID'\n\t\t\tdataType: int64\n\t\t\tsummarizeBy", script)
    self.assertIn("fromColumn: 'Sales'.'Customer ID'", script)
    self.assertIn("toColumn: 'Customer'.'Customer ID'", script)
    self.assertIn("level 'Customer Id'\n\t\t\t\tordinal: 1\n\t\t\t\tcolumn: 'Customer ID'", script)
    self.assertIn("DISTINCTCOUNTNOBLANK('Sales'[Customer ID])", script)
    self.assertIn("COUNTROWS(FILTER('Sales', NOT ISBLANK('Sales'[Customer ID])))", script)
    self.assertIn(f'Table.SelectColumns(Fact, {{"{b}", "Customer Name"}})', script)
    self.assertNotIn('""Customer ID""', script)
    self.assertNotIn(f"column '{a}'", script)
    self.assertNotIn(f"column '{b}'", script)

  def test_consumer_key_never_becomes_an_arithmetic_measure(self):
    contract, plan, _, _ = fixture()
    for aggregation in ("sum", "average", "min", "max"):
      with self.subTest(aggregation=aggregation), self.assertRaisesRegex(TMDLCompatibilityError, "represent identities"):
        invalid = deepcopy(contract)
        invalid["metrics"][0].update(source_field="fk", base_aggregation=aggregation)
        project_tmdl_consumer_keys(invalid, plan)

  def test_one_fact_field_can_feed_independent_mapping_namespaces(self):
    contract, plan, a, b = fixture()
    ds = deepcopy(contract["datasets"][1])
    ds.update(key="supplier", name="Suppliers")
    ds["fields"][0].update(key="supplier_id")
    contract["datasets"].append(ds)
    dim = deepcopy(contract["dimensions"][0])
    dim.update(key="supplier_dim", dataset="supplier", key_fields=["supplier_id"])
    contract["dimensions"].append(dim)
    role = deepcopy(contract["relationships"][0])
    role.update(key="12345678-1234-1234-1234-123456789abd", name="Supplier", dimension=dim["key"])
    role["components"][0]["target_field"] = "supplier_id"
    contract["relationships"].append(role)
    c, d = "ck_" + "c"*32, "ck_" + "d"*32
    decision = deepcopy(plan["relationships"][0])
    decision.update(relationship_key=role["key"], fact_field=c, dimension_dataset="Suppliers",
      dimension_field=d, mapping_key="mapping2")
    plan["relationships"].append(decision)
    fact, supplier = deepcopy(plan["bindings"])
    fact.update(proposed_field=c, mapping_key="mapping2")
    supplier.update(proposed_field=d, mapping_key="mapping2")
    supplier["source_field"].update(dataset_key="supplier", dataset_name="Suppliers", column_key="supplier_id")
    plan["bindings"].extend([fact, supplier])
    projected, count = project_tmdl_consumer_keys(contract, plan)
    self.assertEqual(count, 2)
    script = render(projected)
    self.assertIn(f"fromColumn: 'Sales'.'{a}'", script)
    self.assertIn(f"fromColumn: 'Sales'.'{c}'", script)
    self.assertNotIn("column 'Customer ID'\n", script.split("table 'Customer'", 1)[0].split("table 'Supplier'", 1)[0])
    # The original hash is not imported merely to resolve two independent
    # mapping namespaces. A separate ambiguous Metric must not choose one.
    self.assertNotIn('""Customer ID""', script)
    metric = deepcopy(contract["metrics"][0])
    metric.update(key="distinct", name="Distinct Customers", source_field="fk", base_aggregation="count_distinct")
    contract["metrics"].append(metric)
    with self.assertRaisesRegex(TMDLCompatibilityError, "substitution is ambiguous"):
      project_tmdl_consumer_keys(contract, plan)

  def test_unchanged_relationship_keeps_its_original_endpoint(self):
    contract, plan, a, b = fixture()
    ds = deepcopy(contract["datasets"][1])
    ds.update(key="native", name="Native")
    ds["fields"][0].update(key="native_id")
    contract["datasets"].append(ds)
    dim = deepcopy(contract["dimensions"][0])
    dim.update(key="native_dim", dataset="native", key_fields=["native_id"])
    contract["dimensions"].append(dim)
    role = deepcopy(contract["relationships"][0])
    role.update(key="12345678-1234-1234-1234-123456789abd", name="Native", dimension=dim["key"])
    role["components"][0]["target_field"] = "native_id"
    contract["relationships"].append(role)
    plan["relationships"].append({"model_key": "model", "relationship_key": role["key"], "state": "unchanged"})
    projected, count = project_tmdl_consumer_keys(contract, plan)
    self.assertEqual(count, 1)
    self.assertEqual(projected["relationships"][-1], role)
    self.assertEqual(projected["datasets"][-1], ds)
    script = render(projected)
    self.assertIn(f"fromColumn: 'Sales'.'{a}'", script)
    self.assertIn("fromColumn: 'Sales'.'Customer ID'", script)
    self.assertIn("toColumn: 'Native'.'Customer ID'", script)
    self.assertIn("column 'Customer ID'\n\t\t\tdataType: string\n\t\t\tisHidden", script)
    self.assertIn("toColumn: 'Customer'.'Customer ID'", script)

  def test_calendar_role_remains_date_and_hierarchy_unchanged(self):
    from tests.test_semantic_tmdl import SemanticTMDLTests
    contract, plan, a, b = fixture()
    helper = SemanticTMDLTests()
    helper.setUp()
    helper.add_calendar()
    calendar = deepcopy(helper.contract)
    date_fact = calendar["datasets"][0]["fields"][1]
    date_fact["key"] = "order_day"
    contract["datasets"][0]["fields"].append(date_fact)
    date_dim = calendar["dimensions"][0]
    date_dim.update(key="date_dim", dataset="date_ds")
    calendar["datasets"][1]["key"] = "date_ds"
    contract["dimensions"].append(date_dim)
    contract["datasets"].append(calendar["datasets"][1])
    date_role = calendar["relationships"][0]
    date_role.update(key="12345678-1234-1234-1234-123456789abe", dimension="date_dim")
    date_role["components"][0]["source_field"] = "order_day"
    contract["relationships"].append(date_role)
    plan["relationships"].append({"model_key":"model", "relationship_key": date_role["key"], "state":"unchanged"})
    projected, count = project_tmdl_consumer_keys(contract, plan)
    self.assertEqual(count, 1)
    self.assertEqual(projected["relationships"][-1], date_role)
    self.assertEqual(projected["dimensions"][-1], date_dim)
    self.assertEqual(projected["datasets"][-1], contract["datasets"][-1])
    script = render(projected)
    self.assertIn("fromColumn: 'Sales'.'Order Date'", script)
    self.assertIn("toColumn: 'Order Date'.'Date'", script)
    self.assertIn("hierarchy 'gregorian'", script)
    self.assertEqual(script.count('Odbc.Query('), 3)
    self.assertEqual(script.count('Odbc.Query("dsn=elevata_duckdb;access_mode=read_only",'), 3)
    self.assertIn("column 'Order Date'\n\t\t\tdataType: dateTime", script)

  def test_incomplete_or_stale_publication_fails_closed(self):
    contract, plan, a, b = fixture()
    for change in ("unpublished", "missing_binding", "wrong_source", "wrong_model", "calendar_substitution"):
      with self.subTest(change=change), self.assertRaises(TMDLCompatibilityError):
        c, p = deepcopy(contract), deepcopy(plan)
        if change == "unpublished":
          p["deployment_preflight"] = "verified_for_review"
        elif change == "missing_binding":
          p["bindings"].pop()
        elif change == "wrong_source":
          p["bindings"][0]["source_field"]["column_key"] = "not_fk"
        elif change == "wrong_model":
          p["relationships"][0]["model_key"] = "other"
        else:
          c["dimensions"][0]["calendar"] = {"key": "calendar"}
        project_tmdl_consumer_keys(c, p)

  def test_dsn_binding_is_explicit_and_never_renders_runtime_path(self):
    contract, _, _, _ = fixture()
    binding = DuckDBODBCTMDLBinding()
    self.assertTrue(binding.preview)
    self.assertEqual(binding.defaults("C:/warehouse/secret.duckdb"), {})
    for dsn in (None, "", "dsn;PWD=secret", "C:/db.duckdb", "dsn=Warehouse", "  ", "x\n"):
      with self.subTest(dsn=dsn), self.assertRaises(TMDLCompatibilityError):
        render(contract, dsn=dsn)


def test_sql_server_native_renderer_substitutes_published_physical_fields():
  from metadata.services.semantic_tmdl_binding import SqlServerTMDLBinding
  contract, plan, a, b = fixture()
  before = deepcopy(contract)
  projected, count = project_tmdl_consumer_keys(contract, plan)
  script = render_semantic_tmdl(projected, binding=SqlServerTMDLBinding(),
    binding_values={"server": "localhost", "database": "msdwh"})
  assert contract == before and count == 1
  assert script.count('Sql.Database("localhost", "msdwh")') == 2
  assert script.count("column 'Customer ID'\n\t\t\tdataType: int64\n\t\t\tisHidden") == 2
  assert "fromColumn: 'Sales'.'Customer ID'" in script
  assert "toColumn: 'Customer'.'Customer ID'" in script
  for alias in (a, b):
    assert f"sourceColumn: {alias}" in script
    assert f'{{"{alias}", Int64.Type}}' in script
  assert f'Table.SelectColumns(Fact, {{"Quantity", "{a}"}})' in script
  assert f'Table.SelectColumns(Fact, {{"{b}", "Customer Name"}})' in script
  assert "Odbc.Query" not in script


def test_sql_server_verified_export_separates_runtime_evidence_from_client_endpoint(monkeypatch, tmp_path):
  from types import SimpleNamespace
  from unittest.mock import Mock
  import pytest
  from metadata.models import SemanticLayer
  from metadata.rendering.dialects.mssql import MssqlDialect
  from metadata.services.semantic_tmdl_consumer_keys import prepare_tmdl_consumer_keys

  contract, inspected, _, _ = fixture()
  original = deepcopy(contract)
  values = {"server": "192.0.2.1,1433", "database": "msdwh"}
  system = SimpleNamespace(type="mssql", short_name="msdwh", active=True,
    security={"connection_string": "Server=192.0.2.1,1433;Database=msdwh;UID=user;PWD=TOP-SECRET;"})
  plan = Mock(status="planned")
  payload = {"relationships": inspected["relationships"], "fingerprint": "semantic"}
  plan.to_payload.return_value = payload
  inspected["semantic_plan_fingerprint"] = "semantic"
  engine = Mock()
  dialect = MssqlDialect()
  monkeypatch.setattr(dialect, "get_execution_engine", Mock(return_value=engine))
  monkeypatch.setattr(SemanticLayer, "current", lambda: SimpleNamespace(use_consumer_keys=True))
  monkeypatch.setattr("metadata.services.consumer_key_planning.build_consumer_key_plan", Mock(return_value=plan))
  monkeypatch.setattr("metadata.config.profiles.load_profile", lambda _: SimpleNamespace(name="dev"))
  monkeypatch.setattr("metadata.config.targets.get_target_system", lambda name: system)
  monkeypatch.setattr("metadata.rendering.dialects.dialect_factory.get_active_dialect", lambda name: dialect)
  monkeypatch.setattr("metadata.architecture.store.ArchitectureStateStore", Mock())
  monkeypatch.setattr("metadata.architecture.service.ArchitectureStateService", Mock())
  monkeypatch.setattr("metadata.services.consumer_key_provisioning._applied_contracts", Mock(return_value=([], [])))
  review = Mock(return_value=({"status": "published", "fingerprint": "review"}, {}, inspected))
  monkeypatch.setattr("metadata.services.consumer_key_serving_publication._review", review)

  def export(endpoint):
    return prepare_tmdl_consumer_keys(contract, target=system, binding_values=endpoint,
      profile_name="dev", state_path=tmp_path / "allocation.json")

  # Validate client connection parameters without establishing an arbitrary
  # connection or forwarding runtime credentials to the supplied endpoint.
  for endpoint in (None, {**values, "server": "localhost;PWD=secret"}):
    with pytest.raises(TMDLCompatibilityError):
      export(endpoint)
  dialect.get_execution_engine.assert_not_called()
  review.assert_not_called()

  original_connection = system.security["connection_string"]
  override = {"server": "localhost", "database": "msdwh"}

  for status in ("ready", "blocked"):
    review.return_value = ({"status": status, "fingerprint": "review"}, {}, inspected)
    with pytest.raises(TMDLCompatibilityError, match="publication is not currently verified"):
      export(override)

  review.return_value = ({"status": "published", "fingerprint": "review"}, {}, {
    **inspected, "semantic_plan_fingerprint": "different"})
  with pytest.raises(TMDLCompatibilityError, match="publication is not currently verified"):
    export(values)

  review.return_value = ({"status": "published", "fingerprint": "review"}, {}, inspected)
  transformed, evidence = export(values)
  assert contract == original
  assert evidence == {"relationship_count": 1, "fingerprint": "review", "client_endpoint_override": False}
  assert transformed["datasets"][0]["fields"][1]["datatype"] == "BIGINT"
  assert review.call_args.kwargs["target_system_short"] == "msdwh"
  assert review.call_args.kwargs["profile_name"] == "dev"
  assert review.call_args.kwargs["dialect"] is dialect
  assert review.call_args.kwargs["engine"] is engine
  assert engine.close.call_count == 4

  # The same verified runtime publication permits a different client alias,
  # including the common container/IP to localhost workflow.
  transformed, evidence = export(override)
  assert evidence == {"relationship_count": 1, "fingerprint": "review", "client_endpoint_override": True}
  assert transformed["datasets"][0]["fields"][1]["datatype"] == "BIGINT"
  dialect.get_execution_engine.assert_called_with(system)
  script = render_semantic_tmdl(transformed, binding=dialect.tmdl_binding(), binding_values=override)
  assert 'Sql.Database("localhost", "msdwh")' in script
  assert "192.0.2.1" not in script and "TOP-SECRET" not in script

  # Existing explicit database overrides and DSN-based runtime connections
  # remain available, with an explicit unverified-client-endpoint notice.
  _, evidence = export({**override, "database": "warehouse"})
  assert evidence["client_endpoint_override"] is True
  system.security["connection_string"] = "DSN=warehouse;PWD=TOP-SECRET;"
  _, evidence = export(override)
  assert evidence["client_endpoint_override"] is True
  system.security["connection_string"] = original_connection
  assert engine.close.call_count == 7
  assert all(call.args == (system,) for call in dialect.get_execution_engine.call_args_list)
