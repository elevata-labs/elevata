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

from metadata.services.semantic_tmdl import (
  TMDLCompatibilityError, render_semantic_tmdl, semantic_tmdl_type_limitations,
)


class SemanticTMDLTests(TestCase):
  def setUp(self):
    self.contract = {
      "contract_version": "1", "model": {"fact_dataset": "fact"},
      "datasets": [{"key": "fact", "layer": "serving", "schema": "serving", "name": "Sales",
                    "fields": [{"key": "qty", "name": "Quantity", "datatype": "INTEGER"}]}],
      "dimensions": [], "relationships": [],
      "metrics": [{"name": "Total Quantity", "type": "base", "source_field": "qty",
                   "base_aggregation": "sum", "aggregation_overrides": [], "expression_nodes": [],
                   "presentation": {"format": {"value": "integer"}, "unit": {"value": ""}}}],
    }

  def render(self, contract=None):
    return render_semantic_tmdl(contract or self.contract, server="localhost", database="msdwh")

  def test_native_import_and_sum(self):
    script = self.render()
    self.assertTrue(script.startswith("createOrReplace\n"))
    self.assertIn("Sql.Database(\"localhost\", \"msdwh\")", script)
    self.assertIn("Schema=\"serving\", Item=\"Sales\"", script)
    self.assertIn("SUM('Sales'[Quantity]), BLANK()", script)
    self.assertIn("mode: import", script)
    self.assertIn("summarizeBy: none", script)
    self.assertEqual(script, self.render())

  def test_count_explicit_empty_context(self):
    self.contract["metrics"][0]["base_aggregation"] = "count"
    self.assertIn("COALESCE(COUNTROWS(FILTER('Sales', NOT ISBLANK('Sales'[Quantity]))), 0)", self.render())

  def test_unsupported_contracts_fail_closed(self):
    for key, value in [("relationships", [{}]), ("dimensions", [{}]), ("contract_version", "2")]:
      contract = deepcopy(self.contract)
      contract[key] = value
      with self.subTest(key=key), self.assertRaises(TMDLCompatibilityError):
        self.render(contract)
    for key, value in [("type", "derived"), ("aggregation_overrides", [{}]), ("base_aggregation", "average"), ("source_field", "missing")]:
      contract = deepcopy(self.contract)
      contract["metrics"][0][key] = value
      with self.subTest(key=key), self.assertRaises(TMDLCompatibilityError):
        self.render(contract)

  def test_decimal_precision_and_names(self):
    field = self.contract["datasets"][0]["fields"][0]
    field.update(datatype="DECIMAL", precision=18, scale=4)
    self.assertIn("Currency.Type", self.render())
    field["scale"] = 5
    with self.assertRaises(TMDLCompatibilityError):
      self.render()
    field.update(datatype="INTEGER", name="bad]name")
    with self.assertRaises(TMDLCompatibilityError):
      self.render()

  def test_binding_escaping(self):
    script = render_semantic_tmdl(self.contract, server='server"name', database='db#(x)')
    self.assertIn('Sql.Database("server""name", "db#(#)(x)")', script)

  def test_fixed_decimal_range_limitations(self):
    field = self.contract["datasets"][0]["fields"][0]
    for precision, scale in [(18, 4), (16, 2), (14, 0), (4, 4)]:
      with self.subTest(precision=precision, scale=scale):
        field.update(datatype="DECIMAL", precision=precision, scale=scale)
        self.assertIn("Currency.Type", self.render())
        self.assertEqual(semantic_tmdl_type_limitations(self.contract), ())
    for precision, scale in [(19, 4), (17, 2), (15, 0)]:
      with self.subTest(precision=precision, scale=scale):
        field.update(datatype="DECIMAL", precision=precision, scale=scale)
        self.assertIn("dataType: decimal", self.render())
        self.assertIn("Currency.Type", self.render())
        self.assertIn("922337203685477.5807", semantic_tmdl_type_limitations(self.contract)[0])
    for precision, scale in [(19, 2), (20, 4), (38, 10), (0, 0), (3, 4), (None, 4), (19, None)]:
      with self.subTest(precision=precision, scale=scale), self.assertRaises(TMDLCompatibilityError):
        field.update(datatype="DECIMAL", precision=precision, scale=scale)
        self.render()

  def test_count_with_additional_fixed_decimal_field(self):
    self.contract["metrics"][0]["base_aggregation"] = "count"
    self.contract["datasets"][0]["fields"].append({
      "key": "turnover", "name": "Turnover", "datatype": "DECIMAL", "precision": 19, "scale": 4,
    })
    script = self.render()
    self.assertIn("column 'Turnover'", script)
    self.assertIn('{"Turnover", Currency.Type}', script)
    self.assertIn("COALESCE(COUNTROWS", script)
    self.assertEqual(len(semantic_tmdl_type_limitations(self.contract)), 1)


  def add_dimension(self):
    self.contract["datasets"].append({
      "key": "customer", "layer": "serving", "schema": "serving", "name": "Customers",
      "fields": [{"key": "customer_id", "name": "Customer ID", "datatype": "INTEGER"},
                 {"key": "label", "name": "Customer Name", "datatype": "STRING"}],
    })
    self.contract["datasets"][0]["fields"].append({
      "key": "fk", "name": "Customer ID", "datatype": "INTEGER",
    })
    self.contract["dimensions"].append({
      "key": "dimension", "dataset": "customer", "key_fields": ["customer_id"],
      "label_field": "label", "attributes": ["label"], "hierarchies": [], "calendar": None,
    })
    self.contract["relationships"].append({
      "key": "12345678-1234-1234-1234-123456789abc", "name": "Customer",
      "dimension": "dimension", "cardinality": "n_to_1",
      "components": [{"source_field": "fk", "target_field": "customer_id"}],
    })

  def test_dimension_relationship(self):
    self.add_dimension()
    script = self.render()
    self.assertIn("table 'Customer'", script)
    self.assertIn('Item="Customers"', script)
    self.assertIn("fromColumn: 'Sales'.'Customer ID'", script)
    self.assertIn("toColumn: 'Customer'.'Customer ID'", script)
    self.assertIn("fromCardinality: many", script)
    self.assertIn("toCardinality: one", script)
    self.assertIn("crossFilteringBehavior: oneDirection", script)
    self.assertEqual(script, self.render())

  def test_independent_roles_share_serving_view(self):
    self.add_dimension()
    self.contract["datasets"][0]["fields"].append({
      "key": "fk2", "name": "Billing ID", "datatype": "INTEGER",
    })
    second = deepcopy(self.contract["relationships"][0])
    second.update(key="12345678-1234-1234-1234-123456789abd", name="Billing Customer")
    second["components"][0]["source_field"] = "fk2"
    self.contract["relationships"].append(second)
    script = self.render()
    self.assertEqual(script.count('Item="Customers"'), 2)
    self.assertIn("fromColumn: 'Sales'.'Billing ID'", script)
    self.assertIn("toColumn: 'Billing Customer'.'Customer ID'", script)

  def test_unsupported_relationships(self):
    self.add_dimension()
    for key, value in [("cardinality", "1_to_n"), ("cardinality", "1_to_1"),
                       ("components", []), ("components", [{}, {}]), ("name", "Sales")]:
      contract = deepcopy(self.contract)
      contract["relationships"][0][key] = value
      with self.subTest(key=key, value=value), self.assertRaises(TMDLCompatibilityError):
        self.render(contract)
    self.contract["dimensions"][0]["hierarchies"] = [{}]
    with self.assertRaises(TMDLCompatibilityError):
      self.render()

  def test_mismatched_relationship_key_type(self):
    self.add_dimension()
    self.contract["datasets"][1]["fields"][0]["datatype"] = "STRING"
    with self.assertRaises(TMDLCompatibilityError):
      self.render()

  def add_hierarchy(self):
    self.add_dimension()
    self.contract["dimensions"][0]["hierarchies"] = [{
      "name": "Customer Path", "calendar_kind": "", "levels": [
        {"name": "Customer", "position": 1, "calendar_period": "",
         "key_fields": ["customer_id"], "label_field": None},
        {"name": "Group", "position": 2, "calendar_period": "",
         "key_fields": ["label"], "label_field": "label"},
      ],
    }]

  def test_custom_hierarchy_coarse_to_detail(self):
    self.add_hierarchy()
    script = self.render()
    self.assertIn("\t\thierarchy 'Customer Path'", script)
    self.assertIn("\t\t\tlevel 'Group'\n\t\t\t\tordinal: 0\n\t\t\t\tcolumn: 'Customer Name'", script)
    self.assertIn("\t\t\tlevel 'Customer'\n\t\t\t\tordinal: 1\n\t\t\t\tcolumn: 'Customer ID'", script)
    self.assertLess(script.index("level 'Group'"), script.index("level 'Customer'"))
    self.assertEqual(script, self.render())

  def test_hierarchy_unsupported_level_identity(self):
    self.add_hierarchy()
    for changes in ({"key_fields": ["customer_id", "label"]},
                    {"key_fields": ["missing"]}, {"label_field": "label"},
                    {"position": 2}, {"calendar_period": "date"}):
      contract = deepcopy(self.contract)
      contract["dimensions"][0]["hierarchies"][0]["levels"][0].update(changes)
      with self.subTest(changes=changes), self.assertRaises(TMDLCompatibilityError):
        self.render(contract)

  def test_unqualified_calendar_is_unsupported(self):
    self.add_hierarchy()
    self.contract["dimensions"][0]["calendar"] = {}
    with self.assertRaises(TMDLCompatibilityError):
      self.render()

  def add_calendar(self):
    self.add_dimension()
    dataset = self.contract["datasets"][1]
    dataset.update(name="Calendar", fields=[
      {"key": key, "name": name, "datatype": datatype, "nullable": False}
      for key, name, datatype in [
        ("day", "Date", "DATE"), ("month", "Year Month", "STRING"),
        ("quarter", "Year Quarter", "STRING"), ("year", "Year", "INTEGER"),
        ("week", "ISO Year Week", "STRING"), ("weekyear", "ISO Week Year", "INTEGER"),
        ("fm", "Fiscal Year Month", "STRING"), ("fq", "Fiscal Year Quarter", "STRING"),
        ("fy", "Fiscal Year", "INTEGER")]])
    self.contract["datasets"][0]["fields"][1].update(name="Order Date", datatype="DATE")
    dimension = self.contract["dimensions"][0]
    dimension.update(key_fields=["day"], label_field=None, attributes=[],
                     calendar={"key": "calendar", "fiscal_enabled": True}, hierarchies=[])
    role = self.contract["relationships"][0]
    role.update(name="Order Date", components=[{"source_field": "fk", "target_field": "day"}])
    for kind, sequence in [
        ("gregorian", [("date", "day"), ("month", "month"), ("quarter", "quarter"), ("year", "year")]),
        ("iso_week", [("date", "day"), ("iso_week", "week"), ("iso_week_year", "weekyear")]),
        ("fiscal", [("date", "day"), ("fiscal_month", "fm"), ("fiscal_quarter", "fq"), ("fiscal_year", "fy")])]:
      dimension["hierarchies"].append({"name": kind, "calendar_kind": kind, "levels": [
        {"name": period, "position": pos, "calendar_period": period,
         "key_fields": [key], "label_field": None}
        for pos, (period, key) in enumerate(sequence, 1)]})

  def test_calendar_paths_use_qualified_period_keys(self):
    self.add_calendar()
    script = self.render()
    for kind, level, column in [("gregorian", "year", "Year"),
                                ("iso_week", "iso_week_year", "ISO Week Year"),
                                ("fiscal", "fiscal_year", "Fiscal Year")]:
      self.assertIn(f"hierarchy '{kind}'\n\t\t\tlevel '{level}'\n\t\t\t\tordinal: 0\n\t\t\t\tcolumn: '{column}'", script)
    self.assertIn("column: 'Year Month'", script)
    self.assertIn("column: 'ISO Year Week'", script)
    self.assertIn("column: 'Fiscal Year Month'", script)
    self.assertEqual(script, self.render())

  def test_independent_calendar_roles(self):
    self.add_calendar()
    self.contract["datasets"][0]["fields"].append({"key": "ship", "name": "Shipment Date", "datatype": "DATE"})
    second = deepcopy(self.contract["relationships"][0])
    second.update(key="12345678-1234-1234-1234-123456789abd", name="Shipment Date")
    second["components"][0]["source_field"] = "ship"
    self.contract["relationships"].append(second)
    script = self.render()
    self.assertEqual(script.count("hierarchy 'gregorian'"), 2)
    self.assertEqual(script.count('Item="Calendar"'), 2)
    self.assertIn("toColumn: 'Shipment Date'.'Date'", script)

  def test_calendar_unsupported_paths(self):
    self.add_calendar()
    for changes in ({"calendar_period": "week"}, {"key_fields": ["day", "month"]},
                    {"label_field": "quarter"}, {"key_fields": ["year"]}):
      contract = deepcopy(self.contract)
      contract["dimensions"][0]["hierarchies"][0]["levels"][1].update(changes)
      with self.subTest(changes=changes), self.assertRaises(TMDLCompatibilityError):
        self.render(contract)
    self.contract["dimensions"][0]["calendar"]["fiscal_enabled"] = False
    with self.assertRaises(TMDLCompatibilityError):
      self.render()
