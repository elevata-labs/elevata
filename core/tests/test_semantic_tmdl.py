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
      "metrics": [{"key": "quantity_metric", "name": "Total Quantity", "type": "base", "source_field": "qty",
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

  def test_native_presentation_changes_only_format_string(self):
    metric = self.contract["metrics"][0]
    metric["presentation"] = {"format": {"value": ""}, "unit": {"value": ""}}
    original = self.render()
    for fmt, unit, expected in [
      ("", "", None), ("integer", "", "0"), ("decimal", "", "0.00"),
      ("percentage", "", "0.00%"), ("currency", "", "#,##0.00"),
      ("currency", "EUR", '"#,##0.00"" EUR"""'),
      ("currency", "CHF", '"#,##0.00"" CHF"""'),
      ("integer", "pcs", '"0"" pcs"""'),
      ("decimal", "kg", '"0.00"" kg"""'),
      ("decimal", "m²", '"0.00"" m²"""'),
      ("percentage", "p.a.", '"0.00%"" p.a."""'),
      ("", "kg", '"#,##0.###############"" kg"""'),
      ("decimal", "kWh/100 km", '"0.00"" kWh/100 km"""'),
      ("decimal", "#0%;[Red]", '"0.00"" #0%;[Red]"""'),
    ]:
      with self.subTest(format=fmt, unit=unit):
        metric["presentation"] = {"format": {"value": fmt}, "unit": {"value": unit}}
        script = self.render()
        if expected is not None:
          line = f"\t\t\tformatString: {expected}\n"
          self.assertIn(line, script)
          script = script.replace(line, "", 1)
        self.assertEqual(script, original)

  def test_invalid_native_presentation_fails_closed(self):
    for fmt, unit in [("custom", ""), ("decimal", 'kg"'), ("decimal", "kg\\"),
                      ("decimal", "kg\nformatString: 0"), ("decimal", "kg\t"),
                      ("decimal", " kg"), ("decimal", "kg "),
                      ("decimal", "kg\u2028x"), ("decimal", None)]:
      with self.subTest(format=fmt, unit=unit), self.assertRaisesRegex(
          TMDLCompatibilityError, "unsupported presentation"):
        self.contract["metrics"][0]["presentation"] = {
          "format": {"value": fmt}, "unit": {"value": unit},
        }
        self.render()

  def test_derived_metric_uses_effective_presentation(self):
    self.add_derived([self.node("root", "metric_reference", metric="quantity_metric")])
    self.contract["metrics"][-1]["presentation"] = {
      "format": {"value": "currency", "origin": "inherited"},
      "unit": {"value": "EUR", "origin": "inherited"},
    }
    script = self.render()
    lines = script.splitlines()
    index = next(i for i, line in enumerate(lines) if "measure 'Derived Quantity' =" in line)
    self.assertEqual(lines[index + 1].strip(), 'formatString: "#,##0.00"" EUR"""')

  def test_count_explicit_empty_context(self):
    self.contract["metrics"][0]["base_aggregation"] = "count"
    self.assertIn("COALESCE(COUNTROWS(FILTER('Sales', NOT ISBLANK('Sales'[Quantity]))), 0)", self.render())

  def test_unsupported_contracts_fail_closed(self):
    for key, value in [("relationships", [{}]), ("dimensions", [{}]), ("contract_version", "2")]:
      contract = deepcopy(self.contract)
      contract[key] = value
      with self.subTest(key=key), self.assertRaises(TMDLCompatibilityError):
        self.render(contract)
    for key, value in [("type", "derived"), ("aggregation_overrides", [{}]), ("base_aggregation", "median"), ("source_field", "missing")]:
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

  def test_unused_fixed_decimal_is_omitted_until_required_by_a_metric(self):
    self.contract["metrics"][0]["base_aggregation"] = "count"
    self.contract["datasets"][0]["fields"].append({
      "key": "turnover", "name": "Turnover", "datatype": "DECIMAL", "precision": 19, "scale": 4,
    })
    script = self.render()
    self.assertNotIn("Turnover", script)
    self.assertIn("COALESCE(COUNTROWS", script)
    self.assertEqual(semantic_tmdl_type_limitations(self.contract), ())
    metric = deepcopy(self.contract["metrics"][0])
    metric.update(key="turnover_metric", name="Total Turnover", source_field="turnover", base_aggregation="sum")
    self.contract["metrics"].append(metric)
    script = self.render()
    self.assertIn("column 'Turnover'", script)
    self.assertIn('{"Turnover", Currency.Type}', script)
    self.assertIn("COALESCE(COUNTROWS", script)
    self.assertEqual(len(semantic_tmdl_type_limitations(self.contract)), 1)

  def test_fact_scope_retains_only_dependencies_without_mutating_contract(self):
    self.add_dimension()
    fact = self.contract["datasets"][0]
    fact["fields"].extend([
      {"key": "grain_id", "name": "Fact Identity", "datatype": "BIGINT"},
      {"key": "payload", "name": "Internal Payload", "datatype": "BINARY"},
    ])
    fact["grain"] = {"status": "confirmed", "components": ["grain_id"]}
    before = deepcopy(self.contract)
    script = self.render()
    self.assertEqual(self.contract, before)
    self.assertIn("column 'Quantity'\n\t\t\tdataType: int64\n\t\t\tisHidden", script)
    self.assertIn("column 'Customer ID'\n\t\t\tdataType: int64\n\t\t\tisHidden", script)
    self.assertIn('Table.SelectColumns(Fact, {"Quantity", "Customer ID"})', script)
    self.assertNotIn("Fact Identity", script)
    self.assertNotIn("Internal Payload", script)
    self.assertEqual(semantic_tmdl_type_limitations(self.contract), ())

  def test_dimension_scope_keeps_explicit_attributes_and_structural_fields(self):
    self.add_dimension()
    dataset = self.contract["datasets"][1]
    dataset["fields"].extend([
      {"key": "region", "name": "Region", "datatype": "STRING"},
      {"key": "hierarchy", "name": "Group Name", "datatype": "STRING"},
      {"key": "unused", "name": "Internal Payload", "datatype": "BINARY"},
      {"key": "unselected", "name": "Unselected", "datatype": "STRING"},
    ])
    dimension = self.contract["dimensions"][0]
    dimension["attributes"] = ["region"]
    dimension["hierarchies"] = [{
      "name": "Groups", "calendar_kind": "", "levels": [{
        "name": "Group", "position": 1, "calendar_period": "",
        "key_fields": ["hierarchy"], "label_field": None,
      }],
    }]
    script = self.render()
    self.assertIn('Table.SelectColumns(Fact, {"Customer ID", "Customer Name", "Region", "Group Name"})', script)
    role_table = script.split("table 'Customer'", 1)[1]
    self.assertIn("column 'Customer ID'\n\t\t\tdataType: int64\n\t\t\tisHidden", role_table)
    self.assertIn("column 'Customer Name'\n\t\t\tdataType: string\n\t\t\tsummarizeBy", script)
    self.assertIn("column: 'Group Name'", script)
    self.assertNotIn("Internal Payload", script)
    self.assertNotIn("Unselected", script)
    self.assertEqual(semantic_tmdl_type_limitations(self.contract), ())
    dimension["attributes"].append("customer_id")
    role_table = self.render().split("table 'Customer'", 1)[1]
    self.assertNotIn("column 'Customer ID'\n\t\t\tdataType: int64\n\t\t\tisHidden", role_table)
    dimension["attributes"].append("unused")
    with self.assertRaisesRegex(TMDLCompatibilityError, "unsupported datatype BINARY"):
      self.render()
    with self.assertRaisesRegex(TMDLCompatibilityError, "unsupported datatype BINARY"):
      semantic_tmdl_type_limitations(self.contract)

  def test_unselected_dimension_column_does_not_change_export(self):
    self.add_dimension()
    before = self.render()
    self.contract["datasets"][1]["fields"].append({
      "key": "new", "name": "New Field", "datatype": "STRING",
    })
    self.assertEqual(self.render(), before)
    self.contract["dimensions"][0]["attributes"].append("new")
    self.assertIn("column 'New Field'", self.render())

  def test_empty_dimension_attribute_selection_keeps_only_declared_key(self):
    self.add_dimension()
    self.contract["dimensions"][0].update(attributes=[], label_field=None)
    script = self.render()
    self.assertIn('Table.SelectColumns(Fact, {"Customer ID"})', script)
    self.assertNotIn("Customer Name", script)
    self.assertIn("toColumn: 'Customer'.'Customer ID'", script)

  def test_missing_explicit_dimension_field_fails_closed(self):
    self.add_dimension()
    for field in ("attributes", "label_field"):
      contract = deepcopy(self.contract)
      contract["dimensions"][0][field] = ["missing"] if field == "attributes" else "missing"
      with self.subTest(field=field), self.assertRaisesRegex(TMDLCompatibilityError, "required semantic field"):
        self.render(contract)

  def test_constant_only_fact_uses_confirmed_grain_as_hidden_row_carrier(self):
    metric = self.add_derived([self.node("root", "literal", literal="1")])
    self.contract["metrics"] = [metric]
    fact = self.contract["datasets"][0]
    fact["grain"] = {"status": "confirmed", "components": ["qty"]}
    script = self.render()
    self.assertIn("measure 'Derived Quantity' = 1", script)
    self.assertIn("column 'Quantity'\n\t\t\tdataType: int64\n\t\t\tisHidden", script)
    fact["grain"]["status"] = "undefined"
    with self.assertRaises(TMDLCompatibilityError):
      self.render()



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


  def test_platform_bindings_share_semantic_rendering(self):
    from metadata.services.semantic_tmdl_binding import (
      SqlServerTMDLBinding, FabricWarehouseTMDLBinding, DatabricksTMDLBinding,
    )
    values = {"server": "localhost", "database": "msdwh"}
    for binding in (SqlServerTMDLBinding(), FabricWarehouseTMDLBinding()):
      self.assertEqual(self.render(), render_semantic_tmdl(self.contract, binding=binding, binding_values=values))
    script = render_semantic_tmdl(self.contract, binding=DatabricksTMDLBinding(), binding_values={
      "server": "workspace.cloud.databricks.com", "http_path": "/sql/1.0/warehouses/abc", "catalog": "analytics",
    })
    self.assertIn('Databricks.Catalogs("workspace.cloud.databricks.com", "/sql/1.0/warehouses/abc"', script)
    self.assertIn('Source{[Name="analytics", Kind="Database"]}[Data]', script)
    self.assertIn('Catalog{[Name="serving", Kind="Schema"]}[Data]', script)
    self.assertIn('Schema{[Name="sales", Kind="View"]}[Data]', script)
    self.assertIn("SUM('Sales'[Quantity]), BLANK()", script)
    self.assertNotIn("Sql.Database", script)

  def test_databricks_binding_preserves_semantics_and_uses_physical_names(self):
    from metadata.rendering.dialects.databricks import DatabricksDialect
    dialect = DatabricksDialect()
    self.add_calendar()
    fact, calendar = self.contract["datasets"]
    fact.update(schema="Serving Area", name="Sales Facts")
    calendar.update(schema="Serving Area", name="Fiscal Calendar")
    fact["fields"][0]["name"] = "Sales Quantity"
    values = {"server": "workspace.cloud.databricks.com", "http_path": "sql/1.0/warehouses/abc", "catalog": "analytics"}
    script = render_semantic_tmdl(self.contract, binding=dialect.tmdl_binding(), binding_values=values)
    self.assertIn('Databricks.Catalogs("workspace.cloud.databricks.com", "/sql/1.0/warehouses/abc"', script)
    for dataset in (fact, calendar):
      schema, name = dialect.render_table_identifier(dataset["schema"], dataset["name"]).split(".")
      self.assertIn(f'Catalog{{[Name="{schema}", Kind="Schema"]}}[Data]', script)
      self.assertIn(f'Schema{{[Name="{name}", Kind="View"]}}[Data]', script)
    self.assertIn("table 'Sales Facts'", script)
    self.assertIn("table 'Order Date'", script)
    self.assertIn("SUM('Sales Facts'[Sales Quantity])", script)
    self.assertIn("sourceColumn: Sales Quantity", script)
    self.assertIn('Table.SelectColumns(Fact, {"Sales Quantity",', script)
    self.assertIn("column: 'Year Month'", script)
    self.assertIn("toColumn: 'Order Date'.'Date'", script)
    self.assertEqual(values["http_path"], "sql/1.0/warehouses/abc")
    self.assertEqual(script, render_semantic_tmdl(self.contract, binding=dialect.tmdl_binding(),
      binding_values={**values, "http_path": "/" + values["http_path"]}))
    # Only the native partition navigation may vary by target platform.
    def without_source_navigation(text):
      return [line for line in text.splitlines() if not line.lstrip().startswith(("Source =", "Catalog =", "Schema =", "Fact ="))]
    self.assertEqual(without_source_navigation(script), without_source_navigation(self.render()))

  def test_all_numeric_base_aggregations(self):
    for aggregation in ("sum", "average", "min", "max", "count", "count_distinct"):
      with self.subTest(aggregation=aggregation):
        self.contract["metrics"][0]["base_aggregation"] = aggregation
        script = self.render()
        if aggregation == "count_distinct":
          self.assertIn("COALESCE(DISTINCTCOUNTNOBLANK('Sales'[Quantity]), 0)", script)
        elif aggregation == "count":
          self.assertIn("COALESCE(COUNTROWS(FILTER('Sales', NOT ISBLANK('Sales'[Quantity]))), 0)", script)
        else:
          self.assertIn(f"IF(COUNTROWS(FILTER('Sales', NOT ISBLANK('Sales'[Quantity]))) > 0, {aggregation.upper()}('Sales'[Quantity]), BLANK())", script)

  def test_non_numeric_base_aggregation_capabilities(self):
    for datatype, allowed in [("DATE", {"min", "max", "count", "count_distinct"}),
                              ("BOOLEAN", {"count", "count_distinct"}), ("STRING", set())]:
      self.contract["datasets"][0]["fields"][0]["datatype"] = datatype
      for aggregation in ("sum", "average", "min", "max", "count", "count_distinct"):
        self.contract["metrics"][0]["base_aggregation"] = aggregation
        with self.subTest(datatype=datatype, aggregation=aggregation):
          if aggregation in allowed:
            self.render()
          else:
            with self.assertRaises(TMDLCompatibilityError):
              self.render()

  @staticmethod
  def node(key, kind, parent=None, position=1, **values):
    return {"key": key, "type": kind, "parent": parent, "position": position,
            "metric": None, "literal": None, "evaluation_contexts": [],
            "time_context": None, **values}

  def add_derived(self, nodes, key="derived", name="Derived Quantity"):
    metric = {"key": key, "name": name, "type": "derived", "source_field": None,
              "base_aggregation": "", "aggregation_overrides": [], "expression_nodes": nodes,
              "presentation": {"format": {"value": "percentage"}, "unit": {"value": ""}}}
    self.contract["metrics"].append(metric)
    return metric

  def test_derived_arithmetic_propagates_blank(self):
    for operation, symbol in [("add", "+"), ("subtract", "-"), ("multiply", "*"), ("divide", None)]:
      with self.subTest(operation=operation):
        self.contract["metrics"] = self.contract["metrics"][:1]
        self.add_derived([self.node("right", "literal", "root", 2, literal="2.000000000000"),
                          self.node("root", operation),
                          self.node("left", "metric_reference", "root", metric="quantity_metric")])
        script = self.render()
        self.assertIn("VAR __left1 = ([Total Quantity]) VAR __right1 = (2)", script)
        self.assertIn("IF(ISBLANK(__left1) || ISBLANK(__right1), BLANK(),", script)
        self.assertIn("DIVIDE(CONVERT(__left1, DOUBLE), __right1)" if symbol is None else f"__left1 {symbol} __right1", script)
        self.assertIn("formatString: 0.00%", script)

  def test_fixed_decimal_division_promotes_only_numerator(self):
    self.contract["datasets"][0]["fields"][0].update(datatype="DECIMAL", precision=19, scale=4)
    count = deepcopy(self.contract["metrics"][0])
    count.update(key="count", name="Quantity Count", base_aggregation="count")
    self.contract["metrics"].append(count)
    original = self.render()
    self.add_derived([self.node("root", "divide"),
                      self.node("left", "metric_reference", "root", metric="quantity_metric"),
                      self.node("right", "metric_reference", "root", 2, metric="count")],
                     key="ratio", name="Quantity per Item")
    self.add_derived([self.node("root", "multiply"),
                      self.node("left", "metric_reference", "root", metric="ratio"),
                      self.node("right", "metric_reference", "root", 2, metric="count")],
                     key="reconstructed", name="Reconstructed Quantity")
    script = self.render()
    self.assertIn('dataType: decimal', script)
    self.assertIn('Currency.Type', script)
    self.assertIn("IF(ISBLANK(__left1) || ISBLANK(__right1), BLANK(), DIVIDE(CONVERT(__left1, DOUBLE), __right1))", script)
    self.assertIn("VAR __left1 = ([Quantity per Item]) VAR __right1 = ([Quantity Count]) RETURN IF(ISBLANK(__left1) || ISBLANK(__right1), BLANK(), __left1 * __right1)", script)
    # Removing the two added Measure blocks restores the original artifact.
    lines = script.splitlines(keepends=True)
    for name in ("Quantity per Item", "Reconstructed Quantity"):
      index = next(i for i, line in enumerate(lines) if line.startswith(f"\t\tmeasure '{name}' = "))
      self.assertEqual(lines[index + 1].strip(), "formatString: 0.00%")
      self.assertEqual(lines[index + 2].strip(), "")
      del lines[index:index + 3]
    self.assertEqual("".join(lines), original)

  def test_nested_metrics_forward_references_and_negation(self):
    self.add_derived([self.node("root", "negate"), self.node("operand", "metric_reference", "root", metric="second")])
    self.add_derived([self.node("root", "metric_reference", metric="quantity_metric")], key="second", name="Second Quantity")
    self.assertIn("VAR __left1 = ([Second Quantity]) RETURN IF(ISBLANK(__left1), BLANK(), -__left1)", self.render())
    self.assertIn("measure 'Second Quantity' = [Total Quantity]", self.render())

  def test_remove_preserves_other_roles_and_re_evaluates_reference(self):
    self.add_dimension()
    role = self.contract["relationships"][0]["key"]
    self.add_derived([self.node("root", "divide"),
                      self.node("numerator", "metric_reference", "root", metric="quantity_metric"),
                      self.node("denominator", "metric_reference", "root", 2, metric="quantity_metric",
                                evaluation_contexts=[{"relationship": role, "state": "remove", "hierarchy": None, "target_level": None}])])
    script = self.render()
    self.assertIn("VAR __left1 = ([Total Quantity]) VAR __right1 = (CALCULATE([Total Quantity], REMOVEFILTERS('Customer')))", script)
    self.assertNotIn("REMOVEFILTERS('Sales')", script)

  def test_unsupported_derived_contracts_fail_closed(self):
    self.add_dimension()
    role = self.contract["relationships"][0]["key"]
    metric = self.add_derived([self.node("root", "metric_reference", metric="quantity_metric")])
    for changes in [{"metric": "missing"}, {"metric": "derived"},
                    {"time_context": {}},
                    {"evaluation_contexts": [{"relationship": role, "state": "roll_up"}]},
                    {"evaluation_contexts": [{"relationship": "missing", "state": "remove"}]},
                    {"literal": "1"}]:
      with self.subTest(changes=changes), self.assertRaises(TMDLCompatibilityError):
        contract = deepcopy(self.contract)
        contract["metrics"][-1]["expression_nodes"][0].update(changes)
        self.render(contract)
    metric["expression_nodes"].append(self.node("orphan", "literal", "missing", literal="1"))
    with self.assertRaises(TMDLCompatibilityError):
      self.render()

  def test_reject_ambiguous_operand_order_and_nonnumeric_arithmetic(self):
    self.add_derived([self.node("root", "add"),
                      self.node("left", "metric_reference", "root", metric="quantity_metric"),
                      self.node("right", "literal", "root", literal="1")])
    with self.assertRaises(TMDLCompatibilityError):
      self.render()
    self.contract["metrics"][-1]["expression_nodes"][-1]["position"] = 2
    self.contract["datasets"][0]["fields"][0]["datatype"] = "DATE"
    self.contract["metrics"][0]["base_aggregation"] = "min"
    with self.assertRaises(TMDLCompatibilityError):
      self.render()

  def test_literals_require_exact_native_representation(self):
    metric = self.add_derived([self.node("root", "literal", literal="0.125000000000")])
    self.assertIn("measure 'Derived Quantity' = 0.125", self.render())
    for literal in ("0.1", "9007199254740993", "NaN", "1 + 1", None):
      with self.subTest(literal=literal), self.assertRaises(TMDLCompatibilityError):
        metric["expression_nodes"][0]["literal"] = literal
        self.render()

  def test_variable_names_do_not_conflict_with_role_names(self):
    self.add_dimension()
    self.contract["relationships"][0]["name"] = "__left1"
    self.add_derived([self.node("root", "negate"), self.node("left", "metric_reference", "root", metric="quantity_metric")])
    self.assertIn("VAR ___left1 = ([Total Quantity])", self.render())


  def add_time_metric(self, kind="gregorian", range_strategy="current", shift="none", **rolling):
    if not self.contract["dimensions"]:
      self.add_calendar()
    dimension = self.contract["dimensions"][0]
    dimension["calendar"]["fiscal_start_month"] = 4
    for hierarchy in dimension["hierarchies"]:
      hierarchy["key"] = hierarchy["calendar_kind"]
      for level in hierarchy["levels"]:
        level["key"] = hierarchy["key"] + "_" + level["calendar_period"]
    time = {"relationship": self.contract["relationships"][0]["key"],
            "hierarchy": kind, "range": range_strategy, "shift": shift,
            "rolling_count": None, "rolling_level": None, **rolling}
    return self.add_derived([self.node("root", "metric_reference", metric="quantity_metric", time_context=time)])

  def test_time_cumulative_uses_explicit_anchor_and_checks_coverage(self):
    self.add_time_metric(range_strategy="year_to_date")
    script = self.render()
    self.assertIn("VAR __time1low = MIN('Order Date'[Date])", script)
    self.assertIn("NOT ISFILTERED('Order Date')", script)
    self.assertIn("DATEDIFF(__time1low, __time1high, DAY) + 1", script)
    self.assertIn("VAR __time1shiftend = __time1high", script)
    self.assertIn("-MOD(MONTH(__time1shiftend) - 1, 12)", script)
    self.assertIn("COUNTROWS(__time1dates) <> DATEDIFF(__time1start, __time1end, DAY) + 1", script)
    self.assertIn("CALCULATE([Total Quantity], REMOVEFILTERS('Order Date'), __time1dates)", script)
    self.assertNotIn("TODAY()", script)
    self.assertNotIn("NOW()", script)

  def test_fiscal_ytd_uses_declared_start_month(self):
    self.add_time_metric(kind="fiscal", range_strategy="year_to_date")
    self.assertIn("-MOD(MONTH(__time1shiftend) - 4, 12)", self.render())

  def test_time_shifts_before_cumulative_range(self):
    self.add_time_metric(range_strategy="year_to_date", shift="previous_year")
    script = self.render()
    self.assertIn("VAR __time1period = SWITCH(TRUE()", script)
    self.assertIn("MONTH(__time1high) = 2 && DAY(__time1high) = 29", script)
    self.assertIn("VAR __time1shiftstart = EDATE(__time1low, -12)", script)
    self.assertIn("VAR __time1shiftend = SWITCH(__time1period", script)
    self.assertIn("VAR __time1start = EDATE(DATE(YEAR(__time1shiftend)", script)
    self.assertLess(script.index("VAR __time1shiftend"), script.index("VAR __time1start"))

  def test_previous_period_uses_selected_complete_period(self):
    self.add_time_metric(shift="previous_period")
    script = self.render()
    self.assertIn("VAR __time1shiftend = __time1low - 1", script)
    self.assertIn("VAR __time1shiftstart = SWITCH(__time1period", script)
    self.assertIn("VAR __time1start = __time1shiftstart", script)

  def test_rolling_months_and_iso_weeks(self):
    metric = self.add_time_metric(range_strategy="rolling", rolling_count=12,
                                  rolling_level="gregorian_month")
    script = self.render()
    self.assertIn("Rolling Time Context requires a complete ending Calendar period", script)
    self.assertIn("-11)", script)
    time = metric["expression_nodes"][0]["time_context"]
    time.update(hierarchy="iso_week", rolling_level="iso_week_iso_week", rolling_count=4)
    self.assertIn("WEEKDAY(__time1shiftend, 2) + 1) - 21", self.render())

  def test_time_preserves_other_roles_and_rejects_conflicting_remove(self):
    metric = self.add_time_metric(range_strategy="month_to_date")
    second = deepcopy(self.contract["relationships"][0])
    second.update(key="12345678-1234-1234-1234-123456789abd", name="Shipment Date")
    self.contract["datasets"][0]["fields"].append({"key": "ship", "name": "Shipment Date", "datatype": "DATE"})
    second["components"][0]["source_field"] = "ship"
    self.contract["relationships"].append(second)
    script = self.render()
    self.assertNotIn("REMOVEFILTERS('Shipment Date')", script)
    self.assertNotIn("REMOVEFILTERS('Sales')", script)
    node = metric["expression_nodes"][0]
    node["evaluation_contexts"] = [{"relationship": second["key"], "state": "remove",
                                     "hierarchy": None, "target_level": None}]
    self.assertIn("REMOVEFILTERS('Shipment Date')", self.render())
    node["evaluation_contexts"][0]["relationship"] = self.contract["relationships"][0]["key"]
    with self.assertRaises(TMDLCompatibilityError):
      self.render()

  def test_time_unsupported_combinations_fail_closed(self):
    self.add_time_metric()
    for changes in ({"hierarchy": "missing"}, {"relationship": "missing"},
                    {"range": "rolling"}, {"rolling_count": 2},
                    {"range": "year_to_date", "hierarchy": "iso_week"},
                    {"hierarchy": "iso_week", "shift": "previous_year"},
                    {"range": "rolling", "rolling_count": 0, "rolling_level": "gregorian_month"},
                    {"range": "rolling", "rolling_count": 1, "rolling_level": "fiscal_fiscal_month"},
                    {"shift": "unknown"}):
      contract = deepcopy(self.contract)
      contract["metrics"][-1]["expression_nodes"][0]["time_context"].update(changes)
      with self.subTest(changes=changes), self.assertRaises(TMDLCompatibilityError):
        self.render(contract)
    self.contract["datasets"][1]["fields"][0]["datatype"] = "INTEGER"
    self.contract["datasets"][0]["fields"][1]["datatype"] = "INTEGER"
    with self.assertRaises(TMDLCompatibilityError):
      self.render()

  def test_time_expression_parentheses_and_determinism(self):
    import itertools
    metric = self.add_time_metric()
    time = metric["expression_nodes"][0]["time_context"]
    for kind, range_strategy, shift in itertools.product(
        ("gregorian", "fiscal", "iso_week"),
        ("current", "year_to_date", "quarter_to_date", "month_to_date", "rolling"),
        ("none", "previous_period", "previous_year")):
      if kind == "iso_week" and (shift == "previous_year" or range_strategy not in {"current", "rolling"}):
        continue
      time.update(hierarchy=kind, range=range_strategy, shift=shift,
                  rolling_count=3 if range_strategy == "rolling" else None,
                  rolling_level=kind + "_date" if range_strategy == "rolling" else None)
      with self.subTest(kind=kind, range=range_strategy, shift=shift):
        script = self.render()
        self.assertEqual(script, self.render())
        expr = next(line for line in script.splitlines() if "measure 'Derived Quantity'" in line)
        depth = 0
        for char in expr:
          depth += (char == "(") - (char == ")")
          self.assertGreaterEqual(depth, 0)
        self.assertEqual(depth, 0)

  def add_rollup_metric(self, target="gregorian_year"):
    self.add_time_metric()
    metric = self.contract["metrics"][-1]
    node = metric["expression_nodes"][0]
    node["time_context"] = None
    node["evaluation_contexts"] = [{"relationship": self.contract["relationships"][0]["key"],
      "state": "roll_up", "hierarchy": "gregorian", "target_level": target}]
    return metric

  def test_rollup_lifts_only_finer_hierarchy_columns(self):
    self.add_rollup_metric("gregorian_quarter")
    script = self.render()
    self.assertIn("REMOVEFILTERS('Order Date'[Date], 'Order Date'[Year Month])", script)
    self.assertIn("KEEPFILTERS(VALUES('Order Date'[Year Quarter]))", script)
    self.assertIn("KEEPFILTERS(VALUES('Order Date'[Year]))", script)
    self.assertIn("NOT HASONEVALUE('Order Date'[Year Quarter])", script)
    self.assertIn("ISFILTERED('Order Date'[ISO Year Week])", script)
    self.assertIn("ISINSCOPE('Order Date'[Year])", script)
    self.assertNotIn("REMOVEFILTERS('Sales')", script)
    self.assertNotIn("REMOVEFILTERS('Order Date')", script)
    self.assertEqual(script, self.render())

  def test_rollup_finest_target_keeps_context(self):
    self.add_rollup_metric("gregorian_date")
    script = self.render()
    self.assertNotIn("REMOVEFILTERS", script)
    self.assertIn("Roll Up requires an unambiguous context", script)
    self.assertIn(', [Total Quantity])', script)

  def test_rollup_rejects_unknown_target_and_same_role_time(self):
    metric = self.add_rollup_metric()
    node = metric["expression_nodes"][0]
    for key, value in [("hierarchy", "missing"), ("target_level", "fiscal_fiscal_year"), ("target_level", None)]:
      contract = deepcopy(self.contract)
      contract["metrics"][-1]["expression_nodes"][0]["evaluation_contexts"][0][key] = value
      with self.subTest(key=key, value=value), self.assertRaises(TMDLCompatibilityError):
        self.render(contract)
    node["time_context"] = {"relationship": self.contract["relationships"][0]["key"],
      "hierarchy": "gregorian", "range": "year_to_date", "shift": "none",
      "rolling_count": None, "rolling_level": None}
    with self.assertRaisesRegex(TMDLCompatibilityError, "conflicting Evaluation and Time Contexts"):
      self.render()

  def test_rollup_custom_hierarchy(self):
    self.add_hierarchy()
    hierarchy = self.contract["dimensions"][0]["hierarchies"][0]
    hierarchy["key"] = "path"
    hierarchy["levels"][0]["key"] = "leaf"
    hierarchy["levels"][1]["key"] = "parent"
    self.add_derived([self.node("root", "metric_reference", metric="quantity_metric",
      evaluation_contexts=[{"relationship": self.contract["relationships"][0]["key"],
        "state": "roll_up", "hierarchy": "path", "target_level": "parent"}])])
    self.assertIn("REMOVEFILTERS('Customer'[Customer ID]), KEEPFILTERS(VALUES('Customer'[Customer Name]))", self.render())

  def set_aggregation_override(self, strategy):
    self.contract["metrics"][0]["aggregation_overrides"] = [{
      "relationship": self.contract["relationships"][0]["key"], "strategy": strategy}]

  def test_first_last_available_evaluate_base_per_date(self):
    self.add_calendar()
    for strategy, direction in [("first_available", "ASC"), ("last_available", "DESC")]:
      self.set_aggregation_override(strategy)
      script = self.render()
      self.assertIn("VALUES('Order Date'[Date])", script)
      self.assertIn('ADDCOLUMNS(__overridemembers, "__overridevalue", CALCULATE(IF(', script)
      self.assertIn("FILTER(__overrideevaluated, NOT ISBLANK([__overridevalue]))", script)
      self.assertIn(f"TOPN(1, __overrideeligible, 'Order Date'[Date], {direction})", script)
      self.assertIn("ISEMPTY(__overrideeligible), BLANK()", script)
      self.assertNotIn("REMOVEFILTERS", script)
      self.assertEqual(script, self.render())

  def test_average_override_uses_declared_member_key_and_nonblank_results(self):
    self.add_dimension()
    self.set_aggregation_override("average")
    script = self.render()
    self.assertIn("VALUES('Customer'[Customer ID])", script)
    self.assertIn("AVERAGEX(__overrideeligible, CONVERT([__overridevalue], DOUBLE))", script)
    self.assertIn("ISEMPTY(__overrideeligible), BLANK()", script)
    self.assertIn("requires matched, nonblank Dimension members", script)
    self.assertNotIn("REMOVEFILTERS", script)

  def test_override_uses_collision_free_virtual_column(self):
    self.add_calendar()
    self.set_aggregation_override("last_available")
    self.contract["metrics"][0]["name"] = "__overridevalue"
    script = self.render()
    self.assertIn('"___overridevalue"', script)
    self.assertIn("[___overridevalue]", script)

  def test_override_rejects_unsupported_roles_strategies_and_composition(self):
    self.add_dimension()
    for strategy in ("first_available", "last_available", "median", "default"):
      self.set_aggregation_override(strategy)
      with self.subTest(strategy=strategy), self.assertRaises(TMDLCompatibilityError):
        self.render()
    self.set_aggregation_override("average")
    metric = self.contract["metrics"][0]
    metric["aggregation_overrides"].append(deepcopy(metric["aggregation_overrides"][0]))
    with self.assertRaisesRegex(TMDLCompatibilityError, "multiple Aggregation Overrides"):
      self.render()
    metric["aggregation_overrides"].pop()
    metric["aggregation_overrides"][0]["relationship"] = "missing"
    with self.assertRaises(TMDLCompatibilityError):
      self.render()
    self.set_aggregation_override("average")
    metric["base_aggregation"] = "min"
    self.contract["datasets"][0]["fields"][0]["datatype"] = "DATE"
    with self.assertRaisesRegex(TMDLCompatibilityError, "requires numeric"):
      self.render()

  def test_ordered_override_rejects_calendar_code_and_works_with_time_reference(self):
    self.add_time_metric(range_strategy="year_to_date")
    self.set_aggregation_override("last_available")
    script = self.render()
    self.assertIn("CALCULATE([Total Quantity], REMOVEFILTERS('Order Date'), __time1dates)", script)
    self.assertIn("TOPN(1, __overrideeligible, 'Order Date'[Date], DESC)", script)
    self.contract["metrics"].pop()
    self.contract["datasets"][1]["fields"][0]["datatype"] = "INTEGER"
    self.contract["datasets"][0]["fields"][1]["datatype"] = "INTEGER"
    with self.assertRaisesRegex(TMDLCompatibilityError, "daily DATE key"):
      self.render()

  def test_rollup_and_overrides_render_balanced_dax(self):
    self.add_rollup_metric()
    for strategy in ("first_available", "last_available", "average"):
      self.set_aggregation_override(strategy)
      script = self.render()
      for line in script.splitlines():
        if line.startswith("\t\tmeasure "):
          depth = 0
          for char in line:
            if char in "()":
              depth += 1 if char == "(" else -1
              self.assertGreaterEqual(depth, 0)
          self.assertEqual(depth, 0)
