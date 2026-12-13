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

import re


class TMDLCompatibilityError(ValueError):
  """The contract cannot be faithfully represented by this adapter."""


def _name(value):
  if not isinstance(value, str) or not re.fullmatch(r"[\w .-]+", value) or not value.strip() or value != value.strip():
    raise TMDLCompatibilityError(f"Unsupported Tabular object name: {value!r}.")
  return "'" + value + "'"


def _m(value):
  if not isinstance(value, str) or not value.strip() or any(ord(c) < 32 for c in value):
    raise TMDLCompatibilityError("Invalid SQL Server binding or field name.")
  return '"' + value.replace('#', '#(#)').replace('"', '""') + '"'


def _field_mapping(field):
  """Return Tabular type, Power Query type and optional declared-range limitation."""
  datatype = field["datatype"]
  types = {"INTEGER": ("int64", "Int64.Type"), "BIGINT": ("int64", "Int64.Type"),
           "STRING": ("string", "type text"), "BOOLEAN": ("boolean", "type logical"),
           "DATE": ("dateTime", "type date")}
  if datatype in types:
    return (*types[datatype], None)
  if datatype == "DECIMAL":
    precision, scale = field.get("precision"), field.get("scale")
    if (type(precision) is int and type(scale) is int and
        1 <= precision and 0 <= scale <= min(4, precision) and precision - scale <= 15):
      limitation = None
      if precision - scale == 15:
        limitation = (
          f"Field {field['name']!r}: DECIMAL({precision},{scale}) exceeds the declared "
          "Tabular fixed-decimal range (-922337203685477.5808 to 922337203685477.5807). "
          "Actual source values must fit; verify native import and aggregation results."
        )
      return "decimal", "Currency.Type", limitation
  raise TMDLCompatibilityError(f"Field {field['name']!r}: unsupported datatype {datatype} or precision/scale.")


def semantic_tmdl_type_limitations(contract):
  """Return declared-range limitations, not a physical data-readiness assessment."""
  return tuple(
    limitation
    for dataset in contract["datasets"]
    for field in dataset["fields"]
    for _, _, limitation in [_field_mapping(field)]
    if limitation is not None
  )


def _calendar_path(hierarchy, dimension):
  """Qualify the native path against the already validated Calendar contract."""
  kind = hierarchy.get("calendar_kind")
  if kind == "":
    return None
  # These are representation capabilities, not a second authoring validator.
  paths = {
    "gregorian": ("date", "month", "quarter", "year"),
    "iso_week": ("date", "iso_week", "iso_week_year"),
    "fiscal": ("date", "fiscal_month", "fiscal_quarter", "fiscal_year"),
  }
  calendar = dimension.get("calendar")
  if not calendar or kind not in paths or (kind == "fiscal" and not calendar.get("fiscal_enabled")):
    raise TMDLCompatibilityError(f"Hierarchy {hierarchy.get('name')!r}: unsupported Calendar path.")
  return paths[kind]


def _render_hierarchies(dimension, dataset, role_name):
  """Represent single-column level identities without substituting display labels."""
  fields = {field["key"]: field for field in dataset["fields"]}
  names = {field["name"].casefold() for field in dataset["fields"]}
  lines = []
  for hierarchy in dimension.get("hierarchies", []):
    name = hierarchy.get("name")
    native_name = _name(name)
    if name.casefold() in names:
      raise TMDLCompatibilityError(f"Role {role_name!r}: unsupported or conflicting hierarchy {name!r}.")
    names.add(name.casefold())
    levels = hierarchy.get("levels", [])
    positions = [level.get("position") for level in levels]
    if not levels or any(type(pos) is not int or pos < 1 for pos in positions) or len(set(positions)) != len(positions):
      raise TMDLCompatibilityError(f"Hierarchy {name!r}: invalid level order.")
    path = _calendar_path(hierarchy, dimension)
    ordered = sorted(levels, key=lambda item: item["position"])
    if path is not None and tuple(level.get("calendar_period") for level in ordered) != path:
      raise TMDLCompatibilityError(f"Hierarchy {name!r}: unsupported Calendar period sequence.")
    level_names, level_fields = set(), set()
    lines.extend([f"\t\thierarchy {native_name}"])
    # The canonical path is detail-to-coarse; native drill-down is coarse-to-detail.
    for ordinal, level in enumerate(sorted(levels, key=lambda item: item["position"], reverse=True)):
      level_name = level.get("name")
      native_level = _name(level_name)
      keys = level.get("key_fields", [])
      if (len(keys) != 1 or keys[0] not in fields or (path is None and level.get("calendar_period") != "")
          or level.get("label_field") not in (None, keys[0])):
        raise TMDLCompatibilityError(f"Hierarchy {name!r}, level {level_name!r}: expected a single key field without a distinct label.")
      field = fields[keys[0]]
      if field["datatype"] not in {"STRING", "INTEGER", "BIGINT", "DATE"}:
        raise TMDLCompatibilityError(f"Hierarchy {name!r}, level {level_name!r}: unsupported key datatype.")
      if path is not None:
        period = level["calendar_period"]
        expected_types = ({"DATE", "INTEGER"} if period == "date" else
                          {"INTEGER"} if period in {"year", "iso_week_year", "fiscal_year"} else {"STRING"})
        if (field["datatype"] not in expected_types or field.get("nullable") is not False
            or (period == "date" and keys != dimension["key_fields"])):
          raise TMDLCompatibilityError(f"Hierarchy {name!r}, level {level_name!r}: unsupported Calendar key.")
      if level_name.casefold() in level_names or keys[0] in level_fields:
        raise TMDLCompatibilityError(f"Hierarchy {name!r}: duplicate level name or key field.")
      level_names.add(level_name.casefold())
      level_fields.add(keys[0])
      lines.extend([f"\t\t\tlevel {native_level}", f"\t\t\t\tordinal: {ordinal}",
                    f"\t\t\t\tcolumn: {_name(field['name'])}", ""])
  return lines


def _render_table(dataset, table_name, *, server, database, measures=(), hierarchies=()):
  """Render a native Import table with its declared Serving fields."""
  if dataset["layer"] != "serving" or not dataset["fields"]:
    raise TMDLCompatibilityError("Expected a non-empty Serving Dataset.")
  table = _name(table_name)
  names = set()
  columns, m_types = [], []
  for field in dataset["fields"]:
    name = field["name"]
    column = _name(name)
    if name.casefold() in names:
      raise TMDLCompatibilityError(f"Duplicate Tabular column name: {name}.")
    names.add(name.casefold())
    datatype, m_type, _ = _field_mapping(field)
    columns.extend([f"\t\tcolumn {column}", f"\t\t\tdataType: {datatype}",
                    "\t\t\tsummarizeBy: none", f"\t\t\tsourceColumn: {name}", ""])
    m_types.append("{" + _m(name) + ", " + m_type + "}")
  # Select only declared fields; missing columns fail rather than being synthesized.
  selected = ", ".join(_m(f["name"]) for f in dataset["fields"])
  lines = [f"\ttable {table}", *measures, *columns, *hierarchies,
           f"\t\tpartition {table} = m", "\t\t\tmode: import", "\t\t\tsource =", "\t\t\t\tlet",
           f"\t\t\t\t\tSource = Sql.Database({_m(server)}, {_m(database)}),",
           f"\t\t\t\t\tFact = Source{{[Schema={_m(dataset['schema'])}, Item={_m(dataset['name'])}]}}[Data],",
           f"\t\t\t\t\tSelected = Table.SelectColumns(Fact, {{{selected}}}),",
           f"\t\t\t\t\tTyped = Table.TransformColumnTypes(Selected, {{{', '.join(m_types)}}})",
           "\t\t\t\tin", "\t\t\t\t\tTyped"]
  return lines


def render_semantic_tmdl(contract, *, server, database):
  """Render a supported star schema for a new report, not a synchronization script."""
  if contract.get("contract_version") != "1":
    raise TMDLCompatibilityError("Unsupported semantic contract version.")
  datasets = {d["key"]: d for d in contract["datasets"]}
  dimensions = {d.get("key"): d for d in contract["dimensions"]}
  fact = datasets.get(contract["model"]["fact_dataset"])
  if fact is None or fact["layer"] != "serving":
    raise TMDLCompatibilityError("Expected a Serving Fact Dataset.")
  table = _name(fact["name"])
  fields = {f["key"]: f for f in fact["fields"]}
  names = {f["name"].casefold() for f in fact["fields"]}
  role_names = {fact["name"].casefold()}
  used_dimensions, used_datasets, relationship_keys = set(), {fact["key"]}, set()
  role_tables, relationships = [], []
  for role in contract["relationships"]:
    dimension = dimensions.get(role.get("dimension"))
    if dimension is None:
      raise TMDLCompatibilityError("Relationship Dimension is missing.")
    name = role["name"]
    role_table = _name(name)
    if name.casefold() in role_names:
      raise TMDLCompatibilityError(f"Conflicting Tabular table name: {name}.")
    role_names.add(name.casefold())
    if role["cardinality"] != "n_to_1" or len(role["components"]) != 1:
      raise TMDLCompatibilityError(f"Role {name!r}: only single-key n:1 Relationships are supported.")
    dataset = datasets.get(dimension["dataset"])
    if dataset is None or dataset["layer"] != "serving" or dataset["key"] == fact["key"]:
      raise TMDLCompatibilityError(f"Role {name!r}: expected a separate Serving Dimension Dataset.")
    component = role["components"][0]
    source = fields.get(component["source_field"])
    target = next((f for f in dataset["fields"] if f["key"] == component["target_field"]), None)
    if source is None or target is None or dimension["key_fields"] != [target["key"]]:
      raise TMDLCompatibilityError(f"Role {name!r}: invalid Dimension key mapping.")
    if source["datatype"] != target["datatype"] or source["datatype"] not in {"STRING", "INTEGER", "BIGINT", "DATE"}:
      raise TMDLCompatibilityError(f"Role {name!r}: unsupported or mismatched key datatypes.")
    if dimension.get("calendar") is not None:
      if (not dimension["calendar"] or target["datatype"] not in {"DATE", "INTEGER"}
          or target.get("nullable") is not False
          or not any(h.get("calendar_kind") for h in dimension.get("hierarchies", []))):
        raise TMDLCompatibilityError(f"Role {name!r}: expected a qualified daily Calendar key and typed hierarchy.")
    key = role["key"]
    if not isinstance(key, str) or not re.fullmatch(r"[0-9a-fA-F-]{36}", key) or key in relationship_keys:
      raise TMDLCompatibilityError(f"Role {name!r}: invalid or duplicate Relationship identity.")
    relationship_keys.add(key)
    used_dimensions.add(dimension["key"])
    used_datasets.add(dataset["key"])
    hierarchies = _render_hierarchies(dimension, dataset, name)
    role_tables.extend(["", *_render_table(dataset, name, server=server, database=database,
                                          hierarchies=hierarchies)])
    relationships.extend(["", f"\trelationship {key}",
      "\t\tisActive: true", "\t\tfromCardinality: many", "\t\ttoCardinality: one",
      "\t\tcrossFilteringBehavior: oneDirection",
      f"\t\tfromColumn: {table}.{_name(source['name'])}",
      f"\t\ttoColumn: {role_table}.{_name(target['name'])}"])
  if used_dimensions != set(dimensions) or used_datasets != set(datasets):
    raise TMDLCompatibilityError("Unbound Dimension or Dataset in consumer contract.")
  if not fields or not contract["metrics"]:
    raise TMDLCompatibilityError("At least one field and Base Metric are required.")
  measures = []
  for metric in contract["metrics"]:
    name = metric["name"]
    measure = _name(name)
    if name.casefold() in names or name.casefold() in role_names:
      raise TMDLCompatibilityError(f"Conflicting Tabular measure name: {name}.")
    names.add(name.casefold())
    if metric["type"] != "base" or metric["aggregation_overrides"] or metric["expression_nodes"]:
      raise TMDLCompatibilityError(f"Metric {name!r}: only Base Metrics without overrides are supported.")
    field = fields.get(metric["source_field"])
    if field is None:
      raise TMDLCompatibilityError(f"Metric {name!r}: source field is missing.")
    ref = f"{table}[{field['name']}]"
    aggregation = metric["base_aggregation"]
    if aggregation == "count" and field["datatype"] in {"INTEGER", "BIGINT", "DECIMAL", "DATE", "BOOLEAN"}:
      expression = f"COALESCE(COUNTROWS(FILTER({table}, NOT ISBLANK({ref}))), 0)"
    elif aggregation == "sum" and field["datatype"] in {"INTEGER", "BIGINT", "DECIMAL"}:
      expression = f"IF(COUNTROWS(FILTER({table}, NOT ISBLANK({ref}))) > 0, SUM({ref}), BLANK())"
    else:
      raise TMDLCompatibilityError(f"Metric {name!r}: unsupported aggregation {aggregation} for {field['datatype']}.")
    presentation = metric["presentation"]
    fmt = presentation["format"]["value"]
    unit = presentation["unit"]["value"]
    formats = {"": None, "integer": "0", "decimal": "0.00", "percentage": "0.00%"}
    if fmt not in formats or unit:
      raise TMDLCompatibilityError(f"Metric {name!r}: unsupported presentation format or unit.")
    measures.append(f"\t\tmeasure {measure} = {expression}")
    if formats[fmt]:
      measures.append(f"\t\t\tformatString: {formats[fmt]}")
    measures.append("")
  lines = ["createOrReplace", "", *_render_table(fact, fact["name"], server=server,
    database=database, measures=measures), *role_tables, *relationships]
  return "\n".join(lines) + "\n"
