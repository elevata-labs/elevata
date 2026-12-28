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
from decimal import Decimal, InvalidOperation


from metadata.services.semantic_tmdl_binding import (
  TMDLCompatibilityError, SqlServerTMDLBinding, m_string as _m,
)


def _name(value):
  if not isinstance(value, str) or not re.fullmatch(r"[\w .-]+", value) or not value.strip() or value != value.strip():
    raise TMDLCompatibilityError(f"Unsupported Tabular object name: {value!r}.")
  return "'" + value + "'"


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


def _project_dataset(dataset, required, visible):
  """Preserve native field order and copy only the fields used by the adapter."""
  fields = [
    {**field, "_tmdl_hidden": field["key"] not in visible}
    for field in dataset["fields"] if field["key"] in required
  ]
  if required - {field["key"] for field in fields}:
    raise TMDLCompatibilityError(
      f"Dataset {dataset['name']!r}: required semantic field is missing from its active Serving fields."
    )
  if len({field["key"] for field in fields}) != len(fields):
    raise TMDLCompatibilityError(f"Dataset {dataset['name']!r}: duplicate semantic field identity.")
  return {**dataset, "fields": fields}


def _project_tmdl_datasets(contract):
  """Derive the Import scope without modifying the canonical consumer contract.

  Facts contribute only Metric inputs and Relationship sources. Dimensions
  contribute explicit attributes, labels, member keys and hierarchy fields.
  A fact with only constant Metrics and no Relationships needs a physical
  row carrier; its confirmed Grain fields are used in that special case.
  The original Serving field inventory remains available to other consumers.
  """
  if contract.get("contract_version") != "1":
    raise TMDLCompatibilityError("Unsupported semantic contract version.")
  datasets = {dataset["key"]: dataset for dataset in contract["datasets"]}
  fact = datasets.get(contract["model"]["fact_dataset"])
  if fact is None or fact["layer"] != "serving":
    raise TMDLCompatibilityError("Expected a Serving Fact Dataset.")

  fact_keys = {
    metric["source_field"] for metric in contract["metrics"]
    if metric.get("type") == "base" and metric.get("source_field") is not None
  }
  for role in contract["relationships"]:
    fact_keys.update(
      component["source_field"] for component in role.get("components", [])
      if component.get("source_field") is not None
    )
  if not fact_keys:
    grain = fact.get("grain") or {}
    if grain.get("status") == "confirmed":
      fact_keys.update(grain.get("components", []))
  if not fact_keys:
    raise TMDLCompatibilityError("Expected at least one Fact field required by a Metric, Relationship or confirmed Grain.")

  projected = {fact["key"]: _project_dataset(fact, fact_keys, set())}
  for dimension in contract["dimensions"]:
    dataset = datasets.get(dimension.get("dataset"))
    if dataset is None or dataset["layer"] != "serving" or dataset["key"] in projected:
      raise TMDLCompatibilityError("Expected a separate Serving Dimension Dataset for each Dimension.")
    visible = set(dimension.get("attributes", []))
    if dimension.get("label_field") is not None:
      visible.add(dimension["label_field"])
    for hierarchy in dimension.get("hierarchies", []):
      for level in hierarchy.get("levels", []):
        visible.update(level.get("key_fields", []))
        if level.get("label_field") is not None:
          visible.add(level["label_field"])
    required = visible | set(dimension.get("key_fields", []))
    projected[dataset["key"]] = _project_dataset(dataset, required, visible)
  if set(projected) != set(datasets):
    raise TMDLCompatibilityError("Unbound Dataset in consumer contract.")
  return projected


def semantic_tmdl_type_limitations(contract):
  """Return declared-range limitations of imported fields only."""
  projected = _project_tmdl_datasets(contract)
  return tuple(
    limitation
    for dataset in contract["datasets"]
    for field in projected[dataset["key"]]["fields"]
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


def _render_table(dataset, table_name, *, binding, values, measures=(), hierarchies=()):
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
    columns.extend([f"\t\tcolumn {column}", f"\t\t\tdataType: {datatype}"])
    if field.get("_tmdl_hidden"):
      columns.append("\t\t\tisHidden")
    source_name = field.get("_tmdl_source_column", name)
    # Model name and physical source column are deliberately independent.
    _name(source_name)
    columns.extend(["\t\t\tsummarizeBy: none", f"\t\t\tsourceColumn: {source_name}", ""])
    m_types.append("{" + _m(source_name) + ", " + m_type + "}")
  # Select only declared fields; missing columns fail rather than being synthesized.
  selected = ", ".join(_m(f.get("_tmdl_source_column", f["name"])) for f in dataset["fields"])
  lines = [f"\ttable {table}", *measures, *columns, *hierarchies,
           f"\t\tpartition {table} = m", "\t\t\tmode: import", "\t\t\tsource =", "\t\t\t\tlet",
           *("\t\t\t\t\t" + step for step in binding.source_steps(dataset, values)),
           f"\t\t\t\t\tSelected = Table.SelectColumns(Fact, {{{selected}}}),",
           f"\t\t\t\t\tTyped = Table.TransformColumnTypes(Selected, {{{', '.join(m_types)}}})",
           "\t\t\t\tin", "\t\t\t\t\tTyped"]
  return lines



_NUMERIC_METRIC_TYPES = {"INTEGER", "BIGINT", "DECIMAL"}
_COUNTABLE_METRIC_TYPES = _NUMERIC_METRIC_TYPES | {"DATE", "BOOLEAN"}


def _base_aggregation(metric, fields, table):
  name = metric["name"]
  if metric["expression_nodes"]:
    raise TMDLCompatibilityError(f"Metric {name!r}: unexpected Base Metric expression nodes.")
  field = fields.get(metric["source_field"])
  if field is None:
    raise TMDLCompatibilityError(f"Metric {name!r}: source field is missing.")
  ref = f"{table}[{field['name']}]"
  datatype = field["datatype"]
  aggregation = metric["base_aggregation"]
  nonblank = f"COUNTROWS(FILTER({table}, NOT ISBLANK({ref})))"
  if aggregation == "count" and datatype in _COUNTABLE_METRIC_TYPES:
    return f"COALESCE({nonblank}, 0)", True
  if aggregation == "count_distinct" and datatype in _COUNTABLE_METRIC_TYPES:
    return f"COALESCE(DISTINCTCOUNTNOBLANK({ref}), 0)", True
  if (aggregation in {"sum", "average"} and datatype in _NUMERIC_METRIC_TYPES
      or aggregation in {"min", "max"} and datatype in _NUMERIC_METRIC_TYPES | {"DATE"}):
    return f"IF({nonblank} > 0, {aggregation.upper()}({ref}), BLANK())", datatype in _NUMERIC_METRIC_TYPES
  raise TMDLCompatibilityError(f"Metric {name!r}: unsupported aggregation {aggregation} for {datatype}.")


def _base_measure(metric, fields, table, roles, role_contracts, prefix):
  """Apply one axis override to the native Base Aggregation in its effective context."""
  expression, numeric = _base_aggregation(metric, fields, table)
  overrides = metric["aggregation_overrides"]
  if not overrides:
    return expression, numeric
  name = metric["name"]
  if len(overrides) != 1:
    raise TMDLCompatibilityError(f"Metric {name!r}: multiple Aggregation Overrides have no supported composition.")
  override = overrides[0]
  role, strategy = override.get("relationship"), override.get("strategy")
  if role not in role_contracts or strategy not in {"first_available", "last_available", "average"}:
    raise TMDLCompatibilityError(f"Metric {name!r}: unsupported Aggregation Override or Relationship Role.")
  dimension, dataset = role_contracts[role]
  role_table = roles[role]
  key = next((f for f in dataset["fields"] if dimension["key_fields"] == [f["key"]]), None)
  if key is None:
    raise TMDLCompatibilityError(f"Metric {name!r}: Aggregation Override requires a single Dimension member key.")
  if strategy == "average":
    if not numeric:
      raise TMDLCompatibilityError(f"Metric {name!r}: Average override requires numeric results.")
  elif (key["datatype"] != "DATE" or not dimension.get("calendar") or
        not any(_calendar_path(h, dimension) for h in dimension.get("hierarchies", []))):
    raise TMDLCompatibilityError(f"Metric {name!r}: First/Last Available requires a typed Calendar with a daily DATE key.")
  member = f"{role_table}[{key['name']}]"
  members, evaluated, eligible, value = (f"{prefix}override{x}" for x in ("members", "evaluated", "eligible", "value"))
  # The virtual column is reserved against all native measure/field names.
  # Transition only the member row context; do not iterate other roles or fact rows.
  result = (f"VAR {members} = VALUES({member}) "
    f"RETURN IF(COUNTROWS(FILTER({members}, ISBLANK({member}))) > 0, "
    'ERROR("Aggregation Override requires matched, nonblank Dimension members."), '
    f'VAR {evaluated} = ADDCOLUMNS({members}, "{value}", CALCULATE({expression})) '
    f"VAR {eligible} = FILTER({evaluated}, NOT ISBLANK([{value}])) "
    f"RETURN IF(ISEMPTY({eligible}), BLANK(), ")
  if strategy == "average":
    result += f"AVERAGEX({eligible}, CONVERT([{value}], DOUBLE))))"
  else:
    direction = "ASC" if strategy == "first_available" else "DESC"
    result += f"MAXX(TOPN(1, {eligible}, {member}, {direction}), [{value}])))"
  return result, numeric


def _rollup_measure(ref, context, roles, role_contracts):
  """Broaden only the selected hierarchy; never invent an ancestor or drill down."""
  role = context["relationship"]
  dimension, dataset = role_contracts[role]
  hierarchy = next((h for h in dimension.get("hierarchies", [])
                    if h.get("key") is not None and h.get("key") == context.get("hierarchy")), None)
  if hierarchy is None:
    raise TMDLCompatibilityError("Roll Up requires a hierarchy on its Relationship Role.")
  levels = sorted(hierarchy["levels"], key=lambda level: level["position"])
  target = next((i for i, level in enumerate(levels)
                 if level.get("key") is not None and level.get("key") == context.get("target_level")), None)
  if target is None:
    raise TMDLCompatibilityError("Roll Up requires a target level on its selected hierarchy.")
  table = roles[role]
  fields = {f["key"]: f for f in dataset["fields"]}
  # Native hierarchy rendering has already qualified single-column keys.
  keys = [level["key_fields"][0] for level in levels]
  columns = [f"{table}[{fields[key]['name']}]" for key in keys]
  outside = [f"ISFILTERED({table}[{field['name']}])" for key, field in fields.items() if key not in keys]
  direct = [f"ISFILTERED({column})" for column in columns]
  scoped = [f"(ISINSCOPE({column}) && {filtered})" for column, filtered in zip(columns, direct)]
  # Prefer the actual grouped level. In an explicit filter-only context, the
  # finest directly filtered path level defines the effective current level.
  invalid = 'ERROR("Roll Up requires an unambiguous context on the selected hierarchy.")'
  guard = " || ".join([f"NOT ({' || '.join(direct)})", *outside])
  if target == 0:
    return f"IF({guard}, {invalid}, {ref})"
  fine = columns[:target]
  ancestors = columns[target:]
  fine_group = " || ".join(scoped[:target])
  any_group = " || ".join(scoped)
  fine_direct = " || ".join(direct[:target])
  lift = f"({fine_group}) || (NOT ({any_group}) && ({fine_direct}))"
  # Capture the ancestor path before lifting finer filters. This handles
  # parent-qualified custom members without guessing an arbitrary parent.
  ambiguous = " || ".join(f"NOT HASONEVALUE({c}) || ISBLANK(SELECTEDVALUE({c}))" for c in ancestors)
  filters = ", ".join([f"REMOVEFILTERS({', '.join(fine)})",
                      *(f"KEEPFILTERS(VALUES({c}))" for c in ancestors)])
  return (f"IF({guard}, {invalid}, IF({lift}, IF({ambiguous}, {invalid}, "
          f"CALCULATE({ref}, {filters})), {ref}))")


def _numeric_literal(value):
  # The canonical contract carries decimal strings. Do not silently round a
  # literal to a different value when crossing into the native numeric domain.
  if not isinstance(value, str) or not re.fullmatch(r"-?\d+(?:\.\d+)?", value):
    raise TMDLCompatibilityError("Expected a canonical decimal literal.")
  try:
    number = Decimal(value)
    if number != Decimal.from_float(float(number)) or abs(number) > 2**53 - 1:
      raise TMDLCompatibilityError("Numeric literal is outside the supported exact native range.")
  except (InvalidOperation, OverflowError, ValueError) as exc:
    raise TMDLCompatibilityError("Numeric literal is outside the supported exact native range.") from exc
  if number == number.to_integral_value():
    return str(int(number))
  return format(number, "f").rstrip("0").rstrip(".")


def _time_measure(ref, time, roles, role_contracts, prefix):
  """Compile a calendar-scoped range; reject ambiguous anchors at evaluation time."""
  role = time.get("relationship")
  if role not in role_contracts:
    raise TMDLCompatibilityError("Time Context requires a Calendar Relationship Role.")
  dimension, dataset = role_contracts[role]
  hierarchy = next((h for h in dimension.get("hierarchies", [])
                    if h.get("key") == time.get("hierarchy") and h.get("key") is not None), None)
  if hierarchy is None or not _calendar_path(hierarchy, dimension):
    raise TMDLCompatibilityError("Time Context requires a typed Calendar hierarchy on its Role.")
  kind = hierarchy["calendar_kind"]
  fields = {f["key"]: f for f in dataset["fields"]}
  daily = fields[dimension["key_fields"][0]]
  if daily["datatype"] != "DATE":
    raise TMDLCompatibilityError("TMDL Time Contexts require a DATE Calendar key.")
  fiscal_start = dimension["calendar"].get("fiscal_start_month") if kind == "fiscal" else 1
  if type(fiscal_start) is not int or not 1 <= fiscal_start <= 12:
    raise TMDLCompatibilityError("Time Context requires a valid fiscal start month.")
  levels = sorted(hierarchy["levels"], key=lambda level: level["position"])
  periods = [level["calendar_period"] for level in levels]
  range_strategy, shift = time.get("range"), time.get("shift")
  cumulative = {"year_to_date": "year", "quarter_to_date": "quarter", "month_to_date": "month"}
  if range_strategy not in {"current", "rolling", *cumulative} or shift not in {"none", "previous_period", "previous_year"}:
    raise TMDLCompatibilityError("Unsupported Time Context range or shift.")
  if kind == "iso_week" and shift == "previous_year":
    raise TMDLCompatibilityError("Previous Year on ISO Week hierarchies is not supported by TMDL.")
  required = cumulative.get(range_strategy)
  if required and kind == "fiscal":
    required = "fiscal_" + required
  if required and required not in periods:
    raise TMDLCompatibilityError("Time Context range requires a declared Calendar period.")
  count, rolling_key = time.get("rolling_count"), time.get("rolling_level")
  rolling_period = None
  if range_strategy == "rolling":
    rolling_period = next((level["calendar_period"] for level in levels
                           if rolling_key is not None and level.get("key") == rolling_key), None)
    if type(count) is not int or not 1 <= count <= 100000 or rolling_period is None:
      raise TMDLCompatibilityError("Rolling requires a supported Calendar level and a positive period count (at most 100000).")
  elif count is not None or rolling_key is not None:
    raise TMDLCompatibilityError("Unexpected rolling parameters on a non-Rolling Time Context.")

  table = roles[role]
  date = f"{table}[{daily['name']}]"
  def v(name):
    return prefix + name
  def var(name, expression):
    return f"VAR {v(name)} = {expression} "
  def date_start(period, d):
    if period == "date":
      return d
    if period == "iso_week":
      return f"({d} - WEEKDAY({d}, 2) + 1)"
    if period == "iso_week_year":
      jan4 = f"DATE(YEAR({d} + 4 - WEEKDAY({d}, 2)), 1, 4)"
      return f"({jan4} - WEEKDAY({jan4}, 2) + 1)"
    n = {"month": 1, "quarter": 3, "year": 12}[period.removeprefix("fiscal_")]
    return f"EDATE(DATE(YEAR({d}), MONTH({d}), 1), -MOD(MONTH({d}) - {fiscal_start}, {n}))"
  def date_end(period, d):
    start = date_start(period, d)
    if period == "date":
      return d
    if period == "iso_week":
      return f"({start} + 6)"
    if period == "iso_week_year":
      jan4 = f"DATE(YEAR({d} + 4 - WEEKDAY({d}, 2)) + 1, 1, 4)"
      return f"({jan4} - WEEKDAY({jan4}, 2))"
    n = {"month": 1, "quarter": 3, "year": 12}[period.removeprefix("fiscal_")]
    return f"EOMONTH({start}, {n - 1})"
  def rolling_start(period, d, n):
    start = date_start(period, d)
    if period in {"date", "iso_week"}:
      return f"({start} - {(n - 1) * (7 if period == 'iso_week' else 1)})"
    if period == "iso_week_year":
      jan4 = f"DATE(YEAR({d} + 4 - WEEKDAY({d}, 2)) - {n - 1}, 1, 4)"
      return f"({jan4} - WEEKDAY({jan4}, 2) + 1)"
    months = {"month": 1, "quarter": 3, "year": 12}[period.removeprefix("fiscal_")]
    return f"EDATE({start}, {-months * (n - 1)})"

  low, high = v("low"), v("high")
  start, end = v("start"), v("end")
  shifted_start, shifted_end = v("shiftstart"), v("shiftend")
  invalid = 'ERROR("Time Context requires an explicit contiguous Calendar selection.")'
  # DISTINCT excludes the synthetic unmatched member introduced by relationships;
  # an actual blank date is still invalid. Check the original selection before shift.
  expression = (var("low", f"MIN({date})") + var("high", f"MAX({date})")
    + var("selected", f"COUNTROWS(DISTINCT({date}))")
    + f"RETURN IF(NOT ISFILTERED({table}) || ISBLANK({low}) || ISBLANK({high}) || "
      f"{v('selected')} <> DATEDIFF({low}, {high}, DAY) + 1 || "
      f"COUNTROWS(FILTER(VALUES({date}), ISBLANK({date}))) > 0, {invalid}, ")
  # Shifts are defined for a single complete period in the selected typed path.
  # A single day is also a complete period. A leap day has no prior-year peer.
  if shift == "none":
    expression += var("shiftstart", low) + var("shiftend", high)
  else:
    cases = ", ".join(f"{low} = {date_start(p, high)} && {high} = {date_end(p, high)}, {i}"
                      for i, p in enumerate(periods))
    expression += var("period", f"SWITCH(TRUE(), {cases}, -1)")
    invalid_shift = 'ERROR("Time Context shift requires one complete Calendar period with a corresponding comparison period.")'
    expression += f"RETURN IF({v('period')} < 0, {invalid_shift}, "
    if shift == "previous_year":
      expression += f"IF({v('period')} = 0 && MONTH({high}) = 2 && DAY({high}) = 29, {invalid_shift}, "
      expression += var("shiftstart", f"EDATE({low}, -12)")
      cases = ", ".join(f"{i}, {date_end(p, shifted_start)}" for i, p in enumerate(periods))
      expression += var("shiftend", f"SWITCH({v('period')}, {cases})")
    else:
      expression += var("shiftend", f"{low} - 1")
      cases = ", ".join(f"{i}, {date_start(p, shifted_end)}" for i, p in enumerate(periods))
      expression += var("shiftstart", f"SWITCH({v('period')}, {cases})")
  if range_strategy == "current":
    expression += var("start", shifted_start)
  elif required:
    expression += var("start", date_start(required, shifted_end))
  else:
    expression += f"RETURN IF({shifted_end} <> {date_end(rolling_period, shifted_end)}, " \
      'ERROR("Rolling Time Context requires a complete ending Calendar period."), '
    expression += var("start", rolling_start(rolling_period, shifted_end, count))
  expression += var("end", shifted_end)
  # A date set with holes, or a requested range beyond physical coverage, must
  # not silently truncate. ALL only removes the selected Role's analytical filters.
  expression += var("dates", f"FILTER(CALCULATETABLE(DISTINCT({date}), REMOVEFILTERS({table})), "
                    f"NOT ISBLANK({date}) && {date} >= {start} && {date} <= {end})")
  expression += (f"RETURN IF(COUNTROWS({v('dates')}) <> DATEDIFF({start}, {end}, DAY) + 1, "
    'ERROR("Time Context Calendar range is not fully covered."), '
    f"CALCULATE({ref}, REMOVEFILTERS({table}), {v('dates')}))")
  expression += ")" * (1 + (shift != "none") + (shift == "previous_year") + (range_strategy == "rolling"))
  return expression


def _derived_measure(metric, render_reference, roles, role_contracts, var_prefix):
  name = metric["name"]
  if metric.get("source_field") is not None or metric.get("base_aggregation") or metric["aggregation_overrides"]:
    raise TMDLCompatibilityError(f"Metric {name!r}: unexpected Derived Metric source or aggregation.")
  nodes = {}
  children = {}
  for node in metric["expression_nodes"]:
    key = node.get("key")
    if not key or key in nodes:
      raise TMDLCompatibilityError(f"Metric {name!r}: invalid expression identity.")
    nodes[key] = node
    children.setdefault(node.get("parent"), []).append(node)
  roots = children.get(None, [])
  if len(roots) != 1 or any(parent is not None and parent not in nodes for parent in children):
    raise TMDLCompatibilityError(f"Metric {name!r}: invalid expression tree.")
  visited = set()
  operators = {"add": "+", "subtract": "-", "multiply": "*", "divide": "/"}

  def walk(node):
    key = node["key"]
    if key in visited:
      raise TMDLCompatibilityError(f"Metric {name!r}: cyclic expression tree.")
    visited.add(key)
    index = len(visited)
    kind = node.get("type")
    operands = children.get(key, [])
    count = 2 if kind in operators else 1 if kind == "negate" else 0
    positions = [item.get("position") for item in operands]
    if len(operands) != count or any(type(pos) is not int for pos in positions) or sorted(positions) != list(range(1, count + 1)):
      raise TMDLCompatibilityError(f"Metric {name!r}: invalid expression operand order.")
    contexts = node.get("evaluation_contexts", [])
    time = node.get("time_context")
    if kind == "metric_reference":
      if node.get("literal") is not None:
        raise TMDLCompatibilityError(f"Metric {name!r}: invalid reference payload.")
      ref, numeric = render_reference(node.get("metric"))
      modifiers, rollups, used_roles = [], [], set()
      for context in contexts:
        role = context.get("relationship")
        state = context.get("state")
        if role not in roles or role in used_roles:
          raise TMDLCompatibilityError(f"Metric {name!r}: missing or duplicate context Relationship Role.")
        used_roles.add(role)
        if state not in {"current", "remove", "roll_up"} or (state != "roll_up" and
            (context.get("hierarchy") is not None or context.get("target_level") is not None)):
          raise TMDLCompatibilityError(f"Metric {name!r}: unsupported Evaluation Context {state!r}.")
        if state in {"remove", "roll_up"} and time is not None and role == time.get("relationship"):
          raise TMDLCompatibilityError(f"Metric {name!r}: conflicting Evaluation and Time Contexts on one Role.")
        if state == "remove":
          modifiers.append(f"REMOVEFILTERS({roles[role]})")
        elif state == "roll_up":
          rollups.append(context)
      if time is not None:
        ref = _time_measure(ref, time, roles, role_contracts, f"{var_prefix}time{index}")
      for context in reversed(rollups):
        ref = _rollup_measure(ref, context, roles, role_contracts)
      if modifiers:
        ref = f"CALCULATE({ref}, {', '.join(modifiers)})"
      return ref, numeric
    if contexts or time is not None or node.get("metric") is not None:
      raise TMDLCompatibilityError(f"Metric {name!r}: invalid expression payload.")
    if kind == "literal":
      return _numeric_literal(node.get("literal")), True
    if (kind not in operators and kind != "negate") or node.get("literal") is not None:
      raise TMDLCompatibilityError(f"Metric {name!r}: unsupported expression operation {kind!r}.")
    rendered = [walk(child) for child in sorted(operands, key=lambda item: item["position"])]
    if not all(numeric for _, numeric in rendered):
      raise TMDLCompatibilityError(f"Metric {name!r}: arithmetic requires numeric operands.")
    left = f"{var_prefix}left{index}"
    prefix = f"VAR {left} = ({rendered[0][0]})"
    if kind == "negate":
      return f"{prefix} RETURN IF(ISBLANK({left}), BLANK(), -{left})", True
    right = f"{var_prefix}right{index}"
    prefix += f" VAR {right} = ({rendered[1][0]})"
    # A fixed-decimal numerator divided by an integer can round the quotient
    # to four decimal places before a dependent Metric evaluates it. Promote
    # only the division numerator; retain the native types of other operations.
    operation = f"DIVIDE(CONVERT({left}, DOUBLE), {right})" if kind == "divide" else f"{left} {operators[kind]} {right}"
    return f"{prefix} RETURN IF(ISBLANK({left}) || ISBLANK({right}), BLANK(), {operation})", True

  expression = walk(roots[0])
  if len(visited) != len(nodes):
    raise TMDLCompatibilityError(f"Metric {name!r}: disconnected expression nodes.")
  return expression


def _metric_format_string(presentation, name):
  """Translate effective presentation without changing the numeric expression."""
  formats = {"": None, "integer": "0", "decimal": "0.00",
             "currency": "#,##0.00", "percentage": "0.00%"}
  fmt = presentation["format"]["value"]
  unit = presentation["unit"]["value"]
  if not isinstance(fmt, str) or fmt not in formats:
    raise TMDLCompatibilityError(f"Metric {name!r}: unsupported presentation format.")
  if not isinstance(unit, str):
    raise TMDLCompatibilityError(f"Metric {name!r}: unsupported presentation unit.")
  if not unit:
    return formats[fmt]
  # A unit is literal text, never an executable format fragment. Reject text
  # whose native literal representation is not supported by this exporter.
  if not unit.isprintable() or unit != unit.strip() or '"' in unit or "\\" in unit:
    raise TMDLCompatibilityError(
      f"Metric {name!r}: unsupported presentation unit; use printable text without "
      "outer whitespace, double quotes or backslashes."
    )
  number_format = formats[fmt] or "#,##0.###############"
  native_format = f'{number_format}" {unit}"'
  # TMDL text property quoting is separate from native format-string quoting.
  return '"' + native_format.replace('"', '""') + '"'


def _render_measures(metrics, fields, table, names, role_names, roles, role_contracts):
  by_key, expressions, visiting = {}, {}, set()
  # DAX variable names must not conflict with existing table names.
  var_prefix = "__"
  native_names = names | role_names | {metric["name"].casefold() for metric in metrics}
  native_names |= {field["name"].casefold() for _, dataset in role_contracts.values() for field in dataset["fields"]}
  while any(re.fullmatch(rf"{var_prefix}(?:(?:left|right)\d+|time\d+[a-z]+|override[a-z]+)", name)
            for name in native_names):
    var_prefix += "_"
  for metric in metrics:
    name = metric["name"]
    _name(name)
    if name.casefold() in names or name.casefold() in role_names:
      raise TMDLCompatibilityError(f"Conflicting Tabular measure name: {name}.")
    names.add(name.casefold())
    key = metric.get("key")
    if key is not None:
      if key in by_key:
        raise TMDLCompatibilityError(f"Metric {name!r}: duplicate Metric identity.")
      by_key[key] = metric

  def compile_metric(metric):
    name = metric["name"]
    if name in expressions:
      return expressions[name]
    if name in visiting:
      raise TMDLCompatibilityError(f"Metric {name!r}: cyclic Metric reference.")
    visiting.add(name)
    if metric["type"] == "base":
      result = _base_measure(metric, fields, table, roles, role_contracts, var_prefix)
    elif metric["type"] == "derived":
      result = _derived_measure(metric, reference, roles, role_contracts, var_prefix)
    else:
      raise TMDLCompatibilityError(f"Metric {name!r}: unsupported Metric type.")
    visiting.remove(name)
    expressions[name] = result
    return result

  def reference(key):
    if key not in by_key:
      raise TMDLCompatibilityError("Referenced Metric is missing from the consumer contract.")
    metric = by_key[key]
    _, numeric = compile_metric(metric)
    return f"[{metric['name']}]", numeric

  measures = []
  for metric in metrics:
    name = metric["name"]
    expression, _ = compile_metric(metric)
    format_string = _metric_format_string(metric["presentation"], name)
    measures.append(f"\t\tmeasure {_name(name)} = {expression}")
    if format_string:
      measures.append(f"\t\t\tformatString: {format_string}")
    measures.append("")
  return measures

def render_semantic_tmdl(contract, *, server=None, database=None, binding=None, binding_values=None):
  """Render a supported star schema for a new report, not a synchronization script."""
  if binding is None:
    # Keep the existing explicit SQL Server API and exact rendering stable.
    binding = SqlServerTMDLBinding()
    values = {"server": server, "database": database}
  else:
    if server is not None or database is not None:
      raise TMDLCompatibilityError("Use either explicit SQL Server or target binding parameters.")
    values = binding.normalize_values(binding_values or {})
    binding.validate(values)
  datasets = _project_tmdl_datasets(contract)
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
  role_contracts = {}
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
    role_contracts[key] = (dimension, dataset)
    used_dimensions.add(dimension["key"])
    used_datasets.add(dataset["key"])
    hierarchies = _render_hierarchies(dimension, dataset, name)
    role_tables.extend(["", *_render_table(dataset, name, binding=binding, values=values,
                                          hierarchies=hierarchies)])
    relationships.extend(["", f"\trelationship {key}",
      "\t\tisActive: true", "\t\tfromCardinality: many", "\t\ttoCardinality: one",
      "\t\tcrossFilteringBehavior: oneDirection",
      f"\t\tfromColumn: {table}.{_name(source['name'])}",
      f"\t\ttoColumn: {role_table}.{_name(target['name'])}"])
  if used_dimensions != set(dimensions) or used_datasets != set(datasets):
    raise TMDLCompatibilityError("Unbound Dimension or Dataset in consumer contract.")
  if not fields or not contract["metrics"]:
    raise TMDLCompatibilityError("At least one field and Metric are required.")
  measures = _render_measures(contract["metrics"], fields, table, names, role_names,
    {role["key"]: _name(role["name"]) for role in contract["relationships"]}, role_contracts)
  lines = ["createOrReplace", "", *_render_table(fact, fact["name"], binding=binding,
    values=values, measures=measures), *role_tables, *relationships]
  return "\n".join(lines) + "\n"
