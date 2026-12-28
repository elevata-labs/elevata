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
import re
from dataclasses import dataclass


# Consume entire ODBC attributes, including semicolons and escaped braces in
# braced values. Do not search the raw connection string for Server/Database.
_ODBC_ATTRIBUTE = re.compile(
  r"\s*([^=;{}]+?)\s*=\s*(?:\{((?:[^}]|}})*)\}|([^;{}]*))\s*(?:;|$)"
)
_SERVER_KEYS = {"server", "address", "addr", "network address"}
_DATABASE_KEYS = {"database", "initial catalog"}


def sql_server_binding_defaults(connection_string):
  """Return only unambiguous endpoint fields from a native ODBC string.

  DSN-only, unsupported or malformed connection strings require manual input.
  No connection is opened and no credentials are returned.
  """
  if not isinstance(connection_string, str):
    return {}
  text = connection_string.strip()
  if not text or "://" in text.split("=", 1)[0]:
    return {}
  values = {}
  pos = 0
  while pos < len(text):
    if text[pos] == ";" or text[pos:].isspace():
      pos += 1
      continue
    match = _ODBC_ATTRIBUTE.match(text, pos)
    if match is None or match.end() <= pos:
      return {}
    key, braced, plain = match.groups()
    key = key.strip().casefold()
    if key in _SERVER_KEYS or key in _DATABASE_KEYS:
      field = "server" if key in _SERVER_KEYS else "database"
      if field in values:
        return {}
      values[field] = braced.replace("}}", "}") if braced is not None else plain.strip()
    pos = match.end()
  server = values.get("server", "")
  database = values.get("database", "")
  # Leave unusual endpoint syntax for explicit user entry rather than guessing.
  if (not server or len(server) > 255
      or not re.fullmatch(r"[A-Za-z0-9_.\\,:()\[\] -]+", server)
      or not database or len(database) > 128
      or any(ord(char) < 32 or char in ";=" for char in database)):
    return {}
  return {"server": server, "database": database}


class TMDLCompatibilityError(ValueError):
  """The contract or connection binding cannot be represented safely."""


def m_string(value):
  if not isinstance(value, str) or not value.strip() or any(ord(c) < 32 for c in value):
    raise TMDLCompatibilityError("Invalid consumer binding or field name.")
  return '"' + value.replace('#', '#(#)').replace('"', '""') + '"'


@dataclass(frozen=True)
class BindingField:
  name: str
  label: str
  max_length: int


class SqlServerTMDLBinding:
  """SQL Server native Import source; no authentication material is rendered."""
  preview = False
  fields = (BindingField("server", "SQL Server", 255), BindingField("database", "Database", 128))

  @staticmethod
  def defaults(connection_string):
    return sql_server_binding_defaults(connection_string)

  @staticmethod
  def normalize_values(values):
    return dict(values)

  def validate(self, values):
    for field in self.fields:
      value = values.get(field.name)
      if not isinstance(value, str) or not value.strip() or len(value) > field.max_length:
        raise TMDLCompatibilityError(f"Specify a valid {field.label} for Power BI.")
      m_string(value)
    # Reject connection strings, URLs with credentials and appended attributes.
    if not re.fullmatch(r"[A-Za-z0-9_.\\,:()\[\] -]+", values["server"]) or any(c in values["database"] for c in ";="):
      raise TMDLCompatibilityError("Specify endpoint names, not connection strings or credentials.")

  def source_steps(self, dataset, values):
    return [f"Source = Sql.Database({m_string(values['server'])}, {m_string(values['database'])}),",
            f"Fact = Source{{[Schema={m_string(dataset['schema'])}, Item={m_string(dataset['name'])}]}}[Data],"]


class FabricWarehouseTMDLBinding(SqlServerTMDLBinding):
  """Fabric Warehouse SQL endpoint using native Import (Preview)."""
  preview = True
  preview_notice = "The Fabric Warehouse binding is covered by automated tests; native Power BI import and refresh have not been verified."
  fields = (BindingField("server", "SQL endpoint", 255), BindingField("database", "Warehouse", 128))


class DuckDBODBCTMDLBinding:
  """Explicit client-side DuckDB ODBC DSN, never infer or expose a path."""
  preview = True
  preview_notice = ("DuckDB ODBC/DSN binding: native Power BI import and refresh are not yet verified. "
                    "Configure a 64-bit DuckDB ODBC DSN pointing to the same warehouse as the selected target. "
                    "The generated connections are read-only; close read/write connections to the warehouse before refreshing. "
                    "elevata cannot verify the DSN configuration on the Power BI client.")
  fields = (BindingField("dsn", "DuckDB ODBC DSN", 128),)

  @staticmethod
  def defaults(connection_string):
    return {}  # The runtime file path is not a Power BI client DSN.

  @staticmethod
  def normalize_values(values):
    return dict(values)

  def validate(self, values):
    value = values.get("dsn")
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_. -]{1,128}", value) or value != value.strip():
      raise TMDLCompatibilityError("Specify a DuckDB ODBC DSN name, not a file path or connection string.")

  def source_steps(self, dataset, values):
    def ident(value):
      if not isinstance(value, str) or not value.strip() or any(ord(c) < 32 for c in value):
        raise TMDLCompatibilityError("Invalid DuckDB source identifier.")
      return '"' + value.replace('"', '""') + '"'
    names = [field.get("_tmdl_source_column", field["name"]) for field in dataset["fields"]]
    if len(set(name.casefold() for name in names)) != len(names):
      raise TMDLCompatibilityError("Duplicate DuckDB import source fields.")
    query = "SELECT " + ", ".join(ident(name) for name in names)
    query += " FROM " + ident(dataset["schema"]) + "." + ident(dataset["name"])
    return [f"Fact = Odbc.Query({m_string('dsn=' + values['dsn'] + ';access_mode=read_only')}, {m_string(query)}),"]


class DatabricksTMDLBinding:
  """Native Databricks connector with an explicit Unity Catalog binding."""
  preview = False
  fields = (BindingField("server", "Server hostname", 255), BindingField("http_path", "HTTP path", 512),
            BindingField("catalog", "Catalog", 128))

  @staticmethod
  def defaults(connection_string):
    try:
      payload = json.loads(connection_string)
      if not isinstance(payload, dict):
        return {}
      extra = payload.get("extra") or {}
      if isinstance(extra, str):
        extra = json.loads(extra)
      if not isinstance(extra, dict):
        extra = {}
      candidates = {
        "server": payload.get("server_hostname") or payload.get("hostname") or payload.get("host"),
        "http_path": payload.get("http_path") or extra.get("http_path"),
        "catalog": payload.get("catalog") or payload.get("database"),
      }
      # Only endpoint-shaped, non-credential fields leave the secret resolver.
      candidates = DatabricksTMDLBinding.normalize_values(candidates)
      return {k: v for k, v in candidates.items() if DatabricksTMDLBinding.valid_field(k, v)}
    except (TypeError, ValueError):
      return {}

  @staticmethod
  def normalize_values(values):
    result = dict(values)
    path = result.get("http_path")
    if isinstance(path, str) and path.startswith("sql/"):
      result["http_path"] = "/" + path
    return result

  @staticmethod
  def valid_field(name, value):
    patterns = {"server": r"[A-Za-z0-9.-]{1,255}",
                "http_path": r"/sql/[A-Za-z0-9._/-]{1,507}",
                "catalog": r"[\w .-]{1,128}"}
    return isinstance(value, str) and bool(re.fullmatch(patterns[name], value)) and bool(value.strip())

  def validate(self, values):
    for field in self.fields:
      if not self.valid_field(field.name, values.get(field.name)):
        raise TMDLCompatibilityError(f"Specify a valid Databricks {field.label} (without credentials).")

  def source_steps(self, dataset, values):
    from metadata.rendering.dialects.databricks import DatabricksDialect
    schema = DatabricksDialect._normalize_uc_object_name(dataset["schema"])
    name = DatabricksDialect._normalize_uc_object_name(dataset["name"])
    return [f"Source = Databricks.Catalogs({m_string(values['server'])}, {m_string(values['http_path'])}, "
            "[Catalog=null, Database=null, EnableAutomaticProxyDiscovery=null]),",
            f"Catalog = Source{{[Name={m_string(values['catalog'])}, Kind=\"Database\"]}}[Data],",
            f"Schema = Catalog{{[Name={m_string(schema)}, Kind=\"Schema\"]}}[Data],",
            f"Fact = Schema{{[Name={m_string(name)}, Kind=\"View\"]}}[Data],"]


def target_tmdl_binding(system):
  """Resolve capabilities from the selected target's dialect, never the active SQL override."""
  from metadata.rendering.dialects.dialect_factory import get_active_dialect
  try:
    binding = get_active_dialect(system.type).tmdl_binding()
  except ValueError:
    binding = None
  if binding is None:
    raise TMDLCompatibilityError("Power BI export is not currently supported for this target platform.")
  return binding


def target_binding_defaults(system, binding):
  """Read the runtime secret but return only whitelisted endpoint fields."""
  from metadata.config.targets import get_target_system
  try:
    resolved = get_target_system(system.short_name)
    if not resolved.active or resolved.type != system.type:
      return {}
    return binding.defaults(resolved.security.get("connection_string"))
  except Exception:
    # Provider errors may contain secrets; never expose raw diagnostics in the export UI.
    return {}


def merge_binding_values(binding, defaults, overrides):
  values = {field.name: overrides.get(field.name) or defaults.get(field.name)
            for field in binding.fields}
  values = binding.normalize_values(values)
  binding.validate(values)
  return values
