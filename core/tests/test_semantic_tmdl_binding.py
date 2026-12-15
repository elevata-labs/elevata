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

import unittest

from metadata.services.semantic_tmdl_binding import sql_server_binding_defaults


class SqlServerBindingDefaultsTests(unittest.TestCase):
  def test_native_odbc_endpoint(self):
    self.assertEqual(sql_server_binding_defaults(
      "Driver={ODBC Driver 18 for SQL Server};SERVER=localhost,1433;Database=msdwh;UID=user;PWD=secret;"
    ), {"server": "localhost,1433", "database": "msdwh"})

  def test_braced_values_and_aliases(self):
    self.assertEqual(sql_server_binding_defaults(
      r"Address={server\instance};Initial Catalog={My Warehouse};PWD={x;Server=wrong;Database=wrong}}end};"
    ), {"server": r"server\instance", "database": "My Warehouse"})

  def test_falls_back_to_manual_entry(self):
    for value in (
      None, "", "DSN=warehouse;PWD=secret;", "Server=localhost;",
      "Server=localhost;Address=other;Database=db;",
      "Server=localhost;Database=db;Database=other;",
      "Server=localhost;Database=db;PWD={unclosed;Server=wrong;",
      "mssql+pyodbc://user:secret@localhost/db",
      "Server=https://user:secret@host;Database=db;",
      "Server=localhost;Database={db;PWD=secret};",
    ):
      with self.subTest(value=value):
        self.assertEqual(sql_server_binding_defaults(value), {})


class DatabricksBindingTests(unittest.TestCase):
  def test_whitelisted_defaults(self):
    import json
    from metadata.services.semantic_tmdl_binding import DatabricksTMDLBinding
    binding = DatabricksTMDLBinding()
    expected = {"server": "workspace.cloud.databricks.com", "http_path": "/sql/1.0/warehouses/abc", "catalog": "analytics"}
    for payload in [
      {"server_hostname": expected["server"], "http_path": expected["http_path"], "catalog": "analytics", "access_token": "TOP-SECRET"},
      {"host": expected["server"], "database": "analytics", "extra": {"http_path": expected["http_path"]}, "password": "TOP-SECRET"},
      {"hostname": expected["server"], "database": "analytics", "extra": json.dumps({"http_path": expected["http_path"]}), "token": "TOP-SECRET"},
    ]:
      self.assertEqual(binding.defaults(json.dumps(payload)), expected)
      slashless = json.dumps(payload).replace(expected["http_path"], expected["http_path"][1:])
      self.assertEqual(binding.defaults(slashless), expected)
    self.assertEqual(binding.defaults("not-json"), {})
    for invalid in ("sql/x?token=secret", "//sql/1.0/warehouses/abc", "sql/" + "x" * 508):
      with self.subTest(invalid=invalid):
        self.assertEqual(binding.defaults(json.dumps({"http_path": invalid})), {})
    self.assertEqual(binding.defaults(json.dumps({"host": "https://user:secret@host", "http_path": "/sql/x?token=secret", "catalog": "x;token=secret"})), {})

  def test_missing_and_invalid_parameters_fail(self):
    from metadata.services.semantic_tmdl_binding import DatabricksTMDLBinding, TMDLCompatibilityError, merge_binding_values
    binding = DatabricksTMDLBinding()
    defaults = {"server": "workspace.cloud.databricks.com", "http_path": "/sql/1.0/warehouses/abc", "catalog": "analytics"}
    self.assertEqual(merge_binding_values(binding, defaults, {"catalog": "other"})["catalog"], "other")
    self.assertEqual(merge_binding_values(binding, defaults, {"http_path": "sql/1.0/warehouses/abc"}), defaults)
    for key, value in [("server", "https://user:pass@host"), ("http_path", "/sql/x?token=secret"),
                       ("http_path", "sql/x?token=secret"), ("http_path", "//sql/1.0/warehouses/abc"),
                       ("http_path", "https://host/sql/x"), ("http_path", "sql/" + "x" * 508),
                       ("catalog", "x;password=secret")]:
      with self.subTest(key=key), self.assertRaises(TMDLCompatibilityError):
        merge_binding_values(binding, defaults, {key: value})
    with self.assertRaises(TMDLCompatibilityError):
      merge_binding_values(binding, {}, {})
