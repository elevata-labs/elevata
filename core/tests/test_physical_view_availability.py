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

from types import SimpleNamespace

import pytest

from metadata.rendering.dialects.mssql import MssqlDialect


@pytest.mark.parametrize("rows, expected", [
  ([("VIEW",)], True), ([], False), (None, None),
  ([("BASE TABLE",)], None), ([("VIEW",), ("VIEW",)], None),
])
def test_mssql_catalog_view_probe(rows, expected):
  queries = []
  def fetch(sql):
    queries.append(sql)
    return rows
  result = MssqlDialect().probe_view_exists(
    schema_name="serving", view_name="Fiscal Calendar",
    exec_engine=SimpleNamespace(fetch_all=fetch),
  )
  assert result is expected
  assert len(queries) == 1
  assert "INFORMATION_SCHEMA.TABLES" in queries[0]
  assert "Fiscal Calendar" in queries[0]


def test_mssql_catalog_failure_is_not_absence():
  def fetch(sql):
    raise RuntimeError("catalog unavailable")
  assert MssqlDialect().probe_view_exists(
    schema_name="serving", view_name="Fiscal Calendar",
    exec_engine=SimpleNamespace(fetch_all=fetch),
  ) is None
