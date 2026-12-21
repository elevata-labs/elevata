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
from unittest.mock import Mock

import pytest
from sqlalchemy.engine import make_url

from metadata.ingestion import connectors


@pytest.mark.parametrize(("secret_value", "expected_url"), [
  (
    "postgresql://user:p%40ss@localhost:5432/warehouse?sslmode=require",
    "postgresql+psycopg2://user:p%40ss@localhost:5432/warehouse?sslmode=require",
  ),
  (
    json.dumps({"url": "postgresql://user:pw@localhost/warehouse"}),
    "postgresql+psycopg2://user:pw@localhost/warehouse",
  ),
  (
    json.dumps({"dialect": "postgresql", "username": "user", "password": "p@ss",
                "host": "localhost", "port": 5432, "database": "warehouse",
                "extra": {"sslmode": "require"}}),
    "postgresql+psycopg2://user:p%40ss@localhost:5432/warehouse?sslmode=require",
  ),
  ("postgresql+psycopg2://user:pw@localhost/db", "postgresql+psycopg2://user:pw@localhost/db"),
  ("postgresql+psycopg://user:pw@localhost/db", "postgresql+psycopg://user:pw@localhost/db"),
  ("postgresql+asyncpg://user:pw@localhost/db", "postgresql+asyncpg://user:pw@localhost/db"),
  ("mssql+pyodbc:///?odbc_connect=test", "mssql+pyodbc:///?odbc_connect=test"),
  ("duckdb:///dwh.duckdb", "duckdb:///dwh.duckdb"),
  ("bigquery://project/dataset", "bigquery://project/dataset"),
  ("sqlite:///metadata.sqlite3", "sqlite:///metadata.sqlite3"),
])
def test_engine_selects_explicit_postgres_driver(monkeypatch, secret_value, expected_url):
  secret = connectors.DbSecret.from_value(secret_value)
  original_url = connectors._coerce_secret_to_url(secret)
  resolve = Mock(return_value=secret)
  create = Mock()
  monkeypatch.setattr(connectors, "_resolve_db_secret", resolve)
  monkeypatch.setattr(connectors, "create_engine", create)

  assert connectors.engine_from_secret_ref("test-ref") is create.return_value

  resolve.assert_called_once_with("test-ref")
  create.assert_called_once_with(expected_url, future=True, pool_pre_ping=True)
  assert connectors._coerce_secret_to_url(secret) == original_url
  actual = make_url(create.call_args.args[0])
  expected = make_url(expected_url)
  assert actual == expected


def test_default_postgres_url_resolves_to_psycopg2_dialect(monkeypatch):
  secret = connectors.DbSecret.from_value("postgresql://user:pw@localhost/db")
  monkeypatch.setattr(connectors, "_resolve_db_secret", Mock(return_value=secret))
  create = Mock()
  monkeypatch.setattr(connectors, "create_engine", create)
  connectors.engine_from_secret_ref("test-ref")
  url = make_url(create.call_args.args[0])
  assert url.get_dialect().driver == "psycopg2"
