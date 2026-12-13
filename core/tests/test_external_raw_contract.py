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

from io import StringIO
from types import SimpleNamespace

import pytest
from django.core.management.base import CommandError

from metadata.architecture.applied_state import (
  applied_dataset_keys, external_contract_needs_verification,
  merge_applied_architecture_state,
)
from metadata.architecture.physical_state import (
  PhysicalArchitectureDiscoveryError, verify_external_raw_landing,
)
from metadata.architecture.state import ArchitectureState, DatasetState
from metadata.management.commands import elevata_load as load
from metadata.rendering.dialects.bigquery import BigQueryDialect
from metadata.rendering.dialects.databricks import DatabricksDialect
from metadata.rendering.dialects.duckdb import DuckDBDialect
from metadata.rendering.dialects.fabric_warehouse import FabricWarehouseDialect
from metadata.rendering.dialects.mssql import MssqlDialect
from metadata.rendering.dialects.postgres import PostgresDialect
from metadata.rendering.dialects.snowflake import SnowflakeDialect


def _td():
  columns = [
    SimpleNamespace(target_column_name="customer_id", datatype="INTEGER", nullable=False,
                    active=True, ordinal_position=1, max_length=None, decimal_precision=None, decimal_scale=None),
    SimpleNamespace(target_column_name="name", datatype="STRING", nullable=True,
                    active=True, ordinal_position=2, max_length=50, decimal_precision=None, decimal_scale=None),
    SimpleNamespace(target_column_name="amount", datatype="DECIMAL", nullable=True,
                    active=True, ordinal_position=3, max_length=None, decimal_precision=12, decimal_scale=2),
    SimpleNamespace(target_column_name="retired", datatype="STRING", nullable=True,
                    active=False, ordinal_position=4, max_length=None, decimal_precision=None, decimal_scale=None),
  ]
  return SimpleNamespace(
    target_schema=SimpleNamespace(short_name="raw", schema_name="raw"),
    target_dataset_name="customer", effective_materialization_type="table", target_columns=columns,
  )


class _Catalog:
  def __init__(self, rows):
    self.rows = rows
    self.queries = []

  def fetch_all(self, sql):
    self.queries.append(sql)
    return self.rows


@pytest.mark.parametrize("dialect_cls,rows", [
  (MssqlDialect, [
    ("customer_id", "int", None, 10, 0, "NO", "BASE TABLE"),
    ("name", "nvarchar", 50, None, None, "YES", "BASE TABLE"),
    ("amount", "decimal", None, 12, 2, "YES", "BASE TABLE"),
  ]),
  (FabricWarehouseDialect, [
    ("customer_id", "int", None, 10, 0, "NO", "BASE TABLE"),
    ("name", "varchar", 50, None, None, "YES", "BASE TABLE"),
    ("amount", "decimal", None, 12, 2, "YES", "BASE TABLE"),
  ]),
  (PostgresDialect, [
    ("raw", "customer", "BASE TABLE", "customer_id", "integer", None, 32, 0, "NO", 1),
    ("raw", "customer", "BASE TABLE", "name", "character varying", 50, None, None, "YES", 2),
    ("raw", "customer", "BASE TABLE", "amount", "numeric", None, 12, 2, "YES", 3),
  ]),
  (DuckDBDialect, [
    ("BASE TABLE", "customer_id", "INTEGER", None, 32, 0, "NO"),
    ("BASE TABLE", "name", "VARCHAR", None, None, None, "YES"),
    ("BASE TABLE", "amount", "DECIMAL(12,2)", None, 12, 2, "YES"),
  ]),
  (DatabricksDialect, [
    ("MANAGED", "customer_id", "INT", None, 32, 0, "NO"),
    ("MANAGED", "name", "STRING", None, None, None, "YES"),
    ("MANAGED", "amount", "DECIMAL(12,2)", None, 12, 2, "YES"),
  ]),
  (SnowflakeDialect, [
    ("BASE TABLE", "CUSTOMER_ID", "NUMBER", None, 38, 0, "NO"),
    ("BASE TABLE", "NAME", "TEXT", 50, None, None, "YES"),
    ("BASE TABLE", "AMOUNT", "NUMBER", None, 12, 2, "YES"),
  ]),
])
def test_catalog_landing_evidence_for_sql_dialects(dialect_cls, rows):
  catalog = _Catalog(rows)
  verify_external_raw_landing(target_dataset=_td(), dialect=dialect_cls(), exec_engine=catalog)
  assert len(catalog.queries) == 1
  assert "INFORMATION_SCHEMA" in catalog.queries[0].upper()


def test_bigquery_landing_uses_table_kind_and_field_modes():
  class Client:
    project = "project"

    def get_table(self, ref):
      assert ref == "project.raw.customer"
      return SimpleNamespace(table_type="TABLE", schema=[
        SimpleNamespace(name="customer_id", field_type="INTEGER", mode="REQUIRED"),
        SimpleNamespace(name="name", field_type="STRING", mode="NULLABLE"),
        SimpleNamespace(name="amount", field_type="NUMERIC", mode="NULLABLE", precision=12, scale=2),
      ])

  verify_external_raw_landing(target_dataset=_td(), dialect=BigQueryDialect(),
                              exec_engine=SimpleNamespace(client=Client()))


@pytest.mark.parametrize("alter,expected", [
  ("missing", "physical table unavailable"),
  ("view", "table kind"),
  ("unknown_kind", "table kind"),
  ("missing_column", "missing physical column"),
  ("narrower_integer", "physical datatype"),
  ("narrower_string", "physical datatype"),
  ("unknown_type", "physical datatype"),
  ("wrong_scale", "physical datatype"),
  ("wrong_nullability", "physical nullable"),
  ("unknown_nullability", "physical nullability unverified"),
  ("wrong_name", "physical column name"),
])
def test_unverified_or_incompatible_external_landing_is_rejected(monkeypatch, alter, expected):
  dialect = MssqlDialect()
  cols = {
    "customer_id": {"name": "customer_id", "type": "int", "nullable": False},
    "name": {"name": "name", "type": "nvarchar(50)", "nullable": True},
    "amount": {"name": "amount", "type": "decimal(12,2)", "nullable": True},
  }
  info = {"table_exists": True, "physical_object_type": "table", "actual_cols_by_norm_name": cols}
  if alter == "missing":
    info["table_exists"] = False
  elif alter == "view":
    info["physical_object_type"] = "view"
  elif alter == "unknown_kind":
    info["physical_object_type"] = None
  elif alter == "missing_column":
    del cols["amount"]
  elif alter == "narrower_integer":
    cols["customer_id"]["type"] = "smallint"
  elif alter == "narrower_string":
    cols["name"]["type"] = "nvarchar(5)"
  elif alter == "unknown_type":
    cols["name"]["type"] = None
  elif alter == "wrong_scale":
    cols["amount"]["type"] = "decimal(12,1)"
  elif alter == "wrong_nullability":
    cols["customer_id"]["nullable"] = True
  elif alter == "unknown_nullability":
    cols["customer_id"]["nullable"] = None
  elif alter == "wrong_name":
    cols["customer_id"]["name"] = "CUSTOMER_ID"
  monkeypatch.setattr(dialect, "introspect_external_landing", lambda **kwargs: info)
  with pytest.raises(PhysicalArchitectureDiscoveryError, match=expected):
    verify_external_raw_landing(target_dataset=_td(), dialect=dialect, exec_engine=object())


def test_unintegrated_physical_columns_are_not_a_landing_contract_violation():
  catalog = _Catalog([
    ("customer_id", "int", None, 10, 0, "NO", "BASE TABLE"),
    ("name", "nvarchar", 50, None, None, "YES", "BASE TABLE"),
    ("amount", "decimal", None, 12, 2, "YES", "BASE TABLE"),
    ("legacy", "int", None, 10, 0, "YES", "BASE TABLE"),
  ])
  verify_external_raw_landing(target_dataset=_td(), dialect=MssqlDialect(), exec_engine=catalog)


def _state(strategy="full"):
  return ArchitectureState(datasets=(DatasetState(
    dataset_key="raw.customer", schema_short_name="raw", dataset_name="customer",
    materialization_type="table", incremental_strategy=strategy,
    historize=False, is_hist=False, active=True,
  ),))


def _handoff():
  return {"dataset": "raw.customer", "status": "skipped", "kind": "ingestion", "status_reason": "external_ingest"}


@pytest.mark.parametrize("recorded,expected_calls", [(None, 1), (_state("merge"), 1), (_state(), 0)])
def test_external_handoff_verifies_only_new_or_changed_contracts(monkeypatch, recorded, expected_calls):
  calls, output = [], StringIO()
  monkeypatch.setattr(load, "verify_external_raw_landing", lambda **kw: calls.append(kw))
  result = load._apply_external_landing_evidence(
    result=_handoff(), target_dataset=_td(), dialect=object(), engine=object(),
    current_state=_state(), recorded_state=recorded, stdout=output,
  )
  assert len(calls) == expected_calls
  assert result["status"] == "skipped"
  assert result["status_reason"] == "external_ingest"
  assert (result.get("external_contract_verified") is True) == bool(expected_calls)
  assert applied_dataset_keys([result]) == ({"raw.customer"} if expected_calls else set())
  if expected_calls:
    assert "data population not verified" in output.getvalue()
    saved = merge_applied_architecture_state(previous_state=recorded, current_state=_state(),
                                            dataset_keys=applied_dataset_keys([result]))
    assert saved == _state()
  else:
    assert output.getvalue() == ""


def test_invalid_external_landing_blocks_execution_before_state_advancement(monkeypatch):
  def fail(**kw):
    raise PhysicalArchitectureDiscoveryError("physical table unavailable")
  monkeypatch.setattr(load, "verify_external_raw_landing", fail)
  with pytest.raises(CommandError, match="External RAW contract not applied: physical table unavailable"):
    load._apply_external_landing_evidence(
      result=_handoff(), target_dataset=_td(), dialect=object(), engine=object(),
      current_state=_state(), recorded_state=None, stdout=StringIO(),
    )


def test_skip_and_untrusted_outcomes_cannot_establish_external_contract():
  assert applied_dataset_keys([
    _handoff(),
    {**_handoff(), "external_contract_verified": "true"},
    {**_handoff(), "external_contract_verified": True, "dataset": "stage.customer"},
    {**_handoff(), "external_contract_verified": True, "status": "error"},
    {**_handoff(), "external_contract_verified": True, "status_reason": "other"},
  ]) == set()
  assert external_contract_needs_verification(dataset_key="raw.customer", recorded_state=None,
                                               current_state=_state())
