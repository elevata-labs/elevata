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

import pytest

from metadata.models import TargetColumn, TargetDataset, TargetSchema
from metadata.services.query_contract_column_sync import (
  ContractCol,
  QueryContractColumnSyncService,
)


def _dataset(name):
  return TargetDataset.objects.create(
    target_schema=TargetSchema.objects.get(short_name="bizcore"),
    target_dataset_name=name,
  )


def _column(ds, name, ordinal, *, role="", origin="query_derived", managed=False):
  return TargetColumn.objects.create(
    target_dataset=ds,
    target_column_name=name,
    ordinal_position=ordinal,
    datatype="STRING",
    system_role=role,
    lineage_origin=origin,
    is_system_managed=managed,
  )


def _sync(monkeypatch, td, names):
  svc = QueryContractColumnSyncService()
  contract = [ContractCol(name=name, canonical_type="STRING", nullable=True) for name in names]
  monkeypatch.setattr(svc, "_infer_contract_cols", lambda _td: contract)
  monkeypatch.setattr(svc, "_infer_query_output_types", lambda _td: {})
  monkeypatch.setattr(svc, "_query_defined_output_names", lambda _td: set())
  svc.sync_for_dataset(td)


@pytest.mark.django_db
def test_query_sync_preserves_declared_bk_and_adopted_sk(monkeypatch):
  ds = _dataset("bc_sync_keys")
  bk = _column(ds, "customer_no", 1, role="business_key")
  sk = _column(ds, "customer_key", 2, role="surrogate_key")
  _sync(monkeypatch, ds, ["customer_key", "customer_no"])

  bk.refresh_from_db()
  sk.refresh_from_db()
  assert bk.system_role == "business_key"
  assert sk.system_role == "surrogate_key"
  assert sk.surrogate_expression is None
  assert bk.pk != sk.pk


@pytest.mark.django_db
def test_query_sync_removes_orphaned_declared_key_columns(monkeypatch):
  ds = _dataset("bc_sync_removed")
  bk = _column(ds, "old_business_key", 1, role="business_key")
  sk = _column(ds, "old_adopted_key", 2, role="surrogate_key")
  _sync(monkeypatch, ds, ["revenue"])

  assert not TargetColumn.objects.filter(pk__in=[bk.pk, sk.pk]).exists()
  assert ds.target_columns.filter(target_column_name="revenue").exists()


@pytest.mark.django_db
def test_query_sync_preserves_bk_role_on_identity_preserving_rename(monkeypatch):
  ds = _dataset("bc_sync_rename")
  bk = _column(ds, "old_customer_no", 1, role="business_key")
  bk.former_names = ["customer_no"]
  bk.save(update_fields=["former_names"])
  _sync(monkeypatch, ds, ["customer_no"])

  bk.refresh_from_db()
  assert bk.target_column_name == "customer_no"
  assert bk.system_role == "business_key"


@pytest.mark.django_db
def test_query_sync_leaves_technical_columns_untouched(monkeypatch):
  ds = _dataset("bc_sync_technical")
  technical = _column(ds, "generated_key", 1, role="surrogate_key", origin="direct", managed=True)
  _column(ds, "customer_no", 2, role="business_key")
  _sync(monkeypatch, ds, ["customer_no"])

  technical.refresh_from_db()
  assert technical.ordinal_position == 1
  assert technical.target_column_name == "generated_key"
  assert technical.system_role == "surrogate_key"
  assert ds.target_columns.get(target_column_name="customer_no").ordinal_position == 2


def test_query_sync_excludes_generated_and_system_managed_columns():
  svc = QueryContractColumnSyncService()
  def col(**attrs):
    defaults = dict(lineage_origin="query_derived", system_role="", is_system_managed=False, surrogate_expression=None)
    defaults.update(attrs)
    return type("Col", (), defaults)()

  bk = col(system_role="business_key")
  adopted = col(system_role="surrogate_key")
  generated = col(system_role="surrogate_key", surrogate_expression="hash(...)" )
  protected = col(system_role="surrogate_key", is_system_managed=True)
  technical = col(system_role="row_hash")
  assert svc._managed_query_columns([bk, adopted, generated, protected, technical]) == [bk, adopted]
