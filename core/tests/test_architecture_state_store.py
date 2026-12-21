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

from __future__ import annotations

import json

from metadata.architecture.paths import (
  ArchitectureArtifactContext,
  resolve_architecture_approval_dir,
  resolve_architecture_execution_dir,
  resolve_architecture_run_plan_dir,
)
from metadata.architecture.state import ArchitectureState, ColumnState, DatasetState
from metadata.architecture.store import ArchitectureStateStore


def _column(
  name: str,
  *,
  datatype: str = "string",
  nullable: bool = True,
  active: bool = True,
  lineage_key: str | None = None,
) -> ColumnState:
  """
  Build a column state for store tests.
  """
  return ColumnState(
    column_name=name,
    datatype=datatype,
    nullable=nullable,
    active=active,
    lineage_key=lineage_key or f"lk_{name}",
    former_names=(),
    is_system_managed=False,
    system_role=None,
  )


def _dataset(
  name: str,
  *,
  columns: tuple[ColumnState, ...],
  schema_short_name: str = "rawcore",
  historize: bool = False,
  is_hist: bool = False,
) -> DatasetState:
  """
  Build a dataset state for store tests.
  """
  return DatasetState(
    dataset_key=f"{schema_short_name}.{name}",
    schema_short_name=schema_short_name,
    dataset_name=name,
    materialization_type="table",
    incremental_strategy="full",
    historize=historize,
    is_hist=is_hist,
    active=True,
    former_names=(),
    column_states=columns,
  )


def _state(*datasets: DatasetState) -> ArchitectureState:
  """
  Build an architecture state for store tests.
  """
  return ArchitectureState(datasets=tuple(datasets))


def test_architecture_state_store_serializes_state():
  state = _state(_dataset(
    "customer",
    columns=(
      _column("customer_id", datatype="integer", nullable=False),
      _column("customer_name"),
    ),
  ))

  data = ArchitectureStateStore.serialize(state)

  assert list(data.keys()) == ["datasets"]
  assert data["datasets"][0]["dataset_key"] == "rawcore.customer"
  assert data["datasets"][0]["columns"][0]["column_name"] == "customer_id"
  assert data["datasets"][0]["columns"][0]["lineage_key"] == "lk_customer_id"


def test_architecture_state_store_deserializes_state():
  data = {
    "datasets": [
      {
        "dataset_key": "rawcore.customer",
        "schema_short_name": "rawcore",
        "dataset_name": "customer",
        "materialization_type": "table",
        "incremental_strategy": "full",
        "historize": True,
        "is_hist": False,
        "active": True,
        "former_names": ["customer_old"],
        "columns": [
          {
            "column_name": "customer_id",
            "datatype": "integer",
            "nullable": False,
            "active": True,
            "lineage_key": "lk_customer_id",
            "former_names": [],
            "is_system_managed": False,
            "system_role": None,
          },
        ],
      }
    ]
  }

  state = ArchitectureStateStore.deserialize(data)

  assert state.datasets[0].dataset_key == "rawcore.customer"
  assert state.datasets[0].former_names == ("customer_old",)
  assert state.datasets[0].column_states[0].column_name == "customer_id"
  assert state.datasets[0].column_states[0].nullable is False
  assert state.datasets[0].column_states[0].lineage_key == "lk_customer_id"


def test_architecture_state_store_file_roundtrip_preserves_fingerprint(tmp_path):
  state = _state(_dataset(
    "customer",
    columns=(
      _column("customer_id", datatype="integer", nullable=False),
      _column("customer_name"),
    ),
  ))
  path = tmp_path / "dev" / "architecture_state.json"

  ArchitectureStateStore.save_file(path, state)
  loaded = ArchitectureStateStore.load_file(path)

  assert loaded is not None
  assert loaded.fingerprint == state.fingerprint
  assert loaded.datasets[0].dataset_key == "rawcore.customer"


def test_architecture_state_store_load_file_returns_none_for_missing_file(tmp_path):
  loaded = ArchitectureStateStore.load_file(
    tmp_path / "missing" / "architecture_state.json"
  )

  assert loaded is None


def test_architecture_state_store_read_does_not_create_directory(tmp_path):
  base_path = tmp_path / "missing" / "state"
  store = ArchitectureStateStore(base_path)

  assert store.state_file_path() == base_path / "architecture_state.json"
  assert store.load() is None
  assert not base_path.parent.exists()


def test_architecture_state_store_save_creates_directory_and_lock(tmp_path):
  base_path = tmp_path / "missing" / "state"
  store = ArchitectureStateStore(base_path)
  state = _state(_dataset("customer", columns=(_column("customer_id"),)))

  store.save(state)

  assert store.load() == state
  assert (base_path / "architecture_state.json.lock").is_file()


def test_architecture_state_store_update_creates_directory_and_lock(tmp_path):
  base_path = tmp_path / "missing" / "state"
  store = ArchitectureStateStore(base_path)
  state = _state(_dataset("customer", columns=(_column("customer_id"),)))

  def create_state(previous):
    assert previous is None
    return state

  assert store.update(create_state) == (None, state)
  assert store.load() == state
  assert (base_path / "architecture_state.json.lock").is_file()


def test_default_architecture_artifacts_are_isolated_and_scoped(isolated_architecture_artifacts):
  root = isolated_architecture_artifacts
  context = ArchitectureArtifactContext(profile_name="test_profile", target_system_short="test_target")
  scope = "test_profile/test_target"
  store = ArchitectureStateStore(context=context)

  assert store.base_path == root / "state" / scope
  assert resolve_architecture_approval_dir(context=context) == root / "approvals" / scope
  assert resolve_architecture_execution_dir(context=context) == root / "executions" / scope
  assert resolve_architecture_run_plan_dir(context=context) == root / "executions" / scope / "run_plans"
  assert store.load() is None
  assert not store.base_path.exists()


def test_architecture_state_store_load_file_returns_none_for_invalid_json(tmp_path):
  path = tmp_path / "architecture_state.json"
  path.write_text("{invalid", encoding="utf-8")

  loaded = ArchitectureStateStore.load_file(path)

  assert loaded is None


def test_architecture_state_store_save_file_writes_json(tmp_path):
  state = _state(_dataset(
    "customer",
    columns=(
      _column("customer_id", datatype="integer", nullable=False),
    ),
  ))
  path = tmp_path / "architecture_state.json"

  ArchitectureStateStore.save_file(path, state)

  data = json.loads(path.read_text(encoding="utf-8"))

  assert data["datasets"][0]["dataset_key"] == "rawcore.customer"


def test_architecture_state_store_uses_environment_state_dir(tmp_path, monkeypatch):
  state = _state(_dataset(
    "customer",
    columns=(
      _column("customer_id", datatype="integer", nullable=False),
    ),
  ))
  state_dir = tmp_path / "custom" / "state"
  monkeypatch.setenv("ELEVATA_ARCH_STATE_DIR", str(state_dir))

  store = ArchitectureStateStore()
  store.save(state)

  loaded = store.load()

  assert loaded is not None
  assert loaded.fingerprint == state.fingerprint
  assert (state_dir / "architecture_state.json").exists()


def test_architecture_state_fingerprint_ignores_lineage_only_identity_change():
  previous = _state(_dataset(
    "customer",
    columns=(
      _column("customer_id", lineage_key="legacy:1:6"),
    ),
  ))
  current = _state(_dataset(
    "customer",
    columns=(
      _column(
        "customer_id",
        lineage_key="generated:rawcore:" + ("a" * 64),
      ),
    ),
  ))

  assert previous.datasets[0].column_states[0].lineage_key != (
    current.datasets[0].column_states[0].lineage_key
  )
  assert previous.datasets[0].column_states[0].fingerprint == (
    current.datasets[0].column_states[0].fingerprint
  )
  assert previous.datasets[0].columns_fingerprint == (
    current.datasets[0].columns_fingerprint
  )
  assert previous.fingerprint == current.fingerprint


def test_current_state_reuses_ordered_column_prefetch(db, monkeypatch):
  from django.db import connection
  from django.test.utils import CaptureQueriesContext
  from metadata.architecture.service import ArchitectureStateService
  from metadata.architecture import semantic_contract_state
  from metadata.models import TargetColumn, TargetDataset, TargetSchema

  schema, _ = TargetSchema.objects.get_or_create(
    short_name="rawcore", defaults={"display_name": "Rawcore", "schema_name": "rawcore"},
  )
  for index in range(3):
    dataset = TargetDataset.objects.create(
      target_schema=schema, target_dataset_name=f"rc_state_batch_{index}",
    )
    for name, ordinal, active in (("later", 2, True), ("first", 1, True), ("retired", 3, False)):
      TargetColumn.objects.create(
        target_dataset=dataset, target_column_name=name, datatype="STRING",
        ordinal_position=ordinal, active=active,
      )
  monkeypatch.setattr(semantic_contract_state, "build_semantic_contract_state", lambda: ())
  service = ArchitectureStateService()
  with CaptureQueriesContext(connection) as batched_queries:
    actual = service.build_current_state()
  with CaptureQueriesContext(connection) as individual_queries:
    expected = ArchitectureState(datasets=tuple(
      service.build_dataset_state(dataset)
      for dataset in TargetDataset.objects.select_related("target_schema").filter(active=True)
        .order_by("target_schema__short_name", "target_dataset_name", "id")
    ))
  assert actual == expected
  assert actual.fingerprint == expected.fingerprint
  assert ArchitectureStateStore.serialize(actual) == ArchitectureStateStore.serialize(expected)
  assert len(batched_queries) == 2
  assert len(batched_queries) < len(individual_queries)
  for dataset in actual.datasets:
    if dataset.dataset_name.startswith("rc_state_batch_"):
      assert [column.column_name for column in dataset.column_states] == ["first", "later", "retired"]
