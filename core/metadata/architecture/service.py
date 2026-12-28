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

from dataclasses import dataclass

from django.db.models import Prefetch

from metadata.models import TargetColumn, TargetDataset

from .state import ArchitectureState, DatasetState, ColumnState
from .diff import ArchitectureDiff, diff_architecture_states
from .store import ArchitectureStateStore


@dataclass
class ArchitectureStateService:
  """
  Build semantic architecture state from Django metadata models.

  This service is intentionally read-only and additive.
  It must not mutate metadata or trigger execution side effects.
  """

  # Architecture State is target-specific. Callers with an explicit target
  # bind its store before building either the full or scoped state.
  state_store: ArchitectureStateStore | None = None

  def _store(self):
    if self.state_store is not None:
      return self.state_store
    # State path resolution requires only the configured target short name,
    # never credentials or a metadata lookup of the target System.
    from os import getenv
    from .paths import resolve_architecture_artifact_context
    return ArchitectureStateStore(context=resolve_architecture_artifact_context(
      target_system_short=getenv("ELEVATA_TARGET_SYSTEM") or "default"))

  def _recorded_state(self):
    from .consumer_key_serving import read_applied_consumer_key_baseline
    return read_applied_consumer_key_baseline(self._store())

  def build_current_state(self) -> ArchitectureState:
    """Current operational contract: declared metadata plus applied projection."""
    from .consumer_key_serving import (
      project_applied_consumer_key_state, resolve_applied_consumer_key_bindings,
    )
    declared = self.build_declared_state()
    recorded = self._recorded_state()
    bindings = resolve_applied_consumer_key_bindings(declared=declared, recorded=recorded)
    return project_applied_consumer_key_state(
      declared=declared, recorded=recorded, bindings=bindings)

  def build_desired_state(self) -> ArchitectureState:
    """Prospective projection for explicit Consumer Key publication/export."""
    state = self.build_declared_state()
    if any(ds.schema_short_name == "serving" for ds in state.datasets):
      from .consumer_key_serving import (
        qualified_consumer_key_state_bindings, project_consumer_key_serving_state,
        ConsumerKeyServingContractError,
      )
      try:
        return project_consumer_key_serving_state(state=state, bindings=qualified_consumer_key_state_bindings())
      except ConsumerKeyServingContractError:
        # A blocked demand is not publication authority. The explicit
        # publication review verifies the complete proposed projection.
        pass
    return state

  def build_declared_state(self) -> ArchitectureState:
    """
    Build the current architecture state for all active target datasets.
    """
    datasets = (
      TargetDataset.objects
      .select_related("target_schema")
      .prefetch_related(Prefetch(
        "target_columns",
        queryset=TargetColumn.objects.order_by("ordinal_position", "id"),
        to_attr="_architecture_state_columns",
      ))
      .filter(active=True)
      .order_by("target_schema__short_name", "target_dataset_name", "id")
    )

    dataset_states = tuple(
      self._build_declared_dataset_state(dataset)
      for dataset in datasets
    )
    from metadata.architecture.semantic_contract_state import build_semantic_contract_state
    return ArchitectureState(
      datasets=dataset_states,
      semantic_contract=build_semantic_contract_state(),
    )

  def build_dataset_state(self, dataset: TargetDataset) -> DatasetState:
    state = self._build_declared_dataset_state(dataset)
    if state.schema_short_name != "serving":
      return state
    from .consumer_key_serving import (
      project_applied_consumer_key_state, resolve_applied_consumer_key_bindings,
      scoped_applied_consumer_key_state,
    )
    declared = ArchitectureState(datasets=(state,))
    recorded = scoped_applied_consumer_key_state(self._recorded_state(), state.dataset_key)
    bindings = resolve_applied_consumer_key_bindings(declared=declared, recorded=recorded)
    return project_applied_consumer_key_state(
      declared=declared, recorded=recorded, bindings=bindings).datasets[0]

  def build_declared_dataset_state(self, dataset: TargetDataset) -> DatasetState:
    return self._build_declared_dataset_state(dataset)

  def _build_declared_dataset_state(self, dataset: TargetDataset) -> DatasetState:
    """
    Build semantic runtime state for a single target dataset.
    """
    schema = getattr(dataset, "target_schema", None)
    schema_short_name = getattr(schema, "short_name", "") or ""

    columns_qs = getattr(dataset, "_architecture_state_columns", None)
    if columns_qs is None:
      columns_qs = dataset.target_columns.all().order_by("ordinal_position", "id")

    column_states = tuple(
      ColumnState(
        column_name=col.target_column_name,
        datatype=getattr(col, "datatype", None),
        nullable=bool(getattr(col, "nullable", True)),
        active=bool(getattr(col, "active", True)),
        lineage_key=getattr(col, "lineage_key", None),
        former_names=tuple(getattr(col, "former_names", []) or []),
        is_system_managed=bool(getattr(col, "is_system_managed", False)),
        system_role=getattr(col, "system_role", None),
        max_length=getattr(col, "max_length", None),
        decimal_precision=getattr(col, "decimal_precision", None),
        decimal_scale=getattr(col, "decimal_scale", None),
        surrogate_expression=getattr(col, "surrogate_expression", None) or None,
      )
      for col in columns_qs
    )

    dataset_key = f"{schema_short_name}.{dataset.target_dataset_name}"

    return DatasetState(
      dataset_key=dataset_key,
      schema_short_name=schema_short_name,
      dataset_name=dataset.target_dataset_name,
      materialization_type=getattr(dataset, "materialization_type", None),
      incremental_strategy=getattr(dataset, "incremental_strategy", None),
      historize=bool(getattr(dataset, "historize", False)),
      is_hist=bool(getattr(dataset, "is_hist", False)),
      active=bool(getattr(dataset, "active", True)),
      former_names=tuple(getattr(dataset, "former_names", []) or []),
      column_states=column_states,
    )

  def diff_against(
    self,
    previous: ArchitectureState | None,
  ) -> tuple[ArchitectureState, ArchitectureDiff]:
    """
    Build the current state and diff it against a previous state.
    """
    current = self.build_current_state()
    diff = diff_architecture_states(previous=previous, current=current)
    return current, diff
  
  def load_previous_state(self) -> ArchitectureState | None:
    """
    Load the previously persisted architecture state.
    """
    store = self._store()
    return store.load()

  def persist_state(self, state: ArchitectureState) -> None:
    """
    Persist the given architecture state.
    """
    store = self._store()
    store.save(state)