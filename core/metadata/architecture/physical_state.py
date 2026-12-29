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
from pathlib import Path
from typing import Any, Literal

from metadata.architecture.paths import (
  ArchitectureArtifactContext,
  resolve_architecture_artifact_context,
)
from metadata.architecture.state import ArchitectureState, ColumnState, DatasetState, COLUMN_CONTRACT_FIELDS
from metadata.architecture.store import ArchitectureStateStore
from metadata.config.profiles import load_profile
from metadata.config.targets import get_target_system
from metadata.ingestion.connectors import engine_for_target
from metadata.ingestion.types_map import (
  canonical_type_str,
  canonicalize_type,
  classify_type_drift,
)
from metadata.models import TargetDataset
from metadata.rendering.dialects import get_active_dialect


ArchitectureBaselineSource = Literal[
  "recorded_state",
  "discovered_physical_state",
  "verified_empty_target",
  "missing_or_unsupported",
]


@dataclass(frozen=True)
class ArchitectureBaselineResolution:
  """
  Result of resolving a comparison baseline for Architecture Control.
  """
  previous_state: ArchitectureState | None
  source: ArchitectureBaselineSource
  can_execute: bool
  message: str
  state_file: Path | None = None
  warning_count: int = 0
  warnings: tuple[str, ...] = ()

  @property
  def is_recorded(self) -> bool:
    """
    Return True when the baseline came from a persisted Architecture State.
    """
    return self.source == "recorded_state"

  @property
  def is_discovered(self) -> bool:
    """
    Return True when the baseline came from read-only physical discovery.
    """
    return self.source in {
      "discovered_physical_state",
      "verified_empty_target",
    }

  @property
  def is_initial_deployment(self) -> bool:
    """
    Return True for a full-scope, physically verified initial deployment.
    """
    return self.source == "verified_empty_target"


@dataclass(frozen=True)
class PhysicalArchitectureDiscoveryResult:
  """
  Read-only discovery result for one physical target platform.
  """
  state: ArchitectureState
  warnings: tuple[str, ...] = ()

  @property
  def dataset_count(self) -> int:
    """
    Return the number of physically discovered managed datasets.
    """
    return len(self.state.datasets)


class PhysicalArchitectureDiscoveryError(ValueError):
  """
  Raised when physical architecture baseline discovery cannot complete safely.
  """


def resolve_architecture_baseline(
  *,
  current_state: ArchitectureState,
  artifact_context: ArchitectureArtifactContext | None = None,
  state_store: ArchitectureStateStore | None = None,
  allow_physical_discovery: bool = True,
  relevant_dataset_keys: set[str] | None = None,
  profile: Any | None = None,
  target_system: Any | None = None,
  dialect: Any | None = None,
) -> ArchitectureBaselineResolution:
  """
  Resolve the comparison baseline for Architecture Control.

  A recorded Architecture State always wins. If it is missing, elevata attempts
  to discover the physical target architecture read-only and uses that as the
  previous state for safe platform catch-up planning.
  """
  context = artifact_context or resolve_architecture_artifact_context()
  store = state_store or ArchitectureStateStore(context=context)
  state_file = store.state_file_path()
  recorded_state = store.load()

  if recorded_state is not None:
    return ArchitectureBaselineResolution(
      previous_state=recorded_state,
      source="recorded_state",
      can_execute=True,
      message="Recorded architecture baseline is available for this runtime context.",
      state_file=state_file,
    )

  if not allow_physical_discovery:
    return ArchitectureBaselineResolution(
      previous_state=None,
      source="missing_or_unsupported",
      can_execute=False,
      message=(
        "Recorded architecture baseline is missing for this runtime context. "
        "Physical discovery is disabled, so controlled execution cannot proceed safely."
      ),
      state_file=state_file,
    )

  try:
    discovery = discover_physical_architecture_state(
      current_state=current_state,
      artifact_context=context,
      relevant_dataset_keys=relevant_dataset_keys,
      profile=profile,
      target_system=target_system,
      dialect=dialect,
    )
  except Exception as exc:
    return ArchitectureBaselineResolution(
      previous_state=None,
      source="missing_or_unsupported",
      can_execute=False,
      message=(
        "Recorded architecture baseline is missing and read-only physical "
        "baseline discovery failed. Controlled execution cannot proceed safely: "
        f"{type(exc).__name__}: {exc}"
      ),
      state_file=state_file,
      warnings=(str(exc),),
      warning_count=1,
    )

  if relevant_dataset_keys is None and discovery.dataset_count == 0:
    return ArchitectureBaselineResolution(
      previous_state=discovery.state,
      source="verified_empty_target",
      can_execute=True,
      message=(
        "Recorded architecture baseline is missing. Read-only physical "
        "discovery verified that none of the metadata-defined managed datasets "
        "exist on the target platform. This is a verified initial deployment; "
        "the first successful controlled execution will establish the recorded "
        "Architecture State."
      ),
      state_file=state_file,
      warnings=discovery.warnings,
      warning_count=len(discovery.warnings),
    )

  return ArchitectureBaselineResolution(
    previous_state=discovery.state,
    source="discovered_physical_state",
    can_execute=True,
    message=(
      "Recorded architecture baseline is missing. A read-only physical target "
      f"baseline was discovered with {discovery.dataset_count} managed dataset(s). "
      "The recorded state file will be written only after successful controlled execution."
    ),
    state_file=state_file,
    warnings=discovery.warnings,
    warning_count=len(discovery.warnings),
  )


def verify_initial_scoped_baseline(
  *,
  baseline: ArchitectureBaselineResolution,
  current_state: ArchitectureState,
  relevant_dataset_keys: set[str],
  artifact_context: ArchitectureArtifactContext | None = None,
  profile: Any | None = None,
  target_system: Any | None = None,
  dialect: Any | None = None,
) -> None:
  """Verify a fresh managed target before recording its first partial state.

  The scoped report's discovery is reused; only its complement is inspected.
  This is an execute-mode bootstrap guard, not an approval exemption or a
  regular Architecture Control read-path operation.
  """
  if not baseline.is_discovered or not baseline.can_execute or baseline.previous_state is None:
    raise PhysicalArchitectureDiscoveryError("A first scoped Architecture State requires physical discovery.")
  if baseline.state_file is not None and baseline.state_file.exists():
    raise PhysicalArchitectureDiscoveryError(
      "The Architecture State file already exists but was not resolved as a recorded baseline. "
      "Recover the recorded state or refresh Architecture Control before executing."
    )
  all_keys = set(current_state.datasets_by_key)
  if not relevant_dataset_keys or not relevant_dataset_keys <= all_keys:
    raise PhysicalArchitectureDiscoveryError("The initial scoped execution contains an invalid dataset scope.")

  existing_keys = set(baseline.previous_state.datasets_by_key)
  if not existing_keys:
    remaining_keys = all_keys - relevant_dataset_keys
    if remaining_keys:
      discovery = discover_physical_architecture_state(
        current_state=current_state,
        artifact_context=artifact_context,
        relevant_dataset_keys=remaining_keys,
        profile=profile,
        target_system=target_system,
        dialect=dialect,
      )
      existing_keys = set(discovery.state.datasets_by_key)
  if existing_keys:
    raise PhysicalArchitectureDiscoveryError(
      "A first scoped Architecture State requires an empty managed target. "
      "Existing managed datasets were discovered: " + ", ".join(sorted(existing_keys))
      + ". Recover the recorded baseline or use full-scope controlled reconciliation."
    )


def verify_external_raw_landing(*, target_dataset: Any, dialect: Any, exec_engine: Any,
                                pending_columns: dict[str, Any] | None = None) -> set[str]:
  """Prove the declared active RAW landing structure without reading its data.

  Ordinary baseline discovery can normalize absent information to desired
  metadata. Adoption needs positive catalog evidence instead. Extra columns
  are allowed (retired/unintegrated fields can be retained physically).
  During planned non-destructive evolution, pending_columns explicitly permits
  the verified prior shape (or a missing nullable addition) and returns the
  names still requiring DDL. Final adoption must use strict verification.
  """
  schema = getattr(target_dataset, "target_schema", None)
  schema_name = getattr(schema, "schema_name", None)
  name = getattr(target_dataset, "target_dataset_name", None)
  key = f"{getattr(schema, 'short_name', '?')}.{name}"
  if getattr(schema, "short_name", None) != "raw" or not schema_name or not name:
    raise PhysicalArchitectureDiscoveryError(f"Invalid external RAW landing contract: {key}.")
  if getattr(target_dataset, "effective_materialization_type", None) != "table":
    raise PhysicalArchitectureDiscoveryError(f"External RAW landing {key} must be a table.")
  return _verify_declared_relation(
    target_dataset=target_dataset, dialect=dialect, exec_engine=exec_engine,
    label=f"External RAW landing {key}", is_view=False, pending_columns=pending_columns,
  )


def verify_reconciliation_structure(*, target_dataset: Any, dialect: Any, exec_engine: Any, state_store=None) -> None:
  """Verify a managed relation's visible structure, not its data or SQL semantics.

  Views may expose inferred string widths and nullability rather than storage
  constraints. Those properties and the view definition require operator evidence.
  """
  schema = getattr(target_dataset, "target_schema", None)
  materialization = getattr(target_dataset, "effective_materialization_type", None)
  key = f"{getattr(schema, 'short_name', '?')}.{target_dataset.target_dataset_name}"
  if materialization not in {"table", "incremental", "view"}:
    raise PhysicalArchitectureDiscoveryError(f"Unsupported reconciliation materialization for {key}.")
  _verify_declared_relation(
    target_dataset=target_dataset, dialect=dialect, exec_engine=exec_engine,
    label=f"Managed relation {key}", is_view=materialization == "view",
    state_store=state_store,
  )


def _verify_declared_relation(*, target_dataset, dialect, exec_engine, label, is_view,
                              pending_columns=None, state_store=None, expected_dataset_state=None):
  schema_name = target_dataset.target_schema.schema_name
  name = target_dataset.target_dataset_name
  if not schema_name or not name:
    raise PhysicalArchitectureDiscoveryError(f"{label}: incomplete physical identifier.")
  try:
    physical = dialect.introspect_external_landing(
      schema_name=schema_name, table_name=name, exec_engine=exec_engine,
    )
  except Exception as exc:
    raise PhysicalArchitectureDiscoveryError(
      f"{label}: catalog verification failed: {exc}"
    ) from exc
  if not isinstance(physical, dict) or physical.get("table_exists") is not True:
    raise PhysicalArchitectureDiscoveryError(
      f"{label}: physical {'view' if is_view else 'table'} unavailable or existence unverified."
    )
  kind = physical.get("physical_object_type")
  kind_matches = (str(kind or "").strip().lower() == "view" if is_view
                  else dialect.external_landing_is_table(kind))
  if not kind_matches:
    raise PhysicalArchitectureDiscoveryError(
      f"{label}: physical {'view' if is_view else 'table'} kind unverified or incompatible."
    )
  actual = physical.get("actual_cols_by_norm_name") or {}
  desired = list(dialect.get_effective_target_columns(target_dataset))
  if is_view and isinstance(target_dataset, TargetDataset) and target_dataset.target_schema.short_name == "serving":
    from types import SimpleNamespace
    from metadata.architecture.service import ArchitectureStateService
    from metadata.architecture.consumer_key_serving import CONSUMER_KEY_ROLE
    state = expected_dataset_state
    if state is None:
      service = ArchitectureStateService()
      service.state_store = state_store
      state = service.build_dataset_state(target_dataset)
    desired.extend(SimpleNamespace(target_column_name=col.column_name, datatype=col.datatype,
      nullable=col.nullable) for col in state.column_states
      if col.is_system_managed and col.system_role == CONSUMER_KEY_ROLE)
  if not desired:
    raise PhysicalArchitectureDiscoveryError(f"{label}: no active target columns.")
  errors = []
  seen = set()
  pending = set()
  pending_columns = pending_columns or {}
  for col in desired:
    col_name = col.target_column_name
    normalized = _norm_name(col_name)
    if normalized in seen:
      errors.append(f"{col_name}: ambiguous target column name")
      continue
    seen.add(normalized)
    actual_col = actual.get(normalized)
    if not isinstance(actual_col, dict):
      if normalized not in actual and col_name in pending_columns and pending_columns[col_name] is None:
        pending.add(col_name)
        continue
      errors.append(f"{col_name}: missing physical column")
      continue
    if not dialect.external_landing_column_name_matches(
      expected=col_name, actual=actual_col.get("name") or actual_col.get("column_name"),
    ):
      errors.append(f"{col_name}: physical column name does not match the declared identifier")
    expected_type = _desired_physical_type(target_column=col, dialect=dialect)
    actual_type = _raw_physical_datatype(actual_col)
    types_match = dialect.external_landing_types_match(expected=expected_type, actual=actual_type)
    if is_view and not types_match and expected_type and actual_type:
      dialect_name = str(getattr(dialect, "DIALECT_NAME", "") or getattr(dialect, "dialect_name", "")).lower()
      types_match = _is_view_string_width_inference(
        physical_object_type="view",
        desired=canonicalize_type(dialect_name, expected_type),
        actual=canonicalize_type(dialect_name, actual_type),
      )
    if not types_match and col_name in pending_columns:
      previous = pending_columns[col_name]
      if previous is not None and dialect.external_landing_types_match(
        expected=_desired_physical_type(target_column=previous, dialect=dialect), actual=actual_type,
      ):
        types_match = True
        pending.add(col_name)
    if not types_match:
      errors.append(f"{col_name}: physical datatype {actual_type or 'unknown'} does not match {expected_type or 'unknown'}")
    if is_view:
      continue
    actual_nullable = actual_col.get("nullable")
    if not isinstance(actual_nullable, bool):
      errors.append(f"{col_name}: physical nullability unverified")
    elif actual_nullable != bool(col.nullable):
      errors.append(f"{col_name}: physical nullable={actual_nullable}, expected {bool(col.nullable)}")
  if is_view and set(actual) - seen:
    errors.append("Unexpected view columns: " + ", ".join(sorted(set(actual) - seen)))
  if errors:
    raise PhysicalArchitectureDiscoveryError(
      f"{label} does not match the declared contract: "
      + "; ".join(errors) + ". Reconcile the landing structure before applying its contract."
    )
  return pending



def _is_consumer_key_alias(name):
  import re
  return bool(re.fullmatch(r"ck_[0-9a-f]{32}", str(name), re.IGNORECASE))


def verify_applied_consumer_key_view(*, target_dataset, dialect, exec_engine, operational):
  """Prevent ordinary view replacement from erasing unrecorded publications.

  Inspect only generated field evidence, not the whole base field contract:
  approved ordinary evolution of other fields remains possible. Missing
  physical views may be recreated using the independently verified mapping.
  """
  from metadata.architecture.consumer_key_serving import CONSUMER_KEY_ROLE
  if dialect.DIALECT_NAME not in {"duckdb", "mssql"}:
    return
  mssql = dialect.DIALECT_NAME == "mssql"
  introspect = dialect.introspect_consumer_key_view if mssql else dialect.introspect_external_landing
  try:
    physical = introspect(schema_name=target_dataset.target_schema.schema_name,
      table_name=target_dataset.target_dataset_name, exec_engine=exec_engine)
  except Exception as exc:
    raise PhysicalArchitectureDiscoveryError(
      f"Serving projection catalog evidence could not be verified ({type(exc).__name__}).") from None
  if not isinstance(physical, dict) or not isinstance(physical.get("table_exists"), bool):
    raise PhysicalArchitectureDiscoveryError("Serving projection existence could not be verified.")
  if physical.get("table_exists") is False:
    return
  actual = physical.get("actual_cols_by_norm_name") or {}
  expected = {col.column_name.casefold(): col.column_name for col in operational.column_states
    if col.system_role == CONSUMER_KEY_ROLE}
  declared = {col.column_name.casefold() for col in operational.column_states
    if col.system_role != CONSUMER_KEY_ROLE}
  observed = {str(name).casefold(): col for name, col in actual.items()
    if _is_consumer_key_alias(name) and str(name).casefold() not in declared}
  if set(observed) != set(expected) or any(
      not dialect.external_landing_types_match(expected="BIGINT", actual=_raw_physical_datatype(col))
      or (mssql and (col.get("name") != expected.get(alias) or col.get("nullable") is not True
        or col.get("native_type") is not True))
      for alias, col in observed.items()):
    raise PhysicalArchitectureDiscoveryError(
      f"{operational.dataset_key}: physical Consumer Key projection differs from applied Architecture State. "
      "Controlled publication reconciliation is required before replacing the view.")
  if expected and str(physical.get("physical_object_type") or "").lower() != "view":
    raise PhysicalArchitectureDiscoveryError("Published Consumer Key fields require a managed view.")


def probe_managed_view(*, target_dataset: Any, dialect: Any, exec_engine: Any, state_store=None) -> bool | None:
  """Return current physical availability for one managed virtual dataset."""
  schema = getattr(target_dataset, "target_schema", None)
  materialization = getattr(target_dataset, "effective_materialization_type", None)
  if callable(materialization):
    materialization = materialization()
  materialization = (
    materialization or getattr(target_dataset, "materialization_type", None)
    or getattr(schema, "default_materialization_type", None)
  )
  if str(materialization or "").lower() != "view":
    return None
  schema_name = getattr(schema, "schema_name", None)
  view_name = getattr(target_dataset, "target_dataset_name", None)
  probe = getattr(dialect, "probe_view_exists", None)
  if not schema_name or not view_name or not callable(probe):
    return None
  try:
    result = probe(schema_name=schema_name, view_name=view_name, exec_engine=exec_engine)
  except Exception:
    return None
  if result is True and isinstance(target_dataset, TargetDataset) and schema.short_name == "serving":
    from metadata.architecture.service import ArchitectureStateService
    from metadata.architecture.consumer_key_serving import projection_signature
    try:
      service = ArchitectureStateService()
      service.state_store = state_store
      state = service.build_dataset_state(target_dataset)
      if projection_signature(state):
        _verify_declared_relation(target_dataset=target_dataset, dialect=dialect,
          exec_engine=exec_engine, label=f"{schema_name}.{view_name}", is_view=True,
          expected_dataset_state=state)
      if getattr(dialect, "DIALECT_NAME", None) == "mssql" or (
          getattr(dialect, "DIALECT_NAME", None) == "duckdb" and not projection_signature(state)):
        verify_applied_consumer_key_view(target_dataset=target_dataset, dialect=dialect,
          exec_engine=exec_engine, operational=state)
    except (PhysicalArchitectureDiscoveryError, ValueError):
      return False
  return result if result is True or result is False else None


def resolve_managed_view_availability(
  *, target_datasets: tuple[Any, ...], artifact_context: ArchitectureArtifactContext,
) -> dict[str, bool | None]:
  """Resolve prospective REUSE candidates using one target execution engine."""
  targets = {
    f"{td.target_schema.short_name}.{td.target_dataset_name}": td
    for td in target_datasets
  }
  if not targets:
    return {}
  engine = None
  try:
    system = get_target_system(artifact_context.target_system_short)
    dialect = get_active_dialect(system.type)
    engine = dialect.get_execution_engine(system)
    state_store = ArchitectureStateStore(context=artifact_context)
    return {
      key: probe_managed_view(target_dataset=td, dialect=dialect, exec_engine=engine,
        state_store=state_store)
      for key, td in targets.items()
    }
  except Exception:
    return dict.fromkeys(targets, None)
  finally:
    _dispose_if_possible(engine)


def discover_physical_architecture_state(
  *,
  current_state: ArchitectureState,
  artifact_context: ArchitectureArtifactContext | None = None,
  relevant_dataset_keys: set[str] | None = None,
  profile: Any | None = None,
  target_system: Any | None = None,
  dialect: Any | None = None,
) -> PhysicalArchitectureDiscoveryResult:
  """
  Build an ArchitectureState from the physical target platform.

  Discovery is read-only. It only inspects managed TargetDatasets that exist in
  the desired metadata architecture. Unmanaged physical tables are intentionally
  ignored in this first baseline step.
  """
  context = artifact_context or resolve_architecture_artifact_context()
  profile_obj = profile or load_profile(context.profile_name)
  target_system_obj = target_system or get_target_system(context.target_system_short)
  dialect_obj = dialect or get_active_dialect(getattr(target_system_obj, "type", None))

  exec_engine = None
  introspection_engine = None
  warnings: list[str] = []

  try:
    exec_engine = dialect_obj.get_execution_engine(target_system_obj)
  except Exception as exc:
    raise PhysicalArchitectureDiscoveryError(
      f"Could not create execution engine for target system "
      f"'{getattr(target_system_obj, 'short_name', '')}': {exc}"
    ) from exc

  try:
    if (getattr(target_system_obj, "type", "") or "").lower() != "databricks":
      try:
        introspection_engine = engine_for_target(
          target_short_name=target_system_obj.short_name,
          system_type=target_system_obj.type,
        )
      except Exception as exc:
        warnings.append(
          "SQLAlchemy introspection engine unavailable; falling back to dialect "
          f"execution introspection where supported: {type(exc).__name__}: {exc}"
        )

    desired_datasets = _filter_discovery_datasets(
      current_state=current_state,
      relevant_dataset_keys=relevant_dataset_keys,
    )

    datasets = tuple(
      _discover_dataset_state(
        desired_dataset=desired_dataset,
        dialect=dialect_obj,
        introspection_engine=introspection_engine,
        exec_engine=exec_engine,
        warnings=warnings,
      )
      for desired_dataset in desired_datasets
    )
    discovered = tuple(ds for ds in datasets if ds is not None)

    return PhysicalArchitectureDiscoveryResult(
      state=ArchitectureState(datasets=discovered),
      warnings=tuple(warnings),
    )
  finally:
    _dispose_if_possible(introspection_engine)
    _dispose_if_possible(exec_engine)


def _filter_discovery_datasets(
  *,
  current_state: ArchitectureState,
  relevant_dataset_keys: set[str] | None,
) -> tuple[DatasetState, ...]:
  """
  Return the desired datasets that should be physically discovered.

  Architecture Control scopes must not force physical discovery for unrelated
  datasets. This is especially important for remote platforms such as
  Databricks, where every SHOW/DESCRIBE roundtrip is expensive and may make
  page rendering slow or unstable for narrow scopes.
  """
  datasets = tuple(current_state.datasets or ())
  if relevant_dataset_keys is None:
    return datasets

  wanted = {str(key or "").strip() for key in relevant_dataset_keys if str(key or "").strip()}
  if not wanted:
    return ()

  return tuple(
    ds
    for ds in datasets
    if str(getattr(ds, "dataset_key", "") or "").strip() in wanted
  )


def _discover_dataset_state(
  *,
  desired_dataset: DatasetState,
  dialect: Any,
  introspection_engine: Any,
  exec_engine: Any,
  warnings: list[str],
) -> DatasetState | None:
  """
  Discover one managed dataset from the physical target platform.
  """
  td = _target_dataset_for_state(desired_dataset)
  if td is None:
    raise PhysicalArchitectureDiscoveryError(
      f"TargetDataset metadata not found for desired state {desired_dataset.dataset_key}."
    )

  schema_name = getattr(getattr(td, "target_schema", None), "schema_name", None)
  table_name = getattr(td, "target_dataset_name", None)
  if not schema_name or not table_name:
    raise PhysicalArchitectureDiscoveryError(
      f"TargetDataset metadata incomplete for {desired_dataset.dataset_key}."
    )

  try:
    physical = dialect.introspect_table(
      schema_name=schema_name,
      table_name=table_name,
      introspection_engine=introspection_engine,
      exec_engine=exec_engine,
      debug_plan=False,
    )
  except Exception as exc:
    raise PhysicalArchitectureDiscoveryError(
      f"Could not introspect {schema_name}.{table_name}: {exc}"
    ) from exc

  exists = (physical or {}).get("table_exists")
  if exists is False:
    return None
  if exists is not True:
    raise PhysicalArchitectureDiscoveryError(
      f"Physical existence could not be determined for {schema_name}.{table_name}."
    )

  actual_cols = dict((physical or {}).get("actual_cols_by_norm_name") or {})
  physical_object_type = str(
    (physical or {}).get("physical_object_type") or ""
  ).strip().lower()
  column_states = _discover_column_states(
    desired_dataset=desired_dataset,
    target_dataset=td,
    actual_cols_by_norm_name=actual_cols,
    physical_object_type=physical_object_type,
    dialect=dialect,
  )

  return DatasetState(
    dataset_key=desired_dataset.dataset_key,
    schema_short_name=desired_dataset.schema_short_name,
    dataset_name=desired_dataset.dataset_name,
    materialization_type=desired_dataset.materialization_type,
    incremental_strategy=desired_dataset.incremental_strategy,
    historize=desired_dataset.historize,
    is_hist=desired_dataset.is_hist,
    active=desired_dataset.active,
    former_names=desired_dataset.former_names,
    column_states=tuple(column_states),
  )


def _discover_column_states(
  *,
  desired_dataset: DatasetState,
  target_dataset: TargetDataset,
  actual_cols_by_norm_name: dict[str, dict[str, Any]],
  dialect: Any,
  physical_object_type: str | None = None,
) -> list[ColumnState]:
  """
  Build physical column states matched against desired metadata columns.
  """
  discovered: list[ColumnState] = []
  used_actual_keys: set[str] = set()
  target_columns_by_name = {
    _norm_name(getattr(col, "target_column_name", "")): col
    for col in target_dataset.target_columns.filter(active=True)
  }

  for desired_col in desired_dataset.column_states:
    actual_key, actual_col = _find_actual_column(
      desired_col=desired_col,
      actual_cols_by_norm_name=actual_cols_by_norm_name,
      used_actual_keys=used_actual_keys,
    )
    if actual_key is None or actual_col is None:
      continue

    used_actual_keys.add(actual_key)
    actual_name = _actual_column_name(actual_col, fallback=desired_col.column_name)
    target_col = target_columns_by_name.get(_norm_name(desired_col.column_name))
    datatype = _physical_baseline_datatype(
      desired_col=desired_col,
      target_column=target_col,
      actual_col=actual_col,
      physical_object_type=physical_object_type,
      dialect=dialect,
    )

    discovered.append(ColumnState(
      column_name=actual_name,
      datatype=datatype,
      nullable=_actual_nullable(actual_col, fallback=desired_col.nullable),
      active=desired_col.active,
      lineage_key=desired_col.lineage_key,
      former_names=desired_col.former_names,
      is_system_managed=desired_col.is_system_managed,
      system_role=desired_col.system_role,
      unknown_contract_fields=COLUMN_CONTRACT_FIELDS,
    ))

  for actual_key in sorted(set(actual_cols_by_norm_name.keys()) - used_actual_keys):
    actual_col = actual_cols_by_norm_name[actual_key]
    actual_name = _actual_column_name(actual_col, fallback=actual_key)
    if desired_dataset.schema_short_name == "serving" and _is_consumer_key_alias(actual_name):
      raise PhysicalArchitectureDiscoveryError(
        f"{desired_dataset.dataset_key}: an unrecorded Consumer Key field was found. "
        "Recover the original applied Architecture State before loading.")
    discovered.append(ColumnState(
      column_name=actual_name,
      datatype=_raw_physical_datatype(actual_col),
      nullable=_actual_nullable(actual_col, fallback=True),
      active=True,
      lineage_key=None,
      former_names=(),
      is_system_managed=False,
      system_role=None,
      unknown_contract_fields=COLUMN_CONTRACT_FIELDS,
    ))

  return discovered


def _target_dataset_for_state(desired_dataset: DatasetState) -> TargetDataset | None:
  """
  Resolve the Django TargetDataset for one desired DatasetState.
  """
  return (
    TargetDataset.objects
    .select_related("target_schema")
    .prefetch_related("target_columns")
    .filter(
      target_schema__short_name=desired_dataset.schema_short_name,
      target_dataset_name=desired_dataset.dataset_name,
    )
    .first()
  )


def _find_actual_column(
  *,
  desired_col: ColumnState,
  actual_cols_by_norm_name: dict[str, dict[str, Any]],
  used_actual_keys: set[str],
) -> tuple[str | None, dict[str, Any] | None]:
  """
  Match a desired column against physical columns by name and former names.
  """
  candidates = [_norm_name(desired_col.column_name)]
  candidates.extend(_norm_name(name) for name in (desired_col.former_names or ()))

  for key in candidates:
    if not key or key in used_actual_keys:
      continue
    actual_col = actual_cols_by_norm_name.get(key)
    if actual_col is not None:
      return key, actual_col

  return None, None


def _physical_baseline_datatype(
  *,
  desired_col: ColumnState,
  target_column: Any | None,
  actual_col: dict[str, Any],
  dialect: Any,
  physical_object_type: str | None = None,
) -> str | None:
  """
  Return the datatype recorded in a discovered physical baseline.

  Equivalent physical types are normalized back to the logical desired datatype
  to avoid false diffs such as STRING vs VARCHAR. Real drift is preserved as a
  physical marker so the Architecture Change Report can surface it.
  """
  actual_type = _raw_physical_datatype(actual_col)
  desired_physical = _desired_physical_type(
    target_column=target_column,
    dialect=dialect,
  )

  if not actual_type or not desired_physical:
    return desired_col.datatype

  dialect_name = (
    getattr(dialect, "DIALECT_NAME", None)
    or getattr(dialect, "dialect_name", None)
    or dialect.__class__.__name__
  )

  try:
    desired_can = canonicalize_type(str(dialect_name).lower(), desired_physical)
    actual_can = canonicalize_type(str(dialect_name).lower(), actual_type)
    kind, _reason = classify_type_drift(desired=desired_can, actual=actual_can)
    if kind == "equivalent":
      return desired_col.datatype

    relation_type = (
      str(physical_object_type or "").strip().lower()
      or str(actual_col.get("physical_object_type") or "").strip().lower()
    )
    if _is_view_string_width_inference(
      physical_object_type=relation_type,
      desired=desired_can,
      actual=actual_can,
    ):
      return desired_col.datatype

    return f"physical:{canonical_type_str(actual_can)}"
  except Exception:
    return desired_col.datatype


def _is_view_string_width_inference(
  *,
  physical_object_type: str | None,
  desired: tuple[object, object, object, object],
  actual: tuple[object, object, object, object],
) -> bool:
  """
  Return True for a string-width difference inferred from a managed view.

  View columns do not enforce a storage width. SQL engines may derive their
  reported width from the current expression, for example NVARCHAR(3) for the
  literal 'aw1', even when metadata declares the logical output as STRING(30).
  The logical string family remains authoritative for physical discovery while
  table widths and incompatible view types remain strict drift signals.
  """
  if str(physical_object_type or "").strip().lower() != "view":
    return False

  desired_type = str(desired[0] or "").strip().upper()
  actual_type = str(actual[0] or "").strip().upper()
  return desired_type == actual_type == "STRING"


def _desired_physical_type(
  *,
  target_column: Any | None,
  dialect: Any,
) -> str | None:
  """
  Render the expected physical type for a TargetColumn.
  """
  if target_column is None or not hasattr(dialect, "map_logical_type"):
    return None

  try:
    return dialect.map_logical_type(
      datatype=getattr(target_column, "datatype", None),
      max_length=getattr(target_column, "max_length", None),
      precision=getattr(target_column, "decimal_precision", None),
      scale=getattr(target_column, "decimal_scale", None),
      strict=True,
    )
  except Exception:
    return None


def _raw_physical_datatype(actual_col: dict[str, Any]) -> str | None:
  """
  Return the raw physical datatype text from an introspected column.
  """
  value = (
    actual_col.get("type")
    or actual_col.get("datatype")
    or actual_col.get("data_type")
  )
  if value is None:
    return None
  return " ".join(str(value).strip().split())


def _actual_column_name(actual_col: dict[str, Any], *, fallback: str) -> str:
  """
  Return the physical column name from an introspected column.
  """
  return str(
    actual_col.get("name")
    or actual_col.get("column_name")
    or fallback
  ).strip()


def _actual_nullable(actual_col: dict[str, Any], *, fallback: bool) -> bool:
  """
  Return physical nullability from an introspected column if available.
  """
  if actual_col.get("nullable") is not None:
    return bool(actual_col.get("nullable"))

  if "notnull" in actual_col:
    return not bool(actual_col.get("notnull"))

  value = actual_col.get("is_nullable")
  if value is not None:
    if isinstance(value, str):
      return value.strip().lower() in {"yes", "true", "1"}
    return bool(value)

  return fallback


def _norm_name(value: str | None) -> str:
  """
  Normalize an identifier for physical matching.
  """
  return str(value or "").strip().lower()


def _dispose_if_possible(obj: Any) -> None:
  """
  Dispose or close an engine-like object when supported.
  """
  if obj is None:
    return

  for method_name in ("dispose", "close"):
    method = getattr(obj, method_name, None)
    if callable(method):
      try:
        method()
      except Exception:
        pass
      return
