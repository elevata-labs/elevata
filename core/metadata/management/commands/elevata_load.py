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

from typing import Any, Iterable
import json
import time
import logging
import os
import re
import uuid
import hashlib
from pathlib import Path
from collections import defaultdict
from django.utils.timezone import now
from django.core.management.base import BaseCommand, CommandError
from dataclasses import dataclass, replace

from metadata.architecture.scope import (
  dataset_keys_from_execution_items,
  split_dataset_key,
)
from metadata.architecture.diff import diff_architecture_states, column_reconciliation_reason
from metadata.architecture.execution_impact import ExecutionImpactSelection
from metadata.architecture.execution_run_plan import (
  ExecutionRunPlan, build_execution_plan_fingerprint,
  ExecutionRunPlanStore,
)
from metadata.architecture.execution_run_outcome import (
  write_execution_run_plan_step_outcome,
)
from metadata.architecture.execution_run_plan_state import (
  load_execution_run_plan_planned_state,
  validate_execution_run_plan_dataset_state,
  require_execution_run_plan_applied_binding, validate_scheduler_recorded_baseline,
)
from metadata.architecture.migration_planner import MigrationPlanner
from metadata.architecture.paths import resolve_architecture_artifact_context
from metadata.architecture.applied_state import (
  AppliedRetirementSelection, applied_dataset_keys, persist_applied_architecture_state,
  external_contract_needs_verification, is_external_ingestion_handoff,
)
from metadata.architecture.physical_state import (
  PhysicalArchitectureDiscoveryError, probe_managed_view, resolve_architecture_baseline,
  verify_initial_scoped_baseline, verify_external_raw_landing,
)
from metadata.architecture.service import ArchitectureStateService
from metadata.architecture.store import ArchitectureStateConflict, ArchitectureStateStore
from metadata.architecture.shadow_compare import (
  SCHEMA_OP_ACTION_TYPES,
  build_actual_schema_op_tokens_from_plan,
  build_expected_schema_op_tokens,
  compare_schema_op_tokens,
  format_schema_op_token,
  parse_schema_op_token,
  schema_op_token_for_action,
)

from metadata.config.profiles import load_profile
from metadata.config.targets import get_target_system
from metadata.models import TargetDataset
from metadata.rendering.dialects import get_active_dialect
from metadata.rendering.load_sql import (
  render_load_sql_for_target,
  build_load_run_summary,
  format_load_run_summary,
  render_controlled_reference_member_sql_for_target,
)
from metadata.rendering.load_planner import (
  LoadPlan, build_load_plan, effective_merge_delete_enabled,
)
from metadata.services.bizcore_merge_runtime import prepare_bizcore_merge, resolve_bizcore_load_contract
from metadata.services.atomic_merge import execute_atomic_merge, render_atomic_merge_preview
from metadata.rendering.placeholders import resolve_delta_cutoff_for_source_dataset
from metadata.intent.ingestion import resolve_ingest_mode
from metadata.ingestion.connectors import ingest_raw_for_source_dataset
from metadata.execution.load_graph import resolve_execution_order, resolve_execution_order_all
from metadata.execution.load_scope import LoadScopeError, resolve_partial_load_scope
from metadata.execution.executor import build_execution_plan, execute_plan, ExecutionPolicy
from metadata.execution.snapshot import (
  build_execution_snapshot,
  render_execution_snapshot_json,
  write_execution_snapshot_file,
)
from metadata.execution.load_run_snapshot_store import (
  build_load_run_snapshot_row,
  ensure_load_run_snapshot_table,
  ensure_load_run_snapshot_table_once,
  render_select_load_run_snapshot_json,
  fetch_one_value,
)
from metadata.execution.snapshot_diff import (
  diff_execution_snapshots,
  render_execution_snapshot_diff_text,
)
from metadata.materialization.policy import load_materialization_policy
from metadata.materialization.planner import build_materialization_plan
from metadata.materialization.applier import apply_materialization_plan
from metadata.materialization.external_raw import evolve_external_raw_landing
from metadata.materialization.logging import LOAD_RUN_SNAPSHOT_REGISTRY, build_load_run_log_row, ensure_load_run_log_table
from metadata.materialization.schema import ensure_target_schema
from metadata.materialization.migration_executor import build_materialization_from_migration_plan

from metadata.ingestion.connectors import engine_for_target
from metadata.services.calendar_runtime import (
  calendar_for_dataset, execute_calendar_dataset, prepare_calendar_runtime,
)

logger = logging.getLogger(__name__)


def _resolve_td_timestamp_best_effort(td: TargetDataset) -> str:
  """
  Best-effort last-changed marker for a TargetDataset.
  We intentionally support multiple attribute names because different projects
  use different audit field conventions.
  """
  for attr in ("updated_at", "modified_at", "last_modified", "changed_at", "created_at"):
    v = getattr(td, attr, None)
    if v:
      try:
        return v.isoformat()  # timezone-aware datetime
      except Exception:
        return str(v)
  return "<?>"


def _compute_execution_plan_fingerprint(target_datasets: Iterable[TargetDataset]) -> str:
  """Use the exact immutable execution fingerprint shared with the run planner."""
  return build_execution_plan_fingerprint(tuple(target_datasets))


def _fingerprint_for_execution_ids(execution_ids: list[int]) -> str:
  """
  Recompute the fingerprint from the DB for the given TargetDataset ids.
  This detects changes that happened after the plan was built.
  """
  qs = (
    TargetDataset.objects
    .select_related("target_schema")
    .filter(pk__in=execution_ids)
  )
  # Important: the queryset order is not guaranteed; the fingerprint sorts internally.
  return _compute_execution_plan_fingerprint(list(qs))


def _get_bool_env(name: str, default: bool) -> bool:
  """Read a boolean flag from the environment (supports true/false/1/0/yes/no)."""
  value = os.getenv(name)
  if value is None:
    return default
  value = value.strip().lower()
  if value in ("1", "true", "yes", "y", "on"):
    return True
  if value in ("0", "false", "no", "n", "off"):
    return False
  return default


def _get_arch_mode_env(default: str = "off") -> str:
  """
  Architecture guard mode (env-driven).

  Values:
    - off: disable guard (default)
    - compare: print migration plan preview + run shadow compare (best-effort)
    - enforce: like compare, but fail execute-runs when shadow compare finds mismatches

  This is intentionally env-driven so CI/Prod can switch modes without changing
  every CLI invocation.
  """
  v = (os.getenv("ELEVATA_ARCH_MODE") or "").strip().lower()
  if not v:
    return default
  if v in ("off", "0", "false", "no"):
    return "off"
  if v in ("compare", "plan", "preview", "debug"):
    return "compare"
  if v in ("enforce", "strict", "block"):
    return "enforce"
  return default


AUTO_PROVISION_SCHEMAS = _get_bool_env("ELEVATA_AUTO_PROVISION_SCHEMAS", True)
AUTO_PROVISION_TABLES = _get_bool_env("ELEVATA_AUTO_PROVISION_TABLES", True)
AUTO_PROVISION_META_LOG = _get_bool_env("ELEVATA_AUTO_PROVISION_META_LOG", True)
ALLOW_ORPHAN_MANAGED_SCHEMA_DEPENDENT_VIEW_DROP = _get_bool_env(
  "ELEVATA_ALLOW_ORPHAN_MANAGED_SCHEMA_DEPENDENT_VIEW_DROP",
  False,
)
META_SCHEMA_NAME = os.getenv("ELEVATA_META_SCHEMA_NAME", "meta")


@dataclass
class LoadRunRuntimeState:
  """Batch-scoped runtime state for idempotent best-effort provisioning."""

  meta_log_ensure_state: set[tuple[str, str]]
  schema_ensure_state: set[tuple[str, str]]
  load_run_snapshot_ensure_state: set[tuple[str, str]]
  materialization_schema_ensure_sql_state: set[str]

  @classmethod
  def empty(cls) -> "LoadRunRuntimeState":
    """Return a fresh state container for one load run."""
    return cls(
      meta_log_ensure_state=set(),
      schema_ensure_state=set(),
      load_run_snapshot_ensure_state=set(),
      materialization_schema_ensure_sql_state=set(),
    )


def _dialect_runtime_key(dialect, scope_name: str) -> tuple[str, str]:
  """Return a stable key for batch-scoped runtime ensure state."""
  dialect_key = str(
    getattr(dialect, "DIALECT_NAME", None)
    or getattr(dialect.__class__, "DIALECT_NAME", None)
    or dialect.__class__.__name__
  )
  return (dialect_key, str(scope_name))


def _ensure_load_run_log_table_for_batch(
  *,
  engine,
  dialect,
  meta_schema: str,
  auto_provision: bool,
  ensure_state: set[tuple[str, str]] | None = None,
) -> None:
  """
  Ensure meta.load_run_log at most once per batch/dialect/schema context.

  The underlying ensure function is intentionally best-effort and dialect-owned
  for SQL rendering. This wrapper only removes redundant orchestration calls.
  """
  if ensure_state is None:
    ensure_load_run_log_table(
      engine=engine,
      dialect=dialect,
      meta_schema=meta_schema,
      auto_provision=auto_provision,
    )
    return

  key = _dialect_runtime_key(dialect, meta_schema)
  if key in ensure_state:
    return

  ensure_load_run_log_table(
    engine=engine,
    dialect=dialect,
    meta_schema=meta_schema,
    auto_provision=auto_provision,
  )
  ensure_state.add(key)


def _ensure_target_schema_for_batch(
  *,
  engine,
  dialect,
  schema_name: str,
  auto_provision: bool,
  ensure_state: set[tuple[str, str]] | None = None,
) -> None:
  """
  Ensure a target schema at most once per batch/dialect/schema context.

  Schema creation remains dialect-rendered and idempotent. This helper only
  prevents repeated orchestration calls during one load run.
  """
  if ensure_state is None:
    ensure_target_schema(
      engine=engine,
      dialect=dialect,
      schema_name=schema_name,
      auto_provision=auto_provision,
    )
    return

  key = _dialect_runtime_key(dialect, schema_name)
  if key in ensure_state:
    return

  ensure_target_schema(
    engine=engine,
    dialect=dialect,
    schema_name=schema_name,
    auto_provision=auto_provision,
  )
  ensure_state.add(key)


def _write_execution_snapshot_file_best_effort(
  *,
  snapshot: dict[str, Any],
  snapshot_dir,
  batch_run_id: str,
  write_snapshot: bool,
  stdout=None,
  style=None,
  no_print: bool = False,
) -> None:
  """Persist the execution snapshot file without blocking the load run."""
  if not write_snapshot:
    return

  try:
    path = write_execution_snapshot_file(
      snapshot=snapshot,
      snapshot_dir=snapshot_dir,
      batch_run_id=batch_run_id,
    )
    if not no_print and stdout is not None:
      notice = getattr(style, "NOTICE", None) if style is not None else None
      message = f"Execution snapshot written: {path}"
      stdout.write(notice(message) if callable(notice) else message)
  except Exception:
    # Best-effort only: never block the run because of snapshot writing.
    pass


def _persist_load_run_snapshot_best_effort(
  *,
  engine,
  dialect,
  runtime_state: LoadRunRuntimeState,
  snapshot: dict[str, Any],
  batch_run_id: str,
  created_at,
  root_dataset_key: str,
  execute: bool,
  continue_on_error: bool,
  max_retries: int,
  had_error: bool | None,
  step_count: int,
  meta_schema: str = META_SCHEMA_NAME,
  auto_provision: bool = AUTO_PROVISION_META_LOG,
) -> None:
  """Persist meta.load_run_snapshot without blocking the load run."""
  if not execute or engine is None:
    return

  try:
    ensure_load_run_snapshot_table_once(
      engine=engine,
      dialect=dialect,
      meta_schema=meta_schema,
      auto_provision=auto_provision,
      ensure_state=runtime_state.load_run_snapshot_ensure_state,
    )

    snapshot_json = render_execution_snapshot_json(snapshot)

    row = build_load_run_snapshot_row(
      batch_run_id=batch_run_id,
      created_at=created_at,
      root_dataset_key=root_dataset_key,
      is_execute=bool(execute),
      continue_on_error=bool(continue_on_error),
      max_retries=int(max_retries),
      had_error=bool(had_error),
      step_count=int(step_count),
      snapshot_json=snapshot_json,
    )

    sql = dialect.render_insert_load_run_snapshot(
      meta_schema=meta_schema,
      values=row,
    )
    if sql:
      engine.execute(sql)

  except Exception:
    # Best-effort: must never block the run.
    pass


def _persist_orchestration_skip_rows_best_effort(
  *,
  engine,
  dialect,
  runtime_state: LoadRunRuntimeState,
  results: list[dict[str, object]],
  batch_run_id: str,
  target_system_name: str,
  profile_name: str,
  execute: bool,
  meta_schema: str = META_SCHEMA_NAME,
  auto_provision: bool = AUTO_PROVISION_META_LOG,
) -> None:
  """Persist orchestration-only skipped outcomes without blocking the load run."""
  if not execute or engine is None:
    return

  if not hasattr(dialect, "render_insert_load_run_log"):
    return

  try:
    _ensure_load_run_log_table_for_batch(
      engine=engine,
      dialect=dialect,
      meta_schema=meta_schema,
      auto_provision=auto_provision,
      ensure_state=runtime_state.meta_log_ensure_state,
    )

    for r in results:
      if r.get("status") != "skipped":
        continue
      if r.get("kind") not in (
        "blocked",
        "aborted",
        "impact_reuse",
      ):
        continue

      ds = str(r.get("dataset") or "")
      if "." not in ds:
        continue
      target_schema, target_dataset = ds.split(".", 1)

      load_run_id = str(r.get("load_run_id") or uuid.uuid4())
      fallback_timestamp = now()
      started_at = (
        r.get("started_at")
        or r.get("finished_at")
        or fallback_timestamp
      )
      finished_at = r.get("finished_at") or started_at

      values = build_load_run_log_row(
        batch_run_id=batch_run_id,
        load_run_id=load_run_id,
        target_schema=target_schema,
        target_dataset=target_dataset,
        target_system=target_system_name,
        profile=profile_name,
        run_kind="orchestration",
        mode="orchestration",
        handle_deletes=False,
        historize=False,
        started_at=started_at,
        finished_at=finished_at,
        render_ms=0.0,
        execution_ms=0.0,
        sql_length=0,
        rows_affected=None,
        status="skipped",
        error_message=str(r.get("message") or None),
        attempt_no=int(r.get("attempt_no") or 1),
        status_reason=str(r.get("status_reason") or None),
        blocked_by=str(r.get("blocked_by") or None),
      )

      log_insert_sql = dialect.render_insert_load_run_log(
        meta_schema=meta_schema,
        values=values,
      )
      if log_insert_sql:
        engine.execute(log_insert_sql)

  except Exception:
    # Best-effort: must never block execution due to meta logging inserts.
    pass


def _execution_summary_symbol(*, status: str, kind: str) -> str:
  """Return the CLI summary symbol for one execution result."""
  status_lc = (status or "").lower()
  kind_lc = (kind or "").lower()

  if status_lc in ("success", "dry_run"):
    return "✔"
  if status_lc == "blocked" and kind_lc == "preflight":
    return "⚠"
  if status_lc == "skipped" and kind_lc in ("blocked", "aborted"):
    return "⏸"
  if status_lc == "skipped":
    return "⏭"
  return "✖"


def _format_execution_summary_lines(result: dict[str, object]) -> list[str]:
  """Return deterministic CLI summary lines for one execution result."""
  status = str(result.get("status", "unknown"))
  kind = str(result.get("kind", "unknown"))
  ds = str(result.get("dataset", "unknown"))

  status_lc = (status or "").lower()
  kind_lc = (kind or "").lower()

  symbol = _execution_summary_symbol(status=status, kind=kind)
  line = f" {symbol} {ds:<35} {kind}"

  msg = result.get("message")
  if msg:
    # Shorten noisy preflight messages for readability.
    if status_lc == "blocked" and kind_lc == "preflight":
      if "UNSAFE_TYPE_DRIFT" in str(msg):
        line += " – blocked by UNSAFE_TYPE_DRIFT"
      else:
        line += " – blocked by schema preflight checks"
    else:
      line += f" – {msg}"

  lines = [line]
  refresh = result.get("consumer_key_refresh")
  if isinstance(refresh, dict):
    lines.append(
      f"     Consumer Key refresh: {refresh['status']}; "
      f"mappings={refresh.get('mapping_count', 0)}, "
      f"allocated={refresh.get('allocated_count', 0)}, "
      f"initialization_required={refresh.get('deferred_count', 0)}"
      f", published={refresh.get('published_mapping_count', 0)}"
    )

  if status_lc == "blocked" and kind_lc == "preflight":
    if msg and "UNSAFE_TYPE_DRIFT" in str(msg):
      lines.append("     hint: use --allow-type-alter to allow explicit narrowing/rebuild")

  return lines


def _first_failure_detail(results: list[dict[str, object]] | None) -> str | None:
  """Return a compact user-facing detail string for the first failing result."""
  for r in (results or []):
    status = str((r or {}).get("status") or "").lower()
    kind = str((r or {}).get("kind") or "").lower()
    if status in ("error", "exception") or (status == "blocked" and kind == "preflight"):
      ds = str((r or {}).get("dataset") or "").strip()
      msg = str((r or {}).get("message") or "").strip()
      if msg:
        return f"{ds}: {msg}" if ds else msg
  return None


def _raise_for_execution_failures(
  *,
  had_error: bool,
  continue_on_error: bool,
  results: list[dict[str, object]] | None,
) -> None:
  """Raise the same CommandError messages as the legacy inline failure block."""
  if not had_error:
    return

  statuses = [str((r or {}).get("status") or "") for r in (results or [])]
  kinds = [str((r or {}).get("kind") or "") for r in (results or [])]
  has_exception = any(s in ("error", "exception") for s in statuses)
  has_preflight_block = any((s == "blocked" and k == "preflight") for s, k in zip(statuses, kinds))
  detail = _first_failure_detail(results)

  if not continue_on_error:
    if has_exception:
      if detail:
        raise CommandError(f"Load execution failed: {detail}")
      raise CommandError("Load execution failed. See execution summary above for details.")

    if has_preflight_block:
      if detail:
        raise CommandError(f"Load blocked by preflight checks: {detail}")
      raise CommandError("Load blocked by preflight checks. See execution summary above for details.")
    if detail:
      raise CommandError(f"Load execution failed: {detail}")
    raise CommandError("Load execution failed. See execution summary above for details.")

  if has_exception:
    if detail:
      raise CommandError(f"One or more datasets failed during execution: {detail}")
    raise CommandError("One or more datasets failed during execution. See execution summary above for details.")

  if has_preflight_block:
    if detail:
      raise CommandError(f"One or more datasets were blocked by preflight checks: {detail}")
    raise CommandError("One or more datasets were blocked by preflight checks. See execution summary above for details.")
  if detail:
    raise CommandError(f"One or more datasets failed during execution: {detail}")
  raise CommandError("One or more datasets failed during execution. See execution summary above for details.")


def _target_table_exists_for_ensure(
  *,
  dialect,
  td,
  exec_engine=None,
) -> bool | None:
  """
  Return whether the target table already exists, when the dialect can tell.

  This is intentionally best-effort. A None return keeps the previous
  conservative auto-provisioning behavior.
  """
  inspect = getattr(dialect, "introspect_table", None)
  if not callable(inspect):
    return None

  schema = getattr(td, "target_schema", None)
  schema_name = (
    getattr(schema, "schema_name", None)
    or getattr(schema, "short_name", None)
  )
  table_name = getattr(td, "target_dataset_name", None)

  if not schema_name or not table_name:
    return None
  
  exists = getattr(dialect, "table_exists", None)
  if callable(exists):
    try:
      value = exists(
        schema_name=schema_name,
        table_name=table_name,
        introspection_engine=None,
        exec_engine=exec_engine,
      )
      if value is not None:
        return bool(value)
    except TypeError:
      try:
        value = exists(
          schema=schema_name,
          table=table_name,
          exec_engine=exec_engine,
        )
        if value is not None:
          return bool(value)
      except TypeError:
        pass
    except Exception:
      pass

  try:
    info = inspect(
      schema_name=schema_name,
      table_name=table_name,
      introspection_engine=None,
      exec_engine=exec_engine,
    )
  except TypeError:
    try:
      info = inspect(
        schema=schema_name,
        table=table_name,
        exec_engine=exec_engine,
      )
    except TypeError:
      return None
  except Exception:
    return None

  if not isinstance(info, dict):
    return None

  if "table_exists" in info:
    return bool(info.get("table_exists"))

  if "exists" in info:
    return bool(info.get("exists"))

  return None


def ensure_target_table(
  engine,
  dialect,
  td,
  auto_provision: bool,
  *,
  debug: bool = False,
  stdout=None,
  style=None,
) -> None:
  """
  Ensure the physical target table exists in the warehouse.

  Safe to call multiple times. Does nothing when auto_provision is False
  or when the dialect does not implement the required helper.
  """
  if not auto_provision:
    return

  if not hasattr(dialect, "render_create_table_if_not_exists"):
    return

  table_exists = _target_table_exists_for_ensure(
    dialect=dialect,
    td=td,
    exec_engine=engine,
  )

  dataset_key = (
    f"{getattr(getattr(td, 'target_schema', None), 'short_name', '?')}."
    f"{getattr(td, 'target_dataset_name', '?')}"
  )

  if table_exists is True:
    if debug and stdout is not None:
      message = f"-- Ensure target table skipped: {dataset_key} already exists"
      notice = getattr(style, "NOTICE", None) if style is not None else None
      stdout.write(notice(message) if callable(notice) else message)
    return

  ddl = dialect.render_create_table_if_not_exists(td)
  if not ddl:
    return

  if debug and stdout is not None:
    message = f"-- Ensure target table DDL: {dataset_key}\n{ddl}"
    notice = getattr(style, "NOTICE", None) if style is not None else None
    stdout.write(notice(message) if callable(notice) else message)

  engine.execute(ddl)


def _norm_physical_column_name(name: str) -> str:
  """
  Normalize physical column names for deterministic drift checks.
  """
  return str(name or "").strip().strip('"').strip("`").strip("[]").lower()


def _merge_materialization_steps(
  *,
  physical_steps,
  migration_steps,
) -> list:
  """Merge safe physical reconciliation with migration-driven steps.

  ENSURE_SCHEMA, ADD_COLUMN, RENAME_COLUMN and RENAME_DATASET are metadata-driven,
  non-destructive reconciliation steps discovered from the actual target. They
  remain applicable when recorded Architecture State is already ahead of the
  physical target and the MigrationPlan therefore contains no matching action.
  Destructive and type-changing operations remain MigrationPlan-driven.
  """
  preserve_ops = {"ENSURE_SCHEMA", "ADD_COLUMN", "RENAME_COLUMN", "RENAME_DATASET"}
  candidates = [
    step
    for step in (physical_steps or [])
    if getattr(step, "op", None) in preserve_ops
  ] + list(migration_steps or [])

  merged = []
  seen = set()
  for step in candidates:
    key = (
      getattr(step, "op", None),
      str(getattr(step, "sql", "") or "").strip(),
    )
    if key in seen:
      continue
    seen.add(key)
    merged.append(step)
  return merged


def _schema_op_tokens_already_applied(
  *,
  warnings,
  actions,
) -> set[str]:
  """Return schema-op tokens whose approved intent is already physical.

  Migration materialization is intentionally idempotent. When an approved
  RENAME_COLUMN or ADD_COLUMN has already reached the physical table, the
  migration executor emits SCHEMA_ACTION_ALREADY_APPLIED instead of duplicate
  DDL. Shadow compare must treat that warning as fulfilled architecture intent.
  """
  warning_texts = [
    str(warning)
    for warning in (warnings or [])
    if str(warning).startswith("SCHEMA_ACTION_ALREADY_APPLIED:")
  ]
  if not warning_texts:
    return set()

  out: set[str] = set()
  for action in (actions or []):
    action_type = str(getattr(action, "action_type", "") or "")
    dataset_key = str(getattr(action, "dataset_key", "") or "")
    marker = ""

    if action_type == "RENAME_COLUMN":
      old_name = str(getattr(action, "previous_column_name", "") or "")
      new_name = str(getattr(action, "column_name", "") or "")
      if dataset_key and old_name and new_name:
        marker = (
          "SCHEMA_ACTION_ALREADY_APPLIED: RENAME_COLUMN requested by MigrationPlan "
          f"for {dataset_key}.{old_name} -> {new_name},"
        )
    elif action_type == "ADD_COLUMN":
      column_name = str(getattr(action, "column_name", "") or "")
      if dataset_key and column_name:
        marker = (
          "SCHEMA_ACTION_ALREADY_APPLIED: ADD_COLUMN requested by MigrationPlan "
          f"for {dataset_key}.{column_name},"
        )

    if not marker or not any(marker in warning for warning in warning_texts):
      continue

    token = schema_op_token_for_action(action)
    if token:
      out.add(token)

  return out


def _active_target_column_names(td) -> list[str]:
  """
  Return active target column names in metadata order.
  """
  cols_obj = getattr(td, "target_columns", None)
  if cols_obj is None:
    return []

  try:
    qs = cols_obj.filter(active=True)
    if hasattr(qs, "order_by"):
      qs = qs.order_by("ordinal_position", "id")
    cols = list(qs)
  except Exception:
    try:
      cols = [c for c in list(cols_obj) if getattr(c, "active", True)]
      cols.sort(key=lambda c: (getattr(c, "ordinal_position", 0) or 0, getattr(c, "id", 0) or 0))
    except Exception:
      return []

  names: list[str] = []
  seen: set[str] = set()
  duplicates: list[str] = []
  for c in cols:
    name = str(getattr(c, "target_column_name", "") or "").strip()
    if not name:
      continue
    norm = _norm_physical_column_name(name)
    if norm in seen:
      duplicates.append(name)
      continue
    seen.add(norm)
    names.append(name)

  if duplicates:
    dataset_key = (
      f"{getattr(getattr(td, 'target_schema', None), 'short_name', '?')}."
      f"{getattr(td, 'target_dataset_name', '?')}"
    )
    raise CommandError(
      f"Metadata validation failed for {dataset_key}: duplicate active target columns: "
      f"{', '.join(sorted(set(duplicates)))}."
    )

  return names


def _introspect_target_table_for_guard(*, dialect, td, exec_engine=None) -> dict[str, Any] | None:
  """
  Return physical target table metadata for execution guard checks.

  Unsupported or unavailable introspection returns None so legacy/test dialects
  are not blocked accidentally. Dialects with reliable exec_engine-backed
  introspection should return a dict without a debug fallback marker.
  """
  inspect = getattr(dialect, "introspect_table", None)
  if not callable(inspect):
    return None

  schema = getattr(td, "target_schema", None)
  schema_name = (
    getattr(schema, "schema_name", None)
    or getattr(schema, "short_name", None)
  )
  table_name = getattr(td, "target_dataset_name", None)
  if not schema_name or not table_name:
    return None

  try:
    info = inspect(
      schema_name=schema_name,
      table_name=table_name,
      introspection_engine=None,
      exec_engine=exec_engine,
      debug_plan=True,
    )
  except TypeError:
    try:
      info = inspect(
        schema=schema_name,
        table=table_name,
        exec_engine=exec_engine,
      )
    except TypeError:
      return None
  except Exception:
    return None

  if not isinstance(info, dict):
    return None

  actual_cols = dict(info.get("actual_cols_by_norm_name") or {})

  # Base SQLAlchemy fallback with no usable introspection engine reports debug
  # information. Treat that as unsupported instead of blocking every dialect.
  if info.get("debug") and not bool(info.get("table_exists")) and not actual_cols:
    return None

  return info


def validate_physical_schema_before_load(
  *,
  td,
  dialect,
  exec_engine,
  debug: bool = False,
  stdout=None,
  style=None,
) -> None:
  """
  Fail closed when recorded metadata/state is ahead of the physical target.

  This guard intentionally does not repair drift. Schema changes must remain
  MigrationPlan-driven; this check only prevents generated load SQL from running
  against stale physical tables after partial/aborted executions.
  """
  desired_names = _active_target_column_names(td)
  if not desired_names:
    return

  schema = getattr(td, "target_schema", None)
  dataset_key = (
    f"{getattr(schema, 'short_name', '?')}."
    f"{getattr(td, 'target_dataset_name', '?')}"
  )
  schema_name = (
    getattr(schema, "schema_name", None)
    or getattr(schema, "short_name", None)
    or "?"
  )
  table_name = getattr(td, "target_dataset_name", "?")

  info = _introspect_target_table_for_guard(
    dialect=dialect,
    td=td,
    exec_engine=exec_engine,
  )
  if info is None:
    return

  actual_cols = dict(info.get("actual_cols_by_norm_name") or {})
  actual_norm_names = {_norm_physical_column_name(n) for n in actual_cols.keys() if n}

  if not bool(info.get("table_exists")):
    raise CommandError(
      f"Physical schema drift detected for {dataset_key}: physical table "
      f"{schema_name}.{table_name} does not exist. Recorded architecture state "
      "or metadata is ahead of the physical target. Run a controlled migration "
      "or reconcile the target before executing loads."
    )

  missing = [
    name
    for name in desired_names
    if _norm_physical_column_name(name) not in actual_norm_names
  ]

  if missing:
    raise CommandError(
      f"Physical schema drift detected for {dataset_key}: missing physical columns: "
      f"{', '.join(missing)}. Recorded architecture state or metadata is ahead "
      "of the physical target. Run a controlled migration/repair or reconcile "
      "the target before executing loads."
    )

  if debug and stdout is not None:
    message = f"-- Physical schema guard passed: {dataset_key}"
    notice = getattr(style, "NOTICE", None) if style is not None else None
    stdout.write(notice(message) if callable(notice) else message)


def _dataset_key_for_target_dataset(td) -> str:
  """
  Return the canonical architecture dataset key for a TargetDataset-like object.
  """
  return (
    f"{getattr(getattr(td, 'target_schema', None), 'short_name', '?')}."
    f"{getattr(td, 'target_dataset_name', '?')}"
  )


def _validate_controlled_merge_delete_policy(
  *, execution_order, impact_decisions, expected_keys,
) -> None:
  """Reject a load whose effective merge delete scope differs from its preview."""
  actual_keys = frozenset(
    _dataset_key_for_target_dataset(td) for td in execution_order
    if effective_merge_delete_enabled(
      td,
      impact_decision=(impact_decisions or {}).get(_dataset_key_for_target_dataset(td)),
    )
  )
  if actual_keys != frozenset(expected_keys):
    raise CommandError(
      "Merge delete policy changed after execution preview. Refresh Architecture Control."
    )


def _resolve_execution_impact_decisions(
  *,
  selection: ExecutionImpactSelection | None,
  execution_order: list[TargetDataset],
) -> dict[str, str] | None:
  """
  Validate an internal Architecture Control selection against load planning.
  """
  if selection is None:
    return None

  if not isinstance(selection, ExecutionImpactSelection):
    raise CommandError(
      "Invalid internal Execution Impact Selection contract."
    )

  execution_dataset_keys = tuple(
    _dataset_key_for_target_dataset(target_dataset)
    for target_dataset in execution_order
  )
  if selection.dataset_keys != execution_dataset_keys:
    raise CommandError(
      "Execution Impact Selection is stale: its dataset order does not match "
      "the resolved elevata_load execution order."
    )

  return {
    dataset_key: decision
    for dataset_key, decision in selection.dataset_decisions
  }


def _validate_execution_run_plan_options(
  *,
  run_plan_path: str | None,
  execute: bool,
  all_datasets: bool,
  partial_load_name: str | None = None,
  no_deps: bool,
  no_plan_guard: bool,
  execution_impact_selection: object | None,
) -> None:
  """
  Validate the public scheduler-step command contract.

  One external scheduler task executes exactly one dataset from a larger
  immutable run plan. The task therefore uses --no-deps while the shared
  run plan retains the complete dependency-aware execution scope.
  """
  if not str(run_plan_path or "").strip():
    return

  if not execute:
    raise CommandError(
      "Execution Run Plan mode requires --execute."
    )

  if all_datasets:
    raise CommandError(
      "Execution Run Plan mode executes one scheduler step at a time "
      "and cannot be combined with --all."
    )

  if partial_load_name:
    raise CommandError(
      "Execution Run Plan mode executes one scheduler-managed dataset step at "
      "a time and cannot be combined with --partial-load."
    )

  if not no_deps:
    raise CommandError(
      "Execution Run Plan mode requires --no-deps because dependencies "
      "are coordinated by the external scheduler."
    )

  if no_plan_guard:
    raise CommandError(
      "Execution Run Plan mode cannot disable the execution plan guard."
    )

  if execution_impact_selection is not None:
    raise CommandError(
      "Execution Run Plan mode cannot be combined with an internal "
      "Execution Impact Selection."
    )


def _load_execution_run_plan(
  path: str | Path,
) -> ExecutionRunPlan:
  """
  Load and validate one public Execution Run Plan.
  """
  try:
    return ExecutionRunPlanStore(
      base_path=Path("."),
    ).load_path(path)
  except ValueError as exc:
    raise CommandError(str(exc)) from exc


def _load_execution_run_plan_planned_state(
  *,
  run_plan_path: str | Path,
  plan: ExecutionRunPlan,
):
  """
  Load the immutable planned Architecture State for one scheduler step.
  """
  try:
    state = load_execution_run_plan_planned_state(
      run_plan_path=run_plan_path,
      plan=plan,
    )
    require_execution_run_plan_applied_binding(plan=plan, planned_state=state)
    return state
  except ValueError as exc:
    raise CommandError(str(exc)) from exc


def _persist_execution_run_plan_step_outcome(
  *,
  run_plan_path: str | Path,
  plan: ExecutionRunPlan,
  dataset_key: str,
  result: dict[str, object],
  had_error: bool,
  recorded_at,
) -> Path:
  """
  Persist one scheduler-step outcome as required execution evidence.

  Unlike warehouse logging and direct-run snapshots, this artifact is not
  best-effort. A distributed scheduler step must not finish without recording
  the result consumed by the later batch finalizer.
  """
  if not isinstance(plan, ExecutionRunPlan):
    raise CommandError(
      "Invalid Execution Run Plan step outcome contract."
    )

  if not str(run_plan_path or "").strip():
    raise CommandError(
      "Execution Run Plan step outcome requires a Run Plan path."
    )

  try:
    return write_execution_run_plan_step_outcome(
      run_plan_path=run_plan_path,
      plan=plan,
      dataset_key=dataset_key,
      result=result,
      had_error=bool(had_error),
      recorded_at=recorded_at,
    )
  except (OSError, TypeError, ValueError) as exc:
    raise CommandError(
      "Execution Run Plan step outcome could not be persisted: "
      f"{exc}"
    ) from exc


def _resolve_execution_run_plan_step_decisions(
  *,
  plan: ExecutionRunPlan,
  planned_architecture_state,
  profile_name: str,
  target_system_short: str,
  execution_order: list[TargetDataset],
) -> dict[str, str]:
  """
  Validate one distributed scheduler step and return its impact decision.
  """
  if not isinstance(plan, ExecutionRunPlan):
    raise CommandError(
      "Invalid Execution Run Plan contract."
    )

  runtime_mismatches: list[str] = []
  if plan.profile_name != str(profile_name):
    runtime_mismatches.append(
      f"profile {plan.profile_name!r} != {str(profile_name)!r}"
    )
  if plan.target_system_short != str(target_system_short):
    runtime_mismatches.append(
      "target system "
      f"{plan.target_system_short!r} != "
      f"{str(target_system_short)!r}"
    )

  if runtime_mismatches:
    raise CommandError(
      "Execution Run Plan runtime does not match elevata_load: "
      + "; ".join(runtime_mismatches)
      + "."
    )

  if len(execution_order) != 1:
    raise CommandError(
      "Execution Run Plan scheduler steps must resolve exactly one "
      "TargetDataset."
    )

  selected_dataset_key = _dataset_key_for_target_dataset(
    execution_order[0]
  )

  try:
    service = ArchitectureStateService()
    if execution_order[0].target_schema.short_name == "serving":
      service.state_store = ArchitectureStateStore(context=resolve_architecture_artifact_context(
        profile_name=profile_name, target_system_short=target_system_short))
    current_dataset_state = service.build_dataset_state(execution_order[0])
    validate_execution_run_plan_dataset_state(
      plan=plan,
      planned_state=planned_architecture_state,
      dataset_key=selected_dataset_key,
      current_dataset_state=current_dataset_state,
    )
  except ValueError as exc:
    raise CommandError(str(exc)) from exc
  try:
    decision = plan.decision_for_dataset(
      selected_dataset_key
    )
  except KeyError as exc:
    raise CommandError(
      "Dataset is not part of the Execution Run Plan: "
      f"{selected_dataset_key}"
    ) from exc

  return {
    selected_dataset_key: decision,
  }


def _resolve_execution_scope_dataset_keys(
  *,
  execution_order: list[TargetDataset],
  execution_run_plan: ExecutionRunPlan | None,
) -> set[str]:
  """
  Return the complete controlled execution scope for materialization safety.

  Direct elevata_load calls use their locally resolved execution order.
  Distributed scheduler tasks execute only one local step, but retain the
  complete immutable run-plan scope so managed dependent views may be dropped
  only when a later task in the same controlled run will recreate them.
  """
  if execution_run_plan is not None:
    return set(execution_run_plan.dataset_keys)

  return {
    _dataset_key_for_target_dataset(target_dataset)
    for target_dataset in execution_order
  }


def _effective_materialization_for_target_dataset(td) -> str:
  """
  Return the effective materialization type for a TargetDataset-like object.
  """
  schema = getattr(td, "target_schema", None)
  mat = (
    getattr(td, "materialization_type", None)
    or getattr(schema, "default_materialization_type", None)
    or "table"
  )
  return str(mat or "table").strip().lower()


def _is_view_target_dataset(td) -> bool:
  """
  Return True when a TargetDataset is managed as a view.
  """
  return _effective_materialization_for_target_dataset(td) == "view"


def _managed_downstream_view_keys_from_lineage(td) -> set[str]:
  """
  Return managed downstream view dataset keys derived from elevata lineage.

  This is an advisory managed-scope signal. The physical database dependency
  graph remains the source of truth for objects that actually block DROP TABLE.
  """
  try:
    downstream = (
      TargetDataset.objects
      .select_related("target_schema")
      .filter(input_links__upstream_target_dataset=td, input_links__active=True)
      .distinct()
    )
  except Exception:
    return set()

  out: set[str] = set()
  for candidate in downstream:
    if _is_view_target_dataset(candidate):
      out.add(_dataset_key_for_target_dataset(candidate))
  return out


def _norm_dependency_identifier(value: str) -> str:
  """
  Normalize physical object identifiers for managed-dependency matching.
  """
  s = str(value or "").strip().strip('"').strip("`").strip("[]")
  return " ".join(s.lower().split())


def _schema_matches_physical_name(schema, schema_name: str) -> bool:
  """
  Return True if a TargetSchema matches a physical dependency schema name.
  """
  wanted = _norm_dependency_identifier(schema_name)
  return wanted in {
    _norm_dependency_identifier(getattr(schema, "schema_name", "")),
    _norm_dependency_identifier(getattr(schema, "short_name", "")),
  }


def _managed_view_name_candidates(td) -> set[str]:
  """
  Return current and former physical names for a managed view dataset.
  """
  names = {str(getattr(td, "target_dataset_name", "") or "").strip()}
  former = getattr(td, "former_names", None) or []
  if isinstance(former, (list, tuple, set)):
    names.update(str(v or "").strip() for v in former if str(v or "").strip())
  return {name for name in names if name}


def _managed_view_dataset_for_physical_view(
  *,
  schema_name: str,
  view_name: str,
  upstream_td=None,
):
  """
  Resolve a physical dependent view to a managed TargetDataset, if possible.

  Matching is intentionally metadata-owned:
  - current TargetDataset.target_dataset_name
  - TargetDataset.former_names for renamed physical views
  - as a final safe fallback, a single downstream managed view from lineage
    in the same physical schema.
  """
  if not schema_name or not view_name:
    return None

  all_candidates = (
    TargetDataset.objects
    .select_related("target_schema")
    .filter(active=True)
  )

  schema_candidates = [
    candidate
    for candidate in all_candidates
    if _schema_matches_physical_name(getattr(candidate, "target_schema", None), schema_name)
    and _is_view_target_dataset(candidate)
  ]

  wanted_name = _norm_dependency_identifier(view_name)
  name_matches = [
    candidate
    for candidate in schema_candidates
    if wanted_name in {
      _norm_dependency_identifier(name)
      for name in _managed_view_name_candidates(candidate)
    }
  ]
  if len(name_matches) == 1:
    return name_matches[0]
  if len(name_matches) > 1:
    return None

  # Last-resort safety net for legacy/friendly physical view names: if exactly
  # one managed downstream view in the same physical schema depends on the table,
  # treat the physical dependency as managed and drop only that physical view.
  if upstream_td is not None:
    lineage_matches = []
    for candidate in schema_candidates:
      try:
        is_downstream = candidate.input_links.filter(
          upstream_target_dataset=upstream_td,
          active=True,
        ).exists()
      except Exception:
        is_downstream = False
      if is_downstream:
        lineage_matches.append(candidate)

    if len(lineage_matches) == 1:
      return lineage_matches[0]

  return None


def _has_managed_view_schema_candidate(schema_name: str) -> bool:
  """
  Return True when the physical schema contains managed view metadata.

  This is used only to distinguish truly external dependencies from orphaned
  physical views in an elevata-managed view schema. Orphans remain blocked by
  default; they can only be dropped with an explicit cleanup flag.
  """
  if not schema_name:
    return False

  try:
    candidates = (
      TargetDataset.objects
      .select_related("target_schema")
      .filter(active=True)
    )
  except Exception:
    return False

  for candidate in candidates:
    if (
      _schema_matches_physical_name(getattr(candidate, "target_schema", None), schema_name)
      and _is_view_target_dataset(candidate)
    ):
      return True
  return False


def _format_orphan_dependent_view_cleanup(
  *,
  label: str,
  sql: str | None,
) -> str:
  """
  Return a compact diagnostic label for an orphaned dependent view.
  """
  if sql:
    return f"{label} (cleanup SQL: {sql})"
  return label


def _introspect_dependent_views_for_full_refresh(*, dialect, td, exec_engine) -> list[dict[str, str]]:
  """
  Return physical views depending on a table when the dialect supports it.
  """
  inspect = getattr(dialect, "introspect_dependent_views", None)
  if not callable(inspect):
    return []

  schema = getattr(td, "target_schema", None)
  schema_name = (
    getattr(schema, "schema_name", None)
    or getattr(schema, "short_name", None)
  )
  table_name = getattr(td, "target_dataset_name", None)
  if not schema_name or not table_name:
    return []

  try:
    rows = inspect(
      schema_name=schema_name,
      table_name=table_name,
      exec_engine=exec_engine,
    )
  except TypeError:
    try:
      rows = inspect(
        schema=schema_name,
        table=table_name,
        exec_engine=exec_engine,
      )
    except TypeError:
      return []
  except Exception:
    return []

  out: list[dict[str, str]] = []
  for row in rows or []:
    if isinstance(row, dict):
      dep_schema = str(row.get("schema") or row.get("dependent_schema") or "").strip()
      dep_name = str(row.get("name") or row.get("view") or row.get("dependent_name") or "").strip()
      dep_type = str(row.get("type") or row.get("dependent_type") or "view").strip().lower()
    else:
      try:
        dep_schema = str(row[0] or "").strip()
        dep_name = str(row[1] or "").strip()
        dep_type = str(row[2] or "view").strip().lower() if len(row) > 2 else "view"
      except Exception:
        continue

    if not dep_schema or not dep_name:
      continue
    out.append({
      "schema": dep_schema,
      "name": dep_name,
      "type": dep_type or "view",
    })

  return out


def _render_drop_dependent_view_sql(*, dialect, schema_name: str, view_name: str, dependent_type: str) -> str | None:
  """
  Render dialect-owned DROP VIEW DDL for a managed dependent view.
  """
  renderer = getattr(dialect, "render_drop_view_if_exists", None)
  if not callable(renderer):
    return None

  materialized = str(dependent_type or "").lower() in ("materialized_view", "materialized view", "m")

  try:
    return renderer(
      schema=schema_name,
      view=view_name,
      materialized=materialized,
      cascade=False,
    )
  except TypeError:
    try:
      return renderer(
        schema=schema_name,
        view=view_name,
        cascade=False,
      )
    except TypeError:
      return None


def drop_managed_dependent_views_before_full_refresh(
  *,
  td,
  dialect,
  exec_engine,
  execution_dataset_keys: set[str] | None,
  debug: bool = False,
  stdout=None,
  style=None,
) -> None:
  """
  Drop managed dependent views before a full-refresh table recreate.

  Some platforms, especially PostgreSQL, block DROP TABLE when views depend on
  that table. elevata must not use CASCADE because it may remove unmanaged
  objects. Instead, only managed views that are part of the current controlled
  execution scope are dropped explicitly; their own dataset execution recreates
  them later.
  """
  dependent_views = _introspect_dependent_views_for_full_refresh(
    dialect=dialect,
    td=td,
    exec_engine=exec_engine,
  )
  if not dependent_views:
    return

  dataset_key = _dataset_key_for_target_dataset(td)
  lineage_view_keys = _managed_downstream_view_keys_from_lineage(td)
  managed_to_drop: list[tuple[dict[str, str], str]] = []
  orphaned_managed_schema_to_drop: list[tuple[dict[str, str], str]] = []
  unmanaged: list[str] = []
  orphaned_managed_schema: list[str] = []
  out_of_scope: list[str] = []
  unsupported: list[str] = []

  for dep in dependent_views:
    dep_schema = dep["schema"]
    dep_name = dep["name"]
    dep_type = dep.get("type") or "view"
    label = f"{dep_schema}.{dep_name}"

    view_td = _managed_view_dataset_for_physical_view(
      schema_name=dep_schema,
      view_name=dep_name,
      upstream_td=td,
    )
    if view_td is None:
      # The physical view lives in a schema where elevata manages views, but
      # current metadata cannot resolve this exact physical object by current
      # name, former_names, or lineage. Treat this as an orphaned physical
      # managed-schema artifact, not as a managed view that can be recreated.
      if _has_managed_view_schema_candidate(dep_schema):
        cleanup_sql = _render_drop_dependent_view_sql(
          dialect=dialect,
          schema_name=dep_schema,
          view_name=dep_name,
          dependent_type=dep_type,
        )
        if ALLOW_ORPHAN_MANAGED_SCHEMA_DEPENDENT_VIEW_DROP and cleanup_sql:
          orphaned_managed_schema_to_drop.append((dep, cleanup_sql))
        else:
          orphaned_managed_schema.append(_format_orphan_dependent_view_cleanup(
            label=label,
            sql=cleanup_sql,
          ))
        continue

      unmanaged.append(label)
      continue

    view_key = _dataset_key_for_target_dataset(view_td)
    if execution_dataset_keys is None or view_key not in execution_dataset_keys:
      out_of_scope.append(f"{label} ({view_key})")
      continue

    sql = _render_drop_dependent_view_sql(
      dialect=dialect,
      schema_name=dep_schema,
      view_name=dep_name,
      dependent_type=dep_type,
    )
    if not sql:
      unsupported.append(f"{label} ({view_key})")
      continue

    managed_to_drop.append((dep, sql))

  if orphaned_managed_schema:
    raise CommandError(
      f"Full refresh dependency blocked for {dataset_key}: orphaned physical "
      f"dependent view(s) exist in managed view schema(s): {', '.join(orphaned_managed_schema)}. "
      "These objects are not represented by current TargetDataset metadata, "
      "former_names, or active lineage, so elevata cannot recreate them after "
      "DROP TABLE. Clean them up explicitly, or set "
      "ELEVATA_ALLOW_ORPHAN_MANAGED_SCHEMA_DEPENDENT_VIEW_DROP=true for a "
      "controlled managed-schema orphan cleanup run."
    )

  if unmanaged:
    raise CommandError(
      f"Full refresh dependency blocked for {dataset_key}: unmanaged physical "
      f"dependent view(s) exist: {', '.join(unmanaged)}. Refusing DROP TABLE "
      "without CASCADE. Remove or manage those dependencies before executing."
    )

  if out_of_scope:
    raise CommandError(
      f"Full refresh dependency blocked for {dataset_key}: managed dependent "
      f"view(s) are not part of the current execution scope: {', '.join(out_of_scope)}. "
      "Run a scope that includes the dependent views so they can be recreated."
    )

  if unsupported:
    raise CommandError(
      f"Full refresh dependency blocked for {dataset_key}: dialect cannot render "
      f"DROP VIEW for managed dependent view(s): {', '.join(unsupported)}."
    )

  for dep, sql in orphaned_managed_schema_to_drop:
    dep_schema = dep["schema"]
    dep_name = dep["name"]
    if stdout is not None and not debug:
      message = (
        f"-- Full refresh dependency handling: dropping orphaned managed-schema "
        f"dependent view {dep_schema}.{dep_name} before recreating {dataset_key}"
      )
      warning = getattr(style, "WARNING", None) if style is not None else None
      stdout.write(warning(message) if callable(warning) else message)
    elif debug and stdout is not None:
      message = (
        f"-- Full refresh dependency handling: DROP orphaned managed-schema view "
        f"before recreate {dep_schema}.{dep_name}\n{sql}"
      )
      notice = getattr(style, "NOTICE", None) if style is not None else None
      stdout.write(notice(message) if callable(notice) else message)
    exec_engine.execute(sql)

  for dep, sql in managed_to_drop:
    dep_schema = dep["schema"]
    dep_name = dep["name"]
    view_td = _managed_view_dataset_for_physical_view(
      schema_name=dep_schema,
      view_name=dep_name,
      upstream_td=td,
    )
    view_key = _dataset_key_for_target_dataset(view_td) if view_td is not None else f"{dep_schema}.{dep_name}"
    lineage_note = "lineage-managed" if view_key in lineage_view_keys else "managed"
    if stdout is not None and not debug:
      message = (
        f"-- Full refresh dependency handling: dropping {lineage_note} "
        f"dependent view {dep_schema}.{dep_name} before recreating {dataset_key}"
      )
      warning = getattr(style, "WARNING", None) if style is not None else None
      stdout.write(warning(message) if callable(warning) else message)
    elif debug and stdout is not None:
      message = (
        f"-- Full refresh dependency handling: DROP VIEW before recreate "
        f"{dep_schema}.{dep_name}\n{sql}"
      )
      notice = getattr(style, "NOTICE", None) if style is not None else None
      stdout.write(notice(message) if callable(notice) else message)
    exec_engine.execute(sql)


def recreate_managed_table_for_full_refresh(
  *, td, dialect, exec_engine, execution_dataset_keys,
  debug=False, stdout=None, style=None, require_drop_create=False,
):
  """Recreate a managed table using the existing scoped dependency handling.

  Explicit history resets require both DDL statements before any mutation.
  Ordinary full refresh retains its existing legacy dialect fallback.
  """
  if require_drop_create:
    if not AUTO_PROVISION_TABLES:
      raise CommandError("History reset requires automatic table provisioning (DROP/CREATE).")
    render_drop = getattr(dialect, "render_drop_table_if_exists", None)
    render_create = getattr(dialect, "render_create_table_if_not_exists", None)
    if not callable(render_drop) or not callable(render_create):
      raise CommandError("Dialect does not support history DROP/CREATE.")
    drop_sql = render_drop(
      schema=td.target_schema.schema_name, table=td.target_dataset_name, cascade=False,
    )
    create_sql = render_create(td)
    if not all(isinstance(sql, str) and sql.strip() for sql in (drop_sql, create_sql)):
      raise CommandError("Dialect cannot render history DROP/CREATE.")

  # Only managed dependent views in the existing execution scope may be
  # dropped by the ordinary dependency guard. Never use CASCADE.
  drop_managed_dependent_views_before_full_refresh(
    td=td, dialect=dialect, exec_engine=exec_engine,
    execution_dataset_keys=execution_dataset_keys, debug=debug, stdout=stdout, style=style,
  )

  if require_drop_create:
    exec_engine.execute(drop_sql)
    exec_engine.execute(create_sql)
  elif hasattr(dialect, "render_drop_table_if_exists"):
    drop_sql = dialect.render_drop_table_if_exists(
      schema=td.target_schema.schema_name, table=td.target_dataset_name, cascade=False,
    )
    if drop_sql:
      exec_engine.execute(drop_sql)
    ensure_target_table(
      engine=exec_engine, dialect=dialect, td=td, auto_provision=AUTO_PROVISION_TABLES,
    )
  else:
    # Preserve the ordinary full-refresh fallback for older dialects.
    trunc_sql = dialect.render_truncate_table(
      schema=td.target_schema.schema_name, table=td.target_dataset_name,
    )
    exec_engine.execute(trunc_sql)


def _looks_like_cross_system_sql(sql: str, target_schema: str, *, applied_mapping_relations=()) -> bool:
  """
  Heuristic: detect SQL that likely references non-target objects.

  We only inspect schema-qualified objects in FROM / JOIN clauses to avoid
  false positives from alias.column expressions in SELECT lists.
  """
  if not sql:
    return False

  tgt = (target_schema or "").strip().strip('"').strip("[").strip("]").lower()

  allowed_schemas = {
    tgt,
    "raw",
    "stage",
    "rawcore",
    "bizcore",
    "meta",
    "information_schema",
    "pg_catalog",
    "duckdb",
    "main",
    "sys",  # MSSQL system schema
    "dbo",  # common MSSQL default schema (harmless)
  }

  # Match FROM/JOIN <schema>.<table> (quoted or unquoted)
  # Examples:
  #   FROM raw.raw_aw1_product AS s
  #   JOIN [raw].[raw_aw1_product] s
  #   FROM "raw"."raw_aw1_product"
  from_join_pattern = re.compile(
    r"""
    \b(?:from|join)\s+
    (?:
      (?:"(?P<s1>[^"]+)"|\[(?P<s2>[^\]]+)\]|(?P<s3>[A-Za-z_][A-Za-z0-9_]*))
    )
    \s*\.\s*
    (?:
      "(?P<t1>[^"]+)"|\[(?P<t2>[^\]]+)\]|(?P<t3>[A-Za-z_][A-Za-z0-9_]*)
    )
    """,
    re.IGNORECASE | re.VERBOSE,
  )

  allowed_mappings = {(schema.casefold(), table.casefold()) for schema, table in applied_mapping_relations}
  for m in from_join_pattern.finditer(sql):
    schema = (m.group("s1") or m.group("s2") or m.group("s3") or "").strip().lower()
    table = (m.group("t1") or m.group("t2") or m.group("t3") or "").strip().lower()
    if schema and schema not in allowed_schemas and (schema, table) not in allowed_mappings:
      return True

  return False

def _render_literal_for_dialect(dialect, value):
  # prefer dialect.render_literal if available
  fn = getattr(dialect, "render_literal", None)
  if callable(fn):
    return fn(value)
  return dialect.literal(value)

def apply_runtime_placeholders(
  sql: str,
  *,
  dialect,
  load_run_id: str,
  load_timestamp,
  delta_cutoff=None,
) -> str:
  if not sql:
    return sql

  ts_sql = _render_literal_for_dialect(dialect, load_timestamp)
  id_sql = _render_literal_for_dialect(dialect, load_run_id)

  sql = re.sub(r"\{\{\s*load_timestamp\s*\}\}", ts_sql, sql)
  sql = re.sub(r"\{\s*load_timestamp\s*\}", ts_sql, sql)

  sql = re.sub(r"\{\{\s*load_run_id\s*\}\}", id_sql, sql)
  sql = re.sub(r"\{\s*load_run_id\s*\}", id_sql, sql)

  if delta_cutoff is not None:
    cutoff_sql = _render_literal_for_dialect(dialect, delta_cutoff)
    # Support both "{{ DELTA_CUTOFF }}" and "{ DELTA_CUTOFF }"
    sql = re.sub(r"\{\{\s*DELTA_CUTOFF\s*\}\}", cutoff_sql, sql)
    sql = re.sub(r"\{\s*DELTA_CUTOFF\s*\}", cutoff_sql, sql)

  return sql

def should_truncate_before_load(td, load_plan) -> bool:
  """
  Decide whether we should truncate the target object before running the load SQL.

  Rules:
  - Never truncate views (materialization_type=view).
  - Never truncate RAW (ingestion semantics).
  - Never truncate *_hist datasets (SCD2 incremental semantics).
  - Truncate only for "full" mode table-like materializations.
  """
  schema = getattr(td, "target_schema", None)
  schema_short = getattr(schema, "short_name", None)
  ds_name = getattr(td, "target_dataset_name", "") or ""

  # Materialization: dataset overrides schema default; fallback is "table"
  mat = (
    getattr(td, "materialization_type", None)
    or getattr(schema, "default_materialization_type", None)
    or "table"
  )

  # Calendar owns its explicit Initialize/Rebuild. The generic full refresh
  # must never drop its table or any dependent Serving views.
  if getattr(td, 'calendar_definition', None) is not None:
    return False

  # Views are never truncated
  if mat == "view":
    return False

  # RAW is ingested, not truncated via SQL
  if schema_short == "raw":
    return False

  # Hist datasets are incremental/SCD2 by definition
  if schema_short == "rawcore" and isinstance(ds_name, str) and ds_name.endswith("_hist"):
    return False

  mode = getattr(load_plan, "mode", None)

  # Only full refresh truncates
  return mode == "full" and mat in ("table", "incremental")

def _execution_impact_forces_full_rebuild(
  *,
  td,
  impact_decision: str | None,
) -> bool:
  """
  Return whether a bound impact decision requires full-rebuild load semantics.

  RAW ingestion, views and rawcore history datasets keep their dedicated
  runtime behavior.
  """
  if impact_decision != "FULL_REBUILD":
    return False

  schema = getattr(td, "target_schema", None)
  schema_short = getattr(schema, "short_name", None)
  dataset_name = str(getattr(td, "target_dataset_name", "") or "")
  materialization = (
    getattr(td, "materialization_type", None)
    or getattr(schema, "default_materialization_type", None)
    or "table"
  )

  if schema_short == "raw":
    return False
  if schema_short == "rawcore" and dataset_name.endswith("_hist"):
    return False

  return materialization in {"table", "incremental"}


def _apply_execution_impact_to_load_plan(
  *,
  td,
  load_plan,
  impact_decision: str | None,
):
  """
  Bind the immutable Execution Impact decision to effective load semantics.
  """
  if not _execution_impact_forces_full_rebuild(
    td=td,
    impact_decision=impact_decision,
  ):
    return load_plan

  try:
    return replace(
      load_plan,
      mode="full",
      handle_deletes=False,
    )
  except TypeError:
    return LoadPlan(
      mode="full",
      handle_deletes=False,
      historize=bool(getattr(load_plan, "historize", False)),
    )


def resolve_single_source_dataset_for_raw(target_dataset):
  """
  RAW datasets must have exactly one SourceDataset input.
  """
  inputs = list(target_dataset.input_links.select_related("source_dataset", "upstream_target_dataset"))
  src = [i.source_dataset for i in inputs if i.source_dataset is not None]

  if len(src) != 1:
    raise ValueError(
      f"RAW dataset '{target_dataset.target_dataset_name}' must have exactly one SourceDataset input, "
      f"but found {len(src)}."
    )
  return src[0]


def _ensure_new_target_before_schema_evolution(
  *, td, dataset_key, migration_plan, is_full_refresh, engine, dialect,
  schema_ensure_state, stdout, style, debug_materialization,
) -> bool:
  """Provision an explicitly approved new table before its column evolution.

  Existing tables use the regular MigrationPlan evolution path. A missing
  physical table is created only when the plan explicitly contains CREATE_DATASET
  for this dataset; a missing object alone is never authorization to create it.
  Returns True only when the new physical table was provisioned here.
  """
  if is_full_refresh or migration_plan is None:
    return False
  authorized = any(
    getattr(action, "action_type", None) == "CREATE_DATASET"
    and getattr(action, "dataset_key", None) == dataset_key
    and getattr(action, "strategy", None) == "CREATE_TABLE"
    for action in (getattr(migration_plan, "actions", None) or ())
  )
  if not authorized:
    return False

  physical_exists = _target_table_exists_for_ensure(
    dialect=dialect, td=td, exec_engine=engine,
  )
  if physical_exists is True:
    return False
  if physical_exists is None:
    raise CommandError(
      f"Cannot determine whether {dataset_key} exists before initial "
      "schema evolution; refusing speculative CREATE TABLE / ALTER TABLE."
    )
  if not AUTO_PROVISION_TABLES:
    raise CommandError(
      f"Initial materialization of {dataset_key} requires automatic target "
      "table provisioning, but AUTO_PROVISION_TABLES is disabled."
    )
  
  _ensure_target_schema_for_batch(
    engine=engine,
    dialect=dialect,
    schema_name=td.target_schema.schema_name,
    auto_provision=AUTO_PROVISION_SCHEMAS,
    ensure_state=schema_ensure_state,
  )
  ensure_target_table(
    engine=engine,
    dialect=dialect,
    td=td,
    auto_provision=AUTO_PROVISION_TABLES,
    debug=debug_materialization,
    stdout=stdout,
    style=style,
  )
  if _target_table_exists_for_ensure(
    dialect=dialect, td=td, exec_engine=engine,
  ) is not True:
    raise CommandError(
      f"Initial provisioning did not establish physical table {dataset_key}; "
      "approved column evolution cannot proceed."
    )
  return True


def _plan_did_provision(plan) -> bool:
  """
  Return True only if the materialization plan contains steps that actually
  change/provision a table (rename/add/alter/etc.). ENSURE_SCHEMA alone must
  not suppress ensure_target_table().
  """
  steps = list(getattr(plan, "steps", None) or [])
  if not steps:
    return False
  # ENSURE_SCHEMA is intentionally ignored (schema DDL only)
  return any(getattr(s, "op", None) not in (None, "ENSURE_SCHEMA") for s in steps)


def _controlled_rebuild_raw_failure(*, dataset_key, load_run_id, exc):
  # Use an unsuccessful dataset outcome, not CommandError's "blocked"
  # preflight status. The existing executor propagates "error" to every
  # dependent step, even with continue_on_error enabled, without a retry.
  return {
    "status": "error",
    "kind": "ingestion" if dataset_key.startswith("raw.") else "preflight",
    "dataset": dataset_key,
    "message": str(exc),
    "status_reason": "controlled_rebuild_raw_validation",
    "load_run_id": load_run_id,
  }


# NOTE:
# This function intentionally encapsulates the full lifecycle of a single dataset execution
# (rendering, execution, logging, result normalization).
# It may be split into smaller helpers in a future release once execution semantics stabilize.
def run_single_target_dataset(
  *,
  stdout,
  style,
  target_dataset: TargetDataset,
  target_system,
  target_system_engine,
  profile,
  dialect,
  execute: bool,
  no_print: bool,
  debug_plan: bool,
  debug_materialization: bool = False,
  batch_run_id: str,
  load_run_id: str | None = None,
  load_plan_override=None,
  impact_decision: str | None = None,
  chunk_size: int = 5000,
  attempt_no: int = 1,
  no_type_changes: bool = False,
  fail_on_type_drift: bool = False,
  allow_type_alter: bool = False,
  initialize_calendar: bool = False,
  migration_plan=None,
  execution_dataset_keys: set[str] | None = None,
  meta_log_ensure_state: set[tuple[str, str]] | None = None,
  schema_ensure_state: set[tuple[str, str]] | None = None,
  load_run_snapshot_ensure_state: set[tuple[str, str]] | None = None,
  materialization_schema_ensure_sql_state: set[str] | None = None,
  controlled_rebuild_raw_execution=None,
  controlled_rebuild_dataset_execution=None,
  expected_serving_state=None,
) -> dict[str, object]:
  """
  Execute or render exactly one dataset.

  Returns a normalized result dict for the execution summary:
    {
      "status": "success" | "error" | "dry_run" | "skipped",
      "kind": "ingestion" | "sql",
      "dataset": "schema.dataset",
      "message": optional[str],
      "rows_affected": optional[int],
      "load_run_id": str,
    }
  """
  td = target_dataset
  td = TargetDataset.objects.select_related("target_schema").prefetch_related("target_columns").get(pk=td.pk)

  dataset_key = f"{td.target_schema.short_name}.{td.target_dataset_name}"
  mat = getattr(td, "materialization_type", None) or getattr(td.target_schema, "default_materialization_type", None) or "table"
  serving_bindings = None
  if td.target_schema.short_name == "serving":
    # Bind exactly the selected target's published fields, regardless of
    # current Semantic Layer demand. Re-read after earlier owner loads.
    from metadata.architecture.physical_state import verify_applied_consumer_key_view
    from metadata.services.consumer_key_serving_preview import resolve_applied_serving_dataset
    from metadata.services.consumer_key_allocation import verify_duckdb_applied_consumer_keys
    context = resolve_architecture_artifact_context(profile_name=profile.name,
      target_system_short=target_system.short_name)
    store = ArchitectureStateStore(context=context)
    try:
      operational, serving_bindings = resolve_applied_serving_dataset(
        dataset=td, dialect=dialect, state_store=store)
      if expected_serving_state is not None and operational.fingerprint != expected_serving_state.fingerprint:
        raise ValueError("Applied Serving contract changed after planning. Refresh Architecture Control.")
      if serving_bindings and mat != "view":
        raise ValueError("Published Consumer Keys require a managed view.")
      if execute and mat == "view":
        verify_applied_consumer_key_view(target_dataset=td, dialect=dialect,
          exec_engine=target_system_engine, operational=operational)
      if execute and serving_bindings:
        try:
          evidence = verify_duckdb_applied_consumer_keys(dialect=dialect, engine=target_system_engine,
            target_system_short=target_system.short_name, profile_name=profile.name,
            mapping_keys={item["mapping_key"] for item in serving_bindings})
        except Exception as exc:
          raise ValueError(f"Applied Consumer Key mapping verification stopped ({type(exc).__name__}).") from None
        if evidence["status"] != "no_changes":
          raise ValueError("Applied Consumer Key mappings must be verified and current before re-rendering.")
    except ValueError as exc:
      raise CommandError(str(exc)) from exc
    except Exception as exc:
      raise CommandError(f"Applied Consumer Key Serving verification stopped ({type(exc).__name__}).") from None
  calendar_definition = calendar_for_dataset(td)
  if initialize_calendar and calendar_definition is None:
    raise CommandError('--initialize-calendar requires a generated Bizcore Calendar dataset.')

  # Treat rawcore *_hist datasets as table-like for provisioning, regardless of mat.
  # They must exist physically because SCD2 SQL starts with UPDATE/INSERT against the hist table.
  schema_short = getattr(getattr(td, "target_schema", None), "short_name", None)
  ds_name = getattr(td, "target_dataset_name", "") or ""
  is_hist = bool(
    schema_short == "rawcore" and isinstance(ds_name, str) and ds_name.endswith("_hist")
  )  

  # Per-dataset load_run_id (nested under batch_run_id)
  if load_run_id is None:
    load_run_id = str(uuid.uuid4())

  if controlled_rebuild_dataset_execution is not None:
    from metadata.architecture.controlled_rebuild_dataset_execution import (
      ControlledRebuildDatasetExecution, ControlledRebuildDatasetExecutionError,
    )
    if not execute or not isinstance(controlled_rebuild_dataset_execution, ControlledRebuildDatasetExecution):
      raise ControlledRebuildDatasetExecutionError("Controlled dataset execution requires an active execute-mode guard.")
    if (controlled_rebuild_raw_execution is not None
        and controlled_rebuild_raw_execution is not controlled_rebuild_dataset_execution.raw_execution):
      raise ControlledRebuildDatasetExecutionError("Controlled dataset and RAW execution evidence differ.")
    controlled_rebuild_dataset_execution.check_active_attempt(
      target_dataset=td, load_run_id=load_run_id, impact_decision=impact_decision,
      profile=profile, target_system=target_system, engine=target_system_engine, batch_run_id=batch_run_id,
    )
    controlled_rebuild_raw_execution = controlled_rebuild_dataset_execution.raw_execution

  if controlled_rebuild_raw_execution is not None:
    from metadata.architecture.controlled_rebuild_raw_execution import ControlledRebuildRawExecutionError

    if not execute:
      raise CommandError("Controlled Rebuild RAW validation requires actual execution.")
    try:
      controlled_rebuild_raw_execution.check_context(
        profile=profile, target_system=target_system,
        engine=target_system_engine, batch_run_id=batch_run_id,
      )
      controlled_rebuild_raw_execution.require_raw_inputs(dataset_key)
    except ControlledRebuildRawExecutionError as exc:
      return _controlled_rebuild_raw_failure(dataset_key=dataset_key, load_run_id=load_run_id, exc=exc)

  # --- RAW datasets -------------------------------------------------
  if td.target_schema.short_name == "raw":
    if not execute:
      if not no_print:
        stdout.write("")
        stdout.write(style.NOTICE(
          "-- RAW datasets are ingested. Use --execute to run ingestion (extract + load)."
        ))
      return {
        "status": "dry_run",
        "kind": "ingestion",
        "dataset": dataset_key,
        "message": "raw_ingestion_dry_run",
        "load_run_id": load_run_id,
      }

    try:
      result = execute_raw_via_ingestion(
        target_dataset=td,
        target_system=target_system,
        profile=profile,
        chunk_size=chunk_size,
        batch_run_id=batch_run_id,
        load_run_id=load_run_id,
        target_system_engine=target_system_engine,
        meta_log_ensure_state=meta_log_ensure_state,
        schema_ensure_state=schema_ensure_state,
        load_run_snapshot_ensure_state=load_run_snapshot_ensure_state,
        **({"controlled_rebuild_raw_execution": controlled_rebuild_raw_execution}
           if controlled_rebuild_raw_execution is not None else {}),
      )
    except Exception as exc:
      if controlled_rebuild_raw_execution is None or not isinstance(exc, ControlledRebuildRawExecutionError):
        raise
      return _controlled_rebuild_raw_failure(dataset_key=dataset_key, load_run_id=load_run_id, exc=exc)

    if not no_print:
      src_sql = (result or {}).get("source_sql")
      if src_sql:
        stdout.write("")
        stdout.write(style.NOTICE(f"-- Dataset: {dataset_key}"))
        stdout.write(style.NOTICE(f"-- Profile: {profile.name}"))
        stdout.write(style.NOTICE(f"-- Target system: {target_system.short_name} (type={target_system.type})"))
        stdout.write(style.NOTICE("-- Source extraction SQL:"))
        stdout.write("")
        stdout.write(src_sql)
        stdout.write("")
      stdout.write(style.NOTICE(f"[OK] {dataset_key}: RAW ingestion result: {result}"))

    # Normalize ingestion outcome (best-effort: ingest_raw_relational already returns status)
    status = (result or {}).get("status", "success")
    msg = (result or {}).get("reason") or None

    coverage = (
      controlled_rebuild_raw_execution.evidence_for(dataset_key)
      if controlled_rebuild_raw_execution is not None else None
    )
    return {
      "status": "success" if status == "success" else status,
      "kind": "ingestion",
      **({"raw_rebuild_coverage": coverage.to_dict()} if coverage is not None else {}),
      "dataset": dataset_key,
      "message": msg,
      "rows_affected": (result or {}).get("rows_affected"),
      "load_run_id": (result or {}).get("load_run_id", load_run_id),
      "status_reason": msg if status == "skipped" else None,
    }

  # --- Non-RAW: build load plan & render SQL -----------------------
  # Generated Calendar has append-style load semantics even when its metadata
  # default is full. Explicit Initialize and Architecture FULL_REBUILD remain
  # deliberate rebuild requests, executed inside the same dataset load step.
  load_plan = (LoadPlan(mode="append") if calendar_definition is not None
    else (load_plan_override or build_load_plan(td)))
  load_plan = _apply_execution_impact_to_load_plan(
    td=td,
    load_plan=load_plan,
    impact_decision=impact_decision,
  )
  atomic_merge_plan = None
  atomic_source_sql = None
  if td.target_schema.short_name == "bizcore" and getattr(td, "incremental_strategy", None) == "merge":
    if load_plan.mode == "merge":
      atomic_source_sql, atomic_merge_plan = prepare_bizcore_merge(td, dialect)
      if bool(load_plan.handle_deletes) != atomic_merge_plan.delete_missing:
        raise CommandError("Bizcore merge plan is inconsistent with the configured delete contract.")
      if execute and (getattr(target_system_engine, "dialect_name", None) != atomic_merge_plan.dialect_name or
          not any(getattr(target_system_engine, capability, False) is True for capability in
                  ("supports_atomic_merge", "supports_native_merge", "supports_scripted_merge"))):
        raise CommandError("Bizcore merge requires a matching supported execution engine.")
      if execute and _looks_like_cross_system_sql(atomic_source_sql, td.target_schema.schema_name):
        raise CommandError("Bizcore merge source references objects outside the allowed target schemas.")
      if re.search(r"\{\{?\s*DELTA_CUTOFF\s*\}?\}", atomic_source_sql):
        raise CommandError("Bizcore full-source merge does not support DELTA_CUTOFF.")
    elif _execution_impact_forces_full_rebuild(td=td, impact_decision=impact_decision):
      resolve_bizcore_load_contract(td)
    else:
      raise CommandError("Configured Bizcore merge cannot be replaced without an authorized full rebuild.")
  calendar_rebuild = bool(initialize_calendar or impact_decision == 'FULL_REBUILD')
  is_full_refresh = False if calendar_definition is not None else should_truncate_before_load(td, load_plan)
  did_materialization_provision = False
  mat_policy = None

  if debug_plan and not no_print:
    stdout.write(style.NOTICE(f"-- LoadPlan debug for {dataset_key}: {load_plan}"))

  summary = build_load_run_summary(td, dialect, load_plan)

  logger.info(
    "elevata_load dataset starting",
    extra={
      "batch_run_id": batch_run_id,
      "load_run_id": load_run_id,
      "target_dataset_id": getattr(td, "id", None),
      "target_dataset_name": td.target_dataset_name,
      "target_schema": td.target_schema.short_name,
      "profile": profile.name,
      "target_system": target_system.short_name,
      "target_system_type": target_system.type,
      "dialect": dialect.__class__.__name__,
      "execute": execute,
      "impact_decision": impact_decision,
      "load_mode": summary.get("mode"),
      "load_handle_deletes": summary.get("handle_deletes"),
      "load_historize": summary.get("historize"),
    },
  )

  # ------------------------------------------------------------------
  # Materialization (DDL) must happen BEFORE SQL rendering
  # ------------------------------------------------------------------
  if execute and mat in ("table", "incremental"):
    mat_policy = load_materialization_policy()
    mat_policy = replace(mat_policy, debug_plan=bool(debug_plan))
    # CLI can only enable; never override env/policy from True -> False.
    if allow_type_alter:
      mat_policy = replace(mat_policy, allow_type_alter=True)

    if AUTO_PROVISION_TABLES and schema_short in mat_policy.sync_schema_shorts:
      # Strict mode: schema ops must be driven by MigrationPlan intent.
      # We allow "ensure exists" later (ensure_target_table), but we do not allow
      # planner-derived schema evolution without an explicit migration_plan.
      if migration_plan is None:
        raise CommandError(
          f"Internal error: missing migration_plan for deterministic materialization ({dataset_key}). "
          "Schema evolution must be driven by Architecture MigrationPlan."
        )

      # Introspection: Databricks should prefer exec_engine-based introspection
      # to respect Unity Catalog session context (USE CATALOG).
      target_sa_engine = None
      if (target_system.type or "").lower() != "databricks":
        target_sa_engine = engine_for_target(
          target_short_name=target_system.short_name,
          system_type=target_system.type,
        )

      if debug_materialization and not no_print:
        # Guard debug output when SQLAlchemy introspection engine is intentionally disabled.
        db = ""
        if target_sa_engine is not None and getattr(target_sa_engine, "url", None) is not None:
          try:
            db = target_sa_engine.url.database or ""
          except Exception:
            db = ""
        stdout.write(style.NOTICE(
          f"-- Introspection engine: {'sqlalchemy' if target_sa_engine is not None else 'exec_engine_only'}"
        ))
        stdout.write(style.NOTICE(
          f"-- Introspection DB absolute: {os.path.abspath(db)}"
        ))
        stdout.write(style.NOTICE(
          f"-- Execution engine: {target_system.short_name} type={target_system.type}"
        ))

      # CREATE_DATASET is an explicit, approved MigrationPlan action. For
      # non-full-refresh loads the target must exist before approved ADD_COLUMN
      # actions can be applied. A full refresh already has its own DROP+CREATE.
      _ensure_new_target_before_schema_evolution(
        td=td,
        dataset_key=dataset_key,
        migration_plan=migration_plan,
        is_full_refresh=is_full_refresh,
        engine=target_system_engine,
        dialect=dialect,
        schema_ensure_state=schema_ensure_state,
        stdout=None if no_print else stdout,
        style=style,
        debug_materialization=debug_materialization,
      )

      plan = build_materialization_plan(
        td=td,
        introspection_engine=target_sa_engine,
        exec_engine=target_system_engine,
        dialect=dialect,
        policy=mat_policy,
      )

      # Schema evolution steps follow MigrationPlan intent (dialect renders SQL).
      mig_res = build_materialization_from_migration_plan(
        td=td,
        dataset_key=dataset_key,
        migration_plan=migration_plan,
        dialect=dialect,
        policy=mat_policy,
        introspection_engine=target_sa_engine,
        exec_engine=target_system_engine,
        is_full_refresh=is_full_refresh,
      )
      plan.steps = _merge_materialization_steps(
        physical_steps=getattr(plan, "steps", None),
        migration_steps=mig_res.steps,
      )
      if mig_res.warnings:
        plan.warnings = list(getattr(plan, "warnings", None) or []) + list(mig_res.warnings)
      if mig_res.blocking_errors:
        plan.blocking_errors = list(getattr(plan, "blocking_errors", None) or []) + list(mig_res.blocking_errors)
      if mig_res.requires_rebuild:
        try:
          setattr(plan, "requires_rebuild", True)
        except Exception:
          pass

      effective_allow_type_alter = bool(getattr(mat_policy, "allow_type_alter", False))

      # Full refresh will DROP+CREATE later (recreate), so column-level DDL is redundant and can be risky
      # across dialects (e.g., SQL Server does not support "ADD COLUMN").
      # Keep only schema ensure + dataset rename (rename helps us target the right object name).
      if is_full_refresh:
        keep_ops = {"ENSURE_SCHEMA", "RENAME_DATASET"}
        plan.steps = [s for s in plan.steps if getattr(s, "op", None) in keep_ops]

      # do NOT dispose yet - hist_plan uses the same engine below

      # ------------------------------------------------------------------
      # Preflight: deterministic drift findings before applying DDL
      # ------------------------------------------------------------------
      type_drift_warnings = [
        w for w in (plan.warnings or [])
        if str(w).startswith("TYPE_DRIFT:")
      ]

      if type_drift_warnings and not no_print:
        stdout.write(style.WARNING(
          f"-- Preflight: type drift detected for {dataset_key} "
          f"({len(type_drift_warnings)} column(s))."
        ))
        for w in type_drift_warnings:
          stdout.write(style.WARNING(f"-- Preflight warning: {w}"))

      # For full refresh (recreate), type drift is informational only: the table will be rebuilt.
      type_drift_warnings_for_block = [] if is_full_refresh else type_drift_warnings

      # If type changes are disabled, do not execute ALTER/rebuild steps.
      # We block deterministically on any drift.
      if no_type_changes:
        # Remove type-evolution DDL steps from the plan to guarantee no changes happen.
        # This covers ALTER_COLUMN_TYPE and the rebuild ops planned for widening in the planner.
        drop_ops = {
          "ALTER_COLUMN_TYPE",
          "DROP_TABLE_IF_EXISTS",
          "CREATE_TABLE",
          "INSERT_SELECT",
          "DROP_TABLE",
          "RENAME_TABLE",
        }
        plan.steps = [s for s in (plan.steps or []) if getattr(s, "op", None) not in drop_ops]

        if type_drift_warnings_for_block:
          raise CommandError(
            f"Preflight blocked for {dataset_key}: type drift detected but schema evolution is disabled "
            f"(--no-type-changes). Remove --no-type-changes to allow safe widening remediation."
          )

      # Decide whether to block deterministically.
      # - fail_on_type_drift: blocks on ANY drift
      # - default: block on narrowing/incompatible drift (unless allow_type_alter)
      if type_drift_warnings_for_block:
        if fail_on_type_drift:
          raise CommandError(f"Preflight blocked for {dataset_key}: type drift detected (--fail-on-type-drift).")

        if not effective_allow_type_alter:
          lossy = []
          for w in type_drift_warnings_for_block:
            s = str(w)
            m = re.search(r"kind=([a-z_]+)", s)
            kind = (m.group(1) if m else "").strip().lower()
            if kind in ("narrowing", "incompatible"):
              lossy.append(s)
          if lossy:
            raise CommandError(
              f"Preflight blocked for {dataset_key}: narrowing/incompatible type drift detected. "
              "Apply schema evolution (ALTER/rebuild) or override with --allow-type-alter "
              "(or set ELEVATA_ALLOW_TYPE_ALTER=true)."
            )

      # ------------------------------------------------------------------
      # allow-type-alter override:
      # The planner marks narrowing/incompatible drift as blocking (UNSAFE_TYPE_DRIFT).
      # If the user explicitly allows unsafe drift, do not block on those findings.
      # The database may still reject the DDL (e.g., VARCHAR length shrink), which
      # will surface as an execution error instead of a preflight block.
      # ------------------------------------------------------------------
      if effective_allow_type_alter and plan.blocking_errors:
        plan.blocking_errors = [
          e for e in (plan.blocking_errors or [])
          if not str(e).startswith("UNSAFE_TYPE_DRIFT:")
        ]

      # For full refresh (recreate), unsafe type drift is not blocking:
      # the table will be dropped and created with the desired schema anyway.
      # Keep other blocking errors (e.g., missing schema/table metadata) intact.
      if is_full_refresh and plan.blocking_errors:
        plan.blocking_errors = [
          e for e in (plan.blocking_errors or [])
          if not (
            str(e).startswith("UNSAFE_TYPE_DRIFT:")
            or str(e).startswith("UNSUPPORTED_TYPE_EVOLUTION:")
          )
        ]

      # Blocking planner errors should fail deterministically before any DDL/SQL execution.
      if plan.blocking_errors:
        if not no_print:
          for e in plan.blocking_errors:
            stdout.write(style.ERROR(f"-- Preflight blocked: {e}"))
        msg = "; ".join([str(e) for e in plan.blocking_errors])
        raise CommandError(f"Preflight blocked for {dataset_key}: {msg}")

      if debug_materialization and not no_print:
        stdout.write(style.NOTICE(
          f"-- Materialization debug: dataset={dataset_key} "
          f"steps={len(plan.steps)} warnings={len(plan.warnings)} blocking={len(plan.blocking_errors)} "
          f"planner_file={build_materialization_plan.__code__.co_filename} "
          f"has_render_add_column={hasattr(dialect, 'render_add_column')}"
        ))
        for w in plan.warnings:
          stdout.write(style.WARNING(f"-- Materialization warning: {w}"))
        for e in plan.blocking_errors:
          stdout.write(style.ERROR(f"-- Materialization blocked: {e}"))
        for s in plan.steps:
          stdout.write(style.WARNING(f"-- Materialization step: {s.op}: {s.sql}"))

      # Minimal notice for destructive DDL, so "silent" auto-cleanups don't surprise users.
      # This keeps output compact while still surfacing critical operations.
      if not no_print and (not debug_materialization):
        destructive_ops = {"DROP_COLUMN", "DROP_TABLE", "DROP_TABLE_IF_EXISTS"}
        destructive_steps = [s for s in (plan.steps or []) if getattr(s, "op", None) in destructive_ops]

        if destructive_steps:
          verb = "Executing" if execute else "Would execute"
          items = []
          for s in destructive_steps[:3]:
            op = str(getattr(s, "op", "") or "")
            sql = str(getattr(s, "sql", "") or "")
            if op == "DROP_COLUMN":
              m = re.search(r"\bdrop\s+column\s+([^\s;]+)", sql, flags=re.IGNORECASE)
              col = (m.group(1) if m else "").strip().strip("`").strip('"').strip("[]")
              items.append(f"DROP_COLUMN {col}" if col else "DROP_COLUMN")
            else:
              items.append(op)

          more = "" if len(destructive_steps) <= 3 else f" (+{len(destructive_steps) - 3} more)"
          stdout.write(style.WARNING(
            f"-- Materialization: {verb} destructive DDL ({len(destructive_steps)} step(s)) "
            f"for {dataset_key}: {', '.join(items)}{more}"
          ))

      apply_kwargs = {
        "plan": plan,
        "exec_engine": target_system_engine,
      }
      if materialization_schema_ensure_sql_state is not None:
        apply_kwargs["ensure_schema_sql_state"] = materialization_schema_ensure_sql_state
      apply_materialization_plan(**apply_kwargs)
      # Treat "materialization provisioned table" as: any step that touches the table itself.
      # ENSURE_SCHEMA alone does NOT provision the table.
      did_materialization_provision = _plan_did_provision(plan)

      # --------------------------------------------------------------
      # rawcore _hist structural sync (DDL only), even if user runs base only
      # --------------------------------------------------------------
      try:
        schema_short_local = td.target_schema.short_name
        historize_enabled = bool(getattr(td, "historize", False))

        if (
          schema_short_local == "rawcore"
          and historize_enabled
          and isinstance(ds_name, str)
          and not ds_name.endswith("_hist")
        ):
          hist_td = None
          lineage_key = getattr(td, "lineage_key", None)
          if lineage_key:
            hist_td = (
              TargetDataset.objects
              .filter(target_schema__short_name="rawcore", lineage_key=lineage_key, target_dataset_name__endswith="_hist")
              .exclude(pk=td.pk)
              .first()
            )
          if hist_td is None:
            # Fallback: by convention
            hist_td = (
              TargetDataset.objects
              .filter(target_schema__short_name="rawcore", target_dataset_name=f"{ds_name}_hist")
              .first()
            )

          if hist_td is not None:
            hist_key = f"{hist_td.target_schema.short_name}.{hist_td.target_dataset_name}"

            # A historized rawcore base dataset can reference its companion
            # *_hist table inside its generated load SQL. The materialization
            # planner owns schema evolution, but central provisioning owns
            # missing-table creation. Ensure the companion relation exists
            # before the base load SQL can reference it.
            try:
              ensure_target_table(
                engine=target_system_engine,
                dialect=dialect,
                td=hist_td,
                auto_provision=AUTO_PROVISION_TABLES,
                debug=debug_materialization,
                stdout=stdout,
                style=style,
              )
            except Exception as exc:
              raise CommandError(
                f"Hist companion provisioning failed for {dataset_key}: "
                f"{hist_key}: {exc}"
              ) from exc

            hist_plan = build_materialization_plan(
              td=hist_td,
              introspection_engine=target_sa_engine,
              exec_engine=target_system_engine,
              dialect=dialect,
              policy=mat_policy,
            )

            if migration_plan is not None:
              mig_res = build_materialization_from_migration_plan(
                td=hist_td,
                dataset_key=hist_key,
                migration_plan=migration_plan,
                dialect=dialect,
                policy=mat_policy,
                introspection_engine=target_sa_engine,
                exec_engine=target_system_engine,
                is_full_refresh=False,
              )
              hist_plan.steps = _merge_materialization_steps(
                physical_steps=getattr(hist_plan, "steps", None),
                migration_steps=mig_res.steps,
              )
              if mig_res.warnings:
                hist_plan.warnings = list(getattr(hist_plan, "warnings", None) or []) + list(mig_res.warnings)
              if mig_res.blocking_errors:
                hist_plan.blocking_errors = list(getattr(hist_plan, "blocking_errors", None) or []) + list(mig_res.blocking_errors)
              if mig_res.requires_rebuild:
                try:
                  setattr(hist_plan, "requires_rebuild", True)
                except Exception:
                  pass

            # Apply the same type-change disabling policy to hist plans as well.
            if no_type_changes:
              drop_ops = {
                "ALTER_COLUMN_TYPE",
                "DROP_TABLE_IF_EXISTS",
                "CREATE_TABLE",
                "INSERT_SELECT",
                "DROP_TABLE",
                "RENAME_TABLE",
              }
              hist_plan.steps = [
                s for s in (hist_plan.steps or [])
                if getattr(s, "op", None) not in drop_ops
              ]

            if debug_materialization and not no_print:
              stdout.write(style.NOTICE(
                f"-- Hist materialization debug: dataset=rawcore.{hist_td.target_dataset_name} "
                f"steps={len(hist_plan.steps)} warnings={len(hist_plan.warnings)} blocking={len(hist_plan.blocking_errors)}"
              ))
              for w in hist_plan.warnings:
                stdout.write(style.WARNING(f"-- Hist materialization warning: {w}"))
              for e in hist_plan.blocking_errors:
                stdout.write(style.ERROR(f"-- Hist materialization blocked: {e}"))
              for s in hist_plan.steps:
                stdout.write(style.WARNING(f"-- Hist materialization step: {s.op}: {s.sql}"))

            # Always apply hist sync (best-effort), regardless of no_type_changes.
            hist_apply_kwargs = {
              "plan": hist_plan,
              "exec_engine": target_system_engine,
            }
            if materialization_schema_ensure_sql_state is not None:
              hist_apply_kwargs["ensure_schema_sql_state"] = materialization_schema_ensure_sql_state
            apply_materialization_plan(**hist_apply_kwargs)

            # After migration-driven hist sync, the companion table must match
            # active metadata before the base dataset load can safely reference it.
            try:
              validate_physical_schema_before_load(
                td=hist_td,
                dialect=dialect,
                exec_engine=target_system_engine,
                debug=debug_materialization,
                stdout=stdout,
                style=style,
              )
            except Exception as exc:
              raise CommandError(
                f"Hist companion schema validation failed for {dataset_key}: "
                f"{hist_key}: {exc}"
              ) from exc
            # (no need to touch did_materialization_provision here; this is companion sync)

      except CommandError:
        raise
      except Exception as exc:
        # Keep non-critical companion drift remediation best-effort. Explicit
        # provisioning and schema validation failures above are raised as
        # CommandError and must block before load SQL execution.
        logger.warning("Hist materialization sync failed: %s", exc)

      # dispose AFTER both plans
      dispose = getattr(target_sa_engine, "dispose", None)
      if callable(dispose):
        dispose()

  # ------------------------------------------------------------------
  # 1) Render SQL (now schema is correct)
  # ------------------------------------------------------------------
  render_started_at = now()
  render_start_ts = time.perf_counter()
  if calendar_definition is not None:
    # The Calendar is generated from Python's deterministic date contract.
    # SQL rendering and physical execution remain owned by the target dialect.
    span, _ = prepare_calendar_runtime(
      definition=calendar_definition, reference_year=now().date().year,
    )
    sql = (
      f"-- Generated Calendar load: {dataset_key}\n"
      f"-- Required range: {span.start} to {span.end}\n"
      f"-- Operation: {'Initialize/Rebuild' if calendar_rebuild else 'Extend/Retain'}\n"
      "-- DML is rendered by the target dialect at execution time."
    )
  elif atomic_merge_plan is not None:
    sql = render_atomic_merge_preview(dialect=dialect, plan=atomic_merge_plan)
  elif _execution_impact_forces_full_rebuild(
    td=td,
    impact_decision=impact_decision,
  ):
    sql = render_load_sql_for_target(
      td,
      dialect,
      load_plan_override=load_plan,
      **({"consumer_key_bindings": serving_bindings} if serving_bindings is not None else {}),
    )
  else:
    sql = render_load_sql_for_target(td, dialect,
      **({"consumer_key_bindings": serving_bindings} if serving_bindings is not None else {}))
  render_ms = (time.perf_counter() - render_start_ts) * 1000.0
  render_finished_at = now()
  sql_length = len(sql or "")

  # "Run" starts with rendering (execution timestamps will extend this later)
  run_started_at = render_started_at
  run_finished_at = render_finished_at

  if not no_print:
    stdout.write("")
    stdout.write(style.NOTICE(f"-- Dataset: {dataset_key}"))
    stdout.write(style.NOTICE(f"-- Profile: {profile.name}"))
    stdout.write(style.NOTICE(f"-- Target system: {target_system.short_name} (type={target_system.type})"))
    stdout.write(style.NOTICE(f"-- Dialect: {dialect.__class__.__name__}"))
    stdout.write(style.NOTICE(f"-- Load summary: {format_load_run_summary(summary)}"))
    stdout.write(style.NOTICE(f"-- SQL length: {sql_length} chars"))
    stdout.write(style.NOTICE(f"-- Render time: {render_ms:.1f} ms"))
    stdout.write("")
    stdout.write(sql)

  logger.info(
    "elevata_load dataset rendered",
    extra={
      "batch_run_id": batch_run_id,
      "load_run_id": load_run_id,
      "target_dataset_id": getattr(td, "id", None),
      "target_dataset_name": td.target_dataset_name,
      "target_schema": td.target_schema.short_name,
      "sql_length": sql_length,
      "execute": execute,
      "render_started_at": render_started_at.isoformat(),
      "render_finished_at": render_finished_at.isoformat(),
      "render_ms": render_ms,
    },
  )

  if not execute:
    return {
      "status": "dry_run",
      "kind": "sql",
      "dataset": dataset_key,
      "message": "sql_rendered",
      "load_run_id": load_run_id,
      "summary": summary,
      "sql_length": sql_length,
      "render_ms": render_ms,
      "render_started_at": render_started_at,
      "render_finished_at": render_finished_at,
      "run_started_at": run_started_at,
      "run_finished_at": run_finished_at,
      "execution_ms": None,
      "exec_started_at": None,
      "exec_finished_at": None,
    }

  # From here on we must have an engine
  if target_system_engine is None:
    raise CommandError("Missing execution engine in execute mode.")

  # 2) Execute SQL in target system
  _ensure_target_schema_for_batch(
    engine=target_system_engine,
    dialect=dialect,
    schema_name=td.target_schema.schema_name,
    auto_provision=AUTO_PROVISION_SCHEMAS,
    ensure_state=schema_ensure_state,
  )

  if mat in ("table", "incremental") or is_hist:
    # Avoid double provisioning:
    # - If materialization already created/adjusted the table, skip.
    # - If full refresh will DROP+CREATE below, skip baseline ensure here.
    # - rawcore *_hist datasets are always physical table targets for SCD2 SQL,
    #   even when their metadata materialization type is unset or inherited.
    if is_hist or ((not did_materialization_provision) and (not is_full_refresh)):
      ensure_target_table(
        engine=target_system_engine,
        dialect=dialect,
        td=td,
        auto_provision=AUTO_PROVISION_TABLES,
        debug=debug_materialization,
        stdout=stdout,
        style=style,
      )
  elif mat == "view":
    # no table provisioning for views
    pass

  _ensure_load_run_log_table_for_batch(
    engine=target_system_engine,
    dialect=dialect,
    meta_schema=META_SCHEMA_NAME,
    auto_provision=AUTO_PROVISION_META_LOG,
    ensure_state=meta_log_ensure_state,
  )

  # Guardrail: warn for stage that is fed directly from sources (no RAW)
  warn_if_stage_exec_without_raw(td)

  if _looks_like_cross_system_sql(
    atomic_source_sql if atomic_merge_plan is not None else sql, td.target_schema.schema_name,
    **({"applied_mapping_relations": tuple((item["mapping_schema"], item["mapping_table"])
        for item in serving_bindings)} if serving_bindings else {}),
  ):
    raise CommandError(
      "Execute mode currently supports target-only SQL. "
      "This dataset SQL appears to reference objects outside the allowed target schemas. "
      "Either enable RAW landing or use a federated/external execution approach."
    )

  if calendar_definition is None and should_truncate_before_load(td, load_plan) and mat in ("table", "incremental"):
    recreate_managed_table_for_full_refresh(
      td=td, dialect=dialect, exec_engine=target_system_engine,
      execution_dataset_keys=execution_dataset_keys, debug=debug_materialization,
      stdout=None if no_print else stdout, style=style,
    )

  if mat in ("table", "incremental") or is_hist:
    validate_physical_schema_before_load(
      td=td,
      dialect=dialect,
      exec_engine=target_system_engine,
      debug=debug_materialization,
      stdout=stdout,
      style=style,
    )

  exec_started_at = now()
  exec_start_ts = time.perf_counter()

  rows_affected: int | None = None
  load_status = "success"
  error_message: str | None = None
  consumer_key_refresh = None

  try:
    exec_ts = now()

    # Compute delta cutoff only if SQL contains the placeholder.
    needs_delta = bool(re.search(r"\{\{?\s*DELTA_CUTOFF\s*\}?\}", sql or ""))
    delta_cutoff = None
    if needs_delta:
      delta_cutoff = resolve_delta_cutoff_for_source_dataset(
        source_dataset=getattr(td, "incremental_source", None),
        profile=profile,
        now_ts=exec_ts,
      )
      if delta_cutoff is None:
        raise CommandError(
          f"SQL contains {{DELTA_CUTOFF}} but no active increment policy exists "
          f"for incremental_source in environment '{profile.name}'."
        )
      
    def _is_comment_only_sql(stmt: str) -> bool:
      s = (stmt or "").strip()
      if not s:
        return True
      for line in s.splitlines():
        t = line.strip()
        if not t:
          continue
        if t.startswith("--"):
          continue
        return False
      return True

    if calendar_definition is None and _is_comment_only_sql(sql):
      raise CommandError(
        f"Non-executable SQL was rendered for {dataset_key}. "
        f"Please check incremental_strategy and materialization_type.\n"
        f"{sql}"
      )      

    if calendar_definition is not None:
      result = execute_calendar_dataset(
        definition=calendar_definition,
        engine=target_system_engine, dialect=dialect,
        initialize=calendar_rebuild,
        reference_year=exec_ts.date().year,
      )
      rows_affected = result.rows_inserted
      # Report physical DML length rather than the descriptive dry-run preview.
      sql_length = result.sql_length
    elif atomic_merge_plan is not None:
      bound_plan = replace(atomic_merge_plan, setup_sql=tuple(
        apply_runtime_placeholders(stmt, dialect=dialect, load_run_id=load_run_id,
          load_timestamp=exec_ts, delta_cutoff=delta_cutoff)
        for stmt in atomic_merge_plan.setup_sql
      ))
      merge_timings = []
      try:
        rows_affected = execute_atomic_merge(
          dialect=dialect, engine=target_system_engine, plan=bound_plan, timings=merge_timings,
        )
      finally:
        if not no_print:
          stdout.write("-- Atomic Merge Execution Timings (wall clock)")
          for timing in merge_timings:
            status = "ok" if timing.succeeded else "failed"
            stdout.write(f"-- {timing.phase}: {timing.elapsed_ms:.1f} ms [{status}]")
    else:
      sql_exec = apply_runtime_placeholders(
        sql,
        dialect=dialect,
        load_run_id=load_run_id,
        load_timestamp=exec_ts,
        delta_cutoff=delta_cutoff,
      )

      if (controlled_rebuild_dataset_execution is not None
          and controlled_rebuild_dataset_execution.requires_history_reset(dataset_key)):
        from metadata.execution.load_graph import resolve_hist_base_for_companion
        controlled_rebuild_dataset_execution.reset_history_before_load(
          target_dataset=td, load_run_id=load_run_id, dialect=dialect, engine=target_system_engine,
          resolve_base=resolve_hist_base_for_companion,
          recreate_table=lambda *, target_dataset, execution_dataset_keys: recreate_managed_table_for_full_refresh(
            td=target_dataset, dialect=dialect, exec_engine=target_system_engine,
            execution_dataset_keys=execution_dataset_keys, debug=debug_materialization,
            stdout=None if no_print else stdout, style=style, require_drop_create=True,
          ),
        )
      rows_affected = target_system_engine.execute(sql_exec)

      controlled_member_sqls = render_controlled_reference_member_sql_for_target(td, dialect)
      for controlled_sql in controlled_member_sqls:
        controlled_sql_exec = apply_runtime_placeholders(
          controlled_sql,
          dialect=dialect,
          load_run_id=load_run_id,
          load_timestamp=exec_ts,
          delta_cutoff=delta_cutoff,
        )
        target_system_engine.execute(controlled_sql_exec)

    # Views may be reused by an Impact Plan, so the refresh belongs to the
    # successful Bizcore owner load, not to Serving view creation.
    # This is intentionally after native owner SQL and before success logging.
    if (schema_short == "bizcore" and calendar_definition is None
        and getattr(dialect, "DIALECT_NAME", None) == "duckdb"
        and str(getattr(target_system, "type", "")).lower() == "duckdb"):
      from metadata.services.consumer_key_allocation import refresh_duckdb_consumer_keys_for_owner
      refresh_start = time.perf_counter()
      try:
        allocation = refresh_duckdb_consumer_keys_for_owner(
          dialect=dialect, engine=target_system_engine,
          target_system_short=target_system.short_name,
          owner_dataset_id=td.pk, profile_name=profile.name,
        )
        if allocation is not None:
          consumer_key_refresh = {
            "status": allocation["status"],
            "mapping_count": allocation["mapping_count"],
            "allocated_count": allocation.get("allocated_count", 0),
            "deferred_count": len(allocation.get("deferred_initializations", ())),
            "published_mapping_count": len(allocation.get("published_mapping_keys", ())),
            "fingerprint": allocation["fingerprint"],
          }
          if allocation["status"] not in {"applied", "no_changes", "initialization_required"}:
            reasons = "; ".join(issue["reason"] for issue in allocation["issues"])
            raise ValueError(reasons or f"Refresh status: {allocation['status']}")
      except Exception as exc:
        if consumer_key_refresh is None:
          consumer_key_refresh = {"status": "error"}
        raise RuntimeError(
          "Consumer Key refresh stopped after owner SQL completed. "
          "The Bizcore data may already be committed; review mapping evidence before retrying: "
          f"{exc}"
        ) from exc
      finally:
        if consumer_key_refresh is not None:
          consumer_key_refresh["duration_ms"] = (time.perf_counter() - refresh_start) * 1000.0

  except Exception as exc:
    load_status = "error"
    error_message = str(exc)

    def _sanitize_sql_string(value: str, max_len: int = 1500) -> str:
      # Make error messages safe for SQL VALUES('...') insertion across dialects.
      # - Replace newlines to avoid multi-line string literal issues in some engines.
      # - Escape single quotes using SQL standard quoting.
      # - Keep it bounded to avoid oversized log rows.
      s = (value or "")
      s = s.replace("\r\n", "\n").replace("\r", "\n")
      s = s.replace("\n", " ")
      s = s.replace("'", "''")
      s = " ".join(s.split())
      if len(s) > max_len:
        s = s[: max_len - 3] + "..."
      return s

    error_message = _sanitize_sql_string(error_message)

  exec_finished_at = now()
  execution_ms = (time.perf_counter() - exec_start_ts) * 1000.0

  # For execute mode, the overall run ends after execution.
  run_finished_at = exec_finished_at

  # Insert warehouse log row (only if the dialect supports it)
  if hasattr(dialect, "render_insert_load_run_log"):
    values = build_load_run_log_row(
      batch_run_id=batch_run_id,
      load_run_id=load_run_id,
      target_schema=td.target_schema.short_name,
      target_dataset=td.target_dataset_name,
      target_system=target_system.short_name,
      profile=profile.name,
      run_kind="sql",
      delta_cutoff=delta_cutoff,
      mode=str(summary.get("mode") or getattr(load_plan, "mode", None) or "full"),
      handle_deletes=bool(summary.get("handle_deletes") or False),
      historize=bool(summary.get("historize") or False),
      started_at=run_started_at,
      finished_at=run_finished_at,
      render_ms=render_ms,
      execution_ms=execution_ms,
      sql_length=sql_length,
      rows_affected=rows_affected,
      status=load_status,
      error_message=error_message,
      attempt_no=attempt_no,
      status_reason=("retry_exhausted" if (load_status == "error" and attempt_no > 1) else None),
      blocked_by=None,
    )

    log_insert_sql = dialect.render_insert_load_run_log(
      meta_schema=META_SCHEMA_NAME,
      values=values,
    )

    if log_insert_sql:
      target_system_engine.execute(log_insert_sql)

  if load_status == "error":
    return {
      "status": "error",
      "kind": "sql",
      "dataset": dataset_key,
      "message": error_message,
      "rows_affected": rows_affected,
      "load_run_id": load_run_id,
      "summary": summary,
      "sql_length": sql_length,
      "render_ms": render_ms,
      "render_started_at": render_started_at,
      "render_finished_at": render_finished_at,
      "exec_started_at": exec_started_at,
      "exec_finished_at": exec_finished_at,
      "run_started_at": run_started_at,
      "run_finished_at": run_finished_at,
      "execution_ms": execution_ms,
      **({"consumer_key_refresh": consumer_key_refresh} if consumer_key_refresh is not None else {}),
    }

  return {
    "status": "success",
    "kind": "sql",
    "dataset": dataset_key,
    "message": None,
    "rows_affected": rows_affected,
    "load_run_id": load_run_id,
    "summary": summary,
    "sql_length": sql_length,
    "render_ms": render_ms,
    "render_started_at": render_started_at,
    "render_finished_at": render_finished_at,
    "exec_started_at": exec_started_at,
    "exec_finished_at": exec_finished_at,
    "run_started_at": run_started_at,
    "run_finished_at": run_finished_at,
    "execution_ms": execution_ms,
    **({"consumer_key_refresh": consumer_key_refresh} if consumer_key_refresh is not None else {}),
  }

def _ensure_external_raw_landing(
  *,
  target_dataset,
  target_system,
  target_system_engine=None,
  schema_ensure_state: set[tuple[str, str]] | None = None,
) -> bool:
  """
  Ensure the metadata-defined RAW landing table for external ingestion.

  Elevata owns the modeled landing structure. The external ingestion process
  owns refresh and population, so this helper never drops, truncates or clears
  an existing RAW table.

  Return True when non-destructive provisioning was attempted because the
  table was missing or its existence could not be confirmed.
  """
  dialect = get_active_dialect(target_system.type)
  engine = target_system_engine

  if engine is None:
    get_execution_engine = getattr(dialect, "get_execution_engine", None)
    if not callable(get_execution_engine):
      raise CommandError(
        "External RAW landing provisioning requires a target execution engine."
      )
    engine = get_execution_engine(target_system)

  schema = getattr(target_dataset, "target_schema", None)
  schema_name = (
    getattr(schema, "schema_name", None)
    or getattr(schema, "short_name", None)
  )
  dataset_name = str(
    getattr(target_dataset, "target_dataset_name", "") or ""
  ).strip()
  schema_short = str(getattr(schema, "short_name", "") or "").strip()
  dataset_key = f"{schema_short or '?'}.{dataset_name or '?'}"

  if not schema_name or not dataset_name:
    raise CommandError(
      f"External RAW landing metadata is incomplete for {dataset_key}."
    )

  _ensure_target_schema_for_batch(
    engine=engine,
    dialect=dialect,
    schema_name=schema_name,
    auto_provision=AUTO_PROVISION_SCHEMAS,
    ensure_state=schema_ensure_state,
  )

  existed_before = _target_table_exists_for_ensure(
    dialect=dialect,
    td=target_dataset,
    exec_engine=engine,
  )

  if existed_before is True:
    return False

  ensure_target_table(
    engine=engine,
    dialect=dialect,
    td=target_dataset,
    auto_provision=AUTO_PROVISION_TABLES,
  )

  exists_after = _target_table_exists_for_ensure(
    dialect=dialect,
    td=target_dataset,
    exec_engine=engine,
  )

  if exists_after is False:
    raise CommandError(
      f"External RAW landing table {dataset_key} is still missing after "
      "non-destructive provisioning. Enable target table auto-provisioning or "
      "create the metadata-defined landing table before execution."
    )

  return True


def _apply_external_landing_evidence(
  *, result, target_dataset, dialect, engine, current_state, recorded_state, stdout,
  migration_plan=None, allow_schema_evolution=False, no_type_changes=False, fail_on_type_drift=False,
):
  """Attach structural evidence to a skipped external ingestion, if required."""
  if not isinstance(result, dict) or not is_external_ingestion_handoff(result) or current_state is None:
    return result
  key = result["dataset"]
  if not external_contract_needs_verification(
    dataset_key=key, recorded_state=recorded_state, current_state=current_state,
  ):
    return result
  try:
    try:
      verify_external_raw_landing(target_dataset=target_dataset, dialect=dialect, exec_engine=engine)
    except PhysicalArchitectureDiscoveryError:
      if not (allow_schema_evolution and AUTO_PROVISION_TABLES and evolve_external_raw_landing(
        target_dataset=target_dataset, dialect=dialect, engine=engine, dataset_key=key,
        current_state=current_state, recorded_state=recorded_state, migration_plan=migration_plan,
        no_type_changes=no_type_changes, fail_on_type_drift=fail_on_type_drift,
      )):
        raise
      stdout.write(f"-- Applied non-destructive external RAW schema evolution: {key}.")
      verify_external_raw_landing(target_dataset=target_dataset, dialect=dialect, exec_engine=engine)
  except Exception as exc:
    raise CommandError(f"External RAW contract not applied: {exc}") from exc
  stdout.write(f"-- Verified external RAW landing contract: {key} (data population not verified).")
  return {**result, "external_contract_verified": True}


def execute_raw_via_ingestion(
  *,
  target_dataset,
  target_system,
  profile,
  chunk_size=5000,
  batch_run_id=None,
  load_run_id=None,
  target_system_engine=None,
  meta_log_ensure_state: set[tuple[str, str]] | None = None,
  schema_ensure_state: set[tuple[str, str]] | None = None,
  load_run_snapshot_ensure_state: set[tuple[str, str]] | None = None,
  controlled_rebuild_raw_execution=None,
):
  """
  Execute semantics for RAW: run ingestion instead of load-SQL.
  """
  if controlled_rebuild_raw_execution is not None:
    from metadata.architecture.controlled_rebuild_raw_execution import ControlledRebuildRawExecutionError

    controlled_rebuild_raw_execution.check_context(
      profile=profile, target_system=target_system,
      engine=target_system_engine, batch_run_id=batch_run_id,
    )
    raw_contract = controlled_rebuild_raw_execution.begin_raw_attempt(target_dataset)

  src_ds = resolve_single_source_dataset_for_raw(target_dataset)

  mode = resolve_ingest_mode(src_ds)
  if controlled_rebuild_raw_execution is not None and raw_contract is not None and mode != "native":
    raise ControlledRebuildRawExecutionError("Fresh RAW coverage requires the planned native ingestion.")

  if mode == "none":
    # Allowed state only if landing_required=False, but then RAW shouldn't exist.
    # Still: be defensive.
    print(
      f"[INFO] RAW ingestion skipped for '{target_dataset.target_dataset_name}': "
      "include_ingest='none' (no ingestion mode)."
    )
    return {"status": "skipped", "reason": "include_ingest_none"}

  if mode == "external":
    provisioning_attempted = _ensure_external_raw_landing(
      target_dataset=target_dataset,
      target_system=target_system,
      target_system_engine=target_system_engine,
      schema_ensure_state=schema_ensure_state,
    )

    if provisioning_attempted:
      print(
        f"[WARNING] RAW ingestion is external for "
        f"'{target_dataset.target_dataset_name}'. Elevata applied "
        "non-destructive ensure-only provisioning. External ingestion is not "
        "invoked; external data population is not verified."
      )
    else:
      print(
        f"[INFO] RAW ingestion is external for '{target_dataset.target_dataset_name}'. "
        "The RAW landing table exists. External ingestion is not invoked; "
        "external data population is not verified."
      )

    return {"status": "skipped", "reason": "external_ingest"}

  if mode != "native":
    raise ValueError(f"Unknown ingest mode: {mode!r}")

  batch_run_id = batch_run_id or str(uuid.uuid4())
  load_run_id = load_run_id or str(uuid.uuid4())

  dialect = get_active_dialect(target_system.type)

  ingestion_kwargs = dict(
    source_dataset=src_ds,
    td=target_dataset,
    target_system=target_system,
    dialect=dialect,
    profile=profile,
    batch_run_id=batch_run_id,
    load_run_id=load_run_id,
    meta_schema=META_SCHEMA_NAME,
    chunk_size=chunk_size,
    target_engine=target_system_engine,
    meta_log_ensure_state=meta_log_ensure_state,
    schema_ensure_state=schema_ensure_state,
    load_run_snapshot_ensure_state=load_run_snapshot_ensure_state,
  )

  if controlled_rebuild_raw_execution is not None and raw_contract is not None:
    def ingest(extraction_mode):
      return ingest_raw_for_source_dataset(
        **ingestion_kwargs,
        **({"extraction_mode": extraction_mode} if extraction_mode == "full" else {}),
      )

    def reload_metadata():
      current_target = TargetDataset.objects.select_related("target_schema").get(pk=target_dataset.pk)
      return resolve_single_source_dataset_for_raw(current_target), current_target

    return controlled_rebuild_raw_execution.execute_raw(
      source_dataset=src_ds, target_dataset=target_dataset, load_run_id=load_run_id,
      dialect=dialect, ingest=ingest, reload_metadata=reload_metadata,
    )

  return ingest_raw_for_source_dataset(**ingestion_kwargs)


def warn_if_stage_exec_without_raw(target_dataset):
  """
  If a stage dataset is fed directly from SourceDatasets (no upstream RAW),
  executing it inside the target system will usually fail (no cross-system SQL).
  """
  if target_dataset.target_schema.short_name != "stage":
    return

  inputs = list(target_dataset.input_links.select_related("source_dataset", "upstream_target_dataset"))
  has_upstream_raw = any(
    i.upstream_target_dataset is not None
    and i.upstream_target_dataset.target_schema.short_name == "raw"
    for i in inputs
  )
  has_direct_source = any(i.source_dataset is not None for i in inputs)

  if (not has_upstream_raw) and has_direct_source:
    print(
      "[INFO] This STAGE dataset is fed directly from SourceDatasets (no RAW landing upstream). "
      "Executing STAGE inside the target system typically requires either:\n"
      "  - enabling RAW landing (generate_raw_tables / generate_raw_table), or\n"
      "  - providing the source data inside the target context (federated/external).\n"
      "Otherwise target-only execution guards will prevent cross-system SQL."
    )

class Command(BaseCommand):
  # Stdout guardrails for --all plan printing
  PLAN_PRINT_HEAD = 25
  PLAN_PRINT_TAIL = 10

  # Internal in-process Architecture Control contracts. They are accepted by
  # call_command(), but intentionally not exposed as CLI arguments.
  stealth_options = (
    "execution_impact_selection",
    "execution_outcome_collector",
    "expected_partial_load_root_keys",
    "expected_merge_delete_dataset_keys",
    "approved_retirement_selection",
    "controlled_rebuild_request",
  )

  help = (
    "Render (and in future: execute) load SQL for a target dataset.\n\n"
    "Example:\n"
    "  python manage.py elevata_load sap_customer --schema rawcore --dry-run\n"
  )

  def add_arguments(self, parser) -> None:
    # Optional: target dataset name (logical name in the warehouse)
    # can be omitted when --all is used.
    parser.add_argument(
      "target_name",
      type=str,
      nargs="?",
      default=None,
      help=(
        "Target dataset to execute (default mode).\n"
        "Executes the dataset and all its upstream dependencies."
        "Omit when using --all."
      ),
    )

    parser.add_argument(
      "--all",
      dest="all_datasets",
      action="store_true",
      help=(
        "Execute all datasets in deterministic dependency order. "
        "Use --schema to scope roots to one target schema (dependencies are still included). "
        "Cannot be combined with target_name or --partial-load."
      ),
    )

    parser.add_argument(
      "--partial-load",
      dest="partial_load_name",
      type=str,
      default=None,
      help=(
        "Execute one named Partial Load using its explicit TargetDataset roots, "
        "required upstream dependencies and mandatory runtime companions."
      ),
    )

    # Optional: disambiguate by target_schema.short_name
    parser.add_argument(
      "--schema",
      dest="schema_short",
      type=str,
      default=None,
      help=(
        "Disambiguate dataset selection by schema (for single-dataset mode),\n"
        "or scope execution to a schema when used with --all.\n"
        "Examples:\n"
        "  elevata_load my_dataset --schema raw\n"
        "  elevata_load --all --schema rawcore"
      ),
    )

    # Optional: explicit dialect override (else: env → profile)
    parser.add_argument(
      "--dialect",
      dest="dialect_name",
      type=str,
      default=None,
      help="Optional SQL dialect override, e.g. 'duckdb', 'postgres'.",
    )

    # Optional: explicit target system name (System.short_name)
    parser.add_argument(
      "--target-system",
      dest="target_system_name",
      type=str,
      default=None,
      help=(
        "Optional target System.short_name. If omitted, the value from "
        "ELEVATA_TARGET_SYSTEM is used (see metadata.config.targets)."
      ),
    )

    # Dry-run: render SQL only (default = True for now)
    parser.add_argument(
      "--execute",
      dest="execute",
      action="store_true",
      help=(
        "Execute the resolved operation.\n"
        "- For RAW targets: run ingestion (extract + load).\n"
        "- For downstream targets: execute generated SQL in the target system. "
        "If omitted, elevata runs in dry-run mode."
      ),
    )

    parser.add_argument(
      "--initialize-calendar",
      dest="initialize_calendar",
      action="store_true",
      help=(
        "Explicitly rebuild a generated Calendar within its normal dataset load. "
        "Only valid for one named Bizcore Calendar target with --execute."
      ),
    )

    parser.add_argument(
      "--no-print",
      dest="no_print",
      action="store_true",
      help="Do not print the generated SQL (useful for future integrations).",
    )

    parser.add_argument(
      "--debug-plan",
      dest="debug_plan",
      action="store_true",
      help=(
        "Print the resolved LoadPlan (mode, handle_deletes, historize, "
        "delete_detection_enabled) before the SQL."
      ),
    )

    parser.add_argument(
      "--no-deps",
      dest="no_deps",
      action="store_true",
      help=(
        "Execute only the specified single target dataset, without resolving or "
        "executing upstream dependencies. Not supported with --partial-load."
      ),
    )

    parser.add_argument(
      "--run-plan",
      dest="run_plan_path",
      type=str,
      default=None,
      help=(
        "Path to an immutable Execution Run Plan. Executes exactly one "
        "scheduler-managed dataset step and therefore requires "
        "--execute --no-deps."
      ),
    )
    
    parser.add_argument(
      "--no-plan-guard",
      action="store_true",
      help="Disable execution plan predictability guard (not recommended).",
    )

    parser.add_argument(
      "--no-type-changes",
      action="store_true",
      help=(
        "Disable automatic schema evolution for type widening (ALTER/rebuild). "
        "If type drift is detected, preflight will block unless overridden."
      ),
    )

    parser.add_argument(
      "--fail-on-type-drift",
      action="store_true",
      help="Fail the run if any schema type drift is detected (CI/strict mode).",
    )

    parser.add_argument(
      "--allow-type-alter",
      action="store_true",
      help=(
        "Allow narrowing/incompatible type drift to proceed via deterministic rebuild "
        "(unsafe; not recommended)."
      ),
    )

    parser.add_argument(
    "--continue-on-error",
    dest="continue_on_error",
    action="store_true",
    help=(
      "Continue executing downstream datasets even if one dataset fails. "
      "The command will still exit with a non-zero status if any error occurred."
      ),
    )

    parser.add_argument(
      "--max-retries",
      dest="max_retries",
      type=int,
      default=0,
      help=(
        "Retry failed dataset executions up to N additional times (execute-mode only). "
        "0 means: no retries."
      ),
    )

    parser.add_argument(
      "--debug-execution",
      dest="debug_execution",
      action="store_true",
      default=False,
      help="Print an execution snapshot (plan + policy + outcomes) as JSON to stdout.",
    )

    parser.add_argument(
      "--write-execution-snapshot",
      dest="write_execution_snapshot",
      action="store_true",
      default=False,
      help="Write an execution snapshot JSON file to disk (best-effort).",
    )

    parser.add_argument(
      "--execution-snapshot-dir",
      dest="execution_snapshot_dir",
      type=str,
      default="./log/execution_snapshots",
      help="Directory to write execution snapshot JSON files into.",
    )

    parser.add_argument(
      "--diff-against-snapshot",
      dest="diff_against_snapshot",
      type=str,
      default=None,
      help="Path to a baseline load run snapshot JSON file to diff against (best-effort).",
    )

    parser.add_argument(
      "--diff-print",
      dest="diff_print",
      action="store_true",
      default=False,
      help="Print the snapshot diff to stdout (best-effort).",
    )

    parser.add_argument(
      "--diff-against-batch-run-id",
      dest="diff_against_batch_run_id",
      type=str,
      default=None,
      help="Baseline batch_run_id to diff against (loaded from meta.load_run_snapshot).",
    )

    parser.add_argument(
      "--debug-migration",
      action="store_true",
      help=(
        "Print architecture migration plan preview derived from ArchitectureDiff "
        "(alias for ELEVATA_ARCH_MODE=compare)."
      ),
    )


  def _resolve_target_dataset(self, target_name: str, schema_short: str | None) -> TargetDataset:
    """
    Resolve a TargetDataset by target_dataset_name and optional schema short_name.
    """
    qs = TargetDataset.objects.filter(target_dataset_name=target_name)

    if schema_short:
      qs = qs.filter(target_schema__short_name=schema_short)

    try:
      return qs.get()
    except TargetDataset.DoesNotExist as exc:
      raise CommandError(
        f"TargetDataset with name='{target_name}'"
        + (f" and schema='{schema_short}'" if schema_short else "")
        + " not found."
      ) from exc
    except TargetDataset.MultipleObjectsReturned as exc:
      raise CommandError(
        f"Multiple TargetDatasets found for name='{target_name}'. "
        "Please specify --schema to disambiguate."
      ) from exc

  def _resolve_partial_load_scope(self, partial_load_name: str):
    """Resolve one Partial Load through the canonical reusable-scope contract."""
    try:
      return resolve_partial_load_scope(partial_load_name)
    except LoadScopeError as exc:
      raise CommandError(str(exc)) from exc

  def _validate_root_selection(
    self,
    *,
    target_name: str | None,
    all_datasets: bool,
    partial_load_name: str | None = None,
    schema_short: str | None = None,
    no_deps: bool = False,
  ) -> None:
    """
    Validate CLI selection rules for root dataset(s).
    """
    selected_scope_count = sum((
      1 if target_name else 0,
      1 if all_datasets else 0,
      1 if partial_load_name else 0,
    ))
    if selected_scope_count != 1:
      raise CommandError(
        "Select exactly one load scope: target_name, --all or --partial-load."
      )

    if partial_load_name and schema_short:
      raise CommandError(
        "--schema cannot be combined with --partial-load. Partial Load roots "
        "already define the execution scope."
      )

    if partial_load_name and no_deps:
      raise CommandError(
        "--no-deps cannot be combined with --partial-load. Partial Loads always "
        "execute their resolved dependencies and mandatory companions."
      )

  def _validate_partial_load_root_binding(
    self,
    *,
    roots: list[TargetDataset],
    expected_root_dataset_keys: tuple[str, ...] | None,
  ) -> None:
    """Fail closed when controlled Partial Load root intent changed in-flight."""
    if expected_root_dataset_keys is None:
      return

    actual_root_dataset_keys = tuple(
      _dataset_key_for_target_dataset(root)
      for root in roots
    )
    if actual_root_dataset_keys != expected_root_dataset_keys:
      raise CommandError(
        "Partial Load root definition changed between controlled preview and "
        "execution. Refresh Architecture Control before executing the scope."
      )

  def _style_warning(self, text: str) -> str:
    """
    Best-effort warning style helper.
    Some tests stub style and may not implement WARNING.
    """
    fn = getattr(self.style, "WARNING", None)
    return fn(text) if callable(fn) else text

  def _print_execution_plan(
    self,
    *,
    execution_order: list["TargetDataset"],
    batch_run_id: str,
    all_datasets: bool,
    schema_short: str | None,
    no_print: bool,
    partial_load_name: str | None = None,
    identity_rebuild: bool = False,
  ) -> None:
    """
    Print execution plan in a deterministic, stdout-safe way.
    In --all mode, avoid flooding stdout by printing head+tail with an ellipsis line.
    """
    if no_print:
      return

    self.stdout.write("")

    if identity_rebuild:
      self.stdout.write(self.style.NOTICE(
        f"Execution plan (Identity Rebuild, {len(execution_order)} datasets, batch_run_id={batch_run_id}):"
      ))
      for i, td in enumerate(execution_order, start=1):
        self.stdout.write(f"  {i}. {td.target_schema.short_name}.{td.target_dataset_name}")
    elif partial_load_name:
      self.stdout.write(self.style.NOTICE(
        "Execution plan "
        f"(partial load={partial_load_name}, batch_run_id={batch_run_id}):"
      ))
      for i, td in enumerate(execution_order, start=1):
        self.stdout.write(
          f"  {i}. {td.target_schema.short_name}.{td.target_dataset_name}"
        )
    elif all_datasets:
      scope = f", schema={schema_short}" if schema_short else ""
      self.stdout.write(self.style.NOTICE(
        f"Execution plan (all datasets{scope}, batch_run_id={batch_run_id}):"
      ))

      n = len(execution_order)
      head = int(getattr(self, "PLAN_PRINT_HEAD", 25))
      tail = int(getattr(self, "PLAN_PRINT_TAIL", 10))

      def _fmt(td) -> str:
        return f"{td.target_schema.short_name}.{td.target_dataset_name}"

      if n <= (head + tail + 5):
        for i, td in enumerate(execution_order, start=1):
          self.stdout.write(f"  {i}. {_fmt(td)}")
      else:
        for i, td in enumerate(execution_order[:head], start=1):
          self.stdout.write(f"  {i}. {_fmt(td)}")
        self.stdout.write(self._style_warning(f"  ... ({n - head - tail} more)"))

        start_idx = n - tail + 1
        for off, td in enumerate(execution_order[-tail:], start=0):
          self.stdout.write(f"  {start_idx + off}. {_fmt(td)}")
    else:
      self.stdout.write(self.style.NOTICE(f"Execution plan (batch_run_id={batch_run_id}):"))
      for i, td in enumerate(execution_order, start=1):
        self.stdout.write(f"  {i}. {td.target_schema.short_name}.{td.target_dataset_name}")

    self.stdout.write("")

  def handle(self, *args: Any, **options: Any) -> None:
    """
    Process load
    """
    target_name: str | None = options.get("target_name")
    schema_short: str | None = options["schema_short"]
    all_datasets: bool = bool(options.get("all_datasets", False))
    partial_load_name = (
      str(options.get("partial_load_name") or "").strip()
      or None
    )
    dialect_name: str | None = options["dialect_name"]
    target_system_name: str | None = options["target_system_name"]
    execute: bool = options["execute"]
    initialize_calendar = bool(options.get("initialize_calendar", False))
    if initialize_calendar and (not execute or not target_name or all_datasets or partial_load_name):
      raise CommandError(
        '--initialize-calendar requires --execute and exactly one named Calendar target.'
      )
    no_print: bool = options["no_print"]
    debug_plan: bool = bool(options.get("debug_plan", False))
    no_deps: bool = bool(options.get("no_deps", False))
    continue_on_error: bool = bool(options.get("continue_on_error", False))
    max_retries: int = int(options.get("max_retries") or 0)
    no_plan_guard = bool(options.get("no_plan_guard"))
    no_type_changes = bool(options.get("no_type_changes"))
    fail_on_type_drift = bool(options.get("fail_on_type_drift"))
    allow_type_alter = bool(options.get("allow_type_alter"))
    debug_execution: bool = bool(options.get("debug_execution", False))
    write_execution_snapshot: bool = bool(options.get("write_execution_snapshot", False))
    execution_snapshot_dir: str = str(options.get("execution_snapshot_dir") or ".elevata/execution_snapshots")
    diff_against_snapshot: str | None = options.get("diff_against_snapshot")
    diff_print: bool = bool(options.get("diff_print", False))
    diff_against_batch_run_id: str | None = options.get("diff_against_batch_run_id")
    debug_migration = bool(options.get("debug_migration", False))
    run_plan_path = (
      str(options.get("run_plan_path") or "").strip()
      or None
    )
    approved_retirement = options.get("approved_retirement_selection")
    if approved_retirement is not None and (
      not execute or not isinstance(approved_retirement, AppliedRetirementSelection)
      or options.get("execution_impact_selection") is None
    ):
      raise CommandError("Retirement requires a bound controlled execute-mode review.")
    expected_merge_delete_keys = options.get("expected_merge_delete_dataset_keys")
    if expected_merge_delete_keys is not None:
      expected_merge_delete_keys = frozenset(expected_merge_delete_keys)
    execution_impact_selection = options.get(
      "execution_impact_selection"
    )
    if initialize_calendar and (run_plan_path or execution_impact_selection is not None):
      raise CommandError(
        '--initialize-calendar cannot override an immutable Execution Run Plan '
        'or Architecture Impact Selection. Request FULL_REBUILD in that plan.'
      )
    execution_outcome_collector = options.get(
      "execution_outcome_collector"
    )
    controlled_rebuild_request = options.get("controlled_rebuild_request")
    controlled_rebuild_runtime = None
    if controlled_rebuild_request is not None:
      from metadata.architecture.controlled_rebuild_batch import ControlledRebuildBatchRequest
      if (not isinstance(controlled_rebuild_request, ControlledRebuildBatchRequest)
          or not execute or execution_impact_selection is None
          or not isinstance(execution_outcome_collector, list)
          or expected_merge_delete_keys is None or run_plan_path or no_plan_guard or initialize_calendar
          or (all_datasets and no_deps)):
        raise CommandError("Controlled Rebuild requires the existing guarded controlled execute-mode batch.")
    raw_expected_partial_load_root_keys = options.get(
      "expected_partial_load_root_keys"
    )
    expected_partial_load_root_keys = (
      tuple(
        str(dataset_key or "").strip()
        for dataset_key in raw_expected_partial_load_root_keys
      )
      if raw_expected_partial_load_root_keys is not None
      else None
    )

    _validate_execution_run_plan_options(
      run_plan_path=run_plan_path,
      execute=execute,
      all_datasets=all_datasets,
      partial_load_name=partial_load_name,
      no_deps=no_deps,
      no_plan_guard=no_plan_guard,
      execution_impact_selection=execution_impact_selection,
    )

    execution_run_plan = (
      _load_execution_run_plan(run_plan_path)
      if run_plan_path is not None
      else None
    )
    execution_run_plan_state = (
      _load_execution_run_plan_planned_state(
        run_plan_path=run_plan_path,
        plan=execution_run_plan,
      )
      if execution_run_plan is not None
      and run_plan_path is not None
      else None
    )

    arch_mode = _get_arch_mode_env(default="off")
    # Keep CLI behavior: --debug-migration acts as an alias for compare-mode.
    if debug_migration and arch_mode == "off":
      arch_mode = "compare"
    if controlled_rebuild_request is not None and arch_mode != "enforce":
      raise CommandError("Controlled Rebuild requires Architecture Guard enforcement.")

    # Run-plan steps share one scheduler batch id. Direct CLI calls retain
    # their existing independently generated batch id.
    batch_run_id = (
      execution_run_plan.batch_run_id
      if execution_run_plan is not None
      else str(uuid.uuid4())
    )
    created_at = now()

    # 0) Validate selection
    self._validate_root_selection(
      target_name=target_name,
      all_datasets=all_datasets,
      partial_load_name=partial_load_name,
      schema_short=schema_short,
      no_deps=no_deps,
    )

    # 1) Resolve root dataset(s)
    root_td = None
    roots: list[TargetDataset] = []

    resolved_partial_load_scope = None
    if partial_load_name:
      resolved_partial_load_scope = self._resolve_partial_load_scope(
        partial_load_name
      )
      roots = list(resolved_partial_load_scope.roots)
      if not roots:
        raise CommandError(
          f"Partial Load '{partial_load_name}' resolved to no execution roots."
        )
      root_td = roots[0]
      self._validate_partial_load_root_binding(
        roots=roots,
        expected_root_dataset_keys=expected_partial_load_root_keys,
      )
    elif all_datasets:
      qs = TargetDataset.objects.filter(active=True)
      # In --all mode, --schema scopes the root set (dependencies are still included).
      if schema_short:
        qs = qs.filter(target_schema__short_name=schema_short)
      roots = list(qs)
      if not roots:
        raise CommandError(
          "No TargetDatasets found"
          + (f" for --schema='{schema_short}'" if schema_short else "")
          + "."
        )
      # Pick a deterministic representative root for existing root-level logging semantics.
      roots_sorted = sorted(roots, key=lambda d: (d.target_schema.short_name, d.target_dataset_name))
      root_td = roots_sorted[0]
    else:
      root_td = self._resolve_target_dataset(str(target_name), schema_short)
      roots = [root_td]

    if initialize_calendar and calendar_for_dataset(root_td) is None:
      raise CommandError(
        '--initialize-calendar requires a generated Bizcore Calendar root dataset.'
      )

    # 2) Resolve profile
    profile = load_profile(None)

    # 3) Resolve target system
    try:
      system = get_target_system(target_system_name)
    except RuntimeError as exc:
      raise CommandError(str(exc))

    # 4) Resolve dialect (+ engine only in execute mode)
    dialect = get_active_dialect(dialect_name)
    if (controlled_rebuild_request is not None
        and getattr(dialect, "DIALECT_NAME", None) != system.type):
      raise CommandError("Controlled Rebuild requires the dialect of the reviewed target system.")

    engine = None
    if execute or diff_against_batch_run_id:
      engine = dialect.get_execution_engine(system)

    try:
      # 5) Resolve execution order
      if resolved_partial_load_scope is not None:
        execution_order = list(resolved_partial_load_scope.execution_order)
      elif all_datasets:
        if no_deps:
          # no_deps in --all means: run only the selected roots (no upstream expansion)
          execution_order = sorted(roots, key=lambda d: (d.target_schema.short_name, d.target_dataset_name))
        else:
          execution_order = resolve_execution_order_all(roots)
      else:
        if no_deps:
          execution_order = [root_td]
        else:
          execution_order = resolve_execution_order(root_td)

      identity_rebuild = (
        controlled_rebuild_request is not None
        and controlled_rebuild_request.review.proposal.plan.intent == "IDENTITY_REBUILD"
      )
      if identity_rebuild:
        from metadata.architecture.control import ArchitectureControlScope
        from metadata.architecture.execution_preview import ArchitectureExecutionScopeResolution
        from metadata.architecture.controlled_rebuild_scope import build_controlled_rebuild_graph
        from metadata.architecture.identity_rebuild_execution import narrow_identity_execution_scope

        # Preserve the selected control scope for binding and navigation.
        # Independently derive the exact repair membership from current
        # metadata before any impact selection or execution plan is used.
        if partial_load_name:
          control_scope = ArchitectureControlScope.for_partial_load(partial_load_name)
        elif all_datasets:
          control_scope = (ArchitectureControlScope.for_schema(schema_short)
                           if schema_short else ArchitectureControlScope.for_all())
        else:
          control_scope = ArchitectureControlScope.from_target_dataset(root_td)
        selected_resolution = ArchitectureExecutionScopeResolution(
          roots=tuple(roots), execution_order=tuple(execution_order),
          dependency_mode="target_only" if no_deps else "with_dependencies",
        )
        try:
          service = ArchitectureStateService()
          service.state_store = ArchitectureStateStore(context=resolve_architecture_artifact_context(
            profile_name=profile.name, target_system_short=system.short_name))
          graph = build_controlled_rebuild_graph(current_state=service.build_current_state())
          narrowed = narrow_identity_execution_scope(
            graph=graph, selected_resolution=selected_resolution,
            changed_dataset_keys=controlled_rebuild_request.review.proposal.scope.root_dataset_keys,
          )
        except ValueError as exc:
          raise CommandError(str(exc)) from exc
        roots = list(narrowed.roots)
        root_td = roots[0]
        execution_order = list(narrowed.execution_order)

      run_plan_impact_decisions = None
      if execution_run_plan is not None:
        run_plan_impact_decisions = (
          _resolve_execution_run_plan_step_decisions(
            plan=execution_run_plan,
            planned_architecture_state=(
              execution_run_plan_state
            ),
            profile_name=profile.name,
            target_system_short=system.short_name,
            execution_order=execution_order,
          )
        )

      if execution_impact_selection is not None:
        if not execute:
          raise CommandError(
            "Execution Impact Selection is only valid for execute-mode runs."
          )
        if not isinstance(execution_outcome_collector, list):
          raise CommandError(
            "Controlled execution requires an outcome collector."
          )

      internal_impact_decisions = _resolve_execution_impact_decisions(
        selection=execution_impact_selection,
        execution_order=execution_order,
      )
      impact_decisions = (
        run_plan_impact_decisions
        if run_plan_impact_decisions is not None
        else internal_impact_decisions
      )

      if expected_merge_delete_keys is not None:
        _validate_controlled_merge_delete_policy(
          execution_order=execution_order,
          impact_decisions=impact_decisions,
          expected_keys=expected_merge_delete_keys,
        )

      if controlled_rebuild_request is not None:
        from metadata.architecture.control import ArchitectureControlScope
        from metadata.architecture.execution_preview import ArchitectureExecutionScopeResolution

        # Initial Load keeps the normal selected execution scope; Identity
        # Rebuild already derived its narrowed order within that scope.
        if not identity_rebuild:
          if partial_load_name:
            control_scope = ArchitectureControlScope.for_partial_load(partial_load_name)
          elif all_datasets:
            control_scope = (ArchitectureControlScope.for_schema(schema_short)
                             if schema_short else ArchitectureControlScope.for_all())
          else:
            control_scope = ArchitectureControlScope.from_target_dataset(root_td)
        rebuild_scope_resolution = ArchitectureExecutionScopeResolution(
          roots=tuple(roots), execution_order=tuple(execution_order),
          dependency_mode="target_only" if no_deps else "with_dependencies",
        )
        rebuild_batch_binding = dict(
          scope_key=control_scope.key, execution_scope_resolution=rebuild_scope_resolution,
          original_selection=execution_impact_selection,
          original_merge_delete_dataset_keys=expected_merge_delete_keys,
          profile=profile, target_system=system,
        )
        try:
          rebuild_selection = controlled_rebuild_request.require_selection(**rebuild_batch_binding)
        except ValueError as exc:
          raise CommandError(str(exc)) from exc

        if (not AUTO_PROVISION_TABLES and any(
            action.kind in {"FULL_REBUILD", "RESET_HISTORY"}
            for action in controlled_rebuild_request.review.proposal.plan.actions
        )):
          raise CommandError("Controlled Rebuild requires table provisioning for planned DROP/CREATE operations.")
        # The existing checks above validated the original preview. Only now
        # apply the confirmed, separately bound effective decisions.
        impact_decisions = rebuild_selection.effective_decisions_by_key
        expected_merge_delete_keys = frozenset(rebuild_selection.merge_delete_dataset_keys)
        _validate_controlled_merge_delete_policy(
          execution_order=execution_order, impact_decisions=impact_decisions,
          expected_keys=expected_merge_delete_keys,
        )

      # A rolling Calendar has a clock-derived required range. Architecture
      # identity alone cannot prove that its physical rows can be reused.
      # Respect immutable impact decisions; require re-planning, never silently
      # rewrite an approved REUSE decision.
      if execute and impact_decisions:
        for candidate in execution_order:
          candidate_key = _dataset_key_for_target_dataset(candidate)
          if impact_decisions.get(candidate_key) != 'REUSE':
            continue
          definition = calendar_for_dataset(candidate)
          if definition is not None and definition.range_mode == 'rolling':
            raise CommandError(
              f'Execution Impact marks rolling Calendar {candidate_key} as REUSE. '
              'A rolling Calendar must be checked by its normal load; '
              're-plan with INCREMENTAL_EXECUTE instead.'
            )

      # 5.1) Predictability guard baseline: compute a fingerprint for the planned set.
      # We store ids to re-check deterministically against the same planned set.
      # Predictability guard baseline:
      # If we have real DB-backed TargetDataset objects (pk present), re-check against DB.
      # If not (e.g. unit tests with DummyTD), fall back to an in-memory fingerprint.
      execution_ids = []
      missing_pk = False
      for td in execution_order:
        pk = getattr(td, "pk", None)
        if pk is None:
          missing_pk = True
          continue
        execution_ids.append(int(pk))

      plan_fingerprint = None
      use_db_fingerprint = (not missing_pk)

      if not no_plan_guard:
        if use_db_fingerprint:
          plan_fingerprint = _fingerprint_for_execution_ids(execution_ids)
        else:
          plan_fingerprint = _compute_execution_plan_fingerprint(execution_order)

      policy = ExecutionPolicy(
        continue_on_error=continue_on_error,
        max_retries=max_retries,
      )      

      plan = build_execution_plan(batch_run_id=batch_run_id, execution_order=execution_order)
      execution_dataset_keys = (
        _resolve_execution_scope_dataset_keys(
          execution_order=execution_order,
          execution_run_plan=execution_run_plan,
        )
      )

      # 6) Print plan
      self._print_execution_plan(
        execution_order=execution_order,
        batch_run_id=batch_run_id,
        all_datasets=all_datasets,
        schema_short=schema_short,
        no_print=no_print,
        partial_load_name=partial_load_name,
        **({"identity_rebuild": True} if identity_rebuild else {}),
      )

      if not no_print:
        if no_plan_guard:
          self.stdout.write(self.style.WARNING("Execution plan guard DISABLED (--no-plan-guard)."))
        else:
          self.stdout.write(self.style.NOTICE(f"Plan fingerprint: {plan_fingerprint}"))

        if execution_run_plan is not None:
          selected_dataset_key = (
            _dataset_key_for_target_dataset(
              execution_order[0]
            )
          )
          self.stdout.write(self.style.NOTICE(
            "Execution Run Plan: "
            f"id={execution_run_plan.run_plan_id} "
            "fingerprint="
            f"{execution_run_plan.run_plan_fingerprint} "
            f"decision={impact_decisions[selected_dataset_key]}"
          ))

        self.stdout.write("")

      # 7) Debug plan for root only (exact formatting expected by tests)
      root_load_plan = None
      if debug_plan:
        root_load_plan = build_load_plan(root_td)

        self.stdout.write("")
        self.stdout.write(self.style.WARNING("-- LoadPlan debug:"))

        mode = getattr(root_load_plan, "mode", None)
        handle_deletes = bool(getattr(root_load_plan, "handle_deletes", False))
        schema_short_local = getattr(root_td.target_schema, "short_name", None)

        delete_detection_enabled = (
          mode == "merge"
          and handle_deletes
          and schema_short_local in ("rawcore", "bizcore")
        )

        self.stdout.write(f"  mode           = {mode}")
        self.stdout.write(f"  handle_deletes = {handle_deletes}")

        incr_src = getattr(root_td, "incremental_source", None)
        incr_src_name = getattr(incr_src, "source_dataset_name", None) if incr_src else None
        self.stdout.write(f"  incremental_source = {incr_src_name}")
        self.stdout.write(f"  delete_detection_enabled = {delete_detection_enabled}")
        self.stdout.write("")

      # Root-level logging: tests expect exactly one "starting" and one "finished"
      root_load_run_id = str(uuid.uuid4())

      logger.info(
        "elevata_load starting",
        extra={
          "batch_run_id": batch_run_id,
          "load_run_id": root_load_run_id,
          "target_dataset_id": getattr(root_td, "id", None),
          "target_dataset_name": root_td.target_dataset_name,
          "target_schema": root_td.target_schema.short_name,
          "profile": profile.name,
          "target_system": system.short_name,
          "target_system_type": system.type,
          "dialect": dialect.__class__.__name__,
          "execute": execute,
        },
      )

      # 8) Execute datasets in order and collect summary
      runtime_state = LoadRunRuntimeState.empty()

      def _run_dataset_fn(
        *,
        target_dataset,
        batch_run_id,
        load_run_id,
        load_plan_override,
        attempt_no,
        impact_decision=None,
      ):

        # Predictability guard: detect metadata/contract drift after plan creation.
        if not no_plan_guard:
          if use_db_fingerprint:
            current_fingerprint = _fingerprint_for_execution_ids(execution_ids)
          else:
            current_fingerprint = _compute_execution_plan_fingerprint(execution_order)

          if current_fingerprint != plan_fingerprint:
            ds = f"{target_dataset.target_schema.short_name}.{target_dataset.target_dataset_name}"
            raise CommandError(
              "Execution plan is stale: metadata/contract changed after plan creation. "
              f"dataset={ds} expected_fingerprint={plan_fingerprint} current_fingerprint={current_fingerprint}"
            )

        if expected_merge_delete_keys is not None:
          key = _dataset_key_for_target_dataset(target_dataset)
          expected = key in expected_merge_delete_keys
          effective = effective_merge_delete_enabled(
            target_dataset, impact_decision=impact_decision,
          )
          if (use_db_fingerprint and target_dataset.target_schema.short_name in {"rawcore", "bizcore"}
              and getattr(target_dataset, "incremental_strategy", None) == "merge"
              and impact_decision != "FULL_REBUILD"):
            current = TargetDataset.objects.select_related("target_schema").get(pk=target_dataset.pk)
            current_effective = effective_merge_delete_enabled(current, impact_decision=impact_decision)
          else:
            current_effective = effective
          planned_effective = effective
          if load_plan_override is not None:
            effective_plan = _apply_execution_impact_to_load_plan(
              td=target_dataset, load_plan=load_plan_override,
              impact_decision=impact_decision,
            )
            planned_effective = effective_plan.mode == "merge" and effective_plan.handle_deletes
          if any(value != expected for value in (effective, current_effective, planned_effective)):
            raise CommandError(
              f"Merge delete policy changed for {key}. Refresh Architecture Control."
            )

        result = run_single_target_dataset(
          stdout=self.stdout,
          style=self.style,
          target_dataset=target_dataset,
          target_system=system,
          target_system_engine=engine,
          profile=profile,
          dialect=dialect,
          execute=execute,
          no_print=no_print,
          debug_plan=False,
          debug_materialization=debug_plan,
          batch_run_id=batch_run_id,
          load_run_id=load_run_id,
          load_plan_override=load_plan_override,
          impact_decision=impact_decision,
          chunk_size=5000,
          attempt_no=attempt_no,
          no_type_changes=no_type_changes,
          fail_on_type_drift=fail_on_type_drift,
          allow_type_alter=allow_type_alter,
          initialize_calendar=(initialize_calendar and target_dataset.pk == root_td.pk),
          migration_plan=migration_plan,
          execution_dataset_keys=execution_dataset_keys,
          meta_log_ensure_state=runtime_state.meta_log_ensure_state,
          schema_ensure_state=runtime_state.schema_ensure_state,
          load_run_snapshot_ensure_state=runtime_state.load_run_snapshot_ensure_state,
          materialization_schema_ensure_sql_state=runtime_state.materialization_schema_ensure_sql_state,
          **({"controlled_rebuild_dataset_execution": controlled_rebuild_runtime}
             if controlled_rebuild_runtime is not None else {}),
          **({"expected_serving_state": current_state.datasets_by_key.get(_dataset_key_for_target_dataset(target_dataset))}
             if current_state is not None and target_dataset.target_schema.short_name == "serving" else {}),
        )
        if execute:
          result = _apply_external_landing_evidence(
            result=result, target_dataset=target_dataset, dialect=dialect, engine=engine,
            current_state=current_state,
            recorded_state=previous_state if baseline_was_recorded else None,
            stdout=self.stdout, migration_plan=migration_plan,
            allow_schema_evolution=(execution_impact_selection is not None or execution_run_plan is not None),
            no_type_changes=no_type_changes, fail_on_type_drift=fail_on_type_drift,
          )
        return result

      # --- Architecture State (best effort, scope-aware) ---
      identity_covered_columns = set()
      arch_service = None
      previous_state = None
      current_state = None
      arch_diff = None
      arch_error = None
      relevant_dataset_changes = []
      relevant_column_changes = []
      relevant_dataset_keys = set()
      migration_plan = None
      arch_state_store = None
      baseline_was_recorded = False
      initial_scope_verified = False
      complete_scope = bool(all_datasets and not schema_short and not no_deps and not partial_load_name
                            and not identity_rebuild)

      try:
        arch_service = ArchitectureStateService()

        artifact_context = resolve_architecture_artifact_context(
          profile_name=getattr(profile, "name", None),
          target_system_short=getattr(system, "short_name", None),
        )
        state_store = ArchitectureStateStore(context=artifact_context)
        arch_state_store = state_store
        from metadata.architecture.consumer_key_serving import (
          publication_pending_path, require_matching_published_projection,
          ConsumerKeyServingContractError,
        )
        if execute and publication_pending_path(state_store).exists():
          raise CommandError("A Consumer Key Serving publication is pending recovery. Review its evidence before loading.")
        arch_service.state_store = state_store
        try:
          current_state = arch_service.build_current_state()
        except ConsumerKeyServingContractError as exc:
          raise CommandError(str(exc)) from exc

        relevant_dataset_keys = dataset_keys_from_execution_items(
          execution_order,
          architecture_state=current_state,
          include_related_hist=True,
        )

        if execute:
          try:
            require_matching_published_projection(current=current_state, recorded=state_store.load(),
              dataset_keys=relevant_dataset_keys)
          except ConsumerKeyServingContractError as exc:
            raise CommandError(str(exc)) from exc

        baseline_resolution = resolve_architecture_baseline(
          current_state=current_state,
          artifact_context=artifact_context,
          state_store=state_store,
          profile=profile,
          target_system=system,
          dialect=dialect,
          relevant_dataset_keys=relevant_dataset_keys,
        )
        if not baseline_resolution.can_execute:
          raise CommandError(baseline_resolution.message)

        previous_state = baseline_resolution.previous_state
        baseline_was_recorded = baseline_resolution.source == "recorded_state"
        if execution_run_plan is not None:
          try:
            if not baseline_was_recorded and state_store.state_file_path().exists():
              raise ValueError("Recorded Architecture State is unreadable.")
            binding = require_execution_run_plan_applied_binding(
              plan=execution_run_plan, planned_state=execution_run_plan_state,
            )
            validate_scheduler_recorded_baseline(
              plan=execution_run_plan, planned_state=execution_run_plan_state,
              binding=binding, recorded_state=previous_state if baseline_was_recorded else None,
            )
          except ValueError as exc:
            raise CommandError(f"Scheduler baseline validation failed: {exc} Refresh Architecture Control.") from exc
        if execute and execution_run_plan is None and not baseline_was_recorded:
          if state_store.state_file_path().exists():
            raise CommandError(
              "An Architecture State file exists but no recorded baseline was resolved. "
              "Recover the recorded baseline or refresh Architecture Control before executing."
            )
          # Keep scoped discovery in the review path. A first local scoped
          # execution also checks the remaining managed objects before mutation.
          complete_scope = complete_scope and relevant_dataset_keys == set(current_state.datasets_by_key)
          if not complete_scope:
            try:
              verify_initial_scoped_baseline(
                baseline=baseline_resolution, current_state=current_state,
                relevant_dataset_keys=relevant_dataset_keys, artifact_context=artifact_context,
                profile=profile, target_system=system, dialect=dialect,
              )
            except Exception as exc:
              raise CommandError(f"Initial scoped Architecture State cannot be established: {exc}") from exc
            initial_scope_verified = True
          else:
            initial_scope_verified = previous_state is not None and not previous_state.datasets
        if approved_retirement is not None:
          try:
            if baseline_resolution.source != "recorded_state":
              raise ValueError("Retirement requires a recorded Architecture State.")
            approved_retirement.validate(previous_state=previous_state, current_state=current_state)
          except ValueError as exc:
            raise CommandError(str(exc)) from exc
        arch_diff = diff_architecture_states(previous_state, current_state)
 
        relevant_dataset_changes = [
          ch for ch in arch_diff.dataset_changes
          if ch.dataset_key in relevant_dataset_keys
        ]

        relevant_column_changes = [
          ch for ch in arch_diff.column_changes
          if ch.dataset_key in relevant_dataset_keys
        ]

        if (controlled_rebuild_request is not None
            and controlled_rebuild_request.review.proposal.plan.intent == "IDENTITY_REBUILD"):
          # Independently re-resolve the exact policy authorization before
          # allowing any reconciliation-required identity change to execute.
          from metadata.architecture.control import build_architecture_control_context
          from metadata.architecture.execution_preview import build_architecture_execution_preview
          from metadata.architecture.identity_rebuild_execution import IdentityRebuildConfirmation
          identity_review = controlled_rebuild_request.review
          authorization = identity_review.identity_policy_authorization
          if authorization is None or not baseline_was_recorded:
            raise CommandError("Identity Rebuild requires a confirmed recorded-baseline policy review.")
          identity_context = build_architecture_control_context(
            control_scope, artifact_context=artifact_context,
            execution_dataset_keys=rebuild_scope_resolution.execution_dataset_keys,
            dependency_mode=rebuild_scope_resolution.dependency_mode,
            review_execution_only=True,
          )
          if identity_context.current_state != current_state or identity_context.baseline_resolution.previous_state != previous_state:
            raise CommandError("Identity Rebuild state changed before execution.")
          identity_preview = build_architecture_execution_preview(
            control_scope, control_context=identity_context, no_deps=no_deps,
            execution_scope_resolution=rebuild_scope_resolution,
          )
          confirmation = IdentityRebuildConfirmation(
            expected_review_fingerprint=controlled_rebuild_request.expected_review_fingerprint,
            changed_dataset_keys=authorization.requested_dataset_keys,
            reset_history_dataset_keys=identity_review.proposal.plan.history_reset_dataset_keys,
            confirmed_history_reset_dataset_keys=controlled_rebuild_request.confirmed_history_reset_dataset_keys,
          )
          try:
            fresh_review = confirmation.confirm(
              control_scope, context=identity_context, preview=identity_preview,
              execution_scope_resolution=rebuild_scope_resolution,
            )
          except ValueError as exc:
            raise CommandError(str(exc)) from exc
          if fresh_review != identity_review:
            raise CommandError("Identity Rebuild authorization changed before execution.")
          identity_covered_columns = set(fresh_review.identity_policy_authorization.covered_columns)

        if execute:
          reconciliation_errors = sorted({
            f"{ch.dataset_key}: {reason}"
            for ch in relevant_column_changes
            if (reason := column_reconciliation_reason(ch)) is not None
            and (ch.dataset_key, ch.column_name) not in identity_covered_columns
          })
          if reconciliation_errors:
            raise CommandError(
              "Architecture contract reconciliation required: " + "; ".join(reconciliation_errors)
            )

        if arch_diff is not None:

          migration_plan = MigrationPlanner().plan(
            arch_diff,
            relevant_dataset_keys=relevant_dataset_keys,
            architecture_state=current_state,
            expand_related_hist=True,
          )

      except CommandError:
        raise
      except Exception as exc:
        if execution_run_plan is not None:
          raise CommandError(f"Scheduler Architecture State could not be verified: {exc}") from exc
        if execute and (execution_impact_selection is not None or arch_mode == "enforce"
                        or (arch_state_store is not None and arch_state_store.state_file_path().exists())):
          raise CommandError(f"Architecture contract safety could not be verified: {exc}") from exc
        if approved_retirement is not None:
          raise CommandError(f"Approved retirement state could not be verified: {exc}") from exc
        if initial_scope_verified:
          raise CommandError(f"Initial Applied Architecture State could not be planned: {exc}") from exc
        # Retain best-effort diagnostics for previews and unguarded direct
        # execution without a recorded state. Recorded contracts and controlled
        # executions must not silently bypass contract safety.
        arch_service = None
        previous_state = None
        current_state = None
        arch_diff = None
        arch_error = exc
        relevant_dataset_changes = []
        relevant_column_changes = []

      # In enforce mode, shadow compare is an execution guard, not just output.
      # It must run even with --no-print; otherwise execute_plan() can continue
      # and fail later inside materialization instead of blocking deterministically.
      if (not no_print) or (arch_mode == "enforce" and execute):
        if arch_error is not None:
          self.stdout.write(self.style.WARNING(
            f"-- ARCH state skipped: {type(arch_error).__name__}: {arch_error}"
          ))
        elif arch_diff is not None:
          if previous_state is None:
            self.stdout.write(self.style.NOTICE(
              "-- ARCH state: initialized (no previous state found)"
            ))
          else:
            self.stdout.write(self.style.NOTICE(
              f"-- ARCH state: fingerprint={current_state.fingerprint} "
              f"has_changes={arch_diff.has_changes()} "
              f"relevant_changes={len(relevant_dataset_changes) + len(relevant_column_changes)} "
              f"dataset_changes={len(arch_diff.dataset_changes)} "
              f"column_changes={len(arch_diff.column_changes)}"
            ))

            if relevant_dataset_changes:
              for ch in relevant_dataset_changes:
                if ch.change_type == "DATASET_RENAMED":
                  self.stdout.write(self.style.NOTICE(
                    f"   ~ DATASET_RENAMED: {ch.previous_dataset_name} -> {ch.dataset_key}"
                  ))
                else:
                  self.stdout.write(self.style.NOTICE(
                    f"   ~ {ch.change_type}: {ch.dataset_key}"
                  ))

            if relevant_column_changes:
              for ch in relevant_column_changes:
                if ch.change_type == "COLUMN_RENAMED":
                  self.stdout.write(self.style.NOTICE(
                    f"   ~ COLUMN_RENAMED: {ch.dataset_key}.{ch.previous_column_name} -> {ch.column_name}"
                  ))
                else:
                  label = ch.change_type
                  # Prefer a clearer label for the common "retire" case:
                  # base column gets deleted, hist column becomes inactive (kept physically).
                  try:
                    if label == "COLUMN_CHANGED":
                      prev_active = getattr(ch, "previous_active", None)
                      if prev_active is None:
                        prev_active = getattr(ch, "old_active", None)
                      new_active = getattr(ch, "active", None)
                      if new_active is None:
                        new_active = getattr(ch, "new_active", None)
                      if prev_active is True and new_active is False:
                        label = "COLUMN_RETIRED"
                  except Exception:
                    pass

                  self.stdout.write(self.style.NOTICE(
                    f"   ~ {label}: {ch.dataset_key}.{ch.column_name}"
                  ))

        if (debug_migration or arch_mode != "off") and migration_plan is not None:
          self.stdout.write(self.style.NOTICE(
            f"-- MIGRATION plan preview: actions={len(migration_plan.actions)}"
          ))
          if migration_plan.is_empty():
            self.stdout.write(self.style.NOTICE("   (no migration actions)"))
          else:
            for line in migration_plan.to_summary_lines():
              self.stdout.write(self.style.NOTICE(f"   {line}"))

          # --- MIGRATION safety checks (debug-only, best effort) ---
          try:
            if migration_plan is None or not migration_plan.actions:
              raise StopIteration

            # 1) Detect which datasets in scope are full refresh (truncate before load)
            full_refresh_keys = set()
            if current_state is not None:
              for ds_key in sorted(relevant_dataset_keys or set()):
                if "." not in ds_key:
                  continue
                migration_schema_short, ds_name = ds_key.split(".", 1)
                td = (
                  TargetDataset.objects
                  .select_related("target_schema")
                  .filter(target_schema__short_name=migration_schema_short, target_dataset_name=ds_name)
                  .first()
                )
                if td is None:
                  continue
                lp = build_load_plan(td)
                if should_truncate_before_load(td, lp):
                  full_refresh_keys.add(ds_key)

            suppressed = []
            for a in (migration_plan.actions or ()):
              if getattr(a, "action_type", None) == "RENAME_COLUMN":
                ds_key = getattr(a, "dataset_key", None)
                if ds_key in full_refresh_keys:
                  suppressed.append(a)

            if suppressed:
              self.stdout.write(self.style.NOTICE(
                f"-- MIGRATION safety: suppressed_full_refresh_col_renames={len(suppressed)} "
                "(implied by DROP+CREATE)"
              ))
              for a in suppressed[:10]:
                self.stdout.write(self.style.NOTICE(
                  f"   ~ implied_by_recreate: {a.dataset_key}.{a.previous_column_name} -> {a.column_name}"
                ))
              if len(suppressed) > 10:
                self.stdout.write(self.style.NOTICE(
                  f"   ... and {len(suppressed) - 10} more"
                ))

            # 2) Hist companion coverage (informational)
            # If a base dataset historizes, ensure either:
            # - the hist dataset is in scope and has corresponding rename actions, or
            # - we at least know it's out of scope.
            hist_pairs = []
            if current_state is not None:
              by_key = current_state.datasets_by_key
              for base_key in sorted(relevant_dataset_keys or set()):
                ds = by_key.get(base_key)
                if ds is None:
                  continue
                if not getattr(ds, "historize", False) or getattr(ds, "is_hist", False):
                  continue
                cand = f"{ds.schema_short_name}.{ds.dataset_name}_hist"
                if cand in by_key:
                  hist_pairs.append((base_key, cand))

            if hist_pairs:
              # count rename actions per dataset
              by_ds = defaultdict(int)
              for a in (migration_plan.actions or ()):
                dk = getattr(a, "dataset_key", None)
                if dk:
                  by_ds[dk] += 1

              missing_hist = []
              for base_key, hist_key in hist_pairs:
                if hist_key in (relevant_dataset_keys or set()) and by_ds.get(hist_key, 0) == 0:
                  missing_hist.append(hist_key)

              if missing_hist:
                self.stdout.write(self.style.WARNING(
                  f"-- MIGRATION safety: hist datasets in scope without actions={len(missing_hist)}"
                ))
                for hk in missing_hist[:10]:
                  self.stdout.write(self.style.WARNING(f"   ! missing_hist_actions: {hk}"))
          except StopIteration:
            # No actions -> no safety warnings.
            pass
          except Exception as exc:
            self.stdout.write(self.style.WARNING(
              f"-- MIGRATION safety skipped: {type(exc).__name__}: {exc}"
            ))

          # ------------------------------------------------------------
          # SHADOW compare (schema ops): expected(MigrationPlan) vs actual(MaterializationPlanner)
          # Scope: schema-level operations (rename/add/drop/alter/rebuild) as tokens (NOT SQL).
          # This is best-effort. In enforce-mode, mismatches block execute-runs.
          # ------------------------------------------------------------
          try:
            expected_actions = [
              a for a in (migration_plan.actions or ())
              if getattr(a, "action_type", None) in SCHEMA_OP_ACTION_TYPES
            ]

            # Only compare when the migration plan contains schema-op actions.
            # Otherwise planner-driven drift would be reported without architecture intent.
            if expected_actions:
              mat_policy = load_materialization_policy()
              mat_policy = replace(mat_policy, debug_plan=bool(debug_plan))
              # CLI can only enable; never override env/policy from True -> False.
              if allow_type_alter:
                mat_policy = replace(mat_policy, allow_type_alter=True)

              # Introspection engine handling mirrors run_single_target_dataset:
              # Databricks prefers exec_engine-only behavior.
              target_sa_engine = None
              try:
                if (system.type or "").lower() != "databricks":
                  target_sa_engine = engine_for_target(
                    target_short_name=system.short_name,
                    system_type=system.type,
                  )
              except Exception:
                target_sa_engine = None

              actual: set[str] = set()
              full_refresh_keys: set[str] = set()
              comparable_dataset_keys: set[str] = set()
              type_drift_kind_by_ds_col: dict[tuple[str, str], str] = {}

              for ds_key in sorted(relevant_dataset_keys or set()):
                schema_short_local, ds_name_local = split_dataset_key(ds_key)
                if not schema_short_local or not ds_name_local:
                  continue

                td_shadow = (
                  TargetDataset.objects
                  .select_related("target_schema")
                  .prefetch_related("target_columns")
                  .filter(target_schema__short_name=schema_short_local, target_dataset_name=ds_name_local)
                  .first()
                )
                if td_shadow is None:
                  continue

                mat = (
                  getattr(td_shadow, "materialization_type", None)
                  or getattr(td_shadow.target_schema, "default_materialization_type", None)
                  or "table"
                )
                if mat not in ("table", "incremental"):
                  continue

                # Materialization planner is only relevant if sync is enabled for this schema.
                if (not AUTO_PROVISION_TABLES) or (schema_short_local not in mat_policy.sync_schema_shorts):
                  continue

                comparable_dataset_keys.add(ds_key)

                load_plan_shadow = _apply_execution_impact_to_load_plan(
                  td=td_shadow,
                  load_plan=build_load_plan(td_shadow),
                  impact_decision=(impact_decisions or {}).get(ds_key),
                )
                is_full_refresh_shadow = should_truncate_before_load(td_shadow, load_plan_shadow)
                if is_full_refresh_shadow:
                  full_refresh_keys.add(ds_key)

                plan_shadow = build_materialization_plan(
                  td=td_shadow,
                  introspection_engine=target_sa_engine,
                  exec_engine=engine,
                  dialect=dialect,
                  policy=mat_policy,
                )

                # Collect TYPE_DRIFT hints so missing materialization output can be explained.
                for w in (getattr(plan_shadow, "warnings", None) or []):
                  s = str(w)
                  if not s.startswith("TYPE_DRIFT:"):
                    continue
                  m_kind = re.search(r"\bkind=([a-z_]+)\b", s, flags=re.IGNORECASE)
                  m_col = re.search(r"\bcol=([^\s]+)\b", s)
                  kind = (m_kind.group(1) if m_kind else "").strip().lower()
                  col_path = (m_col.group(1) if m_col else "").strip()
                  if kind and col_path and "." in col_path:
                    ds_k, col_name = col_path.rsplit(".", 1)
                    type_drift_kind_by_ds_col[(ds_k, col_name)] = kind

                # Shadow compare mirrors the schema steps executed by run_single_target_dataset.
                if migration_plan is not None:
                  mig_res = build_materialization_from_migration_plan(
                    td=td_shadow,
                    dataset_key=ds_key,
                    migration_plan=migration_plan,
                    dialect=dialect,
                    policy=mat_policy,
                    introspection_engine=target_sa_engine,
                    exec_engine=engine,
                    is_full_refresh=is_full_refresh_shadow,
                  )
                  ensure_steps = [
                    s for s in (getattr(plan_shadow, "steps", None) or [])
                    if getattr(s, "op", None) == "ENSURE_SCHEMA"
                  ]
                  plan_shadow.steps = ensure_steps + list(mig_res.steps or [])
                  actual.update(_schema_op_tokens_already_applied(
                    warnings=mig_res.warnings,
                    actions=migration_plan.actions,
                  ))

                if is_full_refresh_shadow:
                  keep_ops = {"ENSURE_SCHEMA", "RENAME_DATASET"}
                  plan_shadow.steps = [
                    s for s in (plan_shadow.steps or [])
                    if getattr(s, "op", None) in keep_ops
                  ]

                if no_type_changes:
                  drop_ops = {
                    "ALTER_COLUMN_TYPE",
                    "DROP_TABLE_IF_EXISTS",
                    "CREATE_TABLE",
                    "INSERT_SELECT",
                    "DROP_TABLE",
                    "RENAME_TABLE",
                  }
                  plan_shadow.steps = [
                    s for s in (plan_shadow.steps or [])
                    if getattr(s, "op", None) not in drop_ops
                  ]

                actual.update(build_actual_schema_op_tokens_from_plan(
                  plan=plan_shadow,
                  schema_short=schema_short_local,
                ))

              comparable_expected_actions = [
                action
                for action in expected_actions
                if (
                  str(getattr(action, "dataset_key", "") or "") in comparable_dataset_keys
                  or str(getattr(action, "previous_dataset_key", "") or "") in comparable_dataset_keys
                )
              ]

              expected_build = build_expected_schema_op_tokens(
                actions=comparable_expected_actions,
                full_refresh_dataset_keys=full_refresh_keys,
              )
              expected = set(expected_build.tokens)

              allow_hist_drop = _get_bool_env("ELEVATA_ALLOW_AUTO_DROP_HIST_COLUMNS", False)
              compare = compare_schema_op_tokens(
                expected=expected,
                actual=actual,
                allow_hist_drop=allow_hist_drop,
                allowed_rebuild_dataset_keys=expected_build.suppressed_full_refresh_dataset_keys,
              )

              missing = list(compare.missing)
              unexpected = list(compare.unexpected)
              suppressed_hist_drop = list(compare.suppressed_hist_drop_columns)

              self.stdout.write(self.style.NOTICE(
                f"-- SHADOW compare (schema ops): expected={len(expected)} actual={len(actual)} "
                f"missing={len(missing)} unexpected={len(unexpected)} "
                f"comparable_actions={len(comparable_expected_actions)} "
                f"suppressed_full_refresh_col_renames={expected_build.suppressed_full_refresh_col_renames} "
                f"suppressed_full_refresh_add_columns={expected_build.suppressed_full_refresh_add_columns} "
                f"suppressed_full_refresh_alter_columns={expected_build.suppressed_full_refresh_alter_columns} "
                f"suppressed_full_refresh_drop_columns={expected_build.suppressed_full_refresh_drop_columns} "
                f"suppressed_hist_drop_columns={len(suppressed_hist_drop)}"
              ))

              def _missing_note(token: str) -> str:
                p = parse_schema_op_token(token) or {}
                op = str(p.get("op") or "")
                ds = str(p.get("ds") or "")
                col = str(p.get("col") or "")
                if op != "ALTER_COLUMN" or not ds or not col:
                  return ""
                if no_type_changes:
                  return " (type changes disabled via --no-type-changes)"
                kind = type_drift_kind_by_ds_col.get((ds, col))
                if kind in ("narrowing", "incompatible"):
                  return f" (materialization skipped: unsafe type drift ({kind}) -> preflight blocks)"
                if kind:
                  return f" (materialization skipped: type drift ({kind}))"
                return ""

              if missing:
                for t in missing:
                  self.stdout.write(self.style.WARNING(
                    f"   ! missing_in_materialization: {format_schema_op_token(t)}{_missing_note(t)}"
                  ))
              if suppressed_hist_drop:
                for t in suppressed_hist_drop:
                  self.stdout.write(self.style.NOTICE(
                    f"   ~ hist_drop_suppressed (policy): {format_schema_op_token(t)}"
                  ))
              if unexpected:
                for t in unexpected:
                  self.stdout.write(self.style.WARNING(
                    f"   ! unexpected_in_materialization: {format_schema_op_token(t)}"
                  ))

              if compare.is_mismatch and arch_mode == "enforce" and execute:
                raise CommandError(
                  "Architecture guard blocked execution: schema-op shadow compare mismatch "
                  f"(missing={len(missing)}, unexpected={len(unexpected)}). "
                  "Set ELEVATA_ARCH_MODE=compare to inspect details without blocking."
                )

              dispose = getattr(target_sa_engine, "dispose", None)
              if callable(dispose):
                dispose()

            else:
              self.stdout.write(self.style.NOTICE("-- SHADOW compare (schema ops): (no actions to compare)"))

          except Exception as exc:
            # Best-effort by default. In enforce-mode we block execute-runs if the
            # compare could not be performed.
            if arch_mode == "enforce" and execute:
              raise
            self.stdout.write(self.style.WARNING(
              f"-- SHADOW compare skipped: {type(exc).__name__}: {exc}"
            ))

      # -----------------------------------------------------

      dataset_runner = _run_dataset_fn
      if controlled_rebuild_request is not None:
        from metadata.architecture.controlled_rebuild_batch import wrap_controlled_rebuild_dataset_runner

        try:
          controlled_rebuild_runtime = controlled_rebuild_request.prepare_runtime(
            current_state=current_state, previous_state=previous_state,
            engine=engine, batch_run_id=batch_run_id, **rebuild_batch_binding,
          )
        except ValueError as exc:
          raise CommandError(str(exc)) from exc
        dataset_runner = wrap_controlled_rebuild_dataset_runner(
          runtime=controlled_rebuild_runtime, run_dataset_fn=_run_dataset_fn,
        )

      results, had_error = execute_plan(
        plan=plan,
        execution_order=execution_order,
        policy=policy,
        execute=bool(execute),
        root_td=root_td,
        root_load_run_id=root_load_run_id,
        root_load_plan=root_load_plan,
        run_dataset_fn=dataset_runner,
        logger=logger,
        impact_decisions=impact_decisions,
        verify_reuse_fn=lambda td: probe_managed_view(
          target_dataset=td, dialect=dialect, exec_engine=engine, state_store=arch_state_store,
        ),
      )

      rebuild_completion_error = None
      if controlled_rebuild_runtime is not None and not had_error:
        try:
          controlled_rebuild_runtime.require_complete()
          if identity_covered_columns:
            from metadata.architecture.controlled_rebuild_batch import require_controlled_rebuild_outcomes
            confirmed_review = controlled_rebuild_request.review
            require_controlled_rebuild_outcomes(results, confirmed_review)
            required_applied = (set(confirmed_review.identity_policy_authorization.related_change_dataset_keys)
                                | set(confirmed_review.proposal.scope.affected_dataset_keys))
            if not required_applied <= applied_dataset_keys(results):
              raise ValueError("Identity Rebuild did not apply every affected contract.")
        except ValueError as exc:
          # Preserve the actual step outcomes. A batch that lacks confirmed
          # coverage must not be reported or persisted as a successful load.
          rebuild_completion_error = str(exc)
          had_error = True

      if isinstance(execution_outcome_collector, list):
        execution_outcome_collector.extend(
          dict(result)
          for result in results
        )

      # Advance from successful physical outcomes and approved metadata-only retirements.
      # Scheduler-managed steps leave persistence to their finalizer.
      if (
        arch_service is not None
        and current_state is not None
        and not had_error
        and execute
        and execution_run_plan is None
        and arch_state_store is not None
      ):
        try:
          applied_keys = applied_dataset_keys(results)
          retired_keys = set(approved_retirement.dataset_keys) if approved_retirement else set()
          expected = previous_state if baseline_was_recorded else None
          recorded, applied_state = persist_applied_architecture_state(
            store=arch_state_store,
            expected_state=expected,
            current_state=current_state,
            dataset_keys=applied_keys,
            relevant_dataset_keys=relevant_dataset_keys,
            complete_scope=complete_scope,
            initial_scope_verified=initial_scope_verified,
            allow_rebase=not no_deps and not bool(identity_covered_columns),
            approved_retirement=approved_retirement,
            **({"preserve_semantic_contract": True} if identity_covered_columns else {}),
          )
          if recorded is None and applied_state is not None:
            self.stdout.write(self.style.NOTICE(
              f"-- Initial Applied Architecture State established: "
              f"{len(applied_state.datasets)}/{len(current_state.datasets)} dataset contract(s)."
            ))
          if retired_keys:
            self.stdout.write(self.style.NOTICE(
              "-- Applied metadata-only retirements: " + ", ".join(sorted(retired_keys))
            ))
          if recorded is None and applied_state is None:
            reason = (
              "recovery of an existing target requires complete applied dataset coverage."
              if applied_keys else "no applied dataset outcomes."
            )
            self.stdout.write(self._style_warning("-- Architecture State not advanced: " + reason))
          if complete_scope:
            retained_external = {
              row["dataset"] for row in results if is_external_ingestion_handoff(row)
              and recorded is not None and not external_contract_needs_verification(
                dataset_key=row["dataset"], recorded_state=recorded, current_state=current_state,
              )
            }
            uncovered = set(current_state.datasets_by_key) - applied_keys - retained_external
            if uncovered:
              outcomes_by_key = {row.get("dataset"): row for row in results}
              details = []
              for key in sorted(uncovered):
                row = outcomes_by_key.get(key, {})
                reason = row.get("status_reason") or row.get("message") or "no outcome"
                details.append(f"{key} ({row.get('status', 'missing')}: {reason})")
              self.stdout.write(self._style_warning(
                "-- Architecture State: no applied dataset outcome for " + ", ".join(details)
              ))
        except ArchitectureStateConflict as exc:
          raise CommandError(
            f"Execution outcomes could not be recorded in Architecture State: {exc} "
            "Physical operations may already have completed. Do not retry blindly."
          ) from exc
        except Exception as exc:
          if controlled_rebuild_request is not None and controlled_rebuild_request.review.proposal.plan.intent == "IDENTITY_REBUILD":
            raise CommandError(f"Identity Rebuild could not advance Architecture State: {exc}") from exc
          if approved_retirement is not None:
            raise CommandError(f"Approved retirement could not be recorded in Architecture State: {exc}") from exc
          if initial_scope_verified:
            raise CommandError(f"Initial Applied Architecture State could not be recorded: {exc}") from exc
          self.stdout.write(self._style_warning(f"-- Architecture State not advanced: {exc}"))

      # 8.0) Build + persist load_run_snapshot (best-effort)
      root_dataset_key = f"{root_td.target_schema.short_name}.{root_td.target_dataset_name}"

      snapshot = build_execution_snapshot(
        batch_run_id=batch_run_id,
        policy=policy,
        plan=plan,
        execute=bool(execute),
        no_deps=bool(no_deps),
        continue_on_error=bool(continue_on_error),
        max_retries=int(max_retries),
        profile_name=profile.name,
        target_system_short=system.short_name,
        target_system_type=system.type,
        dialect_name=dialect.__class__.__name__,
        root_dataset_key=root_dataset_key,
        created_at=created_at,
        results=results,
        had_error=had_error,
      )

      if controlled_rebuild_runtime is not None:
        snapshot["controlled_rebuild"] = {
          "review_fingerprint": controlled_rebuild_request.expected_review_fingerprint,
          "selection_fingerprint": rebuild_selection.fingerprint,
          "history_reset_dataset_keys": list(controlled_rebuild_request.review.proposal.plan.history_reset_dataset_keys),
          "coverage_verified": not had_error,
          "completion_error": rebuild_completion_error,
          "dataset_evidence": [
            {
              "dataset": row.get("dataset"), "load_run_id": row.get("load_run_id"),
              **{name: row[name] for name in (
                "controlled_rebuild_action", "raw_rebuild_coverage", "history_reset",
              ) if name in row},
            }
            for row in results if any(name in row for name in (
              "controlled_rebuild_action", "raw_rebuild_coverage", "history_reset",
            ))
          ],
        }

      if debug_execution and not no_print:
        self.stdout.write("")
        self.stdout.write(self.style.WARNING("-- Execution snapshot (JSON):"))
        self.stdout.write(render_execution_snapshot_json(snapshot))
        self.stdout.write("")

      _write_execution_snapshot_file_best_effort(
        snapshot=snapshot,
        snapshot_dir=execution_snapshot_dir,
        batch_run_id=batch_run_id,
        write_snapshot=bool(write_execution_snapshot),
        stdout=self.stdout,
        style=self.style,
        no_print=bool(no_print),
      )

      # A distributed run-plan step is not a complete batch snapshot.
      # Architecture state and batch-level snapshots are finalized only after
      # every scheduler task has completed.
      if execution_run_plan is None:
        _persist_load_run_snapshot_best_effort(
          engine=engine,
          dialect=dialect,
          runtime_state=runtime_state,
          snapshot=snapshot,
          batch_run_id=batch_run_id,
          created_at=created_at,
          root_dataset_key=root_dataset_key,
          execute=bool(execute),
          continue_on_error=bool(continue_on_error),
          max_retries=int(max_retries),
          had_error=had_error,
          step_count=len(plan.steps),
        )

      # Snapshot diff (best-effort): DB baseline preferred, file baseline fallback
      baseline = None

      # Prefer DB baseline if provided (meta.load_run_snapshot)
      if diff_against_batch_run_id and engine is not None:
        try:
          sql = render_select_load_run_snapshot_json(
            dialect=dialect,
            meta_schema=META_SCHEMA_NAME,
            batch_run_id=str(diff_against_batch_run_id),
          )
          snapshot_json = fetch_one_value(engine, sql)

          if diff_print and not no_print:
            self.stdout.write(self.style.WARNING(
              f"-- Snapshot diff debug: baseline query returned type={type(snapshot_json)} len={len(snapshot_json) if isinstance(snapshot_json, str) else 'n/a'}"
            ))

          if snapshot_json:
            baseline = json.loads(snapshot_json)
        except Exception:
          baseline = None

      # Fallback: file baseline
      if baseline is None and diff_against_snapshot:
        try:
          baseline_json = Path(diff_against_snapshot).read_text(encoding="utf-8")
          baseline = json.loads(baseline_json)
        except Exception:
          baseline = None

      # Optional hint for live runs (only when user explicitly asked to print diffs)
      if diff_print and not no_print and diff_against_batch_run_id and baseline is None:
        self.stdout.write(self.style.WARNING(
          f"-- Snapshot diff: baseline batch_run_id not found in {META_SCHEMA_NAME}.load_run_snapshot: {diff_against_batch_run_id}"
        ))

      if baseline is not None:
        try:
          diff = diff_execution_snapshots(left=baseline, right=snapshot)

          if diff_print and not no_print:
            left_id = str(baseline.get("batch_run_id") or "baseline")
            right_id = str(snapshot.get("batch_run_id") or "current")
            self.stdout.write("")
            self.stdout.write(self.style.WARNING("-- Snapshot diff:"))
            self.stdout.write(render_execution_snapshot_diff_text(
              diff=diff,
              left_batch_run_id=left_id,
              right_batch_run_id=right_id,
            ))
        except Exception:
          pass

      # 8.1) Persist orchestration-only outcomes to meta.load_run_log
      _persist_orchestration_skip_rows_best_effort(
        engine=engine,
        dialect=dialect,
        runtime_state=runtime_state,
        results=results,
        batch_run_id=batch_run_id,
        target_system_name=system.short_name,
        profile_name=profile.name,
        execute=bool(execute),
      )

      # 9) Execution summary
      if not no_print:
        self.stdout.write("")
        if identity_rebuild:
          self.stdout.write(self.style.NOTICE(
            f"Execution summary (Identity Rebuild, {len(execution_order)} datasets, batch_run_id={batch_run_id}):"
          ))
        elif partial_load_name:
          self.stdout.write(self.style.NOTICE(
            "Execution summary "
            f"(partial load={partial_load_name}, batch_run_id={batch_run_id}):"
          ))
        elif all_datasets:
          scope = f", schema={schema_short}" if schema_short else ""
          self.stdout.write(self.style.NOTICE(
            f"Execution summary (all datasets{scope}, batch_run_id={batch_run_id}):"
          ))
        else:
          self.stdout.write(self.style.NOTICE(f"Execution summary (batch_run_id={batch_run_id}):"))

        for r in results:
          for line in _format_execution_summary_lines(r):
            self.stdout.write(line)

        self.stdout.write("")

      # Root "finished" log should use root result timing/length if available
      root_result = None
      root_dataset_key = f"{root_td.target_schema.short_name}.{root_td.target_dataset_name}"
      for r in results:
        if r.get("dataset") == root_dataset_key:
          root_result = r
          break

      if execution_run_plan is not None:
        if run_plan_path is None:
          raise CommandError(
            "Execution Run Plan step has no bound Run Plan path."
          )

        if root_result is None:
          raise CommandError(
            "Execution Run Plan step produced no outcome for "
            f"{root_dataset_key}."
          )

        outcome_path = (
          _persist_execution_run_plan_step_outcome(
            run_plan_path=run_plan_path,
            plan=execution_run_plan,
            dataset_key=root_dataset_key,
            result=dict(root_result),
            had_error=bool(had_error),
            recorded_at=now(),
          )
        )

        if not no_print:
          self.stdout.write(self.style.NOTICE(
            "Execution Run Plan step outcome written: "
            f"{outcome_path}"
          ))
          self.stdout.write("")

      sql_length = int(root_result.get("sql_length", 0)) if root_result else 0
      render_ms = float(root_result.get("render_ms", 0.0)) if root_result else 0.0
      started_at = root_result.get("started_at") if root_result else None
      finished_at = root_result.get("finished_at") if root_result else None

      def _iso(x):
        return x.isoformat() if hasattr(x, "isoformat") else x

      logger.info(
        "elevata_load finished",
        extra={
          "batch_run_id": batch_run_id,
          "load_run_id": root_load_run_id,
          "target_dataset_id": getattr(root_td, "id", None),
          "target_dataset_name": root_td.target_dataset_name,
          "sql_length": sql_length,
          "execute": execute,
          "started_at": _iso(started_at) if started_at else None,
          "finished_at": _iso(finished_at) if finished_at else None,
          "render_ms": render_ms,
        },
      )

      # If the run had failures, raise after summary/logging so the CLI remains actionable.
      if rebuild_completion_error is not None:
        raise CommandError(rebuild_completion_error)
      _raise_for_execution_failures(
        had_error=bool(had_error),
        continue_on_error=bool(continue_on_error),
        results=results,
      )

    finally:
      # Always close the execution engine if it supports close()
      if engine is not None:
        close = getattr(engine, "close", None)
        if callable(close):
          close()
