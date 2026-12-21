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

from contextlib import contextmanager
from dataclasses import dataclass
from dataclasses import replace
from datetime import datetime, timezone
from io import StringIO
import os
import re
from time import perf_counter
import uuid
from typing import Any, Callable, Literal, TYPE_CHECKING

from django.core.management import call_command
from django.core.management.base import CommandError

from metadata.architecture.applied_state import approved_retirement_selection
from metadata.architecture.control import (
  ArchitectureControlScope,
  build_architecture_control_context,
)
from metadata.architecture.execution_impact import (
  ExecutionImpactSelection,
  build_execution_impact_selection,
)
from metadata.architecture.execution_preview import (
  ArchitectureExecutionImpactBinding,
  ArchitectureExecutionPreview,
  ArchitectureExecutionPreviewError,
  build_architecture_execution_impact_binding,
  build_architecture_execution_preview,
  resolve_architecture_execution_scope,
)
from metadata.architecture.execution_record import (
  ArchitectureExecutionRecordStore,
  build_architecture_execution_record,
)


if TYPE_CHECKING:
  from metadata.architecture.controlled_rebuild_review import ControlledRebuildConfirmation
  from metadata.architecture.identity_rebuild_execution import IdentityRebuildConfirmation


ArchitectureControlledExecutionStatus = Literal[
  "success",
  "failed",
]


class ArchitectureControlledExecutionError(ValueError):
  """
  Raised when Architecture Control execution cannot run.
  """

_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")

@dataclass(frozen=True)
class ArchitectureControlledExecutionResult:
  """
  Result of a controlled Architecture Control execution.
  """
  execution_id: str
  started_by: str
  started_at: str
  finished_at: str
  duration_ms: int
  status: ArchitectureControlledExecutionStatus
  message: str
  scope_key: str
  scope_label: str
  dependency_mode: str
  report_fingerprint: str
  approval_id: str | None
  preview_fingerprint: str
  command_name: str
  command_args: tuple[str, ...]
  command_options: dict[str, Any]
  output_lines: tuple[str, ...]
  output_tail: tuple[str, ...]
  output_truncated: bool
  error_lines: tuple[str, ...]
  error_tail: tuple[str, ...]
  error_truncated: bool
  execution_record_path: str | None = None
  execution_record_fingerprint: str | None = None
  execution_record_error: str | None = None
  impact_plan_binding: ArchitectureExecutionImpactBinding | None = None
  execution_outcomes: tuple[dict[str, Any], ...] = ()
  scope_mode: str | None = None
  root_dataset_keys: tuple[str, ...] = ()
  execution_dataset_keys: tuple[str, ...] = ()
  controlled_rebuild: dict[str, Any] | None = None

  @property
  def succeeded(self) -> bool:
    """
    Return True when the controlled execution completed successfully.
    """
    return self.status == "success"


def execute_architecture_control_scope(
  scope: ArchitectureControlScope,
  *,
  actor: str = "",
  no_deps: bool = False,
  expected_preview_fingerprint: str | None = None,
  controlled_rebuild_confirmation: ControlledRebuildConfirmation | IdentityRebuildConfirmation | None = None,
  command_runner: Callable[..., Any] = call_command,
  record_store: ArchitectureExecutionRecordStore | None = None,
) -> ArchitectureControlledExecutionResult:
  """
  Execute an approved Architecture Control scope through the controlled load path.
  """
  execution_id = uuid.uuid4().hex
  started_by = actor
  started_at = _utc_now_iso()
  started_perf = perf_counter()

  identity_confirmation = False
  if controlled_rebuild_confirmation is not None:
    from metadata.architecture.identity_rebuild_execution import IdentityRebuildConfirmation
    identity_confirmation = isinstance(controlled_rebuild_confirmation, IdentityRebuildConfirmation)

  try:
    execution_scope_resolution = resolve_architecture_execution_scope(
      scope,
      no_deps=no_deps,
    )
  except ArchitectureExecutionPreviewError as exc:
    raise ArchitectureControlledExecutionError(str(exc)) from exc

  context = build_architecture_control_context(
    scope,
    execution_dataset_keys=(
      execution_scope_resolution.execution_dataset_keys
    ),
    dependency_mode=execution_scope_resolution.dependency_mode,
  )
  selected_root_dataset_keys = execution_scope_resolution.root_dataset_keys if identity_confirmation else ()
  if identity_confirmation:
    from metadata.architecture.identity_rebuild_execution import build_identity_execution_context
    try:
      context, preview, execution_scope_resolution = build_identity_execution_context(
        scope, changed_dataset_keys=controlled_rebuild_confirmation.changed_dataset_keys,
        selected_resolution=execution_scope_resolution, selected_context=context,
      )
    except (TypeError, ValueError) as exc:
      raise ArchitectureControlledExecutionError(str(exc)) from exc
  else:
    preview = build_architecture_execution_preview(
      scope,
      control_context=context,
      no_deps=no_deps,
      execution_scope_resolution=execution_scope_resolution,
    )

  if (expected_preview_fingerprint is not None
      and expected_preview_fingerprint != preview.preview_fingerprint):
    raise ArchitectureControlledExecutionError(
      "Execution preview changed. Refresh Architecture Control and execute the current preview."
    )

  if not preview.gate.can_execute and not (
      identity_confirmation and preview.gate.status == "blocked_by_policy"):
    raise ArchitectureControlledExecutionError(preview.gate.message)

  _validate_execution_impact_plan_binding(
    context=context,
    preview=preview,
  )

  impact_selection = None if identity_confirmation else _build_controlled_execution_impact_selection(
    context=context,
    preview=preview,
  )
  execution_outcome_collector: list[dict[str, Any]] = []

  rebuild_request = None
  rebuild_audit = None
  if controlled_rebuild_confirmation is not None:
    from metadata.architecture.controlled_rebuild_review import ControlledRebuildConfirmation
    from metadata.architecture.controlled_rebuild_batch import (
      ControlledRebuildBatchRequest, require_controlled_rebuild_outcomes,
    )

    try:
      if not isinstance(controlled_rebuild_confirmation, (ControlledRebuildConfirmation, IdentityRebuildConfirmation)):
        raise ValueError("Controlled Rebuild requires explicit confirmation of the reviewed request.")
      review = controlled_rebuild_confirmation.confirm(
        scope, context=context, preview=preview, execution_scope_resolution=execution_scope_resolution,
      )
      if identity_confirmation:
        if not review.identity_policy_authorization or review.proposal.plan.intent != "IDENTITY_REBUILD":
          raise ValueError("Identity Rebuild authorization is missing.")
        impact_selection = review.execution_selection.original_selection
        if impact_selection.plan_fingerprint != preview.impact_plan_binding.plan_fingerprint:
          raise ValueError("Identity Rebuild impact binding changed.")
      else:
        original_delete_scope = getattr(preview, "merge_delete_dataset_keys", None)
        if (impact_selection is None or review.execution_selection.original_selection != impact_selection
            or original_delete_scope is None
            or review.execution_selection.original_merge_delete_dataset_keys != tuple(original_delete_scope)):
          raise ValueError("Controlled Rebuild original execution selection changed.")
      rebuild_request = ControlledRebuildBatchRequest(
        review=review, expected_review_fingerprint=controlled_rebuild_confirmation.expected_review_fingerprint,
        confirmed_history_reset_dataset_keys=review.proposal.plan.history_reset_dataset_keys,
      )
      # Record the exact confirmed intent separately from the original impact
      # binding and actual dataset outcomes. These are metadata contracts and
      # fingerprints, never raw source data, connection settings or SQL.
      rebuild_audit = {
        "review": review.to_dict(),
        "confirmed_history_reset_dataset_keys": list(rebuild_request.confirmed_history_reset_dataset_keys),
      }
    except (TypeError, ValueError) as exc:
      raise ArchitectureControlledExecutionError(str(exc)) from exc

  command_name, command_args, command_options = _build_elevata_load_command(
    scope,
    no_deps=no_deps,
  )

  if scope.mode == "partial_load":
    expected_root_dataset_keys = tuple(
      (selected_root_dataset_keys if identity_confirmation else getattr(preview, "root_dataset_keys", ())) or ()
    )
    if not expected_root_dataset_keys:
      raise ArchitectureControlledExecutionError(
        "Controlled Partial Load execution requires explicit root evidence."
      )
    command_options = {
      **command_options,
      "expected_partial_load_root_keys": expected_root_dataset_keys,
    }

  if impact_selection is not None:
    command_options = {
      **command_options,
      "execution_impact_selection": impact_selection,
      "execution_outcome_collector": execution_outcome_collector,
    }

  if rebuild_request is not None:
    command_options["controlled_rebuild_request"] = rebuild_request

  # Retirement is reviewed architecture intent, not an executable dataset.
  report = getattr(context, "report", None)
  if getattr(report, "migration_actions", ()):
    try:
      retirement = approved_retirement_selection(
        report=report,
        previous_state=context.baseline_resolution.previous_state,
        current_state=context.current_state,
        approval_id=preview.approval_id,
      )
    except ValueError as exc:
      raise ArchitectureControlledExecutionError(str(exc)) from exc
    if retirement is not None:
      command_options["approved_retirement_selection"] = retirement

  merge_delete_keys = (
    rebuild_request.review.execution_selection.original_merge_delete_dataset_keys
    if identity_confirmation and rebuild_request is not None
    else getattr(preview, "merge_delete_dataset_keys", None)
  )
  if merge_delete_keys is not None:
    command_options["expected_merge_delete_dataset_keys"] = list(merge_delete_keys)

  stdout = StringIO()
  stderr = StringIO()
  command_options = {
    **command_options,
    "stdout": stdout,
    "stderr": stderr,
  }

  try:
    with _architecture_guard_enforced():
      command_runner(
        command_name,
        *command_args,
        **command_options,
      )
      if rebuild_request is not None:
        require_controlled_rebuild_outcomes(
          execution_outcome_collector, rebuild_request.review,
        )
  except CommandError as exc:
    _write_error(stderr, str(exc))
    result = _execution_result(
      execution_id=execution_id,
      started_by=started_by,
      started_at=started_at,
      started_perf=started_perf,
      status="failed",
      message=_controlled_error_message(str(exc)),
      preview=preview,
      scope_mode=scope.mode,
      command_name=command_name,
      command_args=command_args,
      command_options=command_options,
      stdout=stdout,
      stderr=stderr,
      execution_outcomes=execution_outcome_collector,
      controlled_rebuild=rebuild_audit,
    )
    return _attach_execution_record(result, record_store=record_store)
  
  except Exception as exc:
    _write_error(stderr, str(exc))
    result = _execution_result(
      execution_id=execution_id,
      started_by=started_by,
      started_at=started_at,
      started_perf=started_perf,
      status="failed",
      message=str(exc),
      preview=preview,
      scope_mode=scope.mode,
      command_name=command_name,
      command_args=command_args,
      command_options=command_options,
      stdout=stdout,
      stderr=stderr,
      execution_outcomes=execution_outcome_collector,
      controlled_rebuild=rebuild_audit,
    )
    return _attach_execution_record(result, record_store=record_store)

  actor_suffix = f" by {actor}" if actor else ""
  result = _execution_result(
    execution_id=execution_id,
    started_by=started_by,
    started_at=started_at,
    started_perf=started_perf,
    status="success",
    message=(
      f"Controlled Identity Rebuild completed for {len(preview.execution_dataset_keys)} datasets{actor_suffix}."
      if identity_confirmation else (
        f"Controlled Initial Load completed for {scope.label}{actor_suffix}."
        if rebuild_request is not None else f"Architecture execution completed for {scope.label}{actor_suffix}."
      )
    ),
    preview=preview,
    scope_mode=scope.mode,
    command_name=command_name,
    command_args=command_args,
    command_options=command_options,
    stdout=stdout,
    stderr=stderr,
    execution_outcomes=execution_outcome_collector,
    controlled_rebuild=rebuild_audit,
  )
  return _attach_execution_record(result, record_store=record_store)


def _build_elevata_load_command(
  scope: ArchitectureControlScope,
  *,
  no_deps: bool = False,
) -> tuple[str, tuple[str, ...], dict[str, Any]]:
  """
  Build the constrained elevata_load invocation for an Architecture Control scope.
  """
  options: dict[str, Any] = {
    "execute": True,
    "no_print": False,
    "no_deps": False,
  }

  if scope.mode == "all":
    options["all_datasets"] = True
    return "elevata_load", (), options

  if scope.mode == "schema":
    if not scope.schema_short:
      raise ArchitectureControlledExecutionError(
        "Schema scope requires a schema short name."
      )

    options["all_datasets"] = True
    options["schema_short"] = scope.schema_short
    return "elevata_load", (), options

  if scope.mode == "target_dataset":
    if not scope.schema_short or not scope.target_name:
      raise ArchitectureControlledExecutionError(
        "Target dataset scope requires a schema and dataset name."
      )

    options["schema_short"] = scope.schema_short
    options["no_deps"] = bool(no_deps)
    return "elevata_load", (scope.target_name,), options

  if scope.mode == "partial_load":
    partial_load_name = str(
      getattr(scope, "partial_load_name", "") or ""
    ).strip()
    if not partial_load_name:
      raise ArchitectureControlledExecutionError(
        "Partial Load scope requires a Partial Load name."
      )
    if no_deps:
      raise ArchitectureControlledExecutionError(
        "Partial Load execution always includes required dependencies."
      )

    options["partial_load_name"] = partial_load_name
    return "elevata_load", (), options

  raise ArchitectureControlledExecutionError(
    f"Unsupported Architecture Control scope: {scope.mode}"
  )


def _validate_execution_impact_plan_binding(
  *,
  context: Any,
  preview: ArchitectureExecutionPreview,
) -> None:
  """
  Verify that controlled execution still references the previewed impact plan.

  Synthetic legacy contexts without an execution_impact_plan attribute remain
  supported by focused service tests. Real Architecture Control contexts always
  expose either a plan or an explicit integration error.
  """
  if not hasattr(context, "execution_impact_plan"):
    return

  current_binding = build_architecture_execution_impact_binding(
    context,
    execution_dataset_keys=preview.execution_dataset_keys,
    dependency_mode=preview.dependency_mode,
  )
  preview_binding = getattr(preview, "impact_plan_binding", None)

  if current_binding != preview_binding:
    raise ArchitectureControlledExecutionError(
      "Execution Impact Plan changed between context assembly and execution "
      "preview. Refresh Architecture Control before executing the scope."
    )

  if current_binding is None:
    raise ArchitectureControlledExecutionError(
      "Controlled execution requires an available Execution Impact Plan."
    )


def _build_controlled_execution_impact_selection(
  *,
  context: Any,
  preview: ArchitectureExecutionPreview,
) -> ExecutionImpactSelection | None:
  """
  Build the internal runtime selection from the bound impact plan.

  Synthetic legacy test contexts without an impact-plan attribute retain the
  pre-impact execution path. Real Architecture Control contexts fail closed.
  """
  if not hasattr(context, "execution_impact_plan"):
    return None

  plan = getattr(context, "execution_impact_plan", None)
  if plan is None:
    raise ArchitectureControlledExecutionError(
      "Controlled execution requires an available Execution Impact Plan."
    )

  try:
    selection = build_execution_impact_selection(
      plan,
      execution_dataset_keys=preview.execution_dataset_keys,
    )
  except ValueError as exc:
    raise ArchitectureControlledExecutionError(str(exc)) from exc

  binding = getattr(preview, "impact_plan_binding", None)
  if (
    binding is None
    or binding.plan_fingerprint != selection.plan_fingerprint
  ):
    raise ArchitectureControlledExecutionError(
      "Execution Impact Selection does not match the bound execution preview."
    )

  return selection


def _execution_result(
  *,
  execution_id: str,
  started_by: str,
  started_at: str,
  started_perf: float,
  status: ArchitectureControlledExecutionStatus,
  message: str,
  preview: ArchitectureExecutionPreview,
  scope_mode: str,
  command_name: str,
  command_args: tuple[str, ...],
  command_options: dict[str, Any],
  stdout: StringIO,
  stderr: StringIO,
  execution_outcomes: list[dict[str, Any]],
  controlled_rebuild: dict[str, Any] | None = None,
) -> ArchitectureControlledExecutionResult:
  """
  Build a normalized controlled execution result.
  """
  public_options = {
    key: value
    for key, value in command_options.items()
    if key not in {
      "stdout",
      "stderr",
      "execution_impact_selection",
      "execution_outcome_collector",
      "expected_partial_load_root_keys",
      "approved_retirement_selection",
      "controlled_rebuild_request",
    }
  }
  output_lines, output_truncated = _captured_lines(stdout.getvalue())
  error_lines, error_truncated = _captured_lines(stderr.getvalue())
  finished_at = _utc_now_iso()
  duration_ms = int((perf_counter() - started_perf) * 1000)

  return ArchitectureControlledExecutionResult(
    execution_id=execution_id,
    started_by=started_by,
    started_at=started_at,
    finished_at=finished_at,
    duration_ms=duration_ms,
    status=status,
    message=message,
    scope_key=preview.scope_key,
    scope_label=preview.scope_label,
    scope_mode=str(scope_mode or "").strip(),
    dependency_mode=preview.dependency_mode,
    root_dataset_keys=tuple(
      getattr(preview, "root_dataset_keys", ()) or ()
    ),
    execution_dataset_keys=tuple(
      getattr(preview, "execution_dataset_keys", ()) or ()
    ),
    report_fingerprint=preview.report_fingerprint,
    approval_id=preview.approval_id,
    preview_fingerprint=preview.preview_fingerprint,
    command_name=command_name,
    command_args=command_args,
    command_options=public_options,
    output_lines=output_lines,
    output_tail=_tail_from_lines(output_lines),
    output_truncated=output_truncated,
    error_lines=error_lines,
    error_tail=_tail_from_lines(error_lines),
    error_truncated=error_truncated,
    impact_plan_binding=preview.impact_plan_binding,
    controlled_rebuild=controlled_rebuild,
    execution_outcomes=tuple(
      dict(item)
      for item in execution_outcomes
    ),
  )


def _attach_execution_record(
  result: ArchitectureControlledExecutionResult,
  *,
  record_store: ArchitectureExecutionRecordStore | None,
) -> ArchitectureControlledExecutionResult:
  """
  Attach a persisted Architecture Execution Record to the result.
  """
  try:
    record = build_architecture_execution_record(result)
    store = record_store or ArchitectureExecutionRecordStore()
    record_path = store.save(record)
  except Exception as exc:
    return replace(
      result,
      execution_record_error=str(exc),
    )

  return replace(
    result,
    execution_record_path=str(record_path),
    execution_record_fingerprint=record.record_fingerprint,
  )


def _captured_lines(value: str, *, limit: int = 2000) -> tuple[tuple[str, ...], bool]:
  """
  Return captured command lines with a bounded retention limit.
  """
  lines = tuple(
    _strip_ansi(line).rstrip()
    for line in str(value or "").splitlines()
    if line.strip()
  )

  if len(lines) <= limit:
    return lines, False

  return lines[-limit:], True


def _tail_from_lines(lines: tuple[str, ...], *, limit: int = 20) -> tuple[str, ...]:
  """
  Return the last lines from captured command output.
  """
  return tuple(lines[-limit:])


def _tail_lines(value: str, *, limit: int = 20) -> tuple[str, ...]:
  """
  Return the last non-empty lines from a command stream.
  """
  lines, _truncated = _captured_lines(value)
  return _tail_from_lines(lines, limit=limit)


def _strip_ansi(value: str) -> str:
  """
  Remove terminal color escape sequences from captured command output.
  """
  return _ANSI_RE.sub("", str(value or ""))


def _write_error(stream: StringIO, message: str) -> None:
  """
  Write a command error message into the captured error stream.
  """
  if message:
    stream.write(f"{message}\n")


def _utc_now_iso() -> str:
  """
  Return the current UTC timestamp in ISO format.
  """
  return datetime.now(timezone.utc).isoformat()


def _controlled_error_message(message: str) -> str:
  """
  Return a user-facing message for controlled execution failures.
  """
  if "Architecture guard blocked execution" in message:
    return (
      "Architecture Guard blocked controlled execution. Architecture Control "
      "runs the guard in enforce mode even when the CLI environment uses compare. "
      "Inspect the execution output for shadow-compare details."
    )

  return message


@contextmanager
def _architecture_guard_enforced():
  """
  Run the controlled load path with Architecture Guard enforcement.

  This is intentionally stricter than direct CLI execution. The previous
  environment value is restored after the controlled command finishes.
  """
  previous = os.environ.get("ELEVATA_ARCH_MODE")
  os.environ["ELEVATA_ARCH_MODE"] = "enforce"

  try:
    yield
  finally:
    if previous is None:
      os.environ.pop("ELEVATA_ARCH_MODE", None)
    else:
      os.environ["ELEVATA_ARCH_MODE"] = previous