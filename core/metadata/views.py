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

import re
import traceback
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from io import StringIO
from typing import Any
from urllib.parse import urlencode
import uuid

from collections import deque
from crum import get_current_user
from django.core.management import call_command
from django.apps import apps
from django.conf import settings
from django.contrib import messages
from django.contrib.auth.decorators import login_required, permission_required
from django.core.management import call_command
from django.db import transaction
from django.db.models import Count
from django.http import JsonResponse, HttpResponse, HttpResponseBadRequest, Http404
from django.shortcuts import get_object_or_404, render, redirect
from django.template.loader import render_to_string
from django.urls import reverse
from django.views.decorators.http import require_POST, require_GET, require_http_methods
from sqlalchemy.exc import SQLAlchemyError

from generic import GenericCRUDView

from metadata.architecture.control import (
  ArchitectureControlError,
  ArchitectureControlScope,
  build_architecture_control_context,
  check_architecture_control_approval,
  create_architecture_control_approval,
  render_architecture_control_report_json,
  render_architecture_control_report_text,
)
from metadata.architecture.execution_preview import (
  ArchitectureExecutionPreviewError,
  build_architecture_execution_preview,
)
from metadata.architecture.identity_repair_ui import (
  reconciliation_blockers, reconciliation_candidate_keys,
  require_reconciliation_selection, require_manual_confirmation,
)
from metadata.architecture.controlled_rebuild_ui import (
  initial_load_action_rows,
  initial_load_candidates,
  parse_initial_load_confirmation,
  parse_initial_load_selection,
)
from metadata.architecture.execution_impact_presentation import (
  ExecutionImpactPresentationError,
  build_execution_impact_plan_presentation,
)
from metadata.architecture.execution_control import (
  ArchitectureControlledExecutionError,
  execute_architecture_control_scope,
)
from metadata.architecture.execution_record import (
  ArchitectureExecutionRecordFilters,
  ArchitectureExecutionRecordStore,
  format_architecture_execution_duration,
  render_architecture_execution_record_payload_json,
)
from metadata.architecture.paths import (
  architecture_state_file,
  resolve_architecture_approval_dir,
  resolve_architecture_artifact_context,
  resolve_architecture_execution_dir,
)
from metadata.architecture.review_briefing import (
  build_architecture_review_briefing,
)
from metadata.architecture.operations import (
  ArchitectureOperationsError,
  build_target_dataset_architecture_operations_context,
  check_target_dataset_architecture_approval,
  create_target_dataset_architecture_approval,
  render_target_dataset_architecture_report_json,
  render_target_dataset_architecture_report_text,
)
from metadata.constants import DIALECT_HINTS
from metadata.forms import QueryFilterAuthoringForm, TargetColumnForm, TargetDatasetForm
from metadata.generation.policies import (
  query_tree_allowed_for_dataset,
  query_tree_mutations_allowed_for_dataset,
  query_tree_mutation_block_reason,
)
from metadata.generation.target_generation_control import (
  render_target_generation_review_json,
)
from metadata.generation.target_generation_operations import (
  CONTROLLED_GENERATION_SCHEMA_SHORT_NAMES,
  TargetGenerationOperationsError,
  TargetGenerationReadinessError,
  apply_target_generation_operations_plan,
  build_target_generation_operations_context,
  build_target_generation_sequence_context,
  check_target_generation_operations_approval,
  create_target_generation_operations_approval,
)
from metadata.generation.target_generation_plan import (
  render_target_generation_plan_json,
)
from metadata.generation.query_contract import infer_query_node_contract
from metadata.generation.query_contract_diff import compute_contract_diff
from metadata.generation.query_governance import analyze_query_governance
from metadata.generation.validators import summarize_targetdataset_health, validate_query_tree_integrity
from metadata.ingestion.import_service import import_metadata_for_datasets
from metadata.models import (
  PartialLoad,
  QueryUnionNode,
  QueryUnionBranch,
  QueryUnionOutputColumn,
  QueryUnionBranchMapping,
  SourceDataset,
  System,
  TargetSchema,
  TargetDataset,
  TargetDatasetInput,
  TargetColumn,
)
from metadata.rendering.dialects import get_active_dialect
from metadata.rendering.builder import build_source_dataset_select_sql
from metadata.rendering.sql_service import (
  render_preview_sql,
  render_merge_sql,
  render_delete_detection_sql,
)
from metadata.services.query_graph_mutation import (
  QueryGraphMutationError,
  insert_unary_node_after,
  insert_unary_node_before,
  insert_unary_node_into_union_branch,
  insert_union_node_after,
  insert_union_node_before,
  insert_union_node_into_union_branch,
  move_unary_node_after,
  move_unary_node_before,
  move_unary_node_into_union_branch,
  remove_unary_node,
  remove_passthrough_union_node,
)
from metadata.services.query_contract_sync_trigger import trigger_query_contract_column_sync
from metadata.services.query_output_contract_guard import (
  preserve_query_output_contract,
  preserve_query_step_contract,
  evolve_union_branch_contract,
  evolve_window_output_contract,
  preserving_query_mutation_block_reason,
)
from metadata.services.lineage_analysis import collect_upstream_targets_extra, collect_downstream_targets_extra
from metadata.services.source_ingestion_readiness import (
  build_source_ingestion_readiness,
)

import logging
from time import perf_counter
logger = logging.getLogger(__name__)


_SOURCE_SQL_PREVIEW_DIALECTS = {
  "bigquery",
  "databricks",
  "duckdb",
  "fabric_warehouse",
  "mssql",
  "postgres",
  "snowflake",
}


def _source_dataset_extraction_preview(instance) -> dict[str, Any]:
  """Build a read-only source extraction SQL preview without source I/O."""
  source_system = getattr(instance, "source_system", None)
  source_type = str(getattr(source_system, "type", "") or "").strip().lower()
  if source_type not in _SOURCE_SQL_PREVIEW_DIALECTS:
    return {
      "source_extraction_sql": None,
      "source_extraction_dialect": source_type,
      "source_extraction_sql_error": (
        f"SQL preview is unavailable because elevata has no SQL renderer for source type '{source_type}'."
      ),
    }

  manager = getattr(instance, "source_columns", None)
  if manager is None:
    columns = []
  elif hasattr(manager, "filter"):
    columns = manager.filter(integrate=True)
    if hasattr(columns, "order_by"):
      columns = columns.order_by("ordinal_position")
    columns = list(columns)
  else:
    columns = [
      column
      for column in manager
      if getattr(column, "integrate", False) is True
    ]
    columns.sort(key=lambda column: getattr(column, "ordinal_position", 0))

  column_names = [
    str(getattr(column, "source_column_name", "") or "").strip()
    for column in columns
    if str(getattr(column, "source_column_name", "") or "").strip()
  ]
  if not column_names:
    return {
      "source_extraction_sql": None,
      "source_extraction_dialect": source_type,
      "source_extraction_sql_error": "SQL preview requires at least one integrated SourceColumn.",
    }

  try:
    dialect = get_active_dialect(source_type)
    sql = build_source_dataset_select_sql(
      instance,
      dialect=dialect,
      source_column_names=column_names,
      source_alias="s",
      delta_cutoff=None,
    )
  except Exception as exc:
    return {
      "source_extraction_sql": None,
      "source_extraction_dialect": source_type,
      "source_extraction_sql_error": str(exc),
    }

  return {
    "source_extraction_sql": sql,
    "source_extraction_dialect": source_type,
    "source_extraction_sql_error": None,
  }


def source_dataset_detail_context(*, request, instance) -> dict[str, Any]:
  """Build SourceDataset-specific context for the shared generic detail view."""
  context = {
    "source_ingestion_readiness": build_source_ingestion_readiness(instance),
  }
  context.update(_source_dataset_extraction_preview(instance))
  return context


def _normalize_colname(name: str) -> str:
  return (name or "").strip().lower()


def _render_sql_ok(sql: str, notice=None) -> HttpResponse:
  html = render_to_string(
    "metadata/partials/_sql_preview_block.html",
    {"ok": True, "sql": sql, "notice": notice},
  )
  return HttpResponse(html)


def _generated_identity_preview_notice(dataset):
  """Use the execution identity validator for generated SQL previews."""
  if dataset.target_schema.short_name not in {"stage", "rawcore"}:
    return None
  from metadata.generation.validators import validate_surrogate_key_integrity
  issues = validate_surrogate_key_integrity(dataset)
  if not issues:
    return None
  return HttpResponse(render_to_string(
    "metadata/partials/_sql_preview_block.html",
    {"ok": False, "readiness_notice": True,
     "prefix": "SQL preview unavailable",
     "message": "Complete the required business key and surrogate key definition before execution. " + " ".join(issues)},
  ))


def _render_sql_error(prefix: str, exc: Exception) -> HttpResponse:
  logger.exception("%s: %s", prefix, exc)
  html = render_to_string(
    "metadata/partials/_sql_preview_block.html",
    {"ok": False, "prefix": prefix, "message": str(exc)},
  )
  # SQL preview is a best-effort panel; errors are shown inline without failing the page.
  return HttpResponse(html, status=200)


def _safe_download_token(value: str | None, fallback: str) -> str:
  """
  Return a filesystem-friendly token for download filenames.
  """
  token = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(value or "").strip())
  token = token.strip("._-")
  return token or fallback


def _architecture_report_filename(target_dataset: TargetDataset) -> str:
  """
  Build a stable download filename for an architecture report.
  """
  schema_short = getattr(
    getattr(target_dataset, "target_schema", None),
    "short_name",
    None,
  )
  target_name = getattr(target_dataset, "target_dataset_name", None)

  schema_token = _safe_download_token(schema_short, "schema")
  target_token = _safe_download_token(target_name, "dataset")

  return f"{schema_token}_{target_token}_architecture_report.json"


def _architecture_control_report_filename(scope: ArchitectureControlScope) -> str:
  """
  Build a stable download filename for an Architecture Control report.
  """
  if scope.mode == "all":
    return "all_architecture_report.json"

  if scope.mode == "schema":
    schema_token = _safe_download_token(scope.schema_short, "schema")
    return f"{schema_token}_architecture_report.json"

  dataset_token = _safe_download_token(scope.dataset_key, "dataset")
  dataset_token = dataset_token.replace(".", "_")
  return f"{dataset_token}_architecture_report.json"


def _architecture_execution_record_filename(execution_id: str) -> str:
  """
  Build a stable download filename for an Architecture Execution Record.
  """
  token = _safe_download_token(execution_id, "execution")
  return f"{token}_architecture_execution_record.json"


def _parse_history_date(
  value: str | None,
  *,
  end_of_day: bool = False,
) -> datetime | None:
  """
  Parse a date filter value into a UTC timestamp.
  """
  raw_value = (value or "").strip()
  if not raw_value:
    return None

  try:
    parsed = datetime.strptime(raw_value, "%Y-%m-%d")
  except ValueError:
    return None

  if end_of_day:
    return parsed.replace(
      hour=23,
      minute=59,
      second=59,
      microsecond=999999,
      tzinfo=timezone.utc,
    )

  return parsed.replace(tzinfo=timezone.utc)


def _architecture_execution_history_filters(
  request,
  scope: ArchitectureControlScope | None,
) -> tuple[ArchitectureExecutionRecordFilters, dict[str, str]]:
  """
  Build Architecture Execution Record history filters from request parameters.
  """
  values = request.GET
  history_scope = (values.get("history_scope") or "scope").strip()
  if history_scope not in {"scope", "all"}:
    history_scope = "scope"

  status = (values.get("history_status") or "").strip()
  if status not in {"", "success", "failed"}:
    status = ""

  dependency_mode = (values.get("history_dependency_mode") or "").strip()
  if dependency_mode not in {"", "with_dependencies", "target_only"}:
    dependency_mode = ""

  started_from = (values.get("history_started_from") or "").strip()
  started_to = (values.get("history_started_to") or "").strip()

  scope_key = None
  if history_scope == "scope" and scope is not None:
    scope_key = scope.key

  filters = ArchitectureExecutionRecordFilters(
    scope_key=scope_key,
    status=status or None,
    dependency_mode=dependency_mode or None,
    started_from=_parse_history_date(started_from),
    started_to=_parse_history_date(started_to, end_of_day=True),
  )

  filter_values = {
    "history_scope": history_scope,
    "history_status": status,
    "history_dependency_mode": dependency_mode,
    "history_started_from": started_from,
    "history_started_to": started_to,
  }

  return filters, filter_values


def _retention_cutoff(days: int) -> datetime:
  """
  Return the UTC cutoff timestamp for a retention window.
  """
  return datetime.now(timezone.utc) - timedelta(days=days)


def _approval_actor_name(user) -> str:
  """
  Return the reviewer name stored in approval artifacts.
  """
  for attr in ("email", "username"):
    value = (getattr(user, attr, None) or "").strip()
    if value:
      return value

  return str(user)


def _safe_int(value: str | None) -> int | None:
  """
  Return an integer for valid request values.
  """
  if value is None:
    return None

  try:
    return int(value)
  except (TypeError, ValueError):
    return None


def _architecture_control_scope_params(request) -> dict[str, str]:
  """
  Return normalized Architecture Control scope parameters.
  """
  values = request.POST if request.method == "POST" else request.GET
  scope_mode = (values.get("scope_mode") or "all").strip()
  if scope_mode not in {"all", "schema", "target_dataset", "partial_load"}:
    scope_mode = "all"

  schema_short = (values.get("schema_short") or "").strip()
  target_dataset_id = (values.get("target_dataset_id") or "").strip()
  partial_load_name = (values.get("partial_load_name") or "").strip()

  if scope_mode == "target_dataset" and not target_dataset_id and schema_short:
    scope_mode = "schema"
  elif scope_mode == "all" and target_dataset_id:
    scope_mode = "target_dataset"
  elif scope_mode == "all" and partial_load_name:
    scope_mode = "partial_load"
  elif scope_mode == "all" and schema_short:
    scope_mode = "schema"

  params = {
    "scope_mode": scope_mode,
  }

  if scope_mode == "schema" and schema_short:
    params["schema_short"] = schema_short

  if scope_mode == "target_dataset" and target_dataset_id:
    params["target_dataset_id"] = target_dataset_id

    if (values.get("execution_no_deps") or "").strip() in {"1", "true", "on"}:
      params["execution_no_deps"] = "1"

  if scope_mode == "partial_load" and partial_load_name:
    params["partial_load_name"] = partial_load_name

  return params


def _architecture_control_no_deps_from_params(params: dict[str, str]) -> bool:
  """
  Return whether target-only execution is requested.
  """
  return (
    params.get("scope_mode") == "target_dataset"
    and params.get("execution_no_deps") == "1"
  )


def _architecture_control_scope_from_params(
  params: dict[str, str],
) -> ArchitectureControlScope:
  """
  Build an Architecture Control scope from request parameters.
  """
  scope_mode = params.get("scope_mode") or "all"

  if scope_mode == "all":
    return ArchitectureControlScope.for_all()

  if scope_mode == "schema":
    return ArchitectureControlScope.for_schema(
      params.get("schema_short") or "",
    )

  if scope_mode == "partial_load":
    return ArchitectureControlScope.for_partial_load(
      params.get("partial_load_name") or "",
    )

  if scope_mode == "target_dataset":
    target_dataset_id = _safe_int(params.get("target_dataset_id"))
    if target_dataset_id is None:
      raise ArchitectureControlError(
        "Target dataset scope requires a TargetDataset selection."
      )

    target_dataset = get_object_or_404(
      TargetDataset.objects.select_related("target_schema"),
      pk=target_dataset_id,
    )
    return ArchitectureControlScope.from_target_dataset(target_dataset)

  raise ArchitectureControlError(f"Unsupported Architecture Control scope: {scope_mode}")


def _architecture_control_redirect(
  params: dict[str, str],
  *,
  extra_params: dict[str, str] | None = None,
  fragment: str | None = None,
):
  """
  Redirect to Architecture Control with the selected scope.
  """
  redirect_params = dict(params)
  if extra_params:
    redirect_params.update(extra_params)

  querystring = urlencode(redirect_params)
  target_url = reverse("architecture_control")
  if querystring:
    target_url = f"{target_url}?{querystring}"

  fragment_value = (fragment or "").strip().lstrip("#")
  if fragment_value:
    target_url = f"{target_url}#{fragment_value}"

  return redirect(target_url)


def _target_generation_schema_from_scope_params(
  params: dict[str, str],
) -> str:
  """Return the generated schema selected by an explicit schema scope."""
  if params.get("scope_mode") != "schema":
    raise TargetGenerationOperationsError(
      "Controlled Target Generation is available for an explicit schema scope."
    )

  schema_short_name = (params.get("schema_short") or "").strip()
  if schema_short_name not in CONTROLLED_GENERATION_SCHEMA_SHORT_NAMES:
    supported = ", ".join(CONTROLLED_GENERATION_SCHEMA_SHORT_NAMES)
    raise TargetGenerationOperationsError(
      "Controlled Target Generation is available for generated schemas only "
      f"({supported})."
    )
  return schema_short_name


def _target_generation_expected_review(request) -> str:
  """Return the review fingerprint submitted by a generation UI action."""
  values = request.POST if request.method == "POST" else request.GET
  return (values.get("generation_review_fingerprint") or "").strip()


def _build_target_generation_request_context(request):
  """Build and validate the exact generation preview submitted by the UI."""
  scope_params = _architecture_control_scope_params(request)
  schema_short_name = _target_generation_schema_from_scope_params(scope_params)
  context = build_target_generation_operations_context(
    schema_short_name,
    actor=request.user,
  )
  expected_review = _target_generation_expected_review(request)
  if not expected_review:
    raise TargetGenerationOperationsError(
      "Target Generation review fingerprint is required. Refresh the preview."
    )
  if expected_review != context.review.review_fingerprint:
    raise TargetGenerationOperationsError(
      "Target Generation preview changed. Review the refreshed plan before "
      "continuing."
    )
  return scope_params, schema_short_name, context


def _target_generation_querystring(
  scope_params: dict[str, str],
  review_fingerprint: str,
) -> str:
  """Return scope parameters bound to one exact generation review."""
  params = dict(scope_params)
  params["generation_review_fingerprint"] = review_fingerprint
  return urlencode(params)


def _store_target_generation_result(request, operation_result) -> str | None:
  """Store compact guarded-generation evidence for post-redirect rendering."""
  session = getattr(request, "session", None)
  if session is None:
    return None

  apply_result = operation_result.apply_result
  residual_context = operation_result.residual_context
  result_id = uuid.uuid4().hex
  payload = {
    "result_id": result_id,
    "schema_short_name": operation_result.context.schema_short_name,
    "summary_text": apply_result.summary_text,
    "plan_fingerprint": apply_result.plan_fingerprint,
    "review_fingerprint": apply_result.generation_review_fingerprint,
    "approval_id": apply_result.generation_approval_id,
    "planned_action_count": apply_result.planned_action_count,
    "consumed_action_count": apply_result.consumed_action_count,
    "residual_action_count": apply_result.residual_action_count,
    "residual_plan_fingerprint": apply_result.residual_plan_fingerprint,
    "processed_dataset_count": apply_result.processed_dataset_count,
    "processed_column_count": apply_result.processed_column_count,
    "retired_dataset_count": apply_result.retired_dataset_count,
    "reactivated_dataset_count": apply_result.reactivated_dataset_count,
    "target_metadata_fingerprint_before": (
      apply_result.target_metadata_fingerprint_before
    ),
    "target_metadata_fingerprint_after": (
      apply_result.target_metadata_fingerprint_after
    ),
    "converged": apply_result.converged,
    "residual_review_fingerprint": (
      residual_context.review.review_fingerprint
    ),
  }

  stored_results = session.get("architecture_control_generation_results")
  if not isinstance(stored_results, dict):
    stored_results = {}

  stored_results[result_id] = payload
  recent_ids = list(stored_results.keys())[-5:]
  session["architecture_control_generation_results"] = {
    key: stored_results[key]
    for key in recent_ids
  }
  if hasattr(session, "modified"):
    session.modified = True
  return result_id


def _target_generation_result_for_schema(
  request,
  schema_short_name: str,
):
  """Return one stored generation result for the selected schema."""
  session = getattr(request, "session", None)
  if session is None:
    return None

  result_id = (request.GET.get("generation_result_id") or "").strip()
  if not result_id:
    return None

  stored_results = session.get("architecture_control_generation_results")
  if not isinstance(stored_results, dict):
    return None

  result = stored_results.get(result_id)
  if not isinstance(result, dict):
    return None
  if result.get("schema_short_name") != schema_short_name:
    return None
  return result


def _store_architecture_control_execution_result(request, result) -> str | None:
  """
  Store an Architecture Control execution result for UI rendering.
  """
  session = getattr(request, "session", None)
  if session is None:
    return None

  succeeded = bool(getattr(result, "succeeded", False))
  status = getattr(result, "status", None) or (
    "success" if succeeded else "failed"
  )
  result_id = uuid.uuid4().hex

  payload = {
    "result_id": result_id,
    "execution_id": getattr(result, "execution_id", ""),
    "started_by": getattr(result, "started_by", ""),
    "started_at": getattr(result, "started_at", ""),
    "finished_at": getattr(result, "finished_at", ""),
    "duration_ms": getattr(result, "duration_ms", 0),
    "duration_label": format_architecture_execution_duration(
      getattr(result, "duration_ms", 0),
    ),
    "status": status,
    "succeeded": succeeded,
    "message": getattr(result, "message", ""),
    "scope_key": getattr(result, "scope_key", ""),
    "scope_label": getattr(result, "scope_label", ""),
    "dependency_mode": getattr(result, "dependency_mode", ""),
    "report_fingerprint": getattr(result, "report_fingerprint", ""),
    "approval_id": getattr(result, "approval_id", None),
    "preview_fingerprint": getattr(result, "preview_fingerprint", ""),
    "command_name": getattr(result, "command_name", ""),
    "command_args": list(getattr(result, "command_args", ()) or ()),
    "command_options": dict(getattr(result, "command_options", {}) or {}),
    "output_lines": list(getattr(result, "output_lines", ()) or ()),
    "output_tail": list(getattr(result, "output_tail", ()) or ()),
    "output_truncated": bool(getattr(result, "output_truncated", False)),
    "error_lines": list(getattr(result, "error_lines", ()) or ()),
    "error_tail": list(getattr(result, "error_tail", ()) or ()),
    "error_truncated": bool(getattr(result, "error_truncated", False)),
    "execution_record_path": getattr(result, "execution_record_path", None),
    "execution_record_fingerprint": getattr(
      result,
      "execution_record_fingerprint",
      None,
    ),
    "execution_record_error": getattr(result, "execution_record_error", None),
  }

  stored_results = session.get("architecture_control_execution_results")
  if not isinstance(stored_results, dict):
    stored_results = {}

  stored_results[result_id] = payload
  recent_ids = list(stored_results.keys())[-5:]
  session["architecture_control_execution_results"] = {
    key: stored_results[key]
    for key in recent_ids
  }
  session["architecture_control_last_execution"] = payload

  if hasattr(session, "modified"):
    session.modified = True

  return result_id


def _architecture_control_execution_result_for_scope(
  request,
  scope,
  *,
  report_fingerprint: str | None = None,
):
  """
  Return the stored execution result for the selected Architecture Control scope.
  """
  if scope is None:
    return None

  session = getattr(request, "session", None)
  if session is None:
    return None

  result_id = (request.GET.get("execution_result_id") or "").strip()
  if not result_id:
    return None

  stored_results = session.get("architecture_control_execution_results")
  if isinstance(stored_results, dict):
    result = stored_results.get(result_id)
  else:
    result = session.get("architecture_control_last_execution")
    if not isinstance(result, dict) or result.get("result_id") != result_id:
      result = None

  if not isinstance(result, dict):
    return None

  if result.get("scope_key") != scope.key:
    return None

  return result


def _build_architecture_control_review_briefing(
  *,
  control_context: Any | None,
  scope: ArchitectureControlScope | None,
  execution_preview: Any | None,
  execution_preview_error: str | None,
):
  """
  Build the optional Architecture Review Briefing for the Control page.
  """
  if control_context is None or scope is None:
    return None

  if getattr(control_context, "report", None) is None:
    return None

  if getattr(control_context, "review_status", None) is None:
    return None

  try:
    return build_architecture_review_briefing(
      control_context=control_context,
      scope=scope,
      execution_preview=execution_preview,
      execution_preview_error=execution_preview_error,
    )
  except Exception as exc:
    logger.exception("Architecture Control Review Briefing failed: %s", exc)
    return None


def make_crud_view(model):
  """Dynamically create a CRUD view for a given model."""
  return type(
    f"{model.__name__}CRUDView",
    (GenericCRUDView,),
    {
      "model": model,
      "template_list": "generic/list.html",
      "template_form": "generic/form.html",
      "template_confirm_delete": "generic/confirm_delete.html",
    },
  )


# Dynamically make all models in metadata App CRUD views
metadata_models = apps.get_app_config("metadata").get_models()
globals().update({
  f"{model.__name__}CRUDView": make_crud_view(model)
  for model in metadata_models
})

# ensure CRUD views use the validated forms
TargetColumnCRUDView.form_class = TargetColumnForm  # type: ignore[attr-defined]
TargetDatasetCRUDView.form_class = TargetDatasetForm  # type: ignore[attr-defined]

# helper
def _is_htmx(request):
  return request.headers.get("HX-Request") == "true"


def _get_actor_from_request(request):
  """
  Resolve the effective actor for explicit audit attribution in direct
  query-builder actions.
  """
  actor = get_current_user()
  if getattr(actor, "is_authenticated", False):
    return actor

  actor = getattr(request, "user", None)
  if getattr(actor, "is_authenticated", False):
    return actor

  return None


def _save_with_actor(obj, actor, update_fields=None):
  """
  Persist an ORM instance with explicit audit attribution.
  """
  if actor is not None:
    if not obj.pk and not getattr(obj, "created_by_id", None):
      obj.created_by = actor
    obj.updated_by = actor

    if update_fields is not None:
      fields = list(update_fields)
      if "updated_by" not in fields:
        fields.append("updated_by")
      update_fields = list(dict.fromkeys(fields))

  if update_fields is None:
    obj.save()
  else:
    obj.save(update_fields=update_fields)


@login_required
@permission_required("metadata.change_sourcedataset", raise_exception=True)
@require_POST
def import_dataset_metadata(request, pk: int):
  ds = get_object_or_404(SourceDataset.objects.select_related("source_system"), pk=pk)
  if not ds.source_system.is_source:
    raise Http404("Metadata import is only allowed for source systems.")
  autointegrate_pk = request.POST.get("autointegrate_pk", "on") == "on"
  reset_flags = request.POST.get("reset_flags") == "on"

  qs = SourceDataset.objects.filter(pk=ds.pk)
  if not qs.exists():
    ctx = {"scope": "dataset", "dataset": ds, "empty": True, "result": {"datasets": 0, "columns_imported": 0}}
    return render(request, "metadata/partials/_import_result.html", ctx) if _is_htmx(request) \
      else HttpResponseBadRequest("Dataset not marked for metadata import.")

  try:
    result = import_metadata_for_datasets(qs, autointegrate_pk=autointegrate_pk, reset_flags=reset_flags)
    ctx = {"scope": "dataset", "dataset": ds, "result": result}
    return render(request, "metadata/partials/_import_result.html", ctx) if _is_htmx(request) \
      else JsonResponse({"ok": True, "result": result})

  except (SQLAlchemyError, NotImplementedError, ValueError, RuntimeError) as e:
    # typical connection/dialect/unsupported-type issues
    ctx = {
      "scope": "dataset", "dataset": ds,
      "error": str(e),
      "debug": traceback.format_exc(limit=2),
    }
    return render(request, "metadata/partials/_import_result_error.html", ctx) if _is_htmx(request) \
      else JsonResponse({"ok": False, "error": str(e)}, status=502)

  except Exception as e:
    ctx = {
      "scope": "dataset", "dataset": ds,
      "error": f"Unexpected error: {e}",
      "debug": traceback.format_exc(limit=2),
    }
    return render(request, "metadata/partials/_import_result_error.html", ctx) if _is_htmx(request) \
      else JsonResponse({"ok": False, "error": str(e)}, status=500)


@login_required
@permission_required("metadata.change_sourcedataset", raise_exception=True)
@require_POST
def import_system_metadata(request, pk: int):
  system = get_object_or_404(System, pk=pk, is_source=True)
  autointegrate_pk = request.POST.get("autointegrate_pk", "on") == "on"
  reset_flags = request.POST.get("reset_flags") == "on"

  qs = SourceDataset.objects.filter(source_system=system)
  if not qs.exists():
    ctx = {"scope": "system", "system": system, "empty": True, "result": {"datasets": 0, "columns_imported": 0}}
    return render(request, "metadata/partials/_import_result.html", ctx) if _is_htmx(request) \
      else HttpResponseBadRequest("No datasets on this system are stored.")

  try:
    result = import_metadata_for_datasets(qs, autointegrate_pk=autointegrate_pk, reset_flags=reset_flags)
    ctx = {"scope": "system", "system": system, "result": result}
    return render(request, "metadata/partials/_import_result.html", ctx) if _is_htmx(request) \
      else JsonResponse({"ok": True, "result": result})

  except (SQLAlchemyError, NotImplementedError, ValueError, RuntimeError) as e:
    ctx = {
      "scope": "system", "system": system,
      "error": str(e),
      "debug": traceback.format_exc(limit=2),
    }
    return render(request, "metadata/partials/_import_result_error.html", ctx) if _is_htmx(request) \
      else JsonResponse({"ok": False, "error": str(e)}, status=502)

  except Exception as e:
    ctx = {
      "scope": "system", "system": system,
      "error": f"Unexpected error: {e}",
      "debug": traceback.format_exc(limit=2),
    }
    return render(request, "metadata/partials/_import_result_error.html", ctx) if _is_htmx(request) \
      else JsonResponse({"ok": False, "error": str(e)}, status=500)


@login_required
def source_type_hint(request):
  """
  Returns a tiny HTML snippet as a hint for the selected source-system type.
  If no type is selected yet, returns an empty string.
  """
  code = (request.GET.get("type") or "").strip().lower()
  if not code:
    return HttpResponse("")  # nothing yet

  text = DIALECT_HINTS.get(code) or DIALECT_HINTS.get("default", "No specific notes.")
  docs_url = getattr(settings, "DOCS_BACKENDS_URL", "https://github.com/elevata-labs/elevata/blob/main/docs/source_backends.md")
  html = (
    f'<div class="small text-muted">'
    f'{text} '
    f'<a href="{docs_url}" target="_blank" rel="noopener">Docs</a>'
    f'</div>'
  )

  return HttpResponse(html, content_type="text/html")


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def generate_targets(request):
  """
  Trigger target generation via the management command.

  Returns a small HTML alert snippet (for HTMX) with a short summary.
  """
  buffer = StringIO()

  try:
    # Run the management command; output is captured in buffer
    call_command(
      "generate_targets",
      stdout=buffer,
      actor_id=request.user.pk,
    )

    raw_output = buffer.getvalue().strip()

    # Strip ANSI color codes (e.g. \x1b[32;1m ... \x1b[0m)
    ansi_escape = re.compile(r"\x1b\[[0-9;]*m")
    output = ansi_escape.sub("", raw_output)

    summary_line = None

    # Try to find the "Done. Total: X target datasets ..." line from the command
    if output:
      for line in output.splitlines():
        line = line.strip()
        if line.startswith("Done. Total:"):
          summary_line = line

    if summary_line is not None:
      msg = summary_line.removeprefix("Done. ").strip()
    else:
      # Fallback: show last (clean) line of command output or a generic message
      if output:
        msg = output.splitlines()[-1]
      else:
        msg = "Target generation completed."

    return HttpResponse(
      '<div class="alert alert-success py-1 px-2 mb-0 small">'
      f'{msg}'
      '</div>'
    )

  except Exception as e:
    return HttpResponse(
      '<div class="alert alert-danger py-1 px-2 mb-0 small">'
      f'Generation failed: {e}'
      '</div>',
      status=500,
    )
  
@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_sql_preview(request, pk: int):
  dataset = get_object_or_404(TargetDataset, pk=pk)

  dialect_name = request.GET.get("dialect") or None
  dialect = get_active_dialect(dialect_name)

  from metadata.generation.window_fn_registry import (
    IncompleteWindowConfiguration, window_authoring_projection,
  )
  from metadata.generation.query_contract import IncompleteUnionConfiguration, union_authoring_projection
  try:
    notice = _generated_identity_preview_notice(dataset)
    if notice is not None:
      return notice
    sql = render_preview_sql(dataset, dialect)
    return _render_sql_ok(sql)
  except IncompleteUnionConfiguration as exc:
    try:
      with union_authoring_projection(), window_authoring_projection():
        sql = render_preview_sql(dataset, dialect)
      return _render_sql_ok(sql, notice=(
        "Incomplete UNION: the SQL below excludes branches with missing mappings and any incomplete window outputs. "
        "Execution is blocked until reconciliation and active window configuration are complete. " + str(exc)
      ))
    except Exception as partial_exc:
      return _render_sql_error("Incomplete UNION: SQL preview unavailable", partial_exc)
  except IncompleteWindowConfiguration as exc:
    try:
      with window_authoring_projection():
        sql = render_preview_sql(dataset, dialect)
      return _render_sql_ok(sql, notice=(
        "Incomplete query: the SQL below shows only configured outputs. "
        "Execution is blocked until active window columns are complete. " + str(exc)
      ))
    except Exception as partial_exc:
      return _render_sql_error("SQL preview failed", partial_exc)
  except Exception as e:
    return _render_sql_error("SQL preview failed", e)
  

@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_merge_sql_preview(request, pk):
  dataset = get_object_or_404(TargetDataset, pk=pk)

  dialect_name = request.GET.get("dialect") or None
  dialect = get_active_dialect(dialect_name)

  try:
    notice = _generated_identity_preview_notice(dataset)
    if notice is not None:
      return notice
    sql = render_merge_sql(dataset, dialect, presentation=True)
    return _render_sql_ok(sql)
  except Exception as e:
    return _render_sql_error("SQL preview failed", e)


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_delete_sql_preview(request, pk):
  dataset = get_object_or_404(TargetDataset, pk=pk)

  dialect_name = request.GET.get("dialect") or None
  dialect = get_active_dialect(dialect_name)

  try:
    notice = _generated_identity_preview_notice(dataset)
    if notice is not None:
      return notice
    sql = render_delete_detection_sql(dataset, dialect, presentation=True)
    return _render_sql_ok(sql)
  except Exception as e:
    return _render_sql_error("SQL preview failed", e)


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_lineage(request, pk):
  """
  Read-only lineage overview for a single TargetDataset.

  Shows:
    - Upstream inputs (source datasets + upstream target datasets)
    - Downstream datasets that use this dataset as upstream
    - Incoming / outgoing semantic references (FK-style relationships)
  """
  dataset = get_object_or_404(
    TargetDataset.objects.select_related("target_schema"),
    pk=pk,
  )

  depth = int(request.GET.get("depth") or 0)
  depth = max(0, min(depth, 6))  # depth here = extra depth beyond direct

  show_inactive = request.GET.get("show_inactive") == "1"

  upstream_qs = (
    dataset.input_links
    .select_related("source_dataset", "upstream_target_dataset")
    .order_by("role", "id")
  )
  if not show_inactive:
    upstream_qs = upstream_qs.filter(active=True)

  upstream_inputs = upstream_qs

  # Downstream: other targets that use this dataset as input (via upstream_target_dataset)
  downstream_inputs = (
    TargetDatasetInput.objects
    .select_related("target_dataset")
    .filter(upstream_target_dataset=dataset)
    .order_by("target_dataset__target_dataset_name")
  )

  upstream_transitive = {}
  downstream_transitive = {}
  upstream_levels_desc = []
  downstream_levels_desc = []
  reverse_count = 0
  impact_count = 0

  if depth > 0:
    upstream_transitive = collect_upstream_targets_extra(dataset, depth)
    downstream_transitive = collect_downstream_targets_extra(dataset, depth)

    upstream_levels_desc = sorted(upstream_transitive.items(), key=lambda x: x[0], reverse=True)
    downstream_levels_desc = sorted(downstream_transitive.items(), key=lambda x: x[0], reverse=True)

    reverse_count = sum(len(v) for v in upstream_transitive.values())
    impact_count = sum(len(v) for v in downstream_transitive.values())

  # Semantic references (FK-style)
  incoming_refs = (
    dataset.incoming_references
    .select_related("referencing_dataset")
    .order_by("referencing_dataset__target_dataset_name")
  )
  outgoing_refs = (
    dataset.outgoing_references
    .select_related("referenced_dataset")
    .order_by("referenced_dataset__target_dataset_name")
  )

  # Effective materialization (schema default + override)
  if hasattr(dataset, "effective_materialization_type"):
    eff_attr = getattr(dataset, "effective_materialization_type")
    effective_mat = eff_attr() if callable(eff_attr) else eff_attr
  else:
    effective_mat = getattr(dataset, "materialization_type", None) or getattr(
      dataset.target_schema, "default_materialization_type", "table"
    )

  health_level, health_messages = summarize_targetdataset_health(dataset)

  # --- Impact counts (for header badge) ---
  reverse_count = 0
  impact_count = 0
  if depth > 0:
    reverse_count = sum(len(v) for v in upstream_transitive.values())
    impact_count = sum(len(v) for v in downstream_transitive.values())

  context = {
    "object": dataset,
    "title": f"Lineage for {dataset.target_dataset_name}",
    "upstream_inputs": upstream_inputs,
    "downstream_inputs": downstream_inputs,
    "upstream_levels_desc": upstream_levels_desc,
    "downstream_levels_desc": downstream_levels_desc,
    "incoming_refs": incoming_refs,
    "outgoing_refs": outgoing_refs,
    "effective_materialization": effective_mat,
    "health_level": health_level,
    "health_messages": health_messages,
    "depth_options": [0, 1, 2, 3],
    "depth": depth,
    "reverse_count": reverse_count,
    "impact_count": impact_count,
  }

  return render(request, "metadata/lineage/targetdataset_lineage.html", context)

@require_GET
def targetcolumn_upstream_meta(request):
  """
  Returns datatype metadata for a given upstream TargetColumn.
  GET params:
    - upstream_column_id
  """
  col_id = request.GET.get("upstream_column_id")
  if not col_id:
    return JsonResponse({"error": "missing upstream_column_id"}, status=400)

  try:
    col = TargetColumn.objects.get(pk=col_id)
  except TargetColumn.DoesNotExist:
    return JsonResponse({"error": "not found"}, status=404)

  nullable = col.nullable
  dataset_id = request.GET.get("target_dataset_id", "")
  if dataset_id.isdigit():
    from metadata.generation.join_contract import direct_projection_requires_nullable
    dataset = TargetDataset.objects.select_related("target_schema").filter(pk=dataset_id).first()
    nullable = direct_projection_requires_nullable(dataset, col)
  return JsonResponse({
    "datatype": col.datatype or "",
    "max_length": col.max_length,
    "decimal_precision": col.decimal_precision,
    "decimal_scale": col.decimal_scale,
    "nullable": nullable,
  })


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_query_contract_view(request, pk: int):
  td = get_object_or_404(TargetDataset, pk=pk)
  query_root = getattr(td, "query_root", None)
  query_head = getattr(td, "query_head", None) or query_root
  cr = infer_query_node_contract(query_head) if query_head else None
  gov = analyze_query_governance(query_head) if query_head else None
  diff = compute_contract_diff(query_head) if query_head else None

  ctx = {
    "title": "Query contract",
    "object": td,
    "has_query_root": bool(query_root),
    "query_root": query_root,
    "query_head": query_head,
    "contract_columns": (cr.columns if cr else []),
    "contract_issues": (cr.issues if cr else []),
    "governance": gov,
    "contract_diff": diff,
  }
  return render(request, "metadata/query/targetdataset_query_contract.html", ctx)


def _initial_load_available(scope, resolution, preview):
  """Cheap UI affordance only; never build coverage or a rebuild review here."""
  if not scope or not resolution or not preview or not preview.gate.can_execute:
    return False
  source_target_ids = []
  for dataset in resolution.execution_order:
    layer = dataset.target_schema.short_name
    materialization = dataset.effective_materialization_type
    if (
      (layer == "bizcore" or (scope.mode == "all" and layer == "rawcore"))
      and materialization in {"table", "incremental"}
      and dataset.incremental_strategy in {"append", "merge", "snapshot"}
    ):
      return True
    if (
      layer in {"raw", "stage", "rawcore"}
      and materialization != "external_passthrough"
      and not dataset.is_hist
    ):
      source_target_ids.append(dataset.pk)
  return bool(source_target_ids) and TargetDatasetInput.objects.filter(
    target_dataset_id__in=source_target_ids, active=True, source_dataset__incremental=True,
  ).exists()


def _initial_load_scope_params(request):
  """Do not normalize a missing/malformed operational scope into a global load."""
  values = request.POST if request.method == "POST" else request.GET
  mode = values.get("scope_mode")
  required = {
    "schema": "schema_short", "target_dataset": "target_dataset_id",
    "partial_load": "partial_load_name",
  }
  params = _architecture_control_scope_params(request)
  if (mode not in {"all", *required} or mode != params["scope_mode"]
      or (mode in required and not params.get(required[mode]))):
    raise ValueError("Select an explicit Architecture Control scope before requesting an Initial Load.")
  return params


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def architecture_control(request):
  """
  Render Architecture Control for the selected architecture scope.
  """
  page_started = perf_counter()
  scope_params = _architecture_control_scope_params(request)
  # A page entry without a scope is not a request for a global review.
  # Keep the existing normalization for explicit links and action endpoints.
  requested_mode = (request.GET.get("scope_mode") or "").strip()
  has_scope_selection = bool(requested_mode or any(
    (request.GET.get(key) or "").strip()
    for key in ("schema_short", "target_dataset_id", "partial_load_name")
  ))
  if not has_scope_selection or requested_mode not in {
    "", "all", "schema", "target_dataset", "partial_load",
  }:
    scope_params = {"scope_mode": ""}
  else:
    mode = scope_params["scope_mode"]
    required_selection = {
      "schema": "schema_short",
      "target_dataset": "target_dataset_id",
      "partial_load": "partial_load_name",
    }.get(mode)
    if required_selection and not scope_params.get(required_selection):
      scope_params = {"scope_mode": ""}
  scope_querystring = urlencode(scope_params)
  scope_mode = scope_params["scope_mode"]
  scope_selected = bool(scope_mode)
  execution_no_deps = _architecture_control_no_deps_from_params(scope_params)
  selected_schema_short = scope_params.get("schema_short") or ""
  selected_target_dataset_pk = _safe_int(scope_params.get("target_dataset_id"))
  selected_partial_load_name = scope_params.get("partial_load_name") or ""

  generation_context = None
  generation_error = None
  generation_readiness_blocked = False
  generation_sequence = None
  generation_sequence_error = None
  generation_querystring = ""
  last_generation_result = None
  control_context = None
  review_status = None
  execution_preview = None
  execution_scope_resolution = None
  execution_preview_error = None
  execution_impact_presentation = None
  execution_impact_plan_error = None
  review_briefing = None
  last_execution_result = None
  execution_history = ()
  execution_history_error = None
  baseline_resolution = None
  execution_history_filters = {
    "history_scope": "scope",
    "history_status": "",
    "history_dependency_mode": "",
    "history_started_from": "",
    "history_started_to": "",
  }
  error_message = None
  runtime_context = resolve_architecture_artifact_context()
  runtime_paths = {
    "state_file": architecture_state_file(context=runtime_context),
    "approval_dir": resolve_architecture_approval_dir(context=runtime_context),
    "execution_dir": resolve_architecture_execution_dir(context=runtime_context),
  }

  scope = None
  if scope_selected:
    try:
      scope = _architecture_control_scope_from_params(scope_params)
      if scope.schema_short and not selected_schema_short:
        selected_schema_short = scope.schema_short

      control_started = perf_counter()
      control_context = build_architecture_control_context(
        scope, **({"dependency_mode": "target_only"} if execution_no_deps else {}),
      )
      logger.info("Architecture Control context (%s/%s): %.3fs", scope_mode, selected_schema_short or "-", perf_counter() - control_started)
      briefing_started = perf_counter()
      execution_scope_resolution = getattr(control_context, "execution_scope_resolution", None)

      review_status = control_context.review_status
      baseline_resolution = getattr(control_context, "baseline_resolution", None)
      execution_impact_plan_error = getattr(
        control_context,
        "execution_impact_plan_error",
        None,
      )
      execution_impact_plan = getattr(
        control_context,
        "execution_impact_plan",
        None,
      )
      execution_dataset_keys = tuple(
        getattr(
          control_context,
          "execution_dataset_keys",
          (),
        )
        or ()
      )
      if execution_impact_plan is not None:
        try:
          execution_impact_presentation = (
            build_execution_impact_plan_presentation(
              execution_impact_plan,
              execution_dataset_keys=(
                execution_dataset_keys
                or None
              ),
            )
          )
        except ExecutionImpactPresentationError as exc:
          execution_impact_plan_error = str(exc)
        except Exception as exc:
          logger.exception(
            "Architecture Control impact presentation failed: %s",
            exc,
          )
          execution_impact_plan_error = (
            f"Execution Impact Plan presentation failed: {exc}"
          )

      report_fingerprint = getattr(
        getattr(control_context, "report", None),
        "report_fingerprint",
        None,
      )
      last_execution_result = _architecture_control_execution_result_for_scope(
        request,
        scope,
        report_fingerprint=report_fingerprint,
      )
      history_filter_set, execution_history_filters = (
        _architecture_execution_history_filters(request, scope)
      )
      try:
        execution_history = ArchitectureExecutionRecordStore().list_records(
          history_filter_set,
          limit=50,
        )
      except Exception as exc:
        logger.exception("Architecture Control execution history failed: %s", exc)
        execution_history_error = str(exc)
      try:
        preview_kwargs = {
          "control_context": control_context,
          "no_deps": execution_no_deps,
        }
        if execution_scope_resolution is not None:
          preview_kwargs["execution_scope_resolution"] = (
            execution_scope_resolution
          )

        execution_preview = build_architecture_execution_preview(
          scope,
          **preview_kwargs,
        )
      except ArchitectureExecutionPreviewError as exc:
        execution_preview_error = str(exc)

      review_briefing = _build_architecture_control_review_briefing(
        control_context=control_context,
        scope=scope,
        execution_preview=execution_preview,
        execution_preview_error=execution_preview_error,
      )
      logger.info("Architecture Control presentation and briefing (%s/%s): %.3fs", scope_mode, selected_schema_short or "-", perf_counter() - briefing_started)
    except (ArchitectureControlError, ArchitectureExecutionPreviewError) as exc:
      scope = None
      error_message = str(exc)
    except Exception as exc:
      scope = None
      logger.exception("Architecture Control failed: %s", exc)
      error_message = str(exc)

  if (
    scope_mode == "schema"
    and selected_schema_short in CONTROLLED_GENERATION_SCHEMA_SHORT_NAMES
  ):
    try:
      generation_started = perf_counter()
      generation_context = build_target_generation_operations_context(
        selected_schema_short,
        actor=request.user,
      )
      logger.info("Target Generation context (%s): %.3fs", selected_schema_short, perf_counter() - generation_started)
      generation_querystring = _target_generation_querystring(
        scope_params,
        generation_context.review.review_fingerprint,
      )
      last_generation_result = _target_generation_result_for_schema(
        request,
        selected_schema_short,
      )
    except TargetGenerationReadinessError as exc:
      generation_error = str(exc)
      generation_readiness_blocked = True
    except TargetGenerationOperationsError as exc:
      generation_error = str(exc)
    except Exception as exc:
      logger.exception("Controlled Target Generation preview failed: %s", exc)
      generation_error = str(exc)

  if (
    scope_mode == "all"
    or (
      scope_mode == "schema"
      and selected_schema_short in CONTROLLED_GENERATION_SCHEMA_SHORT_NAMES
    )
  ):
    try:
      generation_started = perf_counter()
      generation_sequence = build_target_generation_sequence_context(
        selected_schema_short_name=(
          selected_schema_short if scope_mode == "schema" else ""
        ),
        actor=request.user,
        selected_context=generation_context,
      )
      logger.info("Target Generation sequence: %.3fs", perf_counter() - generation_started)
    except TargetGenerationOperationsError as exc:
      generation_sequence_error = str(exc)
    except Exception as exc:
      logger.exception("Target Generation sequence preview failed: %s", exc)
      generation_sequence_error = str(exc)

  target_schemas = (
    TargetSchema.objects
    .order_by("short_name")
  )
  target_datasets = (
    TargetDataset.objects
    .select_related("target_schema")
    .filter(active=True)
    .order_by("target_schema__short_name", "target_dataset_name", "id")
  )
  partial_loads = PartialLoad.objects.order_by("name")

  initial_load_available = False
  if getattr(getattr(request, "user", None), "has_perm", lambda _: False)("metadata.change_targetdataset"):
    try:
      initial_load_available = _initial_load_available(scope, execution_scope_resolution, execution_preview)
    except Exception:
      # Availability is an optional UI affordance; normal Architecture
      # Control and its execution gate must remain usable.
      logger.exception("Could not determine Initial Load availability")

  from metadata.models import SemanticLayer
  consumer_key_provisioning_available = False
  if (getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") == "authoring"
      and getattr(getattr(request, "user", None), "has_perm", lambda _: False)("metadata.change_targetdataset")):
    try:
      from metadata.architecture.consumer_key_serving import consumer_key_provisioning_needs_review
      consumer_key_provisioning_available = (SemanticLayer.current().use_consumer_keys
        or consumer_key_provisioning_needs_review())
    except Exception:
      # An optional control link must not disable the ordinary control page.
      logger.exception("Could not determine Consumer Key provisioning availability")

  ctx = {
    "title": "Architecture Control",
    "consumer_key_provisioning_available": consumer_key_provisioning_available,
    "initial_load_available": initial_load_available,
    "identity_repair_available": bool(
      scope and getattr(baseline_resolution, "is_recorded", False)
      and reconciliation_candidate_keys(getattr(control_context, "report", None))
    ),
    "scope": scope,
    "scope_mode": scope_mode,
    "scope_selected": scope_selected,
    "scope_params": scope_params,
    "scope_querystring": scope_querystring,
    "control_back_querystring": request.GET.urlencode(),
    "selected_schema_short": selected_schema_short,
    "selected_target_dataset_pk": selected_target_dataset_pk,
    "selected_partial_load_name": selected_partial_load_name,
    "execution_no_deps": execution_no_deps,
    "generation_context": generation_context,
    "generation_error": generation_error,
    "generation_readiness_blocked": generation_readiness_blocked,
    "generation_sequence": generation_sequence,
    "generation_sequence_error": generation_sequence_error,
    "generation_querystring": generation_querystring,
    "last_generation_result": last_generation_result,
    "controlled_generation_schemas": CONTROLLED_GENERATION_SCHEMA_SHORT_NAMES,
    "target_schemas": target_schemas,
    "target_datasets": target_datasets,
    "partial_loads": partial_loads,
    "control_context": control_context,
    "review_status": review_status,
    "execution_preview": execution_preview,
    "execution_preview_error": execution_preview_error,
    "execution_impact_presentation": execution_impact_presentation,
    "execution_impact_plan_error": execution_impact_plan_error,
    "review_briefing": review_briefing,
    "last_execution_result": last_execution_result,
    "execution_history": execution_history,
    "execution_history_error": execution_history_error,
    "execution_history_filters": execution_history_filters,
    "runtime_context": runtime_context,
    "runtime_paths": runtime_paths,
    "state_baseline_exists": runtime_paths["state_file"].exists(),
    "baseline_resolution": baseline_resolution,
    "error_message": error_message,
  }
  render_started = perf_counter()
  response = render(request, "metadata/architecture/architecture_control.html", ctx)
  logger.info("Architecture Control render (%s/%s): %.3fs; page total: %.3fs", scope_mode, selected_schema_short or "-", perf_counter() - render_started, perf_counter() - page_started)
  return response


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def architecture_control_generation_plan_download(request):
  """Download the exact Target Generation Plan shown in Architecture Control."""
  try:
    _scope_params, schema_short_name, context = (
      _build_target_generation_request_context(request)
    )
    rendered = render_target_generation_plan_json(context.plan)
  except TargetGenerationOperationsError as exc:
    return HttpResponse(
      str(exc),
      status=409,
      content_type="text/plain; charset=utf-8",
    )
  except Exception as exc:
    logger.exception("Target Generation Plan download failed: %s", exc)
    return HttpResponse(
      str(exc),
      status=500,
      content_type="text/plain; charset=utf-8",
    )

  response = HttpResponse(rendered, content_type="application/json; charset=utf-8")
  response["Content-Disposition"] = (
    'attachment; filename="'
    f'target_generation_{_safe_download_token(schema_short_name, "schema")}_'
    f'{context.plan.plan_fingerprint[:12]}.plan.json"'
  )
  return response


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def architecture_control_generation_review_download(request):
  """Download the exact Source-to-Target Generation Review shown in the UI."""
  try:
    _scope_params, schema_short_name, context = (
      _build_target_generation_request_context(request)
    )
    rendered = render_target_generation_review_json(context.review)
  except TargetGenerationOperationsError as exc:
    return HttpResponse(
      str(exc),
      status=409,
      content_type="text/plain; charset=utf-8",
    )
  except Exception as exc:
    logger.exception("Target Generation Review download failed: %s", exc)
    return HttpResponse(
      str(exc),
      status=500,
      content_type="text/plain; charset=utf-8",
    )

  response = HttpResponse(rendered, content_type="application/json; charset=utf-8")
  response["Content-Disposition"] = (
    'attachment; filename="'
    f'target_generation_{_safe_download_token(schema_short_name, "schema")}_'
    f'{context.review.review_fingerprint[:12]}.review.json"'
  )
  return response


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def architecture_control_generation_approve(request):
  """Create a Generation Approval for the exact preview shown in the UI."""
  started = perf_counter()
  scope_params = _architecture_control_scope_params(request)
  note = request.POST.get("note") or ""

  try:
    schema_short_name = _target_generation_schema_from_scope_params(scope_params)
    result = create_target_generation_operations_approval(
      schema_short_name,
      expected_review_fingerprint=_target_generation_expected_review(request),
      approved_by=_approval_actor_name(request.user),
      note=note,
      actor=request.user,
    )
    messages.success(request, "Generation approved successfully. You can now apply the reviewed metadata changes.")
  except TargetGenerationOperationsError as exc:
    messages.error(request, str(exc))
  except Exception as exc:
    logger.exception("Target Generation approval failed: %s", exc)
    messages.error(request, str(exc))

  logger.info("Target Generation approval POST (%s): %.3fs", scope_params.get("schema_short") or "-", perf_counter() - started)
  return _architecture_control_redirect(
    scope_params,
    fragment="target-generation",
  )


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
@require_POST
def architecture_control_generation_approval_check(request):
  """Check the stored Generation Approval against the current exact review."""
  scope_params = _architecture_control_scope_params(request)

  try:
    schema_short_name = _target_generation_schema_from_scope_params(scope_params)
    result = check_target_generation_operations_approval(
      schema_short_name,
      expected_review_fingerprint=_target_generation_expected_review(request),
      actor=request.user,
    )
    if result.is_valid:
      messages.success(request, result.message)
    else:
      messages.warning(request, result.message)
  except TargetGenerationOperationsError as exc:
    messages.error(request, str(exc))
  except Exception as exc:
    logger.exception("Target Generation approval check failed: %s", exc)
    messages.error(request, str(exc))

  return _architecture_control_redirect(
    scope_params,
    fragment="target-generation",
  )


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def architecture_control_generation_apply(request):
  """Apply the exact reviewed Target Generation Plan through guarded apply."""
  started = perf_counter()
  scope_params = _architecture_control_scope_params(request)
  generation_result_id = None

  try:
    schema_short_name = _target_generation_schema_from_scope_params(scope_params)
    result = apply_target_generation_operations_plan(
      schema_short_name,
      expected_review_fingerprint=_target_generation_expected_review(request),
      actor=request.user,
    )
    generation_result_id = _store_target_generation_result(request, result)
    if result.apply_result.converged:
      messages.success(request, f"{schema_short_name.upper()} metadata successfully updated.")
    else:
      messages.warning(
        request,
        (
          f"{schema_short_name.upper()} metadata updated, but further changes remain. "
          "Review the remaining changes before applying them; a new approval may be required."
        ),
      )
  except TargetGenerationOperationsError as exc:
    messages.error(request, str(exc))
  except Exception as exc:
    logger.exception("Guarded Target Generation apply failed: %s", exc)
    messages.error(request, str(exc))

  extra_params = {}
  if generation_result_id:
    extra_params["generation_result_id"] = generation_result_id
  logger.info("Target Generation apply POST (%s): %.3fs", scope_params.get("schema_short") or "-", perf_counter() - started)
  return _architecture_control_redirect(
    scope_params,
    extra_params=extra_params,
    fragment="target-generation",
  )


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def architecture_control_report(request):
  """
  Render the Architecture Control report as text.
  """
  scope_params = _architecture_control_scope_params(request)

  try:
    scope = _architecture_control_scope_from_params(scope_params)
    rendered = render_architecture_control_report_text(
      scope, **({"dependency_mode": "target_only"} if _architecture_control_no_deps_from_params(scope_params) else {}),
    )
  except ArchitectureControlError as exc:
    return HttpResponse(
      str(exc),
      status=400,
      content_type="text/plain; charset=utf-8",
    )
  except Exception as exc:
    logger.exception("Architecture Control report rendering failed: %s", exc)
    return HttpResponse(
      str(exc),
      status=500,
      content_type="text/plain; charset=utf-8",
    )

  return HttpResponse(rendered, content_type="text/plain; charset=utf-8")


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def architecture_control_report_download(request):
  """
  Download the Architecture Control report as deterministic JSON.
  """
  scope_params = _architecture_control_scope_params(request)

  try:
    scope = _architecture_control_scope_from_params(scope_params)
    rendered = render_architecture_control_report_json(
      scope, **({"dependency_mode": "target_only"} if _architecture_control_no_deps_from_params(scope_params) else {}),
    )
  except ArchitectureControlError as exc:
    return HttpResponse(
      str(exc),
      status=400,
      content_type="text/plain; charset=utf-8",
    )
  except Exception as exc:
    logger.exception("Architecture Control report download failed: %s", exc)
    return HttpResponse(
      str(exc),
      status=500,
      content_type="text/plain; charset=utf-8",
    )

  response = HttpResponse(rendered, content_type="application/json; charset=utf-8")
  response["Content-Disposition"] = (
    f'attachment; filename="{_architecture_control_report_filename(scope)}"'
  )
  return response


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def architecture_control_approve(request):
  """
  Create an approval artifact for the selected Architecture Control scope.
  """
  scope_params = _architecture_control_scope_params(request)
  note = request.POST.get("note") or ""
  approved_by = _approval_actor_name(request.user)

  try:
    scope = _architecture_control_scope_from_params(scope_params)
    report_fingerprint = (request.POST.get("report_fingerprint") or "").strip()
    if not report_fingerprint:
      raise ArchitectureControlError("Refresh and review the architecture report before approving.")
    result = create_architecture_control_approval(
      scope,
      approved_by=approved_by,
      note=note,
      **({"dependency_mode": "target_only"} if _architecture_control_no_deps_from_params(scope_params) else {}),
      expected_report_fingerprint=report_fingerprint,
    )
    messages.success(
      request,
      (
        "Architecture approval artifact created: "
        f"{result.artifact.approval_id}"
      ),
    )
  except ArchitectureControlError as exc:
    messages.error(request, str(exc))
  except Exception as exc:
    logger.exception("Architecture Control approval failed: %s", exc)
    messages.error(request, str(exc))

  return _architecture_control_redirect(scope_params)


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
@require_POST
def architecture_control_approval_check(request):
  """
  Check the stored approval artifact against the selected scope report.
  """
  scope_params = _architecture_control_scope_params(request)

  try:
    scope = _architecture_control_scope_from_params(scope_params)
    result = check_architecture_control_approval(
      scope, **({"dependency_mode": "target_only"} if _architecture_control_no_deps_from_params(scope_params) else {}),
    )
    if result.is_valid:
      messages.success(request, result.message)
    else:
      messages.warning(request, result.message)
  except ArchitectureControlError as exc:
    messages.error(request, str(exc))
  except Exception as exc:
    logger.exception("Architecture Control approval check failed: %s", exc)
    messages.error(request, str(exc))

  return _architecture_control_redirect(scope_params)


def _identity_repair_context(request):
  """Use the existing control context, including its dependency mode and runtime."""
  params = _initial_load_scope_params(request)
  scope = _architecture_control_scope_from_params(params)
  context = build_architecture_control_context(
    scope, **({"dependency_mode": "target_only"} if _architecture_control_no_deps_from_params(params) else {}),
  )
  if not reconciliation_candidate_keys(context.report):
    raise ValueError("No current column-reconciliation policy block in this scope.")
  if not context.baseline_resolution.is_recorded:
    raise ValueError("Identity change review requires a recorded architecture baseline.")
  return params, scope, context


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_GET
def architecture_control_identity_review(request):
  """Review identity impact and offer an explicitly confirmed scoped rebuild."""
  from metadata.architecture.controlled_rebuild_policy import (
    assess_identity_rebuild_policy, _propose_assessed_identity_rebuild,
  )
  from metadata.architecture.controlled_rebuild_scope import build_controlled_rebuild_graph
  from metadata.materialization.policy import load_materialization_policy

  ctx = {"title": "Identity change review"}
  try:
    params, scope, context = _identity_repair_context(request)
    ctx.update(
      scope=scope, scope_params=params, scope_querystring=urlencode(params), runtime_context=context.artifact_context,
      blockers=reconciliation_blockers(context.report),
      blocker_rows=tuple({"dataset_key": item.dataset_key, "column_name": item.column_name,
                          "reason": item.message.split(". Restore", 1)[0]}
                         for item in reconciliation_blockers(context.report)),
    )
    graph = build_controlled_rebuild_graph(current_state=context.current_state)
    assessment = assess_identity_rebuild_policy(
      graph=graph, previous_state=context.baseline_resolution.previous_state,
      current_state=context.current_state, policy=load_materialization_policy(),
    )
    # Roots are limited to the currently displayed scope. The impact closure
    # itself is complete, including consumers outside that scope.
    roots = tuple(sorted(set(assessment.candidate_root_dataset_keys)
                         & set(reconciliation_candidate_keys(context.report))))
    ctx["findings"] = tuple(
      item for item in assessment.findings
      if item.dataset_key in set(reconciliation_candidate_keys(context.report))
    )
    if roots:
      proposal = _propose_assessed_identity_rebuild(
        graph=graph, assessment=assessment, changed_dataset_keys=roots,
        profile_name=context.artifact_context.profile_name,
        target_system_short=context.artifact_context.target_system_short,
        scope_key=scope.key,
      )
      resolved = proposal.rebuild_proposal.scope
      execution_keys = set(context.execution_dataset_keys)
      ctx.update(
        identity_proposal=proposal, roots=resolved.root_dataset_keys,
        affected_keys=resolved.affected_dataset_keys,
        required_resets=resolved.required_history_reset_dataset_keys,
        history_review_keys=resolved.history_compatibility_review_dataset_keys,
        outside_execution_keys=tuple(sorted(set(resolved.affected_dataset_keys) - execution_keys)),
        remaining_findings=tuple(item for item in assessment.findings
          if item.decision_index in proposal.remaining_scope_blocker_indexes),
      )
      # Reset targets are proposed, never implicitly confirmed. The POST
      # must confirm each table and the complete reviewed execution.
      from metadata.architecture.identity_rebuild_execution import (
        build_identity_execution_context, build_identity_rebuild_review_from_context, identity_rebuild_action_rows,
      )
      from metadata.architecture.execution_preview import resolve_architecture_execution_scope
      from metadata.architecture.controlled_rebuild_ui import rebuild_issue_rows
      try:
        no_deps = _architecture_control_no_deps_from_params(params)
        resolution = context.execution_scope_resolution or resolve_architecture_execution_scope(scope, no_deps=no_deps)
        repair_context, preview, repair_resolution = build_identity_execution_context(
          scope, changed_dataset_keys=roots, selected_resolution=resolution,
          selected_context=context,
        )
        review = build_identity_rebuild_review_from_context(
          scope, context=repair_context, preview=preview, execution_scope_resolution=repair_resolution,
          changed_dataset_keys=roots, reset_history_dataset_keys=resolved.affected_history_dataset_keys,
        )
        ctx.update(
          identity_review=review, identity_request_roots=roots,
          reset_keys=review.proposal.plan.history_reset_dataset_keys,
          review_fingerprint=review.fingerprint, preview_fingerprint=preview.preview_fingerprint,
          action_rows=identity_rebuild_action_rows(review),
          issues=rebuild_issue_rows(review.issues),
        )
      except (ArchitectureControlError, ArchitectureExecutionPreviewError, ValueError) as exc:
        ctx["identity_execution_error"] = str(exc)
  except (ArchitectureControlError, ValueError) as exc:
    ctx["error_message"] = str(exc)
  except Exception:
    logger.exception("Identity change review failed")
    ctx["error_message"] = "Could not prepare the identity change review. See the application log."
  return render(request, "metadata/architecture/architecture_control_identity_review.html", ctx)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_http_methods(["GET", "POST"])
def architecture_control_reconcile(request):
  """Administrative attestation of an independently completed physical migration."""
  from metadata.architecture.reconciliation import (
    reconciliation_scope, reconciliation_payload, verify_reconciliation_scope, commit_reconciliation,
  )
  from metadata.config.profiles import load_profile
  from metadata.config.targets import get_target_system
  import json

  # Reconciliation advances applied state without running the normal load;
  # it is an administrative operation, not a regular dataset edit.
  if not request.user.is_superuser:
    from django.core.exceptions import PermissionDenied
    raise PermissionDenied("Architecture reconciliation requires an administrator.")

  ctx = {"title": "Reconcile migrated datasets"}
  try:
    params, scope, context = _identity_repair_context(request)
    candidates = reconciliation_candidate_keys(context.report)
    ctx.update(
      scope=scope, scope_params=params, scope_querystring=urlencode(params),
      runtime_context=context.artifact_context, candidate_keys=candidates,
      blockers=reconciliation_blockers(context.report),
    )
    if request.method == "POST":
      phase = request.POST.get("reconciliation_phase")
      if phase not in {"review", "confirm"}:
        raise ValueError("Choose Review or Confirm reconciliation.")
      keys = require_reconciliation_selection(request.POST.getlist("reconcile_dataset"), report=context.report)
      reason = str(request.POST.get("reconciliation_reason") or "").strip()
      expected = request.POST.get("reconciliation_fingerprint")
      if phase == "confirm":
        require_manual_confirmation(
          phase=phase, confirmed=request.POST.get("reconciliation_attested"),
          fingerprint=expected, reason=reason,
        )

      profile = load_profile(None)
      system = get_target_system(None)
      runtime = context.artifact_context
      if profile.name != runtime.profile_name or system.short_name != runtime.target_system_short:
        raise ValueError("Active reconciliation target changed. Refresh Architecture Control.")
      store = context.state_store
      current = context.current_state
      previous = store.load()
      if previous is None or previous != context.baseline_resolution.previous_state:
        raise ValueError("Recorded architecture baseline changed. Refresh Architecture Control.")
      keys = reconciliation_scope(current=current, previous=previous, dataset_keys=keys)
      verified = verify_reconciliation_scope(
        current=current, scope=keys, dialect=get_active_dialect(system.type), target_system=system,
      )
      review = reconciliation_payload(
        context=runtime, previous=previous, current=current, scope=keys,
        verified_metadata_fingerprint=verified,
      )
      if phase == "confirm":
        if expected != review["reconciliation_fingerprint"]:
          raise ValueError("Reconciliation fingerprint changed. Review the current selection again.")
        receipt = commit_reconciliation(
          store=store, previous=previous, current=current, scope=keys, review=review,
          reason=f"{_approval_actor_name(request.user)}: {reason}",
        )
        messages.success(request, "Selected architecture contracts reconciled." if receipt
                         else "Selected architecture contracts already match the recorded state.")
        return _architecture_control_redirect(params)
      ctx.update(
        review=review, selected_keys=keys,
        contract_json=json.dumps(review["dataset_contracts"], indent=2, ensure_ascii=False),
      )
  except (ArchitectureControlError, ValueError) as exc:
    ctx["error_message"] = str(exc)
  except Exception:
    logger.exception("Architecture reconciliation failed")
    ctx["error_message"] = "Reconciliation could not complete. See the application log."
  return render(request, "metadata/architecture/architecture_control_reconcile.html", ctx)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_http_methods(["GET", "POST"])
def architecture_control_initial_load(request):
  """Read-only Initial Load selection and review in the existing control scope."""
  from metadata.architecture.controlled_rebuild_review import build_controlled_rebuild_review
  from metadata.architecture.controlled_rebuild_ui import rebuild_issue_rows
  from metadata.architecture.controlled_rebuild_scope import build_controlled_rebuild_graph
  from metadata.architecture.execution_preview import resolve_architecture_execution_scope

  ctx = {"title": "Initial Load", "scope_querystring": "", "scope_params": {}}
  try:
    params = _initial_load_scope_params(request)
    scope = _architecture_control_scope_from_params(params)
    no_deps = _architecture_control_no_deps_from_params(params)
    ctx.update(
      scope=scope, scope_params=params, scope_querystring=urlencode(params),
      execution_no_deps=no_deps,
    )
    if request.method == "POST":
      selection = parse_initial_load_selection(request.POST, scope_mode=scope.mode)
      review = build_controlled_rebuild_review(scope, no_deps=no_deps, **selection.review_kwargs())
      proposal = review.proposal
      action_rows = initial_load_action_rows(proposal.plan.actions, review.execution_selection)
      ctx.update(
        profile_name=proposal.plan.profile_name, target_system_short=proposal.plan.target_system_short,
        review=review, selection=selection,
        review_fingerprint=review.fingerprint,
        action_rows=action_rows,
        configured_count=len(proposal.plan.actions) - len(action_rows),
        history_keys=proposal.scope.affected_history_dataset_keys,
        reset_keys=proposal.plan.history_reset_dataset_keys,
        issues=rebuild_issue_rows(review.issues),
      )
    else:
      resolution = resolve_architecture_execution_scope(scope, no_deps=no_deps)
      context = build_architecture_control_context(
        scope, execution_dataset_keys=resolution.execution_dataset_keys,
        dependency_mode=resolution.dependency_mode,
      )
      preview = build_architecture_execution_preview(
        scope, control_context=context, no_deps=no_deps, execution_scope_resolution=resolution,
      )
      if not preview.gate.can_execute:
        raise ValueError(preview.gate.message)
      graph = build_controlled_rebuild_graph(current_state=context.current_state)
      sources, bizcore = initial_load_candidates(graph, resolution.execution_dataset_keys)
      source_options = tuple(SourceDataset.objects.filter(pk__in=sources).select_related(
        "source_system").order_by("source_system__short_name", "schema_name", "source_dataset_name")) if sources else ()
      if {item.pk for item in source_options} != set(sources):
        raise ValueError("Source dataset selection changed. Refresh Architecture Control.")
      all_available = scope.mode == "all" and bool(sources or bizcore or any(
        node.layer == "rawcore" and node.incremental_table
        and node.dataset_key in resolution.execution_dataset_keys for node in graph.nodes
      ))
      ctx.update(
        profile_name=context.artifact_context.profile_name,
        target_system_short=context.artifact_context.target_system_short,
        source_options=source_options, bizcore_options=bizcore,
        all_available=all_available, selection_available=bool(sources or bizcore),
      )
  except (ArchitectureControlError, ArchitectureExecutionPreviewError, ValueError) as exc:
    ctx["error_message"] = str(exc)
  except Exception:
    logger.exception("Initial Load review failed")
    ctx["error_message"] = "Could not prepare the Initial Load review. See the application log."
  return render(request, "metadata/architecture/architecture_control_initial_load.html", ctx)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def architecture_control_execute(request):
  """
  Execute the selected Architecture Control scope through the controlled load path.
  """
  scope_params = _architecture_control_scope_params(request)
  execution_no_deps = _architecture_control_no_deps_from_params(scope_params)
  actor = _approval_actor_name(request.user)

  try:
    scope = _architecture_control_scope_from_params(scope_params)
    expected_preview = str(request.POST.get("preview_fingerprint") or "").strip()
    if not expected_preview:
      raise ArchitectureControlledExecutionError(
        "Execution preview is missing. Refresh Architecture Control before executing."
      )
    kwargs = {}
    has_identity = any(key.startswith("identity_") for key in request.POST)
    has_initial = any(key.startswith("initial_load") for key in request.POST)
    if has_identity and has_initial:
      raise ArchitectureControlledExecutionError("Identity Rebuild and Initial Load require separate reviews.")
    if has_identity:
      from metadata.architecture.identity_rebuild_execution import parse_identity_rebuild_confirmation
      try:
        _initial_load_scope_params(request)
        kwargs["controlled_rebuild_confirmation"] = parse_identity_rebuild_confirmation(request.POST)
      except ValueError as exc:
        raise ArchitectureControlledExecutionError(str(exc)) from exc
    if has_initial:
      try:
        _initial_load_scope_params(request)
        kwargs["controlled_rebuild_confirmation"] = parse_initial_load_confirmation(
          request.POST, scope_mode=scope.mode,
        )
      except ValueError as exc:
        raise ArchitectureControlledExecutionError(str(exc)) from exc

    result = execute_architecture_control_scope(
      scope,
      actor=actor,
      no_deps=execution_no_deps,
      expected_preview_fingerprint=expected_preview,
      **kwargs,
    )
    execution_result_id = _store_architecture_control_execution_result(
      request,
      result,
    )
    if result.succeeded:
      messages.success(request, result.message)
    else:
      messages.error(
        request,
        "Controlled execution failed. See the execution record for details.",
      )

    execution_id = str(getattr(result, "execution_id", "") or "").strip()
    if getattr(result, "execution_record_path", None) and execution_id:
      back_querystring = urlencode(scope_params)
      detail_querystring = urlencode({"back": back_querystring})
      detail_url = reverse(
        "architecture_execution_record_detail",
        args=[execution_id],
      )
      return redirect(f"{detail_url}?{detail_querystring}")

    if getattr(result, "execution_record_error", None):
      messages.warning(
        request,
        "Controlled execution finished, but no execution record was stored.",
      )
  except (ArchitectureControlError, ArchitectureControlledExecutionError) as exc:
    messages.error(request, str(exc))
  except Exception as exc:
    logger.exception("Architecture Control execution failed: %s", exc)
    messages.error(request, str(exc))

  extra_params = {}
  if "execution_result_id" in locals() and execution_result_id:
    extra_params["execution_result_id"] = execution_result_id

  return _architecture_control_redirect(
    scope_params,
    extra_params=extra_params,
    fragment="execution-history" if extra_params else None,
  )


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def architecture_execution_record_detail(request, execution_id: str):
  """
  Render one stored Architecture Execution Record.
  """
  store = ArchitectureExecutionRecordStore()

  try:
    payload = store.load_payload(execution_id)
    summary = store.load_summary(execution_id)
  except FileNotFoundError:
    raise Http404("Architecture Execution Record not found.")
  except Exception as exc:
    logger.exception("Architecture Execution Record detail failed: %s", exc)
    return HttpResponse(
      str(exc),
      status=400,
      content_type="text/plain; charset=utf-8",
    )

  back_querystring = (request.GET.get("back") or "").strip()
  back_url = reverse("architecture_control")
  if back_querystring:
    back_url = f"{back_url}?{back_querystring}#execution-history"

  output_lines = payload.get("output_lines")
  error_lines = payload.get("error_lines")
  has_output_lines = isinstance(output_lines, list)
  has_error_lines = isinstance(error_lines, list)

  ctx = {
    "title": "Architecture Execution Record",
    "execution_id": execution_id,
    "record": summary,
    "payload": payload,
    "payload_json": render_architecture_execution_record_payload_json(payload),
    "back_url": back_url,
    "output_lines": output_lines if has_output_lines else None,
    "error_lines": error_lines if has_error_lines else None,
    "has_output_lines": has_output_lines,
    "has_error_lines": has_error_lines,
  }
  return render(
    request,
    "metadata/architecture/architecture_execution_record_detail.html",
    ctx,
  )


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def architecture_execution_record_download(request, execution_id: str):
  """
  Download one stored Architecture Execution Record as deterministic JSON.
  """
  store = ArchitectureExecutionRecordStore()

  try:
    payload = store.load_payload(execution_id)
    rendered = render_architecture_execution_record_payload_json(payload)
  except FileNotFoundError:
    raise Http404("Architecture Execution Record not found.")
  except Exception as exc:
    logger.exception("Architecture Execution Record download failed: %s", exc)
    return HttpResponse(
      str(exc),
      status=400,
      content_type="text/plain; charset=utf-8",
    )

  response = HttpResponse(rendered, content_type="application/json; charset=utf-8")
  response["Content-Disposition"] = (
    f'attachment; filename="{_architecture_execution_record_filename(execution_id)}"'
  )
  return response


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def architecture_execution_record_delete_old(request):
  """
  Delete stored Architecture Execution Records older than the selected retention window.
  """
  scope_params = _architecture_control_scope_params(request)
  retention_days = _safe_int(request.POST.get("retention_days"))
  allowed_days = {7, 30, 90, 180, 365}

  if retention_days not in allowed_days:
    messages.error(request, "Unsupported execution record retention window.")
    return _architecture_control_redirect(
      scope_params,
      fragment="execution-history",
    )

  cutoff = _retention_cutoff(retention_days)

  try:
    deleted = ArchitectureExecutionRecordStore().delete_older_than(cutoff)
  except Exception as exc:
    logger.exception("Architecture Execution Record retention failed: %s", exc)
    messages.error(request, str(exc))
    return _architecture_control_redirect(
      scope_params,
      fragment="execution-history",
    )

  messages.success(
    request,
    f"Deleted {deleted} Architecture Execution Record(s) older than {retention_days} days.",
  )

  return _architecture_control_redirect(
    scope_params,
    fragment="execution-history",
  )


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_architecture_review(request, pk: int):
  """
  Render the architecture review status for one TargetDataset.
  """
  td = get_object_or_404(
    TargetDataset.objects.select_related("target_schema"),
    pk=pk,
  )

  review_status = None
  error_message = None

  try:
    operations_context = build_target_dataset_architecture_operations_context(td)
    review_status = operations_context.review_status
  except ArchitectureOperationsError as exc:
    error_message = str(exc)
  except Exception as exc:
    logger.exception("Architecture review status failed: %s", exc)
    error_message = str(exc)

  ctx = {
    "title": "Architecture review",
    "object": td,
    "review_status": review_status,
    "error_message": error_message,
  }
  return render(request, "metadata/architecture/targetdataset_architecture_review.html", ctx)


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_architecture_report(request, pk: int):
  """
  Render the scoped Architecture Change Report as text.
  """
  td = get_object_or_404(
    TargetDataset.objects.select_related("target_schema"),
    pk=pk,
  )

  try:
    rendered = render_target_dataset_architecture_report_text(td)
  except ArchitectureOperationsError as exc:
    return HttpResponse(
      str(exc),
      status=400,
      content_type="text/plain; charset=utf-8",
    )
  except Exception as exc:
    logger.exception("Architecture report rendering failed: %s", exc)
    return HttpResponse(
      str(exc),
      status=500,
      content_type="text/plain; charset=utf-8",
    )

  return HttpResponse(rendered, content_type="text/plain; charset=utf-8")


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_architecture_report_download(request, pk: int):
  """
  Download the scoped Architecture Change Report as deterministic JSON.
  """
  td = get_object_or_404(
    TargetDataset.objects.select_related("target_schema"),
    pk=pk,
  )

  try:
    rendered = render_target_dataset_architecture_report_json(td)
  except ArchitectureOperationsError as exc:
    return HttpResponse(
      str(exc),
      status=400,
      content_type="text/plain; charset=utf-8",
    )
  except Exception as exc:
    logger.exception("Architecture report download failed: %s", exc)
    return HttpResponse(
      str(exc),
      status=500,
      content_type="text/plain; charset=utf-8",
    )

  response = HttpResponse(rendered, content_type="application/json; charset=utf-8")
  response["Content-Disposition"] = (
    f'attachment; filename="{_architecture_report_filename(td)}"'
  )
  return response


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def targetdataset_architecture_approve(request, pk: int):
  """
  Create an approval artifact for the scoped Architecture Change Report.
  """
  td = get_object_or_404(
    TargetDataset.objects.select_related("target_schema"),
    pk=pk,
  )

  note = request.POST.get("note") or ""
  approved_by = _approval_actor_name(request.user)

  try:
    result = create_target_dataset_architecture_approval(
      td,
      approved_by=approved_by,
      note=note,
    )
    messages.success(
      request,
      (
        "Architecture approval artifact created: "
        f"{result.artifact.approval_id}"
      ),
    )
  except ArchitectureOperationsError as exc:
    messages.error(request, str(exc))
  except Exception as exc:
    logger.exception("Architecture approval failed: %s", exc)
    messages.error(request, str(exc))

  return redirect("targetdataset_architecture_review", pk=td.pk)


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
@require_POST
def targetdataset_architecture_approval_check(request, pk: int):
  """
  Check the stored approval artifact against the scoped report.
  """
  td = get_object_or_404(
    TargetDataset.objects.select_related("target_schema"),
    pk=pk,
  )

  try:
    result = check_target_dataset_architecture_approval(td)
    if result.is_valid:
      messages.success(request, result.message)
    else:
      messages.warning(request, result.message)
  except ArchitectureOperationsError as exc:
    messages.error(request, str(exc))
  except Exception as exc:
    logger.exception("Architecture approval check failed: %s", exc)
    messages.error(request, str(exc))

  return redirect("targetdataset_architecture_review", pk=td.pk)


@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_query_contract_json(request, pk: int):
  td = get_object_or_404(TargetDataset, pk=pk)
  query_root = getattr(td, "query_root", None)
  query_head = getattr(td, "query_head", None) or query_root
  if not query_head:
    return JsonResponse({
      "ok": True,
      "has_query_root": False,
      "columns": [],
      "issues": [],
      "governance": analyze_query_governance(None),
    })  

  cr = infer_query_node_contract(query_head)
  return JsonResponse({
    "ok": True,
    "has_query_root": True,
    "query_root_id": query_root.id if query_root else None,
    "query_head_id": query_head.id if query_head else None,
    "columns": cr.columns,
    "issues": cr.issues,
    "governance": analyze_query_governance(query_head),    
  })


def targetdataset_query_tree_view(request, pk: int):
  td = get_object_or_404(TargetDataset, pk=pk)
  query_root = getattr(td, "query_root", None)
  query_head = getattr(td, "query_head", None) or query_root
  gov = analyze_query_governance(query_head)
  cr = infer_query_node_contract(query_head) if query_head else None  

  nodes = []
  edges = []

  if query_head:
    q = deque([(query_head, 0)])
    seen = set()

    while q:
      n, lvl = q.popleft()
      nid = int(getattr(n, "id", 0) or 0)
      if not nid or nid in seen:
        continue
      seen.add(nid)

      ntype = (getattr(n, "node_type", "") or "").strip().lower()
      name = (getattr(n, "name", "") or "").strip()
      label = name or f"node:{nid}"

      child_ids = []
      summary = ""

      if ntype == "select":
        summary = "Base select"

      elif ntype == "aggregate":
        agg = getattr(n, "aggregate", None)
        if agg and getattr(agg, "input_node", None):
          inp = agg.input_node
          cid = int(getattr(inp, "id", 0) or 0)
          if cid:
            child_ids.append(cid)
            edges.append((nid, cid))
            q.append((inp, lvl + 1))
        gk = agg.group_keys.count() if agg else 0
        ms = agg.measures.count() if agg else 0
        summary = f"group_keys={gk}, measures={ms}"

      elif ntype == "union":
        un = getattr(n, "union", None)
        branch_cnt = un.branches.count() if un else 0
        out_cnt = un.output_columns.count() if un else 0
        summary = f"branches={branch_cnt}, output_cols={out_cnt}"
        if un:
          for b in un.branches.all().order_by("ordinal_position", "id"):
            inp = getattr(b, "input_node", None)
            cid = int(getattr(inp, "id", 0) or 0) if inp else 0
            if cid:
              child_ids.append(cid)
              edges.append((nid, cid))
              q.append((inp, lvl + 1))

      elif ntype == "filter":
        flt = getattr(n, "filter", None)
        summary = "row filter"
        if flt and getattr(flt, "input_node", None):
          inp = flt.input_node
          cid = int(getattr(inp, "id", 0) or 0)
          if cid:
            child_ids.append(cid)
            edges.append((nid, cid))
            q.append((inp, lvl + 1))

      elif ntype == "window":
        w = getattr(n, "window", None)
        col_cnt = w.columns.count() if w else 0
        summary = f"window_cols={col_cnt}"
        if w and getattr(w, "input_node", None):
          inp = w.input_node
          cid = int(getattr(inp, "id", 0) or 0)
          if cid:
            child_ids.append(cid)
            edges.append((nid, cid))
            q.append((inp, lvl + 1))

      nodes.append({
        "id": nid,
        "level": lvl,
        "type": ntype,
        "label": label,
        "summary": summary,
        "children": child_ids,
      })

  ctx = {
    "title": "Query tree",
    "object": td,
    "has_query_root": bool(query_root),
    "query_root": query_root,
    "query_head": query_head,
    "has_query_head": bool(query_head),
    "nodes": sorted(nodes, key=lambda x: (x["level"], x["id"])),
    "edges": edges,
    "contract_columns": (cr.columns if cr else []),
    "contract_issues": (cr.issues if cr else []),
    "governance": gov,
  }
  return render(request, "metadata/query/targetdataset_query_tree.html", ctx)

def _query_builder_structure(node, path=None):
  """
  Build the read-only Query Builder canvas structure from a query head.

  The structure mirrors query semantics rather than database row order. Unary
  operators expose one input, while UNION exposes ordered branch inputs. Cycles
  are represented defensively instead of recursing indefinitely.
  """
  if node is None:
    return None

  path = set(path or ())
  node_id = int(getattr(node, "pk", 0) or 0)
  node_type = (getattr(node, "node_type", "") or "").strip().lower()
  name = (getattr(node, "name", "") or "").strip()

  if node_id and node_id in path:
    return {
      "node": node,
      "type": node_type,
      "name": name,
      "cycle": True,
      "input": None,
      "branches": [],
    }

  next_path = set(path)
  if node_id:
    next_path.add(node_id)

  item = {
    "node": node,
    "type": node_type,
    "name": name,
    "cycle": False,
    "input": None,
    "branches": [],
  }

  if node_type == "select":
    item["summary"] = "Base dataset definition"
    return item

  if node_type == "filter":
    operator = getattr(node, "filter", None)
    item["summary"] = "Row filter"
    item["operator"] = operator
    item["input"] = _query_builder_structure(
      getattr(operator, "input_node", None),
      next_path,
    ) if operator else None
    return item

  if node_type == "aggregate":
    operator = getattr(node, "aggregate", None)
    group_key_count = operator.group_keys.count() if operator else 0
    measure_count = operator.measures.count() if operator else 0
    item["summary"] = f"{group_key_count} group keys · {measure_count} measures"
    item["operator"] = operator
    item["group_key_count"] = group_key_count
    item["measure_count"] = measure_count
    item["input"] = _query_builder_structure(
      getattr(operator, "input_node", None),
      next_path,
    ) if operator else None
    return item

  if node_type == "window":
    operator = getattr(node, "window", None)
    column_count = operator.columns.count() if operator else 0
    item["summary"] = f"{column_count} window columns"
    item["operator"] = operator
    item["column_count"] = column_count
    item["window_issues"] = [issue for col in operator.columns.filter(active=True)
                              for issue in col.configuration_issues] if operator else []
    item["input"] = _query_builder_structure(
      getattr(operator, "input_node", None),
      next_path,
    ) if operator else None
    return item

  if node_type == "union":
    operator = getattr(node, "union", None)
    branches = list(operator.branches.all().order_by("ordinal_position", "id")) if operator else []
    output_count = operator.output_columns.count() if operator else 0
    mode = (getattr(operator, "mode", "") or "union_all").replace("_", " ").upper()
    item["summary"] = f"{len(branches)} branches · {output_count} output columns"
    item["operator"] = operator
    item["mode_label"] = mode
    item["branch_count"] = len(branches)
    item["output_count"] = output_count

    reconciliation = {
      "valid": 0,
      "safe_matches": 0,
      "attention": 0,
      "status": "ok",
    }
    branch_items = []
    if operator:
      from metadata.services.union_reconciliation import assess_union_branch_reconciliation
      for branch in branches:
        try:
          report = assess_union_branch_reconciliation(branch)
          branch_valid = sum(1 for value in report.assessments if value.status == "valid")
          branch_safe = sum(1 for value in report.assessments if value.status == "automap_candidate")
          branch_attention = sum(
            1 for value in report.assessments
            if value.status not in {"valid", "automap_candidate"}
          )
          unresolved_outputs = [value.output_name for value in report.assessments
                                if value.status != "valid" and getattr(value, "output_name", "")]
        except Exception:
          unresolved_outputs = []
          branch_valid = 0
          branch_safe = 0
          branch_attention = max(output_count, 1)

        reconciliation["valid"] += branch_valid
        reconciliation["safe_matches"] += branch_safe
        reconciliation["attention"] += branch_attention
        branch_items.append({
          "branch": branch,
          "position": branch.ordinal_position,
          "structure": _query_builder_structure(branch.input_node, next_path),
          "reconciliation": {
            "valid": branch_valid,
            "safe_matches": branch_safe,
            "attention": branch_attention,
            "unresolved_outputs": unresolved_outputs,
          },
        })

    if reconciliation["attention"]:
      reconciliation["status"] = "review"
    elif reconciliation["safe_matches"]:
      reconciliation["status"] = "safe_matches"

    item["reconciliation"] = reconciliation
    item["branches"] = branch_items
    return item

  item["summary"] = "Query step"
  return item



@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def targetdataset_query_builder(request, pk: int):
  """
  Guided hub for query-related configuration.
  Read-only for now: shows status, governance, contract, and next steps.
  """
  td = get_object_or_404(TargetDataset, pk=pk)

  schema_short = getattr(getattr(td, "target_schema", None), "short_name", "") or ""
  is_query_schema = schema_short in ("bizcore", "serving")

  query_root = getattr(td, "query_root", None)
  query_head = getattr(td, "query_head", None) or query_root
  gov = analyze_query_governance(query_head) if query_head else None
  cr = infer_query_node_contract(query_head) if query_head else None
  diff = compute_contract_diff(query_head) if query_head else None

  OrderByExpression = apps.get_model("metadata", "OrderByExpression")
  PartitionByExpression = apps.get_model("metadata", "PartitionByExpression")

  move_node = None
  move_node_id = None
  raw_move_node_id = (request.GET.get("move_node") or "").strip()
  if raw_move_node_id.isdigit():
    QueryNode = apps.get_model("metadata", "QueryNode")
    move_node = (
      QueryNode.objects
      .filter(
        pk=int(raw_move_node_id),
        target_dataset=td,
        active=True,
        node_type__in=("filter", "aggregate", "window"),
      )
      .first()
    )
    move_node_id = move_node.pk if move_node else None

  ctx = {
    "title": "Query builder",
    "object": td,
    "schema_short": schema_short,
    "is_query_schema": is_query_schema,
    "has_query_root": bool(query_root),
    "query_root": query_root,
    "query_head": query_head,
    "has_query_head": bool(query_head),
    "governance": gov,
    "contract_columns": (cr.columns if cr else []),
    "contract_issues": (cr.issues if cr else []),
    "contract_diff": diff,
    "query_structure": _query_builder_structure(query_head),
    "move_node_id": move_node_id,
    "move_node": move_node,
    "order_by_def_count": OrderByExpression.objects.filter(target_dataset=td).count(),
    "partition_by_def_count": PartitionByExpression.objects.filter(target_dataset=td).count(),
  }
  return render(request, "metadata/query/targetdataset_query_builder.html", ctx)

@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def targetdataset_create_query_root(request, pk: int):
  td = get_object_or_404(TargetDataset, pk=pk)
  actor = _get_actor_from_request(request)

  try:
    with preserve_query_output_contract(td, actor=actor) as td:
      if td.query_root_id:
        return redirect("targetdataset_query_builder", pk=td.pk)

      QueryNode = apps.get_model("metadata", "QueryNode")
      QuerySelectNode = apps.get_model("metadata", "QuerySelectNode")
      root = QueryNode(
        target_dataset=td, node_type="select", name="Base select", active=True,
      )
      _save_with_actor(root, actor)
      select = QuerySelectNode(node=root, use_dataset_definition=True)
      _save_with_actor(select, actor)
      td.query_root = root
      td.query_head = root
      _save_with_actor(td, actor, update_fields=["query_root", "query_head"])
  except QueryGraphMutationError as exc:
    messages.error(request, str(exc))

  return redirect("targetdataset_query_builder", pk=td.pk)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def targetdataset_reset_query_root(request, pk: int):
  """
  Disable custom query logic for a dataset:
  - sets query_root to NULL
  - deletes all query nodes/operators owned by this dataset
  """
  td = get_object_or_404(TargetDataset, pk=pk)
  actor = _get_actor_from_request(request)

  if not query_tree_allowed_for_dataset(td):
    messages.error(request, "Custom query logic is only allowed in bizcore/serving.")
    return redirect("targetdataset_query_builder", td.pk)
  

  root = getattr(td, "query_root", None)
  if not root:
    messages.info(request, "No custom query logic configured.")
    return redirect("targetdataset_query_builder", pk=td.pk)

  QueryNode = apps.get_model("metadata", "QueryNode")
  QueryAggregateNode = apps.get_model("metadata", "QueryAggregateNode")
  QueryFilterNode = apps.get_model("metadata", "QueryFilterNode")
  QueryUnionBranch = apps.get_model("metadata", "QueryUnionBranch")
  QueryWindowNode = apps.get_model("metadata", "QueryWindowNode")

  if not query_tree_mutations_allowed_for_dataset(td) and QueryNode.objects.filter(
    target_dataset=td, active=True,
  ).exclude(node_type__in=("select", "filter")).exists():
    messages.error(request, query_tree_mutation_block_reason(td))
    return redirect("targetdataset_query_builder", pk=td.pk)

  try:
    with preserve_query_output_contract(td, actor=actor) as td:
      # 1) detach root first (so builder switches back immediately)
      td.query_root = None
      td.query_head = None
      _save_with_actor(td, actor, update_fields=["query_root", "query_head"])

      # 2) delete query graph owned by this dataset
      # PROTECT FKs between nodes mean we must delete "consumers" first.
      # We do a simple leaf-stripping loop: delete nodes that are not referenced as an input.
      remaining = QueryNode.objects.filter(target_dataset=td)

      # safety valve to avoid infinite loops
      max_iters = 1000
      iters = 0
      while remaining.exists():
        iters += 1
        if iters > max_iters:
          raise RuntimeError("Reset failed: exceeded iteration limit while deleting query graph.")

        referenced_ids = set()
        referenced_ids.update(
          QueryFilterNode.objects.filter(node__target_dataset=td)
          .exclude(input_node_id__isnull=True)
          .values_list("input_node_id", flat=True)
        )
        referenced_ids.update(
          QueryAggregateNode.objects.filter(node__target_dataset=td)
          .exclude(input_node_id__isnull=True)
          .values_list("input_node_id", flat=True)
        )
        referenced_ids.update(
          QueryUnionBranch.objects.filter(union_node__node__target_dataset=td)
          .exclude(input_node_id__isnull=True)
          .values_list("input_node_id", flat=True)
        )
        referenced_ids.update(
          QueryWindowNode.objects.filter(node__target_dataset=td)
          .exclude(input_node_id__isnull=True)
          .values_list("input_node_id", flat=True)
        )

        deletable = remaining.exclude(id__in=referenced_ids)
        if not deletable.exists():
          # This should not happen if validators prevent cycles/shared refs.
          raise RuntimeError(
            "Reset failed: query graph contains a cycle or shared references that prevent safe deletion."
          )
        deletable.delete()
        remaining = QueryNode.objects.filter(target_dataset=td)

  except (QueryGraphMutationError, RuntimeError) as exc:
    messages.error(request, str(exc))
    return redirect("targetdataset_query_builder", pk=td.pk)

  messages.success(request, "Custom query logic has been disabled and reset.")
  return redirect("targetdataset_query_builder", pk=td.pk)

def _query_builder_placement(request) -> tuple[str, int | None, int | None]:
  """Read one explicit Query Builder canvas placement from GET or POST."""
  source = request.POST if request.method == "POST" else request.GET
  placement = (source.get("placement") or "after_head").strip().lower()

  def _int_value(name):
    value = source.get(name)
    if value in (None, ""):
      return None
    try:
      return int(value)
    except (TypeError, ValueError):
      raise QueryGraphMutationError(f"Invalid {name} value.")

  if placement not in {"after_head", "before_node", "union_branch"}:
    raise QueryGraphMutationError(f"Unsupported query placement: {placement!r}.")
  return placement, _int_value("target_node_id"), _int_value("branch_id")


def _query_builder_placement_input(
  td,
  *,
  placement: str,
  target_node_id: int | None,
  branch_id: int | None,
):
  """Resolve the input contract visible at one canvas insertion point."""
  QueryNode = apps.get_model("metadata", "QueryNode")
  QueryUnionBranch = apps.get_model("metadata", "QueryUnionBranch")

  if placement == "after_head":
    node = getattr(td, "query_head", None) or getattr(td, "query_root", None)
    if node is None:
      raise QueryGraphMutationError("No query head is configured.")
    return node

  if placement == "union_branch":
    if branch_id is None:
      raise QueryGraphMutationError("A UNION branch must be selected for this position.")
    branch = get_object_or_404(
      QueryUnionBranch.objects.select_related("union_node__node", "input_node"),
      pk=branch_id,
      union_node__node__target_dataset=td,
    )
    return branch.input_node

  if target_node_id is None:
    raise QueryGraphMutationError("A target query step must be selected for this position.")
  target = get_object_or_404(QueryNode, pk=target_node_id, target_dataset=td)
  node_type = (target.node_type or "").strip().lower()
  detail = getattr(target, node_type, None) if node_type in {"filter", "aggregate", "window"} else None
  input_node = getattr(detail, "input_node", None) if detail is not None else None
  if input_node is None:
    raise QueryGraphMutationError("This query position cannot accept a step before it.")
  return input_node


def _insert_query_builder_node(
  td,
  node,
  *,
  placement: str,
  target_node_id: int | None,
  branch_id: int | None,
  is_union: bool = False,
):
  """Insert one detached node at a concrete canvas position."""
  QueryNode = apps.get_model("metadata", "QueryNode")
  QueryUnionBranch = apps.get_model("metadata", "QueryUnionBranch")

  if placement == "after_head":
    target = getattr(td, "query_head", None) or getattr(td, "query_root", None)
    if target is None:
      raise QueryGraphMutationError("No query head is configured.")
    if is_union:
      return insert_union_node_after(td, node, target)
    insert_unary_node_after(td, node, target)
    return None

  if placement == "union_branch":
    if branch_id is None:
      raise QueryGraphMutationError("A UNION branch must be selected for this position.")
    branch = get_object_or_404(
      QueryUnionBranch,
      pk=branch_id,
      union_node__node__target_dataset=td,
    )
    if is_union:
      return insert_union_node_into_union_branch(td, node, branch)
    insert_unary_node_into_union_branch(td, node, branch)
    return None

  if target_node_id is None:
    raise QueryGraphMutationError("A target query step must be selected for this position.")
  target = get_object_or_404(QueryNode, pk=target_node_id, target_dataset=td)
  if is_union:
    return insert_union_node_before(td, node, target)
  insert_unary_node_before(td, node, target)
  return None


def _move_query_builder_node(
  td,
  node,
  *,
  placement: str,
  target_node_id: int | None,
  branch_id: int | None,
):
  """Move one unary query step to a concrete canvas position."""
  QueryNode = apps.get_model("metadata", "QueryNode")
  QueryUnionBranch = apps.get_model("metadata", "QueryUnionBranch")

  if placement == "after_head":
    target = getattr(td, "query_head", None) or getattr(td, "query_root", None)
    if target is None:
      raise QueryGraphMutationError("No query head is configured.")
    if target.pk == node.pk:
      raise QueryGraphMutationError("This step is already at the final dataset output.")
    move_unary_node_after(td, node, target)
    return

  if placement == "union_branch":
    if branch_id is None:
      raise QueryGraphMutationError("A UNION branch must be selected for this position.")
    branch = get_object_or_404(
      QueryUnionBranch,
      pk=branch_id,
      union_node__node__target_dataset=td,
    )
    move_unary_node_into_union_branch(td, node, branch)
    return

  if target_node_id is None:
    raise QueryGraphMutationError("A target query step must be selected for this position.")
  target = get_object_or_404(QueryNode, pk=target_node_id, target_dataset=td)
  move_unary_node_before(td, node, target)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def targetdataset_move_query_node(request, pk: int) -> HttpResponse:
  """Move one FILTER, AGGREGATE or WINDOW step to a selected canvas position."""
  td = get_object_or_404(TargetDataset, pk=pk)
  if not query_tree_allowed_for_dataset(td):
    messages.error(request, "Custom query logic is only allowed in bizcore/serving.")
    return redirect("targetdataset_query_builder", pk=td.pk)

  QueryNode = apps.get_model("metadata", "QueryNode")
  try:
    node_id = int(request.POST.get("node_id") or "")
    node = get_object_or_404(
      QueryNode,
      pk=node_id,
      target_dataset=td,
      node_type__in=("filter", "aggregate", "window"),
    )
    placement, target_node_id, branch_id = _query_builder_placement(request)
    if node.node_type != "filter" and not query_tree_mutations_allowed_for_dataset(td):
      raise QueryGraphMutationError(
        "Moving an Aggregate changes the grain contract of a consumed dataset."
        if node.node_type == "aggregate" else query_tree_mutation_block_reason(td))
    guard = preserve_query_output_contract if placement == "after_head" else preserve_query_step_contract
    with guard(td, actor=request.user) as td:
      _move_query_builder_node(
        td, node, placement=placement, target_node_id=target_node_id, branch_id=branch_id,
      )
  except (TypeError, ValueError, QueryGraphMutationError) as exc:
    messages.error(request, str(exc))
    return redirect(f"{reverse('targetdataset_query_builder', args=[td.pk])}?move_node={request.POST.get('node_id', '')}")

  messages.success(request, "Query step moved. The resulting query contract is valid.")
  return redirect("targetdataset_query_builder", pk=td.pk)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def targetdataset_remove_query_node(request, pk: int) -> HttpResponse:
  """Remove a unary query step or a single-branch pass-through UNION."""
  td = get_object_or_404(TargetDataset, pk=pk)
  if not query_tree_allowed_for_dataset(td):
    messages.error(request, "Custom query logic is only allowed in bizcore/serving.")
    return redirect("targetdataset_query_builder", pk=td.pk)

  QueryNode = apps.get_model("metadata", "QueryNode")
  try:
    node_id = int(request.POST.get("node_id") or "")
    node = get_object_or_404(
      QueryNode,
      pk=node_id,
      target_dataset=td,
      node_type__in=("filter", "aggregate", "window", "union"),
    )
    if node.node_type == "aggregate" and not query_tree_mutations_allowed_for_dataset(td):
      raise QueryGraphMutationError("An Aggregate defines the dataset grain and cannot be removed while downstream datasets depend on it.")
    guard = (evolve_window_output_contract if node.node_type == "window" else
             preserve_query_step_contract if node.node_type == "filter" else preserve_query_output_contract)
    with guard(td, actor=request.user) as td:
      if node.node_type == "union":
        remove_passthrough_union_node(td, node)
      else:
        remove_unary_node(td, node)
      trigger_query_contract_column_sync(td, actor=request.user)
  except (TypeError, ValueError, QueryGraphMutationError) as exc:
    messages.error(request, str(exc))
    return redirect("targetdataset_query_builder", pk=td.pk)

  messages.success(request, "Query step removed. The resulting query contract is valid.")
  return redirect("targetdataset_query_builder", pk=td.pk)


def _query_filter_column_names(input_node, target_dataset=None) -> list[str]:
  """Return columns the FILTER predicate may reference from its input node."""
  contract = infer_query_node_contract(input_node)
  input_dataset_id = getattr(input_node, "target_dataset_id", None)
  target_dataset_id = getattr(target_dataset, "pk", None) if target_dataset is not None else input_dataset_id
  if (
    input_dataset_id is not None
    and target_dataset_id is not None
    and input_dataset_id != target_dataset_id
  ):
    selectable = contract.columns or []
  else:
    selectable = getattr(contract, "available_input_columns", None) or contract.columns or []
  return [str(name) for name in selectable]


def _render_query_filter_editor(
  request,
  *,
  target_dataset,
  input_node,
  form,
  filter_node=None,
):
  """Render the shared create/edit page for a Query FILTER predicate."""
  return render(
    request,
    "metadata/query/targetdataset_query_filter_editor.html",
    {
      "title": "Query filter",
      "object": target_dataset,
      "input_node": input_node,
      "filter_node": filter_node,
      "form": form,
    },
  )


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
def targetdataset_add_filter_node(request, pk: int) -> HttpResponse:
  """Create a FILTER node at one explicit Query Builder canvas position."""
  td = get_object_or_404(TargetDataset, pk=pk)
  actor = _get_actor_from_request(request)

  reason = preserving_query_mutation_block_reason(td)
  if reason:
    messages.error(request, reason)
    return redirect("targetdataset_query_builder", pk=td.pk)

  query_root = getattr(td, "query_root", None)
  if not query_root:
    return HttpResponseBadRequest("No query root configured. Enable custom query logic first.")

  try:
    placement, target_node_id, branch_id = _query_builder_placement(request)
    input_node = _query_builder_placement_input(
      td,
      placement=placement,
      target_node_id=target_node_id,
      branch_id=branch_id,
    )
  except QueryGraphMutationError as exc:
    messages.error(request, str(exc))
    return redirect("targetdataset_query_builder", pk=td.pk)

  column_names = _query_filter_column_names(input_node, td)
  form = QueryFilterAuthoringForm(
    request.POST or None,
    column_names=column_names,
  )

  if request.method == "POST" and form.is_valid():
    QueryNode = apps.get_model("metadata", "QueryNode")
    QueryFilterNode = apps.get_model("metadata", "QueryFilterNode")

    try:
      guard = preserve_query_output_contract if placement == "after_head" else preserve_query_step_contract
      with guard(td, actor=actor) as td:
        # Resolve placement again from the locked dataset, not a stale preview.
        input_node = _query_builder_placement_input(
          td, placement=placement, target_node_id=target_node_id, branch_id=branch_id,
        )
        form = QueryFilterAuthoringForm(
          request.POST, column_names=_query_filter_column_names(input_node, td),
        )
        if not form.is_valid():
          raise QueryGraphMutationError("The filter input contract changed. Review the predicate.")
        new_node = QueryNode(
          target_dataset=td,
          node_type="filter",
          name="Filter",
          active=True,
        )
        _save_with_actor(new_node, actor)

        filter_node = QueryFilterNode(
          node=new_node,
          input_node=input_node,
          predicate=form.cleaned_data["predicate"],
        )
        _save_with_actor(filter_node, actor)

        _insert_query_builder_node(
          td,
          new_node,
          placement=placement,
          target_node_id=target_node_id,
          branch_id=branch_id,
        )
    except QueryGraphMutationError as exc:
      messages.error(request, str(exc))
      return redirect("targetdataset_query_builder", pk=td.pk)
    else:
      messages.success(request, "FILTER step created at the selected query position.")
      return redirect("queryfilter_edit", pk=filter_node.pk)

  return _render_query_filter_editor(
    request,
    target_dataset=td,
    input_node=input_node,
    form=form,
  )

@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
def queryfilter_edit(request, pk: int) -> HttpResponse:
  """Edit the portable predicate of an existing Query FILTER node."""
  QueryFilterNode = apps.get_model("metadata", "QueryFilterNode")
  filter_node = get_object_or_404(
    QueryFilterNode.objects.select_related(
      "node",
      "node__target_dataset",
      "input_node",
    ),
    pk=pk,
  )
  td = filter_node.node.target_dataset
  actor = _get_actor_from_request(request)

  reason = preserving_query_mutation_block_reason(td)
  if reason:
    messages.error(request, reason)
    return redirect("targetdataset_query_builder", pk=td.pk)

  column_names = _query_filter_column_names(filter_node.input_node, td)
  form = QueryFilterAuthoringForm(
    request.POST or None,
    column_names=column_names,
    initial_contract=filter_node.predicate,
  )

  if request.method == "POST" and form.is_valid():
    try:
      with preserve_query_step_contract(td, actor=actor) as td:
        filter_node = get_object_or_404(
          QueryFilterNode, pk=pk, node__target_dataset=td,
        )
        form = QueryFilterAuthoringForm(
          request.POST, column_names=_query_filter_column_names(filter_node.input_node, td),
        )
        if not form.is_valid():
          raise QueryGraphMutationError("The filter input contract changed. Review the predicate.")
        filter_node.predicate = form.cleaned_data["predicate"]
        _save_with_actor(filter_node, actor, update_fields=["predicate"])
    except QueryGraphMutationError as exc:
      messages.error(request, str(exc))
      return redirect("queryfilter_edit", pk=pk)
    messages.success(request, "FILTER predicate saved.")
    return redirect("queryfilter_edit", pk=filter_node.pk)

  return _render_query_filter_editor(
    request,
    target_dataset=td,
    input_node=filter_node.input_node,
    filter_node=filter_node,
    form=form,
  )


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def targetdataset_add_window_node(request, pk: int) -> HttpResponse:
  td = get_object_or_404(TargetDataset, pk=pk)
  actor = _get_actor_from_request(request)

  if not query_tree_allowed_for_dataset(td):
    messages.error(request, "Custom query logic is only allowed in bizcore/serving.")
    return redirect("targetdataset_query_builder", td.pk)
  if not getattr(td, "query_root", None):
    return HttpResponseBadRequest("No query root configured. Enable custom query logic first.")

  try:
    placement, target_node_id, branch_id = _query_builder_placement(request)
    QueryNode = apps.get_model("metadata", "QueryNode")
    QueryWindowNode = apps.get_model("metadata", "QueryWindowNode")
    QueryWindowColumn = apps.get_model("metadata", "QueryWindowColumn")

    with evolve_window_output_contract(td, actor=actor) as td:
      input_node = _query_builder_placement_input(
        td, placement=placement, target_node_id=target_node_id, branch_id=branch_id,
      )
      new_node = QueryNode(
        target_dataset=td,
        node_type="window",
        name="Window",
        active=True,
      )
      _save_with_actor(new_node, actor)
      window = QueryWindowNode(node=new_node, input_node=input_node)
      _save_with_actor(window, actor)
      default_col = QueryWindowColumn(
        window_node=window,
        output_name="row_number",
        function="ROW_NUMBER",
        ordinal_position=1,
        active=True,
      )
      _save_with_actor(default_col, actor)
      _insert_query_builder_node(
        td,
        new_node,
        placement=placement,
        target_node_id=target_node_id,
        branch_id=branch_id,
      )
  except QueryGraphMutationError as exc:
    messages.error(request, str(exc))
    return redirect("targetdataset_query_builder", pk=td.pk)

  messages.success(
    request,
    "Window step created. Complete any missing window configuration."
  )
  return redirect("querywindowcolumn_list", parent_pk=window.pk)

@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def targetdataset_add_aggregate_node(request, pk: int) -> HttpResponse:
  td = get_object_or_404(TargetDataset, pk=pk)
  actor = _get_actor_from_request(request)

  if not query_tree_allowed_for_dataset(td):
    messages.error(request, "Custom query logic is only allowed in bizcore/serving.")
    return redirect("targetdataset_query_builder", td.pk)
  if not query_tree_mutations_allowed_for_dataset(td):
    messages.error(request, "Adding an Aggregate may redefine the dataset grain. Create a new dataset or remove downstream dependencies first.")
    return redirect("targetdataset_query_builder", pk=td.pk)
  if not getattr(td, "query_root", None):
    return HttpResponseBadRequest("No query root configured. Enable custom query logic first.")

  try:
    placement, target_node_id, branch_id = _query_builder_placement(request)
    input_node = _query_builder_placement_input(
      td,
      placement=placement,
      target_node_id=target_node_id,
      branch_id=branch_id,
    )

    QueryNode = apps.get_model("metadata", "QueryNode")
    QueryAggregateNode = apps.get_model("metadata", "QueryAggregateNode")
    with transaction.atomic():
      new_node = QueryNode(
        target_dataset=td,
        node_type="aggregate",
        name="Aggregate",
        active=True,
      )
      _save_with_actor(new_node, actor)
      aggregate = QueryAggregateNode(node=new_node, input_node=input_node)
      _save_with_actor(aggregate, actor)
      _insert_query_builder_node(
        td,
        new_node,
        placement=placement,
        target_node_id=target_node_id,
        branch_id=branch_id,
      )
  except QueryGraphMutationError as exc:
    messages.error(request, str(exc))
    return redirect("targetdataset_query_builder", pk=td.pk)

  messages.success(
    request,
    "Aggregate step created at the selected query position. Add group keys and measures next."
  )
  return redirect("queryaggregategroupkey_list", parent_pk=aggregate.pk)

@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def targetdataset_add_union_node(request, pk: int) -> HttpResponse:
  td = get_object_or_404(TargetDataset, pk=pk)
  actor = _get_actor_from_request(request)

  if not query_tree_allowed_for_dataset(td):
    messages.error(request, "Custom query logic is only allowed in bizcore/serving.")
    return redirect("targetdataset_query_builder", td.pk)
  if not getattr(td, "query_root", None):
    return HttpResponseBadRequest("No query root configured. Enable custom query logic first.")

  try:
    placement, target_node_id, branch_id = _query_builder_placement(request)
    QueryNode = apps.get_model("metadata", "QueryNode")
    QueryUnionNode = apps.get_model("metadata", "QueryUnionNode")

    with preserve_query_output_contract(td, actor=actor) as td:
      if not query_tree_mutations_allowed_for_dataset(td):
        if placement != "after_head":
          raise QueryGraphMutationError(
            "For a consumed dataset, add a UNION after the current query output to preserve its interface."
          )
        if QueryNode.objects.filter(target_dataset=td, active=True).exclude(
          node_type__in=("select", "filter"),
        ).exists():
          raise QueryGraphMutationError(
            "Adding a UNION to a consumed dataset requires a SELECT/FILTER query."
          )
      new_node = QueryNode(
        target_dataset=td,
        node_type="union",
        name="UNION",
        active=True,
      )
      _save_with_actor(new_node, actor)
      union = QueryUnionNode(node=new_node, mode="union_all")
      _save_with_actor(union, actor)
      _insert_query_builder_node(
        td,
        new_node,
        placement=placement,
        target_node_id=target_node_id,
        branch_id=branch_id,
        is_union=True,
      )
      if not query_tree_mutations_allowed_for_dataset(td):
        from metadata.services.query_output_contract_guard import _validate_query_graph
        td.refresh_from_db()
        _validate_query_graph(td)
  except QueryGraphMutationError as exc:
    messages.error(request, str(exc))
    return redirect("targetdataset_query_builder", pk=td.pk)

  messages.success(
    request,
    "UNION step created with the input schema and first branch mappings."
  )
  return redirect("queryunionoutputcolumn_list", parent_pk=union.pk)

@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def queryunion_copy_output_schema_from_branch(request, parent_pk: int) -> HttpResponse:
  """
  Copy (infer) the output schema from a UNION branch input into the UNION output columns.
  Safe default:
    - if output cols exist: only add missing columns (by name), keep existing order
    - if none exist: create full output schema in contract order
  POST params:
    - branch_id
  """
  union_node = get_object_or_404(QueryUnionNode, pk=parent_pk)
  actor = _get_actor_from_request(request)
  if not query_tree_mutations_allowed_for_dataset(union_node.node.target_dataset):
    messages.error(request, "The published UNION output schema is protected by downstream dependencies.")
    return redirect("queryunionoutputcolumn_list", parent_pk=union_node.pk)

  branch_id = request.POST.get("branch_id")
  if not branch_id:
    messages.error(request, "Missing branch_id.")
    return redirect("queryunionoutputcolumn_list", parent_pk=union_node.pk)

  branch = get_object_or_404(QueryUnionBranch, pk=int(branch_id), union_node=union_node)
  input_node = getattr(branch, "input_node", None)
  if not input_node:
    messages.error(request, "Branch has no input node.")
    return redirect("queryunionoutputcolumn_list", parent_pk=union_node.pk)

  # infer contract columns from branch input
  try:
    from metadata.generation.query_contract import infer_query_node_contract
    contract = infer_query_node_contract(input_node)
    cols = getattr(contract, "columns", None) or getattr(contract, "output_columns", None) or []
    cols = [str(c) for c in cols if str(c).strip()]
  except Exception as e:
    messages.error(request, f"Could not infer branch contract: {e}")
    return redirect("queryunionoutputcolumn_list", parent_pk=union_node.pk)

  if not cols:
    messages.warning(request, "No columns inferred from branch input.")
    return redirect("queryunionoutputcolumn_list", parent_pk=union_node.pk)

  existing = list(union_node.output_columns.all().order_by("ordinal_position", "id"))
  existing_by_norm = {_normalize_colname(getattr(o, "output_name", "")): o for o in existing}
  next_ord = (max([getattr(o, "ordinal_position", 0) or 0 for o in existing]) + 1) if existing else 1

  created = 0
  with transaction.atomic():
    for c in cols:
      key = _normalize_colname(c)
      if not key:
        continue
      if key in existing_by_norm:
        continue
      out_col = QueryUnionOutputColumn(
        union_node=union_node,
        output_name=c,
        ordinal_position=next_ord,
      )
      _save_with_actor(out_col, actor)
      next_ord += 1
      created += 1

  if existing and created:
    messages.success(request, f"Added {created} missing output columns from branch.")
  elif created:
    messages.success(request, f"Copied output schema from branch ({created} columns).")
  else:
    messages.info(request, "Output schema already matches (no missing columns to add).")

  return redirect("queryunionoutputcolumn_list", parent_pk=union_node.pk)



@login_required
@permission_required("metadata.view_targetdataset", raise_exception=True)
def queryunion_reconciliation(request, pk: int):
  """Review deterministic UNION branch reconciliation without changing mappings."""
  union_node = get_object_or_404(
    QueryUnionNode.objects.select_related("node", "node__target_dataset"),
    pk=pk,
  )
  from metadata.services.union_reconciliation import assess_union_branch_reconciliation

  branch_reports = []
  total_valid = 0
  total_safe = 0
  total_attention = 0
  for branch in union_node.branches.select_related("input_node").all().order_by("ordinal_position", "id"):
    try:
      report = assess_union_branch_reconciliation(branch)
      assessments = list(report.assessments)
      error = ""
    except Exception as exc:
      assessments = []
      error = str(exc)

    valid = sum(1 for item in assessments if item.status == "valid")
    safe = sum(1 for item in assessments if item.status == "automap_candidate")
    attention = sum(1 for item in assessments if item.status not in {"valid", "automap_candidate"})
    if error:
      attention = max(union_node.output_columns.count(), 1)

    total_valid += valid
    total_safe += safe
    total_attention += attention
    branch_reports.append({
      "branch": branch,
      "assessments": assessments,
      "valid": valid,
      "safe_matches": safe,
      "attention": attention,
      "error": error,
    })

  ctx = {
    "title": "UNION reconciliation",
    "union_node": union_node,
    "dataset": union_node.node.target_dataset,
    "branch_reports": branch_reports,
    "total_valid": total_valid,
    "total_safe_matches": total_safe,
    "total_attention": total_attention,
  }
  return render(request, "metadata/query/targetdataset_union_reconciliation.html", ctx)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def queryunionbranch_apply_safe_matches(request, parent_pk: int) -> HttpResponse:
  """Apply only deterministic missing UNION mappings and return to reconciliation review."""
  branch = get_object_or_404(QueryUnionBranch.objects.select_related("union_node"), pk=parent_pk)
  actor = _get_actor_from_request(request)
  td = branch.union_node.node.target_dataset
  guarded = not query_tree_mutations_allowed_for_dataset(td)
  if guarded and preserving_query_mutation_block_reason(td):
    messages.error(request, preserving_query_mutation_block_reason(td))
    return redirect("queryunion_reconciliation", pk=branch.union_node_id)
  try:
    from metadata.services.union_reconciliation import apply_safe_union_branch_automap
    guard = evolve_union_branch_contract(td, branch.union_node_id, actor=actor) if guarded else nullcontext()
    with guard:
      before = branch.mappings.count()
      report = apply_safe_union_branch_automap(branch, actor=actor, require_known_types=guarded)
      created = max(branch.mappings.count() - before, 0)
  except Exception as exc:
    messages.error(request, f"Could not apply safe UNION matches: {exc}")
    return redirect("queryunion_reconciliation", pk=branch.union_node_id)

  if created:
    messages.success(request, f"Applied {created} safe mapping(s). Explicit mappings were preserved.")
  else:
    messages.info(request, "No safe missing mappings were available to apply.")

  attention = sum(
    1 for item in report.assessments
    if item.status != "valid"
  )
  if attention:
    messages.warning(request, f"{attention} mapping(s) still require review.")
  return redirect("queryunion_reconciliation", pk=branch.union_node_id)

@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def queryunionbranch_automap_by_name(request, parent_pk: int) -> HttpResponse:
  """Safely auto-map missing UNION branch mappings by exact column name."""
  branch = get_object_or_404(QueryUnionBranch, pk=parent_pk)
  actor = _get_actor_from_request(request)
  td = branch.union_node.node.target_dataset
  guarded = not query_tree_mutations_allowed_for_dataset(td)
  if guarded and preserving_query_mutation_block_reason(td):
    messages.error(request, preserving_query_mutation_block_reason(td))
    return redirect("queryunion_reconciliation", pk=branch.union_node_id)
  try:
    from metadata.services.union_reconciliation import apply_safe_union_branch_automap
    guard = evolve_union_branch_contract(td, branch.union_node_id, actor=actor) if guarded else nullcontext()
    with guard:
      before = branch.mappings.count()
      report = apply_safe_union_branch_automap(branch, actor=actor, require_known_types=guarded)
      after = branch.mappings.count()
  except Exception as e:
    messages.error(request, f"Could not auto-map UNION branch: {e}")
    return redirect("queryunionbranchmapping_list", parent_pk=branch.pk)

  created = max(after - before, 0)
  attention = sum(
    1 for item in report.assessments
    if item.status != "valid"
  )
  if created:
    messages.success(request, f"Auto-map created {created} deterministic mapping(s).")
  else:
    messages.info(request, "Auto-map found no missing deterministic mappings to create.")
  if attention:
    messages.warning(
      request,
      f"{attention} mapping(s) require review. Existing explicit mappings were preserved."
    )

  return redirect("queryunionbranchmapping_list", parent_pk=branch.pk)


def _normalize_issues(raw: Any) -> list[tuple[str, str]]:
  """
  validate_query_tree_integrity(td) is treated as best-effort.
  We normalize to: [("error"|"warning"|"info", "message"), ...]
  """
  out: list[tuple[str, str]] = []
  if not raw:
    return out

  # expected: list[(lvl, msg)] OR list[str]
  try:
    for item in raw:
      if isinstance(item, (tuple, list)) and len(item) >= 2:
        lvl = str(item[0] or "").strip().lower()
        msg = str(item[1] or "").strip()
      else:
        lvl = "info"
        msg = str(item or "").strip()

      if not msg:
        continue

      # allow various lvl encodings
      if lvl in ("err", "error", "errors"):
        lvl = "error"
      elif lvl in ("warn", "warning", "warnings"):
        lvl = "warning"
      elif lvl in ("info", "hint", "note"):
        lvl = "info"
      else:
        # heuristic: message prefixes
        if msg.lower().startswith("error"):
          lvl = "error"
        elif msg.lower().startswith("warning"):
          lvl = "warning"
        else:
          lvl = "info"

      out.append((lvl, msg))
  except Exception:
    # if it’s something unexpected, stringify once
    out.append(("info", str(raw)))
  return out


def _union_mismatch_summary(union: QueryUnionNode) -> dict[str, Any]:
  """
  Extra UNION-only comfort: show coverage per branch and obvious mapping gaps.
  This is intentionally *not* a full semantic validator – it’s UI guidance.
  """
  out_cols = list(union.output_columns.all().order_by("ordinal_position", "id"))
  branches = list(union.branches.all().order_by("ordinal_position", "id"))

  out_names = [str(getattr(c, "output_name", "") or "").strip() for c in out_cols]
  out_norm = [_normalize_colname(n) for n in out_names]

  branch_rows: list[dict[str, Any]] = []
  for b in branches:
    input_node = getattr(b, "input_node", None)
    try:
      contract = infer_query_node_contract(input_node) if input_node else None
      in_cols = getattr(contract, "columns", None) or getattr(contract, "output_columns", None) or []
      in_cols = [str(c) for c in in_cols if str(c).strip()]
    except Exception:
      in_cols = []

    in_norm = {_normalize_colname(c) for c in in_cols}

    # mappings present?
    maps = (
      QueryUnionBranchMapping.objects
      .filter(branch=b)
      .select_related("output_column")
    )
    mapped_out_norm = set()
    mapped_in_norm = set()
    for m in maps:
      oc = getattr(m, "output_column", None)
      on = _normalize_colname(getattr(oc, "output_name", "") if oc else "")
      ic = _normalize_colname(getattr(m, "input_column_name", "") or "")
      if on:
        mapped_out_norm.add(on)
      if ic:
        mapped_in_norm.add(ic)

    missing_out = [out_names[i] for i, k in enumerate(out_norm) if k and k not in mapped_out_norm]
    unknown_inputs = sorted([c for c in mapped_in_norm if c and (c not in in_norm)])

    branch_rows.append({
      "branch": b,
      "input_node": input_node,
      "input_contract_count": len(in_cols),
      "mapped_count": len(mapped_out_norm),
      "missing_output_columns": missing_out,
      "unknown_input_columns": unknown_inputs,
    })

  return {
    "output_count": len(out_cols),
    "branch_count": len(branches),
    "branches": branch_rows,
  }


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_GET
def queryunion_validate(request, parent_pk: int) -> HttpResponse:
  """
  HTMX panel: validate UNION-related issues + show mapping coverage.
  """
  union = get_object_or_404(QueryUnionNode, pk=parent_pk)
  td = union.node.target_dataset

  issues_raw = validate_query_tree_integrity(td)
  issues = _normalize_issues(issues_raw)

  # Filter: only union-relevant messages (keep it strict; avoid noise)
  union_issues = []
  for lvl, msg in issues:
    m = msg.lower()
    if "union" in m:
      union_issues.append((lvl, msg))

  summary = _union_mismatch_summary(union)
  has_errors = any(lvl == "error" for (lvl, _) in union_issues)

  # Auto-scroll target: pick the first branch with a visible issue
  first_branch_pk = None
  try:
    for row in (summary.get("branches") or []):
      b = row.get("branch")
      if not b:
        continue
      # Prefer real mismatches first (actionable)
      if row.get("unknown_input_columns"):
        first_branch_pk = b.pk
        break
      if row.get("missing_output_columns"):
        first_branch_pk = b.pk
        break
      # Fallback: branch has no input node
      if not row.get("input_node"):
        first_branch_pk = b.pk
        break
  except Exception:
    first_branch_pk = None

  html = render_to_string(
    "metadata/partials/_queryunion_validation.html",
    {
      "union": union,
      "td": td,
      "issues": union_issues,
      "has_errors": has_errors,
      "summary": summary,
      "first_branch_pk": first_branch_pk,
    },
    request=request,
  )
  return HttpResponse(html)


@login_required
@permission_required("metadata.change_targetdataset", raise_exception=True)
@require_POST
def queryunion_set_as_head(request, parent_pk: int) -> HttpResponse:
  """
  Stage B: explicit action to set UNION node as query_head.
  Guardrail: blocked when validation has UNION errors.
  """
  union = get_object_or_404(QueryUnionNode, pk=parent_pk)
  td = union.node.target_dataset
  actor = _get_actor_from_request(request)
  if not query_tree_mutations_allowed_for_dataset(td):
    messages.error(request, "The published query output cannot be reassigned while downstream datasets depend on it.")
    return redirect("queryunionbranch_list", parent_pk=union.pk)

  issues = _normalize_issues(validate_query_tree_integrity(td))
  union_issues = [(lvl, msg) for (lvl, msg) in issues if "union" in (msg or "").lower()]
  if any(lvl == "error" for (lvl, _) in union_issues):
    messages.error(request, "Cannot set UNION as head: fix UNION errors first (Validate UNION).")
    return redirect("queryunionbranch_list", parent_pk=union.pk)

  td.query_head = union.node
  _save_with_actor(td, actor, update_fields=["query_head"])
  messages.success(request, "UNION is now the query head (dataset output is defined by this UNION).")
  return redirect("targetdataset_query_builder", pk=td.pk)
