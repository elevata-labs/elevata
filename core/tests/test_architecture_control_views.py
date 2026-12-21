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

from types import SimpleNamespace
from typing import Any

from django.http import HttpResponse
from django.test import RequestFactory

from metadata.architecture.approval import ArchitectureApprovalCheckResult
import metadata.views as views


class FakeQuerySet:
  """
  QuerySet-shaped test double for Architecture Control view tests.
  """

  def select_related(self, *args):
    """
    Return the same query object after select-related configuration.
    """
    return self

  def filter(self, **kwargs):
    """
    Return the same query object after filtering.
    """
    return self

  def order_by(self, *args):
    """
    Return an empty selectable list.
    """
    return []


def _unwrap_view(view_func):
  """
  Return the undecorated view function.
  """
  current = view_func
  while hasattr(current, "__wrapped__"):
    current = current.__wrapped__
  return current


def _patch_messages(monkeypatch) -> list[tuple[str, str]]:
  """
  Patch Django messages and capture emitted messages.
  """
  emitted: list[tuple[str, str]] = []

  def capture(level: str):
    """
    Build a message capture function for one message level.
    """
    def inner(request, message: str) -> None:
      """
      Store the emitted message.
      """
      emitted.append((level, message))

    return inner

  monkeypatch.setattr(views.messages, "success", capture("success"))
  monkeypatch.setattr(views.messages, "warning", capture("warning"))
  monkeypatch.setattr(views.messages, "error", capture("error"))
  return emitted


def _patch_render(monkeypatch) -> dict[str, Any]:
  """
  Patch template rendering and capture context.
  """
  rendered: dict[str, Any] = {}

  def fake_render(request, template_name: str, context: dict[str, Any]):
    """
    Store render arguments and return a simple response.
    """
    rendered["template_name"] = template_name
    rendered["context"] = context
    return HttpResponse("ok")

  monkeypatch.setattr(views, "render", fake_render)
  return rendered


def _patch_redirect(monkeypatch) -> list[str]:
  """
  Patch redirect and capture target URLs.
  """
  redirects: list[str] = []

  def fake_redirect(target_url: str):
    """
    Return a response containing the redirect target.
    """
    redirects.append(target_url)
    return HttpResponse("redirect", status=302)

  monkeypatch.setattr(views, "redirect", fake_redirect)
  return redirects


def _patch_scope_lists(monkeypatch) -> None:
  """
  Patch selectable schema and dataset query objects.
  """
  monkeypatch.setattr(
    views,
    "TargetSchema",
    SimpleNamespace(objects=FakeQuerySet()),
  )
  monkeypatch.setattr(
    views,
    "TargetDataset",
    SimpleNamespace(objects=FakeQuerySet()),
  )
  monkeypatch.setattr(
    views,
    "build_target_generation_sequence_context",
    lambda **kwargs: SimpleNamespace(
      items=(),
      all_up_to_date=True,
      next_actionable_item=None,
    ),
  )


def _review_status() -> SimpleNamespace:
  """
  Return a review-status-shaped object for view tests.
  """
  return SimpleNamespace(
    status="pending",
    label="Pending",
    message="Architecture changes are present and have no matching approval.",
    badge_class="text-bg-warning",
    icon="bi-hourglass-split",
    report_fingerprint="report-1",
    approval_id=None,
    artifact_fingerprint=None,
    approval_directory=".elevata/approvals",
    has_changes=True,
    is_blocked=False,
    scope={
      "dataset_keys": ["serving.Customer"],
    },
    state={
      "previous_fingerprint": "previous-state",
      "current_fingerprint": "state-1",
    },
    summary={
      "dataset_change_count": 0,
      "column_change_count": 1,
      "migration_action_count": 1,
      "policy_decision_count": 1,
      "blocking_policy_decision_count": 0,
    },
  )


def test_architecture_control_entry_does_not_evaluate_architecture(monkeypatch):
  """Only an explicitly selected scope triggers architecture evaluation."""
  _patch_scope_lists(monkeypatch)
  rendered = _patch_render(monkeypatch)
  calls = []

  def forbidden(*args, **kwargs):
    calls.append(True)
    raise AssertionError("Unexpected architecture evaluation")

  for name in (
    "build_architecture_control_context",
    "build_architecture_execution_preview",
    "build_target_generation_operations_context",
    "build_target_generation_sequence_context",
    "ArchitectureExecutionRecordStore",
  ):
    monkeypatch.setattr(views, name, forbidden)

  for query in ("", "?scope_mode=", "?scope_mode=invalid",
                "?scope_mode=schema", "?scope_mode=target_dataset",
                "?scope_mode=partial_load"):
    request = RequestFactory().get("/architecture-control/" + query)
    request.session = {}
    response = _unwrap_view(views.architecture_control)(request)
    assert response.status_code == 200
    context = rendered["context"]
    assert context["scope_selected"] is False
    assert context["scope_mode"] == ""
    assert context["scope"] is None
    assert context["error_message"] is None
    assert context["review_status"] is None
    assert context["generation_sequence"] is None
    assert context["execution_preview"] is None
  assert not calls


def test_architecture_control_view_renders_all_scope(
  monkeypatch,
) -> None:
  """
  Verify Architecture Control page rendering for all datasets.
  """
  _patch_scope_lists(monkeypatch)
  rendered = _patch_render(monkeypatch)
  status = _review_status()

  monkeypatch.setattr(
    views,
    "build_architecture_control_context",
    lambda scope: SimpleNamespace(
      scope=scope,
      review_status=status,
    ),
  )
  monkeypatch.setattr(
    views,
    "build_architecture_execution_preview",
    lambda scope, *, control_context=None, no_deps=False: SimpleNamespace(
      gate=SimpleNamespace(status="pending_approval"),
    ),
  )

  request = RequestFactory().get("/architecture-control/?scope_mode=all")
  request.session = {}
  response = _unwrap_view(views.architecture_control)(request)

  assert response.status_code == 200
  assert rendered["template_name"] == "metadata/architecture/architecture_control.html"
  assert rendered["context"]["scope_selected"] is True
  assert rendered["context"]["scope"].mode == "all"
  assert rendered["context"]["review_status"] is status
  assert rendered["context"]["execution_preview"].gate.status == "pending_approval"
  assert rendered["context"]["execution_preview_error"] is None
  assert rendered["context"]["scope_querystring"] == "scope_mode=all"


def test_architecture_control_report_view_returns_text_response(
  monkeypatch,
) -> None:
  """
  Verify text report rendering from the Architecture Control endpoint.
  """
  monkeypatch.setattr(
    views,
    "render_architecture_control_report_text",
    lambda scope: f"{scope.mode}\n",
  )

  request = RequestFactory().get("/architecture-control/report/?scope_mode=all")
  response = _unwrap_view(views.architecture_control_report)(request)

  assert response.status_code == 200
  assert response["Content-Type"] == "text/plain; charset=utf-8"
  assert response.content == b"all\n"


def test_architecture_control_report_download_returns_json_attachment(
  monkeypatch,
) -> None:
  """
  Verify report JSON download response.
  """
  monkeypatch.setattr(
    views,
    "render_architecture_control_report_json",
    lambda scope: '{"report_fingerprint":"report-1"}\n',
  )

  request = RequestFactory().get(
    "/architecture-control/report/download/?scope_mode=all",
  )
  response = _unwrap_view(views.architecture_control_report_download)(request)

  assert response.status_code == 200
  assert response["Content-Type"] == "application/json; charset=utf-8"
  assert response.content == b'{"report_fingerprint":"report-1"}\n'
  assert response["Content-Disposition"] == (
    'attachment; filename="all_architecture_report.json"'
  )


def test_architecture_control_approve_creates_artifact_and_message(
  monkeypatch,
) -> None:
  """
  Verify approval creation from the Architecture Control endpoint.
  """
  emitted = _patch_messages(monkeypatch)
  redirects = _patch_redirect(monkeypatch)
  calls: dict[str, Any] = {}

  def fake_create_architecture_control_approval(
    scope,
    *,
    approved_by: str,
    note: str,
    expected_report_fingerprint: str,
  ) -> SimpleNamespace:
    """
    Capture approval creation input and return an approval result.
    """
    calls["scope"] = scope
    calls["approved_by"] = approved_by
    calls["note"] = note
    calls["expected_report_fingerprint"] = expected_report_fingerprint
    return SimpleNamespace(
      artifact=SimpleNamespace(approval_id="apr_123"),
    )

  monkeypatch.setattr(
    views,
    "create_architecture_control_approval",
    fake_create_architecture_control_approval,
  )
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")

  request = RequestFactory().post(
    "/architecture-control/approve/",
    data={
      "scope_mode": "all",
      "note": "Reviewed.",
      "report_fingerprint": "report-1",
    },
  )
  request.user = SimpleNamespace(email="", username="Ilona")

  response = _unwrap_view(views.architecture_control_approve)(request)

  assert response.status_code == 302
  assert calls["scope"].mode == "all"
  assert calls["approved_by"] == "Ilona"
  assert calls["note"] == "Reviewed."
  assert calls["expected_report_fingerprint"] == "report-1"
  assert emitted == [
    ("success", "Architecture approval artifact created: apr_123"),
  ]
  assert redirects == [
    "/architecture-control/?scope_mode=all",
  ]


def test_architecture_control_approval_check_emits_warning_message(
  monkeypatch,
) -> None:
  """
  Verify warning messaging for non-matching approval checks.
  """
  emitted = _patch_messages(monkeypatch)
  redirects = _patch_redirect(monkeypatch)

  monkeypatch.setattr(
    views,
    "check_architecture_control_approval",
    lambda scope: ArchitectureApprovalCheckResult(
      is_valid=False,
      status="missing",
      message="No approval artifact exists for the report fingerprint.",
      report_fingerprint="report-1",
    ),
  )
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")

  request = RequestFactory().post(
    "/architecture-control/check/",
    data={
      "scope_mode": "all",
    },
  )

  response = _unwrap_view(views.architecture_control_approval_check)(request)

  assert response.status_code == 302
  assert emitted == [
    ("warning", "No approval artifact exists for the report fingerprint."),
  ]
  assert redirects == [
    "/architecture-control/?scope_mode=all",
  ]


def test_architecture_control_execute_emits_success_message(
  monkeypatch,
) -> None:
  """
  Verify success messaging for controlled Architecture Control execution.
  """
  emitted = _patch_messages(monkeypatch)
  redirects = _patch_redirect(monkeypatch)

  calls: dict[str, Any] = {}

  def fake_execute_architecture_control_scope(
    scope,
    *,
    actor: str,
    no_deps: bool = False,
    expected_preview_fingerprint: str | None = None,
  ):
    """
    Capture execution input and return a success result.
    """
    calls["scope"] = scope
    calls["actor"] = actor
    calls["no_deps"] = no_deps
    calls["expected_preview_fingerprint"] = expected_preview_fingerprint
    return SimpleNamespace(
      succeeded=True,
      message="Architecture execution completed for All datasets by Ilona.",
    )

  monkeypatch.setattr(
    views,
    "execute_architecture_control_scope",
    fake_execute_architecture_control_scope,
  )
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")

  request = RequestFactory().post(
    "/architecture-control/execute/",
    data={
      "scope_mode": "all",
      "preview_fingerprint": "preview-1",
    },
  )
  request.user = SimpleNamespace(email="", username="Ilona")
  request.session = {}

  response = _unwrap_view(views.architecture_control_execute)(request)

  assert response.status_code == 302
  assert calls["scope"].mode == "all"
  assert calls["actor"] == "Ilona"
  assert calls["no_deps"] is False
  assert calls["expected_preview_fingerprint"] == "preview-1"
  assert emitted == [
    ("success", "Architecture execution completed for All datasets by Ilona."),
  ]
  assert redirects[0].startswith(
    "/architecture-control/?scope_mode=all&execution_result_id="
  )
  assert request.session["architecture_control_last_execution"]["status"] == "success"
  result_id = request.session["architecture_control_last_execution"]["result_id"]
  assert result_id
  assert (
    request.session["architecture_control_execution_results"][result_id]["status"]
    == "success"
  )


def test_architecture_control_execute_emits_error_message(
  monkeypatch,
) -> None:
  """
  Verify error messaging for failed controlled Architecture Control execution.
  """
  emitted = _patch_messages(monkeypatch)
  redirects = _patch_redirect(monkeypatch)

  monkeypatch.setattr(
    views,
    "execute_architecture_control_scope",
    lambda scope, *, actor, no_deps=False, expected_preview_fingerprint=None: SimpleNamespace(
      succeeded=False,
      message="Execution failed.",
    ),
  )
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")

  request = RequestFactory().post(
    "/architecture-control/execute/",
    data={
      "scope_mode": "all",
      "preview_fingerprint": "preview-1",
    },
  )
  request.user = SimpleNamespace(email="", username="Ilona")
  request.session = {}

  response = _unwrap_view(views.architecture_control_execute)(request)

  assert response.status_code == 302
  assert emitted == [
    (
      "error",
      "Controlled execution failed. See the execution record for details.",
    ),
  ]
  assert redirects[0].startswith(
    "/architecture-control/?scope_mode=all&execution_result_id="
  )
  assert request.session["architecture_control_last_execution"]["status"] == "failed"
  result_id = request.session["architecture_control_last_execution"]["result_id"]
  assert result_id
  assert (
    request.session["architecture_control_execution_results"][result_id]["status"]
    == "failed"
  )


def test_architecture_control_view_renders_execution_history(
  monkeypatch,
) -> None:
  """
  Verify Architecture Control renders filtered execution history records.
  """
  _patch_scope_lists(monkeypatch)
  rendered = _patch_render(monkeypatch)
  status = _review_status()
  history_records = (
    SimpleNamespace(
      execution_id="exec_123",
      status="success",
      scope_key="all",
      dependency_mode="with_dependencies",
    ),
  )
  calls: dict[str, Any] = {}

  class FakeExecutionRecordStore:
    """
    Execution record store test double for history rendering.
    """

    def list_records(self, filters, *, limit: int | None = 50):
      """
      Capture history filters and return configured records.
      """
      calls["filters"] = filters
      calls["limit"] = limit
      return history_records

  monkeypatch.setattr(
    views,
    "build_architecture_control_context",
    lambda scope: SimpleNamespace(
      scope=scope,
      review_status=status,
    ),
  )
  monkeypatch.setattr(
    views,
    "build_architecture_execution_preview",
    lambda scope, *, control_context=None, no_deps=False: SimpleNamespace(
      gate=SimpleNamespace(status="ready"),
    ),
  )
  monkeypatch.setattr(
    views,
    "ArchitectureExecutionRecordStore",
    lambda: FakeExecutionRecordStore(),
  )

  request = RequestFactory().get(
    "/architecture-control/?scope_mode=all&history_status=success",
  )
  request.session = {}
  response = _unwrap_view(views.architecture_control)(request)

  assert response.status_code == 200
  assert calls["filters"].scope_key == "all"
  assert calls["filters"].status == "success"
  assert calls["limit"] == 50
  assert rendered["context"]["execution_history"] is history_records
  assert rendered["context"]["execution_history_error"] is None
  assert rendered["context"]["execution_history_filters"] == {
    "history_scope": "scope",
    "history_status": "success",
    "history_dependency_mode": "",
    "history_started_from": "",
    "history_started_to": "",
  }


def test_architecture_execution_record_detail_renders_payload(
  monkeypatch,
) -> None:
  """
  Verify Architecture Execution Record detail rendering.
  """
  rendered = _patch_render(monkeypatch)

  class FakeExecutionRecordStore:
    """
    Execution record store test double for detail rendering.
    """

    def load_payload(self, execution_id: str):
      """
      Return the stored payload for the requested execution identifier.
      """
      return {
        "record_type": "architecture_execution_record",
        "execution_id": execution_id,
      }

    def load_summary(self, execution_id: str):
      """
      Return the stored summary for the requested execution identifier.
      """
      return SimpleNamespace(execution_id=execution_id)

  monkeypatch.setattr(
    views,
    "ArchitectureExecutionRecordStore",
    lambda: FakeExecutionRecordStore(),
  )

  request = RequestFactory().get("/architecture-control/executions/exec_123/")
  response = _unwrap_view(views.architecture_execution_record_detail)(
    request,
    "exec_123",
  )

  assert response.status_code == 200
  assert rendered["template_name"] == (
    "metadata/architecture/architecture_execution_record_detail.html"
  )
  assert rendered["context"]["execution_id"] == "exec_123"
  assert rendered["context"]["payload"]["execution_id"] == "exec_123"
  assert "exec_123" in rendered["context"]["payload_json"]


def test_architecture_execution_record_download_returns_json_attachment(
  monkeypatch,
) -> None:
  """
  Verify Architecture Execution Record JSON download response.
  """

  class FakeExecutionRecordStore:
    """
    Execution record store test double for JSON download.
    """

    def load_payload(self, execution_id: str):
      """
      Return the stored payload for the requested execution identifier.
      """
      return {
        "record_type": "architecture_execution_record",
        "execution_id": execution_id,
      }

  monkeypatch.setattr(
    views,
    "ArchitectureExecutionRecordStore",
    lambda: FakeExecutionRecordStore(),
  )

  request = RequestFactory().get(
    "/architecture-control/executions/exec_123/download/",
  )
  response = _unwrap_view(views.architecture_execution_record_download)(
    request,
    "exec_123",
  )

  assert response.status_code == 200
  assert response["Content-Type"] == "application/json; charset=utf-8"
  assert b'"execution_id": "exec_123"' in response.content
  assert response["Content-Disposition"] == (
    'attachment; filename="exec_123_architecture_execution_record.json"'
  )


def test_architecture_execution_record_delete_old_emits_success_message(
  monkeypatch,
) -> None:
  """
  Verify execution record retention action messaging.
  """
  emitted = _patch_messages(monkeypatch)
  redirects = _patch_redirect(monkeypatch)
  calls: dict[str, Any] = {}

  class FakeExecutionRecordStore:
    """
    Execution record store test double for retention.
    """

    def delete_older_than(self, cutoff):
      """
      Capture the retention cutoff and return a deletion count.
      """
      calls["cutoff"] = cutoff
      return 2

  monkeypatch.setattr(
    views,
    "ArchitectureExecutionRecordStore",
    lambda: FakeExecutionRecordStore(),
  )
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")

  request = RequestFactory().post(
    "/architecture-control/executions/delete-old/",
    data={
      "scope_mode": "all",
      "retention_days": "30",
    },
  )
  response = _unwrap_view(views.architecture_execution_record_delete_old)(request)

  assert response.status_code == 302
  assert calls["cutoff"] is not None
  assert emitted == [
    (
      "success",
      "Deleted 2 Architecture Execution Record(s) older than 30 days.",
    ),
  ]
  assert redirects == [
    "/architecture-control/?scope_mode=all#execution-history",
  ]


def test_architecture_control_execute_requires_displayed_preview(monkeypatch):
  emitted = _patch_messages(monkeypatch)
  _patch_redirect(monkeypatch)
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")
  def forbidden(*args, **kwargs):
    raise AssertionError("Missing preview must not reach execution")
  monkeypatch.setattr(views, "execute_architecture_control_scope", forbidden)
  request = RequestFactory().post("/architecture-control/execute/", data={"scope_mode": "all"})
  request.user = SimpleNamespace(email="", username="Ilona")
  request.session = {}
  response = _unwrap_view(views.architecture_control_execute)(request)
  assert response.status_code == 302
  assert emitted == [("error", "Execution preview is missing. Refresh Architecture Control before executing.")]


def test_initial_load_review_is_read_only_and_preserves_history_by_default(monkeypatch):
  from metadata.architecture import controlled_rebuild_review
  from metadata.architecture.controlled_rebuild import ControlledRebuildAction

  rendered = _patch_render(monkeypatch)
  calls = []
  history = "rawcore.products_hist"

  def review(scope, **kwargs):
    calls.append((scope, kwargs))
    return SimpleNamespace(
      fingerprint="a"*64, can_confirm=True, issues=(), execution_selection=None,
      architecture_preview_fingerprint="preview",
      proposal=SimpleNamespace(
        plan=SimpleNamespace(
          profile_name="dev", target_system_short="test",
          actions=(ControlledRebuildAction("raw.products", "FULL_EXTRACT"),
                   ControlledRebuildAction(history, "PRESERVE_HISTORY")),
          history_reset_dataset_keys=(),
        ),
        scope=SimpleNamespace(affected_history_dataset_keys=(history,)),
      ),
    )

  monkeypatch.setattr(controlled_rebuild_review, "build_controlled_rebuild_review", review)
  executed = []
  monkeypatch.setattr(views, "execute_architecture_control_scope", lambda *a, **k: executed.append(True))
  request = RequestFactory().post("/architecture-control/initial-load/", data={
    "scope_mode": "all", "initial_load_source": "7",
  })
  response = _unwrap_view(views.architecture_control_initial_load)(request)
  assert response.status_code == 200
  assert calls[0][1] == {
    "no_deps": False, "source_dataset_ids": (7,), "bizcore_dataset_keys": (),
    "all_datasets": False, "reset_history_dataset_keys": (),
  }
  ctx = rendered["context"]
  assert ctx["review"].can_confirm
  assert ctx["history_keys"] == (history,)
  assert ctx["reset_keys"] == ()
  assert ctx["action_rows"][1]["label"] == "Preserve history"
  assert not executed


def test_initial_load_confirmation_forwarded_to_existing_execute_service(monkeypatch):
  emitted = _patch_messages(monkeypatch)
  _patch_redirect(monkeypatch)
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")
  calls = []
  history = "rawcore.products_hist"

  def execute(scope, **kwargs):
    calls.append((scope, kwargs))
    return SimpleNamespace(succeeded=True, message="Initial Load complete.")

  monkeypatch.setattr(views, "execute_architecture_control_scope", execute)
  request = RequestFactory().post("/architecture-control/execute/", data={
    "scope_mode": "all", "preview_fingerprint": "preview-1",
    "initial_load": "1", "initial_load_review_fingerprint": "b"*64,
    "initial_load_source": "7", "initial_load_reset_history": history,
    "initial_load_confirm_reset": history,
  })
  request.user = SimpleNamespace(email="", username="Ilona")
  request.session = {}
  response = _unwrap_view(views.architecture_control_execute)(request)
  assert response.status_code == 302
  assert emitted == [("success", "Initial Load complete.")]
  scope, kwargs = calls[0]
  assert scope.mode == "all"
  assert kwargs["expected_preview_fingerprint"] == "preview-1"
  confirmation = kwargs["controlled_rebuild_confirmation"]
  assert confirmation.expected_review_fingerprint == "b"*64
  assert confirmation.source_dataset_ids == (7,)
  assert confirmation.reset_history_dataset_keys == (history,)
  assert confirmation.confirmed_history_reset_dataset_keys == (history,)


def test_initial_load_incomplete_confirmation_cannot_fall_back_to_normal_load(monkeypatch):
  emitted = _patch_messages(monkeypatch)
  _patch_redirect(monkeypatch)
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")
  attempted = []
  def forbidden(*args, **kwargs):
    attempted.append(True)
    raise AssertionError("Incomplete Initial Load must not execute any load")
  monkeypatch.setattr(views, "execute_architecture_control_scope", forbidden)

  for fields in (
    {"initial_load_source": "7"},
    {"initial_load": "1", "initial_load_source": "7"},
    {"initial_load": "1", "initial_load_source": "7",
     "initial_load_review_fingerprint": "b"*64, "initial_load_reset_history": "rawcore.products_hist"},
  ):
    request = RequestFactory().post("/architecture-control/execute/", data={
      "scope_mode": "all", "preview_fingerprint": "preview-1", **fields,
    })
    request.user = SimpleNamespace(email="", username="Ilona")
    request.session = {}
    response = _unwrap_view(views.architecture_control_execute)(request)
    assert response.status_code == 302
  assert len(emitted) == 3
  assert all(level == "error" for level, _ in emitted)
  assert not attempted


def test_initial_load_requires_explicit_scope(monkeypatch):
  rendered = _patch_render(monkeypatch)
  request = RequestFactory().get("/architecture-control/initial-load/")
  response = _unwrap_view(views.architecture_control_initial_load)(request)
  assert response.status_code == 200
  assert "explicit Architecture Control scope" in rendered["context"]["error_message"]


def test_initial_load_selection_reuses_target_only_scope(monkeypatch):
  from metadata.architecture import controlled_rebuild_scope, execution_preview
  from tests.test_controlled_rebuild_scope import _graph, BIZ

  rendered = _patch_render(monkeypatch)
  scope = views.ArchitectureControlScope(mode="target_dataset", dataset_key=BIZ)
  resolution = SimpleNamespace(execution_dataset_keys=(BIZ,), dependency_mode="target_only")
  calls = []
  monkeypatch.setattr(views, "_architecture_control_scope_from_params", lambda params: scope)
  def resolve(selected_scope, *, no_deps):
    assert selected_scope == scope
    calls.append(no_deps)
    return resolution
  monkeypatch.setattr(execution_preview, "resolve_architecture_execution_scope", resolve)
  monkeypatch.setattr(views, "build_architecture_control_context", lambda scope, **kw: SimpleNamespace(current_state=object(),
    artifact_context=SimpleNamespace(profile_name="dev", target_system_short="test")))
  monkeypatch.setattr(views, "build_architecture_execution_preview", lambda scope, **kw: SimpleNamespace(
    gate=SimpleNamespace(can_execute=True),
  ))
  monkeypatch.setattr(controlled_rebuild_scope, "build_controlled_rebuild_graph", lambda **kw: _graph())
  request = RequestFactory().get("/architecture-control/initial-load/", data={
    "scope_mode": "target_dataset", "target_dataset_id": "8", "execution_no_deps": "1",
  })
  response = _unwrap_view(views.architecture_control_initial_load)(request)
  assert response.status_code == 200
  assert calls == [True]
  ctx = rendered["context"]
  assert ctx["execution_no_deps"] is True
  assert ctx["source_options"] == ()
  assert ctx["bizcore_options"] == (BIZ,)
  assert not ctx["all_available"]
  assert ctx["selection_available"]


def test_initial_load_affordance_requires_ready_gate_and_incremental_dataset(monkeypatch):
  scope = views.ArchitectureControlScope(mode="target_dataset", dataset_key="bizcore.full")
  preview = SimpleNamespace(gate=SimpleNamespace(can_execute=True))
  full = SimpleNamespace(target_schema=SimpleNamespace(short_name="bizcore"),
                         effective_materialization_type="table", incremental_strategy="full")
  resolution = SimpleNamespace(execution_order=(full,))
  assert not views._initial_load_available(scope, resolution, preview)
  full.incremental_strategy = "merge"
  assert views._initial_load_available(scope, resolution, preview)
  preview.gate.can_execute = False
  assert not views._initial_load_available(scope, resolution, preview)


def test_initial_load_templates_compile():
  from django.template.loader import get_template
  for template in (
    "architecture_control_initial_load.html", "architecture_execution_record_detail.html",
  ):
    assert get_template(f"metadata/architecture/{template}")
  for template in ("_initial_load_scope_fields.html", "_initial_load_selection_fields.html"):
    assert get_template(f"metadata/partials/{template}")


def test_identity_repair_templates_compile():
  from django.template.loader import get_template
  for template in ("architecture_control.html", "architecture_control_identity_review.html",
                   "architecture_control_reconcile.html"):
    assert get_template(f"metadata/architecture/{template}")


def test_reconciliation_missing_attestation_never_verifies_or_commits(monkeypatch):
  from metadata.architecture import reconciliation
  from tests.test_controlled_rebuild_policy import graph, csv_states, report_for, BASE
  rendered = _patch_render(monkeypatch)
  old, new = csv_states(graph())
  context = SimpleNamespace(
    report=report_for(old, new),
    artifact_context=SimpleNamespace(profile_name="dev", target_system_short="pgdwh"),
  )
  scope = views.ArchitectureControlScope.for_all()
  monkeypatch.setattr(views, "_identity_repair_context", lambda request: ({"scope_mode":"all"}, scope, context))
  attempted = []
  monkeypatch.setattr(reconciliation, "verify_reconciliation_scope", lambda **kw: attempted.append("verify"))
  monkeypatch.setattr(reconciliation, "commit_reconciliation", lambda **kw: attempted.append("commit"))
  request = RequestFactory().post("/architecture-control/reconcile/", data={
    "scope_mode":"all", "reconciliation_phase":"confirm", "reconcile_dataset": BASE,
    "reconciliation_fingerprint":"fingerprint", "reconciliation_reason":"reason",
  })
  request.user = SimpleNamespace(is_superuser=True)
  response = _unwrap_view(views.architecture_control_reconcile)(request)
  assert response.status_code == 200
  assert "Explicit confirmation" in rendered["context"]["error_message"]
  assert not attempted


def test_reconciliation_administrator_permission(monkeypatch):
  from django.core.exceptions import PermissionDenied
  import pytest
  request = RequestFactory().get("/architecture-control/reconcile/?scope_mode=all")
  request.user = SimpleNamespace(is_superuser=False)
  with pytest.raises(PermissionDenied):
    _unwrap_view(views.architecture_control_reconcile)(request)


def test_reconciliation_review_and_confirmation_bind_current_runtime(monkeypatch):
  from metadata.architecture import reconciliation
  from metadata.config import profiles, targets
  from tests.test_controlled_rebuild_policy import graph, csv_states, report_for, BASE, HIST

  rendered = _patch_render(monkeypatch)
  emitted = _patch_messages(monkeypatch)
  _patch_redirect(monkeypatch)
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")
  old, new = csv_states(graph())
  runtime = SimpleNamespace(profile_name="dev", target_system_short="pgdwh")
  store = SimpleNamespace(load=lambda: old)
  context = SimpleNamespace(
    report=report_for(old, new), artifact_context=runtime, state_store=store,
    current_state=new, baseline_resolution=SimpleNamespace(previous_state=old),
  )
  scope = views.ArchitectureControlScope.for_all()
  monkeypatch.setattr(views, "_identity_repair_context", lambda request: ({"scope_mode":"all"}, scope, context))
  monkeypatch.setattr(profiles, "load_profile", lambda _: SimpleNamespace(name="dev"))
  monkeypatch.setattr(targets, "get_target_system", lambda _: SimpleNamespace(short_name="pgdwh", type="postgres"))
  monkeypatch.setattr(views, "get_active_dialect", lambda _: object())
  verified, commits = [], []
  def verify(**kwargs):
    verified.append(kwargs)
    return "verified"
  monkeypatch.setattr(reconciliation, "verify_reconciliation_scope", verify)
  monkeypatch.setattr(reconciliation, "commit_reconciliation", lambda **kw: commits.append(kw) or "receipt")
  base = {"scope_mode":"all", "reconcile_dataset":[BASE,HIST]}
  def submit(**fields):
    req = RequestFactory().post("/architecture-control/reconcile/", data=base | fields)
    req.user = SimpleNamespace(is_superuser=True, email="", username="Ilona")
    return _unwrap_view(views.architecture_control_reconcile)(req)
  assert submit(reconciliation_phase="review").status_code == 200
  fp = rendered["context"]["review"]["reconciliation_fingerprint"]
  assert verified[0]["scope"] == (BASE,HIST)
  assert not commits
  confirm = {"reconciliation_phase":"confirm","reconciliation_attested":"1","reconciliation_reason":"Migrated and checked"}
  assert submit(**confirm, reconciliation_fingerprint="stale").status_code == 200
  assert "fingerprint changed" in rendered["context"]["error_message"]
  assert not commits
  assert submit(**confirm, reconciliation_fingerprint=fp).status_code == 302
  assert commits[0]["scope"] == (BASE,HIST)
  assert commits[0]["reason"] == "Ilona: Migrated and checked"
  assert emitted == [("success", "Selected architecture contracts reconciled.")]

def test_identity_rebuild_confirmation_uses_existing_execute_service(monkeypatch):
  from metadata.architecture.identity_rebuild_execution import IdentityRebuildConfirmation
  emitted = _patch_messages(monkeypatch)
  _patch_redirect(monkeypatch)
  monkeypatch.setattr(views, "reverse", lambda name: "/architecture-control/")
  calls = []
  def execute(scope, **kwargs):
    calls.append((scope, kwargs))
    return SimpleNamespace(succeeded=True, message="Identity Rebuild complete.")
  monkeypatch.setattr(views, "execute_architecture_control_scope", execute)
  base, history = "rawcore.products", "rawcore.products_hist"
  fields = {
    "scope_mode": "all", "preview_fingerprint": "preview-1",
    "identity_rebuild": "1", "identity_rebuild_confirmed": "1",
    "identity_review_fingerprint": "b"*64, "identity_root": [base, history],
    "identity_reset_history": history, "identity_confirm_reset": history,
  }
  def post(fields):
    request = RequestFactory().post("/architecture-control/execute/", data=fields)
    request.user = SimpleNamespace(email="", username="Ilona")
    request.session = {}
    return _unwrap_view(views.architecture_control_execute)(request)
  assert post({k: v for k, v in fields.items() if k != "identity_confirm_reset"}).status_code == 302
  assert not calls
  assert post(dict(fields, initial_load="1")).status_code == 302
  assert not calls
  assert post(fields).status_code == 302
  assert len(calls) == 1
  scope, kwargs = calls[0]
  assert scope.mode == "all"
  confirmation = kwargs["controlled_rebuild_confirmation"]
  assert isinstance(confirmation, IdentityRebuildConfirmation)
  assert confirmation.changed_dataset_keys == (base, history)
  assert confirmation.confirmed_history_reset_dataset_keys == (history,)
  assert kwargs["expected_preview_fingerprint"] == "preview-1"
  assert [level for level, _ in emitted] == ["error", "error", "success"]
