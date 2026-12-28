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
from io import StringIO
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import override_settings

from metadata.management.commands import elevata_consumer_key as cli


@pytest.mark.parametrize("args", [
  (), ("plan", "--execute"), ("register",), ("serving-plan", "--initialize"),
  ("physical-plan", "--inspect"), ("allocate", "--inspect"),
])
def test_command_requires_unambiguous_action_and_options(args):
  with pytest.raises(CommandError):
    call_command("elevata_consumer_key", *args)


def test_allocation_guards_precede_warehouse_access(monkeypatch, tmp_path):
  target = Mock(side_effect=AssertionError("Must not resolve target"))
  monkeypatch.setattr(cli, "get_target_system", target)
  with override_settings(ELEVATA_RUNTIME_MODE="promotion_target"):
    with pytest.raises(CommandError, match="authoring runtime"):
      call_command("elevata_consumer_key", "allocate")
  with override_settings(ELEVATA_RUNTIME_MODE="authoring"):
    with pytest.raises(CommandError, match="requires --expected-fingerprint"):
      call_command("elevata_consumer_key", "allocate", "--execute")
    path = tmp_path / "existing.json"
    path.write_text("unchanged", encoding="utf-8")
    with pytest.raises(CommandError, match="Choose a new output file"):
      call_command("elevata_consumer_key", "allocate", "--output", str(path))
    assert path.read_text(encoding="utf-8") == "unchanged"
  target.assert_not_called()


def test_allocate_dispatches_preflight_and_reviewed_execution(monkeypatch):
  engine = Mock()
  target = SimpleNamespace(type="duckdb", active=True, short_name="cktest")
  dialect = Mock()
  dialect.get_execution_engine.return_value = engine
  monkeypatch.setattr(cli, "get_target_system", Mock(return_value=target))
  monkeypatch.setattr(cli, "get_active_dialect", Mock(return_value=dialect))
  service = Mock(side_effect=[{"status": "ready", "fingerprint": "reviewed"}, {"status": "applied"}])
  monkeypatch.setattr(cli, "allocate_duckdb_consumer_keys", service)
  with override_settings(ELEVATA_RUNTIME_MODE="authoring"):
    output = StringIO()
    call_command("elevata_consumer_key", "allocate", "--initialize",
      "--target-system", "cktest", stdout=output)
    assert json.loads(output.getvalue()) == {"status": "ready", "fingerprint": "reviewed"}
    service.assert_called_once_with(dialect=dialect, engine=engine,
      target_system_short="cktest", initialize=True, execute=False, expected_fingerprint=None)
    output = StringIO()
    call_command("elevata_consumer_key", "allocate", "--initialize", "--execute",
      "--expected-fingerprint", "reviewed", "--target-system", "cktest", stdout=output)
    assert json.loads(output.getvalue()) == {"status": "applied"}
    service.assert_called_with(dialect=dialect, engine=engine,
      target_system_short="cktest", initialize=True, execute=True, expected_fingerprint="reviewed")
  assert engine.close.call_count == 2


def test_serving_plan_inspection_is_explicit(monkeypatch, tmp_path):
  engine = Mock()
  target = SimpleNamespace(type="duckdb", active=True, short_name="cktest")
  dialect = Mock()
  dialect.get_execution_engine.return_value = engine
  monkeypatch.setattr(cli, "get_target_system", Mock(return_value=target))
  monkeypatch.setattr(cli, "get_active_dialect", Mock(return_value=dialect))
  monkeypatch.setattr(cli, "load_profile", Mock(return_value=SimpleNamespace(name="dev")))
  preview = {"status": "preview", "coverage_status": "not_inspected"}
  monkeypatch.setattr(cli, "build_consumer_key_serving_preview", Mock(return_value=preview))
  inspected = {"status": "preview", "coverage_status": "gaps_detected"}
  probe = Mock(return_value=inspected)
  monkeypatch.setattr(cli, "inspect_duckdb_serving_coverage", probe)
  output = StringIO()
  call_command("elevata_consumer_key", "serving-plan", stdout=output)
  assert json.loads(output.getvalue()) == preview
  probe.assert_not_called()
  dialect.get_execution_engine.assert_not_called()
  path = tmp_path / "coverage.json"
  call_command("elevata_consumer_key", "serving-plan", "--inspect", "--output", str(path))
  assert json.loads(path.read_text(encoding="utf-8")) == inspected
  probe.assert_called_once_with(preview=preview, dialect=dialect, engine=engine,
    target_system_short="cktest", profile_name="dev")
  engine.close.assert_called_once()


def test_serving_render_inspects_generated_candidates_not_published_views(monkeypatch, tmp_path):
  monkeypatch.setenv("ELEVATA_ARCH_STATE_DIR", str(tmp_path / "architecture"))
  target = SimpleNamespace(type="duckdb", active=True, short_name="cktest")
  engine = Mock()
  dialect = Mock()
  dialect.get_execution_engine.return_value = engine
  monkeypatch.setattr(cli, "get_target_system", Mock(return_value=target))
  monkeypatch.setattr(cli, "get_active_dialect", Mock(return_value=dialect))
  monkeypatch.setattr(cli, "load_profile", Mock(return_value=SimpleNamespace(name="dev")))
  preview = {"status": "preview", "render_status": "rendered", "coverage_status": "not_inspected"}
  candidates = {"internal": "select"}
  render = Mock(return_value=(preview, candidates))
  monkeypatch.setattr(cli, "build_consumer_key_serving_render_preview", render)
  published_probe = Mock(side_effect=AssertionError("Must not inspect published views."))
  monkeypatch.setattr(cli, "inspect_duckdb_serving_coverage", published_probe)
  probe = Mock(return_value={**preview, "coverage_status": "checked"})
  monkeypatch.setattr(cli, "inspect_duckdb_serving_candidates", probe)
  output = StringIO()
  call_command("elevata_consumer_key", "serving-plan", "--render", stdout=output)
  assert json.loads(output.getvalue()) == preview
  probe.assert_not_called()
  dialect.get_execution_engine.assert_not_called()
  output = StringIO()
  call_command("elevata_consumer_key", "serving-plan", "--render", "--inspect", stdout=output)
  assert json.loads(output.getvalue())["coverage_status"] == "checked"
  assert render.call_args.kwargs == {"dialect": dialect, "recorded": None}
  store = probe.call_args.kwargs["architecture_state_store"]
  assert store.load() is None
  probe.assert_called_once_with(preview=preview, candidates=candidates, dialect=dialect,
    engine=engine, target_system_short="cktest", profile_name="dev", architecture_state_store=store)
  published_probe.assert_not_called()
  engine.close.assert_called_once()


def test_applied_serving_plan_resolves_selected_target_without_warehouse(monkeypatch, tmp_path):
  from metadata.architecture.paths import ArchitectureArtifactContext
  from metadata.architecture import store
  from metadata.services import consumer_key_serving_preview

  target = SimpleNamespace(type="duckdb", active=True, short_name="cktest")
  dialect = Mock()
  monkeypatch.setattr(cli, "get_target_system", Mock(return_value=target))
  monkeypatch.setattr(cli, "get_active_dialect", Mock(return_value=dialect))
  monkeypatch.setattr(cli, "load_profile", Mock(return_value=SimpleNamespace(name="dev")))
  state_store = Mock()
  factory = Mock(return_value=state_store)
  monkeypatch.setattr(store, "ArchitectureStateStore", factory)
  preview = {"status": "resolved", "binding_count": 2, "coverage_status": "not_inspected"}
  inspect = Mock(return_value=preview)
  monkeypatch.setattr(consumer_key_serving_preview, "build_consumer_key_applied_serving_preview", inspect)
  output = StringIO()
  call_command("elevata_consumer_key", "serving-plan", "--applied",
    "--target-system", "cktest", stdout=output)
  assert json.loads(output.getvalue()) == preview
  factory.assert_called_once_with(context=ArchitectureArtifactContext(
    profile_name="dev", target_system_short="cktest"))
  inspect.assert_called_once_with(dialect=dialect, state_store=state_store, context_label="dev/cktest")
  for flag in ("--render", "--inspect"):
    with pytest.raises(CommandError, match="metadata-only"):
      call_command("elevata_consumer_key", "serving-plan", "--applied", flag)
  assert inspect.call_count == 1
  dialect.get_execution_engine.assert_not_called()
