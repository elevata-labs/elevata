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
from pathlib import Path

from django.conf import settings
from django.core.exceptions import ValidationError
from django.core.management.base import BaseCommand, CommandError

from metadata.config.profiles import load_profile
from metadata.config.targets import get_target_system
from metadata.rendering.dialects.dialect_factory import get_active_dialect
from metadata.services.consumer_key_planning import (
  build_consumer_key_plan, register_consumer_key_mappings,
)
from metadata.services.consumer_key_physical import build_consumer_key_physical_preview
from metadata.services.consumer_key_allocation import allocate_duckdb_consumer_keys
from metadata.services.consumer_key_serving_preview import (
  build_consumer_key_serving_preview, inspect_duckdb_serving_coverage,
  build_consumer_key_serving_render_preview, inspect_duckdb_serving_candidates,
)


class Command(BaseCommand):
  help = "Plan, register, inspect and provision Consumer Keys (development diagnostics)."

  def add_arguments(self, parser):
    actions = parser.add_subparsers(dest="action", required=True)

    plan = actions.add_parser("plan",
      help="Plan Consumer Key demand from semantic metadata without changing data or metadata.")
    self._add_output_argument(plan)

    register = actions.add_parser("register",
      help="Register reviewed Mapping identities in authoring metadata (no warehouse writes).")
    register.add_argument("--expected-fingerprint", required=True,
      help="Fingerprint from the current reviewed elevata_consumer_key plan JSON.")

    physical = actions.add_parser("physical-plan",
      help="Preview the physical Mapping contract and dialect DDL without warehouse access.")
    physical.add_argument("--dialect", help="SQL dialect; defaults to the active profile.")
    self._add_output_argument(physical)

    allocate = actions.add_parser("allocate",
      help="Preflight or execute reviewed allocation on an existing DuckDB target.")
    self._add_target_argument(allocate)
    allocate.add_argument("--initialize", action="store_true",
      help="Explicitly authorize first-time creation of demanded, previously unallocated mapping objects.")
    allocate.add_argument("--execute", action="store_true",
      help="Execute the reviewed preflight atomically; default only inspects the warehouse.")
    allocate.add_argument("--expected-fingerprint",
      help="Fingerprint of the exact reviewed allocation preflight, required with --execute.")
    self._add_output_argument(allocate)

    serving = actions.add_parser("serving-plan",
      help="Preview Serving field bindings and optionally inspect DuckDB coverage (read-only).")
    self._add_target_argument(serving)
    serving.add_argument("--inspect", action="store_true",
      help="Read published Serving field coverage, or inspect candidate SELECTs when combined with --render (DuckDB).")
    serving.add_argument("--render", action="store_true",
      help="Render prospective managed Serving view definitions; never execute DDL.")
    serving.add_argument("--applied", action="store_true",
      help="Resolve already published fields from the selected target's Architecture State (metadata-only).")
    self._add_output_argument(serving)

  @staticmethod
  def _add_output_argument(parser):
    parser.add_argument("--output", type=Path, help="Write the result to a new JSON file.")

  @staticmethod
  def _add_target_argument(parser):
    parser.add_argument("--target-system",
      help="Target System short name; defaults to ELEVATA_TARGET_SYSTEM.")

  def handle(self, *args, **options):
    handlers = {
      "plan": self._plan,
      "register": self._register,
      "physical-plan": self._physical_plan,
      "allocate": self._allocate,
      "serving-plan": self._serving_plan,
    }
    handler = handlers.get(options["action"])
    if handler is None:
      raise CommandError("Choose a Consumer Key action.")
    handler(options)

  def _write_json(self, payload, path, message, *, success_style=False,
                  write_error=None):
    rendered = json.dumps(payload, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
    if path is None:
      self.stdout.write(rendered)
      return
    try:
      with path.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(rendered)
    except OSError as exc:
      if write_error is not None:
        raise CommandError(write_error) from exc
      raise CommandError(str(exc)) from exc
    message = f"{message}; exported {path}"
    self.stdout.write(self.style.SUCCESS(message) if success_style else message)

  def _plan(self, options):
    plan = build_consumer_key_plan()
    self._write_json(plan.to_payload(), options["output"],
      f"Consumer Key plan: {plan.status}", success_style=True)

  def _register(self, options):
    try:
      plan = register_consumer_key_mappings(expected_fingerprint=options["expected_fingerprint"])
    except ValidationError as exc:
      raise CommandError("; ".join(exc.messages)) from exc
    self._write_json(plan.to_payload(), None, None)

  def _physical_plan(self, options):
    try:
      dialect = get_active_dialect(options["dialect"])
      preview = build_consumer_key_physical_preview(dialect=dialect)
    except (ValueError, NotImplementedError) as exc:
      raise CommandError(str(exc)) from exc
    self._write_json(preview, options["output"],
      f"Consumer Key physical preview: {preview['status']}", success_style=True)

  def _allocate(self, options):
    if getattr(settings, "ELEVATA_RUNTIME_MODE", "authoring") != "authoring":
      raise CommandError("The Consumer Key allocation development command is available only in the authoring runtime.")
    if options["execute"] and not options["expected_fingerprint"]:
      raise CommandError("Execution requires --expected-fingerprint from a fresh allocation preflight.")
    path = options["output"]
    if path is not None and (path.exists() or not path.parent.is_dir()):
      raise CommandError("Choose a new output file in an existing directory before allocation.")
    engine = None
    try:
      target = get_target_system(options["target_system"])
      if str(target.type).lower() != "duckdb" or not target.active:
        raise CommandError("Select an active DuckDB target; other Consumer Key allocation dialects are not yet implemented.")
      dialect = get_active_dialect(target.type)
      engine = dialect.get_execution_engine(target)
      result = allocate_duckdb_consumer_keys(dialect=dialect, engine=engine,
        target_system_short=target.short_name, initialize=options["initialize"],
        execute=options["execute"], expected_fingerprint=options["expected_fingerprint"])
    except CommandError:
      raise
    except Exception as exc:
      # Preserve native diagnostics, but never render runtime connection
      # configuration or claim that a failed/uncertain run is safe to retry.
      raise CommandError(f"Consumer Key allocation stopped: {exc}") from exc
    finally:
      if engine is not None:
        engine.close()
    self._write_json(result, path, f"Consumer Key allocation: {result['status']}",
      write_error="Allocation result could not be written. Review the runtime evidence and warehouse before retrying execution.")
    if options["execute"] and result["status"] not in {"applied", "no_changes"}:
      raise CommandError(f"No Consumer Key allocation was executed: {result['status']}. Review the diagnostic result.")

  def _serving_plan(self, options):
    output = options["output"]
    if output is not None and (output.exists() or not output.parent.is_dir()):
      raise CommandError("Choose a new output file in an existing directory.")
    engine = None
    try:
      target = get_target_system(options["target_system"])
      dialect = get_active_dialect(target.type)
      if options["applied"]:
        if options["render"] or options["inspect"]:
          raise CommandError("--applied is a metadata-only review; do not combine it with --render or --inspect.")
        if not target.active:
          raise CommandError("Choose an active target for applied Serving review.")
        from metadata.architecture.paths import resolve_architecture_artifact_context
        from metadata.architecture.store import ArchitectureStateStore
        from metadata.services.consumer_key_serving_preview import build_consumer_key_applied_serving_preview
        context = resolve_architecture_artifact_context(
          profile_name=load_profile(None).name, target_system_short=target.short_name)
        preview = build_consumer_key_applied_serving_preview(
          dialect=dialect, state_store=ArchitectureStateStore(context=context), context_label=context.label)
        self._write_json(preview, output,
          f"Consumer Key applied Serving preview: {preview['status']}")
        return
      architecture_store = None
      if options["render"]:
        if options["inspect"]:
          from metadata.architecture.paths import resolve_architecture_artifact_context
          from metadata.architecture.store import ArchitectureStateStore
          from metadata.architecture.consumer_key_serving import read_applied_consumer_key_baseline
          context = resolve_architecture_artifact_context(
            profile_name=load_profile(None).name, target_system_short=target.short_name)
          architecture_store = ArchitectureStateStore(context=context)
          recorded = read_applied_consumer_key_baseline(architecture_store)
          preview, candidates = build_consumer_key_serving_render_preview(dialect=dialect, recorded=recorded)
        else:
          preview, candidates = build_consumer_key_serving_render_preview(dialect=dialect)
        inspectable = preview["render_status"] == "rendered"
      else:
        preview = build_consumer_key_serving_preview(dialect=dialect)
        inspectable = preview["status"] == "preview"
      if options["inspect"] and inspectable:
        if str(target.type).lower() != "duckdb" or not target.active:
          raise CommandError("Choose an active DuckDB target for physical coverage inspection.")
        engine = dialect.get_execution_engine(target)
        if options["render"]:
          preview = inspect_duckdb_serving_candidates(preview=preview, candidates=candidates,
            dialect=dialect, engine=engine, target_system_short=target.short_name, profile_name=load_profile(None).name,
            architecture_state_store=architecture_store)
        else:
          preview = inspect_duckdb_serving_coverage(preview=preview, dialect=dialect, engine=engine,
            target_system_short=target.short_name, profile_name=load_profile(None).name)
      try:
        message = f"Consumer Key Serving preview: {preview['status']}; coverage={preview['coverage_status']}"
        if options["render"]:
          message += f"; render={preview['render_status']}"
        self._write_json(preview, output, message)
      except CommandError as exc:
        # Keep the diagnostic context of the previous Serving preview command.
        raise CommandError(f"Consumer Key Serving preview stopped: {exc}") from exc
    except CommandError:
      raise
    except Exception as exc:
      raise CommandError(f"Consumer Key Serving preview stopped: {exc}") from exc
    finally:
      if engine is not None:
        engine.close()
