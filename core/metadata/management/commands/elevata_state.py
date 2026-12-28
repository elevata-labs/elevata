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

from django.core.management.base import BaseCommand, CommandError

from metadata.architecture.service import ArchitectureStateService
from metadata.architecture.store import ArchitectureStateStore
from metadata.architecture.paths import resolve_architecture_artifact_context
from metadata.architecture.reconciliation import (
  reconciliation_scope, reconciliation_payload, verify_reconciliation_scope, commit_reconciliation,
)
from metadata.config.profiles import load_profile
from metadata.config.targets import get_target_system
from metadata.rendering.dialects import get_active_dialect


class Command(BaseCommand):
  help = "Render current architecture state as deterministic JSON."

  def add_arguments(self, parser):
    parser.add_argument(
      "--output",
      dest="output_path",
      help="Write the architecture state JSON to a file.",
    )
    parser.add_argument(
      "--fingerprint-only",
      action="store_true",
      dest="fingerprint_only",
      help="Print only the current architecture state fingerprint.",
    )
    parser.add_argument(
      "--store",
      action="store_true",
      dest="store_state",
      help="Deprecated unsafe direct baseline write; use scoped reconciliation instead.",
    )

    parser.add_argument("--reconcile-dataset", action="append", default=[],
                        help="Review a physically established dataset contract (repeat for multiple datasets).")
    parser.add_argument("--reconcile-all-recorded", action="store_true",
                        help="Review all datasets in the recorded baseline, not all declared datasets.")
    parser.add_argument("--target-system", help="Target system for reconciliation; uses the active profile.")
    parser.add_argument("--confirm-reconciliation", help="Confirm the exact reconciliation fingerprint after reviewing the target.")
    parser.add_argument("--reason", help="Operator reason and evidence for the attestation.")

  def handle(self, *args, **options):
    output_path = options.get("output_path")
    fingerprint_only = bool(options.get("fingerprint_only"))
    store_state = bool(options.get("store_state"))

    reconcile = bool(options.get("reconcile_dataset") or options.get("reconcile_all_recorded"))
    if store_state:
      raise CommandError("Direct baseline writes with --store are no longer supported. Use --output for export or --reconcile-dataset / --reconcile-all-recorded for verified reconciliation.")
    if reconcile:
      if output_path or fingerprint_only:
        raise CommandError("Reconciliation cannot be combined with state export options.")
      return self._reconcile(options)
    if options.get("confirm_reconciliation") or options.get("reason") or options.get("target_system"):
      raise CommandError("Reconciliation options require an explicit reconciliation scope.")

    state = ArchitectureStateService().build_current_state()

    if fingerprint_only:
      self.stdout.write(state.fingerprint)
      return

    if output_path:
      ArchitectureStateStore.save_file(Path(output_path), state)
      return

    rendered = json.dumps(
      ArchitectureStateStore.serialize(state),
      ensure_ascii=False,
      sort_keys=True,
      indent=2,
    )
    self.stdout.write(rendered)

  def _reconcile(self, options):
    try:
      profile = load_profile(None)
      system = get_target_system(options.get("target_system"))
      context = resolve_architecture_artifact_context(
        profile_name=profile.name, target_system_short=system.short_name,
      )
      store = ArchitectureStateStore(context=context)
      previous = store.load()
      if previous is None and store.state_file_path().exists():
        raise ValueError("Recorded Architecture State is unreadable. Restore a verified backup before reconciliation.")
      service = ArchitectureStateService()
      service.state_store = store
      current = service.build_current_state()
      scope = reconciliation_scope(
        current=current, previous=previous, dataset_keys=options.get("reconcile_dataset") or [],
        all_recorded=bool(options.get("reconcile_all_recorded")),
      )
      confirmation = options.get("confirm_reconciliation")
      if confirmation and not str(options.get("reason") or "").strip():
        raise ValueError("--reason is required for confirmed reconciliation.")
      if options.get("reason") and not confirmation:
        raise ValueError("--reason requires --confirm-reconciliation.")
      dialect = get_active_dialect(system.type)
      verified_metadata_fingerprint = verify_reconciliation_scope(
        current=current, scope=scope, dialect=dialect, target_system=system,
        missing_baseline=previous is None, state_store=store,
      )
      review = reconciliation_payload(context=context, previous=previous, current=current, scope=scope,
                                      verified_metadata_fingerprint=verified_metadata_fingerprint)
      if confirmation and confirmation != review["reconciliation_fingerprint"]:
        raise ValueError("Reconciliation fingerprint changed. Review the current scope again.")
      self.stdout.write(json.dumps(review, indent=2, ensure_ascii=False))
      self.stdout.write("Visible relation structure verified. View nullability and inferred string widths, data, identities, history, view definitions and semantic contracts were not verified by this check.")
      self.stdout.write("Only confirm after pausing all loads and metadata changes, checking backups, and verifying data and all affected dependencies against the declared contracts.")
      if not confirmation:
        self.stdout.write("Read-only review. Re-run with --confirm-reconciliation <reconciliation_fingerprint> --reason <operator evidence> to attest the reviewed contracts.")
        return
      receipt = commit_reconciliation(store=store, previous=previous,
                                      current=current, scope=scope, review=review, reason=options["reason"])
      if receipt is None:
        self.stdout.write(self.style.SUCCESS("Recorded Architecture State already matches the attested scope; no write required."))
      else:
        self.stdout.write(self.style.SUCCESS(f"Scoped Architecture State reconciled: {store.state_file_path()}"))
        self.stdout.write(f"Operator attestation: {receipt}")
    except Exception as exc:
      raise CommandError(f"Architecture reconciliation could not complete: {exc}") from exc
