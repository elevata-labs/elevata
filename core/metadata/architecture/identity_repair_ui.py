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

from .controlled_rebuild import _keys


def reconciliation_blockers(report):
  """Offer a remedy only for actual column-reconciliation policy blocks."""
  return tuple(
    decision for decision in (getattr(report, "policy_decisions", ()) or ())
    if getattr(decision, "is_blocking", False)
    and getattr(decision, "action_type", None) == "RECONCILE_COLUMN"
    and getattr(decision, "code", None) == "COLUMN_RECONCILIATION_REQUIRED"
  )


def reconciliation_candidate_keys(report):
  return tuple(sorted({item.dataset_key for item in reconciliation_blockers(report)}))


def require_reconciliation_selection(values, *, report):
  keys = _keys(tuple(values), "reconciliation selection")
  if not keys or not set(keys) <= set(reconciliation_candidate_keys(report)):
    raise ValueError("Select datasets with a current column-reconciliation policy block in this scope.")
  return keys


def require_manual_confirmation(*, phase, confirmed, fingerprint, reason):
  """No state mutation unless the explicit attestation form was submitted."""
  if phase != "confirm" or confirmed != "1":
    raise ValueError("Explicit confirmation of the completed external migration is required.")
  if not isinstance(fingerprint, str) or not fingerprint.strip():
    raise ValueError("Reconciliation review is missing. Review the current selection again.")
  if not isinstance(reason, str) or not reason.strip():
    raise ValueError("An operator reason describing the completed migration is required.")
