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

import unittest

from metadata.architecture.identity_repair_ui import (
  reconciliation_blockers, reconciliation_candidate_keys,
  require_reconciliation_selection, require_manual_confirmation,
)
from tests.test_controlled_rebuild_policy import BASE, HIST, OTHER, graph, csv_states, report_for, assess, propose


class IdentityRepairUiTests(unittest.TestCase):
  def setUp(self):
    self.graph = graph()
    self.old, self.new = csv_states(self.graph)
    self.report = report_for(self.old, self.new)

  def test_csv_products_blocks_offer_explicit_reconciliation_selection(self):
    self.assertEqual(reconciliation_candidate_keys(self.report), (BASE, HIST))
    self.assertEqual(len(reconciliation_blockers(self.report)), 6)
    self.assertEqual(require_reconciliation_selection((HIST, BASE), report=self.report), (BASE, HIST))
    for selection in ((), (OTHER,), (BASE, BASE)):
      with self.subTest(selection=selection), self.assertRaises(ValueError):
        require_reconciliation_selection(selection, report=self.report)

  def test_no_block_no_remedy(self):
    self.assertEqual(reconciliation_candidate_keys(report_for(self.new, self.new)), ())
    self.assertEqual(reconciliation_candidate_keys(None), ())

  def test_identity_change_requires_explicit_history_resolution(self):
    result = assess(self.graph, self.old, self.new)
    plan = propose(self.graph, result, selected=result.candidate_root_dataset_keys)
    self.assertEqual(plan.rebuild_proposal.scope.required_history_reset_dataset_keys, (HIST,))
    self.assertEqual(plan.rebuild_proposal.plan.history_reset_dataset_keys, ())
    self.assertEqual(plan.remaining_scope_blocker_indexes, ())

  def test_manual_attestation_requires_all_fields(self):
    valid = dict(phase="confirm", confirmed="1", fingerprint="review", reason="Verified migrated data")
    require_manual_confirmation(**valid)
    for invalid in (
      dict(phase="review"), dict(confirmed=""), dict(fingerprint=""), dict(reason=" "),
    ):
      with self.subTest(invalid=invalid), self.assertRaises(ValueError):
        require_manual_confirmation(**(valid | invalid))


if __name__ == "__main__":
  unittest.main()
