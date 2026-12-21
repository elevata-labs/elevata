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

from metadata.architecture.controlled_rebuild import ControlledRebuildAction
from metadata.architecture.controlled_rebuild_ui import (
  initial_load_action_rows, initial_load_candidates,
  parse_initial_load_confirmation, parse_initial_load_selection,
)
from tests.test_controlled_rebuild_scope import (
  _graph, RAW, STAGE, BASE, HISTORY, OTHER_RAW, BIZ, CALENDAR, UNRELATED, VIEW,
)


class FormValues(dict):
  def getlist(self, key):
    value = self.get(key, [])
    return value if isinstance(value, list) else [value]


class InitialLoadUiTests(unittest.TestCase):
  def test_selection_is_limited_to_existing_execution_membership(self):
    self.assertEqual(initial_load_candidates(_graph(), (RAW, STAGE, BASE, HISTORY)), ((1,), ()))
    self.assertEqual(initial_load_candidates(_graph(), (BIZ,)), ((), (BIZ,)))
    self.assertEqual(initial_load_candidates(_graph(), (RAW, OTHER_RAW, BIZ)), ((1, 2), (BIZ,)))
    self.assertEqual(initial_load_candidates(_graph(), (BASE, HISTORY)), ((), ()))
    self.assertEqual(initial_load_candidates(_graph(), (CALENDAR, UNRELATED, VIEW)), ((), ()))

  def test_selection_does_not_infer_reset_or_global_request(self):
    selection = parse_initial_load_selection(
      FormValues(initial_load_source=["2", "1"], initial_load_bizcore=BIZ), scope_mode="all",
    )
    self.assertEqual(selection.source_dataset_ids, (1, 2))
    self.assertEqual(selection.bizcore_dataset_keys, (BIZ,))
    self.assertEqual(selection.reset_history_dataset_keys, ())
    self.assertFalse(selection.all_datasets)

  def test_global_selection_is_explicit_and_exclusive(self):
    selection = parse_initial_load_selection(FormValues(initial_load_all="1"), scope_mode="all")
    self.assertTrue(selection.all_datasets)
    for values, mode in (
      (FormValues(initial_load_all="1"), "target_dataset"),
      (FormValues(initial_load_all="yes"), "all"),
      (FormValues(initial_load_all="1", initial_load_source="1"), "all"),
      (FormValues(initial_load_source=["1", "1"]), "all"),
      (FormValues(initial_load_source="-1"), "all"),
      (FormValues(initial_load_bizcore=[BIZ, BIZ]), "all"),
      (FormValues(), "all"),
    ):
      with self.subTest(values=values, mode=mode), self.assertRaises(ValueError):
        parse_initial_load_selection(values, scope_mode=mode)

  def test_normal_execution_unchanged_and_partial_intent_rejected(self):
    self.assertIsNone(parse_initial_load_confirmation(
      FormValues(scope_mode="all", preview_fingerprint="ordinary"), scope_mode="all",
    ))
    for values in (
      FormValues(initial_load_source="1"),
      FormValues(initial_load="1", initial_load_source="1"),
      FormValues(initial_load="1", initial_load_review_fingerprint="x"),
    ):
      with self.subTest(values=values), self.assertRaises(ValueError):
        parse_initial_load_confirmation(values, scope_mode="all")

  def test_confirmation_requires_exact_reviewed_history_selection(self):
    base = dict(initial_load="1", initial_load_review_fingerprint="a"*64, initial_load_source="1")
    preserved = parse_initial_load_confirmation(FormValues(base), scope_mode="all")
    self.assertEqual(preserved.reset_history_dataset_keys, ())
    for confirmations in ([], ["rawcore.other_hist"], [HISTORY, HISTORY]):
      with self.subTest(confirmations=confirmations), self.assertRaises(ValueError):
        parse_initial_load_confirmation(
          FormValues(**base, initial_load_reset_history=HISTORY, initial_load_confirm_reset=confirmations),
          scope_mode="all",
        )
    reset = parse_initial_load_confirmation(
      FormValues(**base, initial_load_reset_history=HISTORY, initial_load_confirm_reset=HISTORY),
      scope_mode="all",
    )
    self.assertEqual(reset.reset_history_dataset_keys, (HISTORY,))
    self.assertEqual(reset.confirmed_history_reset_dataset_keys, (HISTORY,))
    self.assertEqual(reset.expected_review_fingerprint, "a"*64)

  def test_review_rows_distinguish_preserve_and_reset_from_configured_load(self):
    rows = initial_load_action_rows((
      ControlledRebuildAction(RAW, "FULL_EXTRACT"),
      ControlledRebuildAction(STAGE, "CONFIGURED_LOAD"),
      ControlledRebuildAction(BASE, "FULL_REBUILD"),
      ControlledRebuildAction(HISTORY, "PRESERVE_HISTORY"),
      ControlledRebuildAction("rawcore.other_hist", "RESET_HISTORY"),
    ))
    self.assertEqual([row["dataset_key"] for row in rows], [RAW, BASE, HISTORY, "rawcore.other_hist"])
    self.assertEqual(rows[-2]["label"], "Preserve history")
    self.assertIn("drop and recreate", rows[-1]["label"])


if __name__ == "__main__":
  unittest.main()
