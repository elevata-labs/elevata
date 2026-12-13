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

from types import SimpleNamespace
import json

from metadata.templatetags.generation_review import (
  generation_creation_summary,
  generation_property_changes,
)


def test_generation_review_shows_only_changed_properties():
  action = SimpleNamespace(
    before_json=json.dumps({"nullable": True, "datatype": "STRING", "max_length": 20}),
    after_json=json.dumps({"nullable": False, "datatype": "STRING", "max_length": 50}),
  )
  assert generation_property_changes(action) == [
    {"label": "Max length", "before": "20", "after": "50"},
    {"label": "Nullable", "before": "Yes", "after": "No"},
  ]


def test_generation_review_distinguishes_absent_and_null_properties():
  action = SimpleNamespace(before_json='{}', after_json='{"lineage_key": null}')
  assert generation_property_changes(action) == [
    {"label": "Lineage key", "before": "Not present", "after": "Not set"},
  ]


def test_generation_review_new_column_has_no_before_diff():
  action = SimpleNamespace(
    action_type="CREATE_TARGET_COLUMN", before_json="–",
    after_json=json.dumps({"datatype": "STRING", "max_length": 64,
                           "nullable": False, "system_role": "load_run_id"}),
  )
  assert generation_property_changes(action) == []
  assert generation_creation_summary(action) == "STRING(64) · NOT NULL · Load run id"


def test_generation_review_non_object_states_keep_technical_details_only():
  action = SimpleNamespace(action_type="SYNC_TARGET_COLUMN_INPUTS",
                           before_json='[]', after_json='["source"]')
  assert generation_property_changes(action) == []
  assert generation_creation_summary(action) == ""
