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

from django import template

register = template.Library()


def _display(value):
  if value is None:
    return "Not set"
  if isinstance(value, bool):
    return "Yes" if value else "No"
  if isinstance(value, (dict, list)):
    return json.dumps(value, ensure_ascii=False, sort_keys=True)
  return str(value)


@register.filter
def generation_property_changes(action):
  """Present only changed top-level properties of existing objects."""
  try:
    before = json.loads(action.before_json)
    after = json.loads(action.after_json)
  except (ValueError, TypeError, AttributeError):
    return []
  if not isinstance(before, dict) or not isinstance(after, dict):
    return []
  rows = []
  for key in sorted(before.keys() | after.keys()):
    if key in before and key in after and before[key] == after[key]:
      continue
    rows.append({
      "label": key.replace("_", " ").capitalize(),
      "before": _display(before[key]) if key in before else "Not present",
      "after": _display(after[key]) if key in after else "Not present",
    })
  return rows


@register.filter
def generation_creation_summary(action):
  """Summarize new columns without displaying an empty before-state."""
  if action.action_type != "CREATE_TARGET_COLUMN":
    return ""
  try:
    state = json.loads(action.after_json)
  except (ValueError, TypeError, AttributeError):
    return ""
  if not isinstance(state, dict):
    return ""
  parts = []
  if state.get("datatype"):
    datatype = str(state["datatype"])
    if state.get("max_length") is not None:
      datatype += f"({state['max_length']})"
    elif state.get("decimal_precision") is not None:
      datatype += f"({state['decimal_precision']}, {state.get('decimal_scale', 0)})"
    parts.append(datatype)
  if isinstance(state.get("nullable"), bool):
    parts.append("Nullable" if state["nullable"] else "NOT NULL")
  if state.get("system_role"):
    parts.append(str(state["system_role"]).replace("_", " ").capitalize())
  return " · ".join(parts)
