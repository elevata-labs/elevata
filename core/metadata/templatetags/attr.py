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

from django import template

register = template.Library()

@register.filter
def attr(obj, name):
  """Return attribute value by name; empty string if missing or None."""
  value = getattr(obj, name, "")
  return "" if value is None else value


@register.filter
def is_generated_bizcore_calendar(instance):
  """Use the same ownership check as Calendar CRUD and rename protection."""
  from metadata.services.calendar_authoring import calendar_managed_layer
  return calendar_managed_layer(instance) == "bizcore"
