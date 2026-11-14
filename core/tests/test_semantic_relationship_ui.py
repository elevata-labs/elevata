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

from django.test import SimpleTestCase
from django.urls import resolve, reverse


class SemanticRelationshipRoutesTests(SimpleTestCase):
  def test_relationship_routes_resolve(self):
    for name, args in (
      ("semantic_relationship_create", [1]),
      ("semantic_relationship_detail", [1, 2]),
      ("semantic_relationship_edit", [1, 2]),
    ):
      self.assertIsNotNone(resolve(reverse(name, args=args)).func)
