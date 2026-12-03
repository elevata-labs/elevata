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


class SemanticMetricUrlTests(SimpleTestCase):
  def test_editor_routes(self):
    self.assertEqual(resolve(reverse("semantic_base_metric_create", args=[2])).url_name, 'semantic_base_metric_create')
    self.assertEqual(resolve(reverse("semantic_derived_metric_create", args=[2])).url_name, 'semantic_derived_metric_create')
    self.assertEqual(resolve(reverse("semantic_metric_detail", args=[2, 3])).url_name, 'semantic_metric_detail')
    self.assertEqual(resolve(reverse("semantic_metric_context_edit", args=[2, 3, 4])).url_name, 'semantic_metric_context_edit')
    self.assertEqual(resolve(reverse("semantic_metric_time_edit", args=[2, 3, 4])).url_name, 'semantic_metric_time_edit')


class TimeContextPublicationTests(SimpleTestCase):
  def test_incomplete_time_context_reports_issues_without_raising_type_error(self):
    from metadata.models import SemanticMetricTimeContext
    from metadata.services.semantic_validation import _ReportBuilder, _check_time_context

    builder = _ReportBuilder()
    _check_time_context(builder, SemanticMetricTimeContext())
    report = builder.result()
    self.assertFalse(report.valid)
    self.assertEqual({issue.code for issue in report.issues}, {
      "TIME_METRIC_REFERENCE_REQUIRED", "TIME_RELATIONSHIP_REQUIRED", "TIME_HIERARCHY_REQUIRED",
    })
