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

from django.contrib.auth import get_user_model
from django.core.exceptions import FieldDoesNotExist, ValidationError
from django.db import transaction
from django.db.models.deletion import ProtectedError
from django.test import TestCase, override_settings
from django.urls import reverse
from django.template.loader import render_to_string

from metadata.models import (
  CalendarDefinition, DatasetGrain, TargetColumnInput,
  TargetDataset, TargetDatasetInput, TargetSchema,
)
from metadata.services.calendar_authoring import (
  create_calendar_architecture, calendar_managed_layer,
)
from generic import GenericCRUDView
from metadata.models import TargetColumn
from metadata.services.calendar_contracts import CALENDAR_COLUMNS, FISCAL_COLUMNS


class CalendarAuthoringTests(TestCase):
  @classmethod
  def setUpTestData(cls):
    cls.bizcore, _ = TargetSchema.objects.get_or_create(
      short_name="bizcore", defaults={
        "schema_name": "bizcore", "display_name": "Bizcore",
      },
    )
    cls.serving, _ = TargetSchema.objects.get_or_create(
      short_name="serving", defaults={
        "schema_name": "serving", "display_name": "Serving",
      },
    )
    cls.user = get_user_model().objects.create_superuser(
      username="calendar_author", email="calendar@example.test", password="test-password",
    )

  def setUp(self):
    self.client.force_login(self.user)

  def _payload(self, **updates):
    data = {
      "name": "Calendar", "description": "A standard Calendar.",
      "bizcore_name": "bc_calendar", "serving_name": "Calendar",
      "range_mode": "rolling", "past_years": "5", "future_years": "1",
      "retention": "keep_history", "active": "on",
    }
    data.update(updates)
    return data

  def test_create_produces_regular_datasets_and_full_direct_lineage(self):
    response = self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    self.assertRedirects(response, reverse("semantic_calendar_detail", args=[definition.pk]))
    source = definition.generated_dataset
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    self.assertEqual(source.target_dataset_name, "bc_calendar")
    self.assertEqual(source.biz_entity_role, "dimension")
    self.assertEqual(source.materialization_type, "table")
    self.assertEqual(publication.materialization_type, "view")
    self.assertTrue(TargetDatasetInput.objects.filter(
      target_dataset=publication, upstream_target_dataset=source, role="primary", active=True,
    ).exists())
    columns = list(source.target_columns.order_by("ordinal_position"))
    self.assertEqual([column.target_column_name for column in columns], [name for name, _ in CALENDAR_COLUMNS])
    self.assertEqual([column.ordinal_position for column in columns], list(range(1, len(columns) + 1)))
    self.assertEqual(publication.target_columns.count(), len(columns))
    assert publication.target_columns.filter(target_column_name="Calendar Code").exists()
    assert source.target_columns.filter(target_column_name="calendar_code").exists()
    assert not source.target_columns.filter(target_column_name="date_key").exists()
    for column in columns:
      from metadata.services.calendar_authoring import _serving_calendar_field_name
      expected_name = _serving_calendar_field_name(column.target_column_name)
      published = publication.target_columns.get(target_column_name=expected_name)
      self.assertTrue(TargetColumnInput.objects.filter(
        target_column=published, upstream_target_column=column, active=True,
        portable_expression__isnull=True,
      ).exists())
    for dataset in (source, publication):
      grain = DatasetGrain.objects.get(target_dataset=dataset)
      self.assertEqual(grain.status, "confirmed")
      self.assertEqual(list(grain.components.values_list(
        "target_column__target_column_name", flat=True,
      )), ["calendar_date" if dataset == source else "Date"])
      self.assertEqual(dataset.target_columns.get(
        target_column_name="calendar_date" if dataset == source else "Date",
      ).system_role, "business_key")


  def test_generated_bizcore_inline_names_render_locked_without_editors(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    source = CalendarDefinition.objects.get(name="Calendar").generated_dataset
    publication = TargetDataset.objects.get(
      target_schema=self.serving, target_dataset_name="Calendar",
    )
    source_column = source.target_columns.get(target_column_name="day_of_week")
    publication_column = publication.target_columns.get(target_column_name="Day Of Week")

    locked_dataset = render_to_string(
      "metadata/partials/_targetdataset_inline_cell.html", {"ds": source},
    )
    locked_column = render_to_string(
      "metadata/partials/_targetcolumn_inline_cell.html", {"col": source_column},
    )
    editable_dataset = render_to_string(
      "metadata/partials/_targetdataset_inline_cell.html", {"ds": publication},
    )
    editable_column = render_to_string(
      "metadata/partials/_targetcolumn_inline_cell.html", {"col": publication_column},
    )

    for markup in (locked_dataset, locked_column):
      self.assertIn("bi-ban", markup)
      self.assertNotIn('hx-trigger="keyup', markup)
    for markup in (editable_dataset, editable_column):
      self.assertIn('hx-trigger="keyup', markup)
      self.assertNotIn("bi-ban", markup)

    # Older Calendar records remain protected even without the managed flags.
    source.is_system_managed = False
    source.save(update_fields=["is_system_managed"])
    source_column.is_system_managed = False
    source_column.save(update_fields=["is_system_managed"])
    self.assertIn("bi-ban", render_to_string(
      "metadata/partials/_targetdataset_inline_cell.html", {"ds": source},
    ))
    self.assertIn("bi-ban", render_to_string(
      "metadata/partials/_targetcolumn_inline_cell.html", {"col": source_column},
    ))


  def test_unassigned_column_is_not_calendar_managed(self):
    column = TargetColumn(system_role="surrogate_key", is_system_managed=True)
    self.assertIsNone(calendar_managed_layer(column))
    view = GenericCRUDView()
    view.model = TargetColumn
    # A detached, unsaved column must retain the ordinary global CRUD locks.
    self.assertIn("target_column_name", view.get_system_managed_locked_fields(column))

  def test_calendar_generation_marks_both_datasets_and_columns_managed(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    source = CalendarDefinition.objects.get(name="Calendar").generated_dataset
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    self.assertTrue(source.is_system_managed)
    self.assertTrue(publication.is_system_managed)
    self.assertTrue(all(publication.target_columns.values_list("is_system_managed", flat=True)))
    self.assertTrue(all(source.target_columns.values_list("is_system_managed", flat=True)))

  def test_calendar_crud_policy_preserves_only_serving_presentation(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    source = CalendarDefinition.objects.get(name="Calendar").generated_dataset
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    dataset_view = GenericCRUDView()
    dataset_view.model = TargetDataset
    column_view = GenericCRUDView()
    column_view.model = TargetColumn
    self.assertEqual(calendar_managed_layer(source), "bizcore")
    self.assertEqual(calendar_managed_layer(publication), "serving")
    source_locked = dataset_view.get_system_managed_locked_fields(source)
    publication_locked = dataset_view.get_system_managed_locked_fields(publication)
    self.assertIn("target_dataset_name", source_locked)
    self.assertNotIn("target_dataset_name", publication_locked)
    self.assertNotIn("description", publication_locked)
    self.assertIn("target_schema", publication_locked)
    for column in source.target_columns.all():
      self.assertIn("target_column_name", column_view.get_system_managed_locked_fields(column))
    for column in publication.target_columns.all():
      locked = column_view.get_system_managed_locked_fields(column)
      self.assertNotIn("target_column_name", locked)
      self.assertIn("system_role", locked)
      self.assertIn("datatype", locked)

  def test_generic_crud_cannot_delete_or_toggle_calendar_datasets(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    source = CalendarDefinition.objects.get(name="Calendar").generated_dataset
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    response = self.client.post(reverse("targetdataset_row_delete", args=[source.pk]))
    self.assertEqual(response.status_code, 200)
    self.assertTrue(TargetDataset.objects.filter(pk=source.pk).exists())
    response = self.client.post(reverse("targetdataset_row_toggle", args=[publication.pk]), {"field": "active"})
    self.assertEqual(response.status_code, 200)
    publication.refresh_from_db()
    self.assertTrue(publication.active)
    date_column = publication.target_columns.get(target_column_name="Date")
    response = self.client.post(reverse("targetcolumn_row_delete", args=[date_column.pk]))
    self.assertEqual(response.status_code, 200)
    self.assertTrue(TargetColumn.objects.filter(pk=date_column.pk).exists())

  def test_inline_rename_contract_blocks_bizcore_but_allows_serving(self):
    from metadata.services.rename_targetdataset import dry_run_targetdataset_rename
    from metadata.services.rename_targetcolumn import dry_run_targetcolumn_rename
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    source = CalendarDefinition.objects.get(name="Calendar").generated_dataset
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    self.assertFalse(dry_run_targetdataset_rename(source, "another_calendar")["ok"])
    self.assertFalse(dry_run_targetcolumn_rename(
      source.target_columns.get(target_column_name="calendar_date"), "another_date",
    )["ok"])
    self.assertTrue(dry_run_targetdataset_rename(publication, "Business Calendar")["ok"])
    self.assertTrue(dry_run_targetcolumn_rename(
      publication.target_columns.get(target_column_name="Date"), "Calendar Date",
    )["ok"])

  def test_legacy_calendar_without_managed_flags_still_locked(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    source = CalendarDefinition.objects.get(name="Calendar").generated_dataset
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    TargetDataset.objects.filter(pk__in=[source.pk, publication.pk]).update(is_system_managed=False)
    view = GenericCRUDView()
    view.model = TargetDataset
    source.refresh_from_db()
    publication.refresh_from_db()
    self.assertTrue(view.is_instance_system_managed(source))
    self.assertTrue(view.is_instance_system_managed(publication))
    self.assertIn("target_schema", view.get_system_managed_locked_fields(publication))

  def test_fiscal_columns_generated_when_enabled(self):
    response = self.client.post(reverse("semantic_calendar_create"), self._payload(
      fiscal_enabled="on", fiscal_start_month="4",
    ))
    self.assertEqual(response.status_code, 302)
    definition = CalendarDefinition.objects.get(name="Calendar")
    names = set(definition.generated_dataset.target_columns.values_list("target_column_name", flat=True))
    self.assertEqual(names, {name for name, _ in CALENDAR_COLUMNS + FISCAL_COLUMNS})

  def test_serving_dataset_collision_does_not_create_partial_calendar(self):
    TargetDataset.objects.create(target_schema=self.serving, target_dataset_name="Calendar")
    response = self.client.post(reverse("semantic_calendar_create"), self._payload())
    self.assertEqual(response.status_code, 200)
    self.assertContains(response, "already exists")
    self.assertFalse(CalendarDefinition.objects.filter(name="Calendar").exists())
    self.assertFalse(TargetDataset.objects.filter(
      target_schema=self.bizcore, target_dataset_name="bc_calendar",
    ).exists())

  def test_service_rollback_when_serving_name_collides(self):
    TargetDataset.objects.create(target_schema=self.serving, target_dataset_name="Calendar")
    with self.assertRaises(ValidationError):
      create_calendar_architecture(
        definition=CalendarDefinition(name="Calendar"),
        bizcore_name="bc_calendar", serving_name="Calendar",
      )
    self.assertFalse(CalendarDefinition.objects.filter(name="Calendar").exists())

  def test_edit_preserves_generated_dataset_and_serving_customizations(self):
    response = self.client.post(reverse("semantic_calendar_create"), self._payload())
    self.assertEqual(response.status_code, 302)
    definition = CalendarDefinition.objects.get(name="Calendar")
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    publication.target_dataset_name = "Calendar Reporting"
    publication.save(update_fields=["target_dataset_name"])
    response = self.client.post(reverse("semantic_calendar_edit", args=[definition.pk]), {
      "name": "Calendar", "description": "Updated", "range_mode": "rolling",
      "past_years": "7", "future_years": "2", "retention": "keep_history", "active": "on",
    })
    self.assertEqual(response.status_code, 302)
    definition.refresh_from_db()
    self.assertEqual(definition.description, "Updated")
    self.assertEqual(definition.past_years, 7)
    self.assertEqual(definition.generated_dataset.target_dataset_name, "bc_calendar")
    publication.refresh_from_db()
    self.assertEqual(publication.target_dataset_name, "Calendar Reporting")

  def test_edit_rejects_fiscal_contract_change_without_mutating_datasets(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    original_count = definition.generated_dataset.target_columns.count()
    response = self.client.post(reverse("semantic_calendar_edit", args=[definition.pk]), {
      "name": "Calendar", "description": "Updated", "range_mode": "rolling",
      "past_years": "5", "future_years": "1", "retention": "keep_history",
      "fiscal_enabled": "on", "fiscal_start_month": "4", "active": "on",
    })
    self.assertEqual(response.status_code, 200)
    self.assertContains(response, "cannot be changed after dataset generation")
    definition.refresh_from_db()
    self.assertFalse(definition.fiscal_enabled)
    self.assertEqual(definition.generated_dataset.target_columns.count(), original_count)

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_promotion_target_cannot_create(self):
    response = self.client.post(reverse("semantic_calendar_create"), self._payload())
    self.assertEqual(response.status_code, 403)
    self.assertFalse(CalendarDefinition.objects.filter(name="Calendar").exists())

  def test_catalog_link_and_detail(self):
    response = self.client.get(reverse("semantic_catalog"))
    self.assertContains(response, reverse("semantic_calendar_catalog"))
    self.assertEqual(self.client.get(reverse("semantic_calendar_catalog")).status_code, 200)

  def test_editor_hides_irrelevant_calendar_fields_and_uses_month_names(self):
    response = self.client.get(reverse("semantic_calendar_create"))
    self.assertContains(response, 'class="calendar-editor"')
    self.assertContains(response, 'calendar-rolling-field')
    self.assertContains(response, 'calendar-fixed-field')
    self.assertContains(response, 'calendar-fiscal-month-field')
    self.assertContains(response, "April")

  def test_calendar_detail_links_both_generated_datasets(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    response = self.client.get(reverse("semantic_calendar_detail", args=[definition.pk]))
    self.assertContains(response, reverse("targetdataset_detail", args=[definition.generated_dataset.pk]))
    self.assertContains(response, reverse("targetdataset_detail", args=[publication.pk]))

  def test_unused_calendar_delete_removes_generated_metadata(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    source_id = definition.generated_dataset_id
    serving_id = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar").pk
    response = self.client.post(reverse("semantic_calendar_delete", args=[definition.pk]))
    self.assertRedirects(response, reverse("semantic_calendar_catalog"))
    self.assertFalse(CalendarDefinition.objects.filter(pk=definition.pk).exists())
    self.assertFalse(TargetDataset.objects.filter(pk__in=[source_id, serving_id]).exists())
    self.assertFalse(TargetColumnInput.objects.filter(target_column__target_dataset_id=serving_id).exists())

  def test_original_generated_serving_names_do_not_block_calendar_delete(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    for column in publication.target_columns.all():
      upstream = column.input_links.get().upstream_target_column
      column.target_column_name = upstream.target_column_name
      column.save(update_fields=["target_column_name"])
    detail = self.client.get(reverse("semantic_calendar_detail", args=[definition.pk]))
    self.assertNotContains(detail, "This Calendar cannot be deleted")
    response = self.client.post(reverse("semantic_calendar_delete", args=[definition.pk]))
    self.assertRedirects(response, reverse("semantic_calendar_catalog"))
    self.assertFalse(CalendarDefinition.objects.filter(pk=definition.pk).exists())
    self.assertFalse(TargetDataset.objects.filter(pk=publication.pk).exists())

  def test_prior_generated_calendar_contract_can_be_deleted(self):
    from metadata.services.calendar_authoring import (
      calendar_delete_blockers, _serving_calendar_field_name,
    )
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    source = definition.generated_dataset
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    legacy_names = {
      "calendar_date": "date", "calendar_code": "date_key",
      "calendar_day": "day", "calendar_month": "month",
      "calendar_quarter": "quarter", "calendar_year": "year",
    }
    for column in source.target_columns.all():
      old_name = legacy_names.get(column.target_column_name, column.target_column_name)
      TargetColumn.objects.filter(pk=column.pk).update(target_column_name=old_name)
    for column in publication.target_columns.all():
      upstream = column.input_links.get().upstream_target_column
      old_name = _serving_calendar_field_name(upstream.target_column_name)
      # Existing original calendar names used title-cased labels in Serving.
      TargetColumn.objects.filter(pk=column.pk).update(target_column_name=old_name)
    self.assertEqual(calendar_delete_blockers(definition), [])
    response = self.client.post(reverse("semantic_calendar_delete", args=[definition.pk]))
    self.assertRedirects(response, reverse("semantic_calendar_catalog"))
    self.assertFalse(TargetDataset.objects.filter(pk__in=[source.pk, publication.pk]).exists())

  def test_prior_generated_calendar_contract_still_blocks_customized_columns(self):
    from metadata.services.calendar_authoring import (
      calendar_delete_blockers, _serving_calendar_field_name,
    )
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    source = definition.generated_dataset
    legacy_names = {
      "calendar_date": "date", "calendar_code": "date_key",
      "calendar_day": "day", "calendar_month": "month",
      "calendar_quarter": "quarter", "calendar_year": "year",
    }
    for column in source.target_columns.all():
      old_name = legacy_names.get(column.target_column_name, column.target_column_name)
      TargetColumn.objects.filter(pk=column.pk).update(target_column_name=old_name)
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    for column in publication.target_columns.all():
      upstream = column.input_links.get().upstream_target_column
      TargetColumn.objects.filter(pk=column.pk).update(
        target_column_name=_serving_calendar_field_name(upstream.target_column_name),
      )
    publication.target_columns.filter(target_column_name="Day Of Week").update(target_column_name="Custom Weekday")
    self.assertIn("The Serving projection has been customized.", calendar_delete_blockers(definition))
    self.client.post(reverse("semantic_calendar_delete", args=[definition.pk]))
    self.assertTrue(CalendarDefinition.objects.filter(pk=definition.pk).exists())

  def test_calendar_delete_is_post_only_and_confirm_cancel_is_non_mutating(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    url = reverse("semantic_calendar_delete", args=[definition.pk])
    self.assertEqual(self.client.get(url).status_code, 405)
    self.assertTrue(CalendarDefinition.objects.filter(pk=definition.pk).exists())
    detail = self.client.get(reverse("semantic_calendar_detail", args=[definition.pk]))
    self.assertContains(detail, 'name="csrfmiddlewaretoken"')
    self.assertContains(detail, "Delete")

  def test_semantic_dimension_blocks_calendar_delete(self):
    from metadata.models import SemanticDimension
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    serving = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    SemanticDimension.objects.create(name="Calendar Dimension", source_dataset=serving)
    detail = self.client.get(reverse("semantic_calendar_detail", args=[definition.pk]))
    self.assertContains(detail, "cannot be deleted")
    self.client.post(reverse("semantic_calendar_delete", args=[definition.pk]))
    self.assertTrue(CalendarDefinition.objects.filter(pk=definition.pk).exists())
    self.assertTrue(TargetDataset.objects.filter(pk=serving.pk).exists())
    with self.assertRaises(ProtectedError), transaction.atomic():
      CalendarDefinition.objects.filter(pk=definition.pk).delete()
    self.assertTrue(CalendarDefinition.objects.filter(pk=definition.pk).exists())

  def test_downstream_dataset_blocks_calendar_delete(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    serving = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    child = TargetDataset.objects.create(target_schema=self.serving, target_dataset_name="Dependent Calendar")
    TargetDatasetInput.objects.create(target_dataset=child, upstream_target_dataset=serving, role="primary")
    self.client.post(reverse("semantic_calendar_delete", args=[definition.pk]))
    self.assertTrue(CalendarDefinition.objects.filter(pk=definition.pk).exists())
    self.assertTrue(TargetDataset.objects.filter(pk=child.pk).exists())

  @override_settings(ELEVATA_RUNTIME_MODE="promotion_target")
  def test_promotion_target_cannot_delete_calendar(self):
    # The request is denied before a deletion can be attempted.
    self.assertEqual(self.client.post(reverse("semantic_calendar_delete", args=[99999])).status_code, 403)

  def test_customized_serving_column_blocks_calendar_delete(self):
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    column = publication.target_columns.get(target_column_name="Day Of Week")
    column.target_column_name = "Weekday"
    column.save(update_fields=["target_column_name"])
    self.client.post(reverse("semantic_calendar_delete", args=[definition.pk]))
    self.assertTrue(CalendarDefinition.objects.filter(pk=definition.pk).exists())
    self.assertTrue(TargetDataset.objects.filter(pk=publication.pk).exists())


  def _calendar_dimension(self):
    from metadata.models import SemanticDimension
    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    date = publication.target_columns.get(target_column_name="Date")
    year = publication.target_columns.get(target_column_name="Year")
    response = self.client.post(reverse("semantic_dimension_create"), {
      "source_dataset": publication.pk, "name": "Calendar", "active": "on",
      "key_columns": [date.pk], "attribute_columns": [date.pk, year.pk],
    })
    dimension = SemanticDimension.objects.get(source_dataset=publication)
    self.assertRedirects(response, reverse("semantic_dimension_detail", args=[dimension.pk]))
    return definition, publication, dimension

  def test_calendar_dimension_uses_existing_source_without_binding(self):
    from metadata.models import SemanticDimension
    from metadata.services.calendar_contracts import resolve_calendar_source, validate_calendar_dimension
    from metadata.architecture.semantic_contract_state import build_semantic_contract_state

    self.client.post(reverse("semantic_calendar_create"), self._payload())
    definition = CalendarDefinition.objects.get(name="Calendar")
    publication = TargetDataset.objects.get(target_schema=self.serving, target_dataset_name="Calendar")
    date = publication.target_columns.get(target_column_name="Date")
    year = publication.target_columns.get(target_column_name="Year")
    url = reverse("semantic_dimension_create")
    response = self.client.get(url, {"source_dataset": publication.pk}, HTTP_HX_REQUEST="true")
    self.assertNotIn("calendar_binding", response.context["form"].fields)
    self.assertContains(response, "Calendar Definition: Calendar")
    response = self.client.post(url, {
      "source_dataset": publication.pk, "name": "Calendar", "active": "on",
      "key_columns": [date.pk], "attribute_columns": [date.pk, year.pk],
    })
    dimension = SemanticDimension.objects.get(source_dataset=publication)
    self.assertRedirects(response, reverse("semantic_dimension_detail", args=[dimension.pk]))
    detail = self.client.get(reverse("semantic_dimension_detail", args=[dimension.pk]))
    self.assertContains(detail, reverse("semantic_calendar_detail", args=[definition.pk]))
    self.assertNotContains(detail, "Calendar contract needs review")
    self.assertEqual(resolve_calendar_source(dimension.source_dataset).definition, definition)
    self.assertEqual(validate_calendar_dimension(dimension), ())
    with self.assertRaises(FieldDoesNotExist):
      SemanticDimension._meta.get_field("calendar_definition")
    logical_key = dimension.logical_key
    edit = reverse("semantic_dimension_edit", args=[dimension.pk])
    self.assertNotIn("calendar_binding", self.client.get(edit).context["form"].fields)
    self.assertRedirects(self.client.post(edit, {
      "name": "Calendar Reporting", "active": "on", "key_columns": [date.pk],
      "attribute_columns": [date.pk, year.pk],
    }), reverse("semantic_dimension_detail", args=[dimension.pk]))
    dimension.refresh_from_db()
    self.assertEqual(dimension.logical_key, logical_key)
    self.assertEqual(set(dimension.attributes.values_list("target_column_id", flat=True)), {date.pk, year.pk})
    self.assertEqual(resolve_calendar_source(dimension.source_dataset).definition, definition)
    # Serving names are presentation, not Calendar identity.
    TargetColumn.objects.filter(pk=date.pk).update(target_column_name="Reporting Date")
    TargetDataset.objects.filter(pk=publication.pk).update(target_dataset_name="Reporting Calendar")
    dimension.refresh_from_db()
    self.assertEqual(validate_calendar_dimension(dimension), ())
    snapshot_row = next(row for row in build_semantic_contract_state()
      if row["kind"] == "dimension" and row["key"] == str(logical_key))
    self.assertEqual(snapshot_row["calendar"], str(definition.logical_key))
    self.assertEqual(snapshot_row["dataset"], "serving.Reporting Calendar")

  def test_date_column_or_calendar_name_does_not_establish_calendar_ownership(self):
    from metadata.models import SemanticDimension
    from metadata.services.calendar_contracts import resolve_calendar_source, validate_calendar_dimension

    create_calendar_architecture(
      definition=CalendarDefinition(name="Calendar"),
      bizcore_name="bc_calendar", serving_name="Generated Calendar",
    )
    unrelated = TargetDataset.objects.create(target_schema=self.serving, target_dataset_name="Calendar")
    column = TargetColumn.objects.create(target_dataset=unrelated, target_column_name="Date", datatype="DATE", ordinal_position=1, nullable=False)
    response = self.client.get(reverse("semantic_dimension_create"), {"source_dataset": unrelated.pk})
    self.assertNotContains(response, "Calendar Definition:")
    self.assertNotIn("calendar_binding", response.context["form"].fields)
    response = self.client.post(reverse("semantic_dimension_create"), {
      "source_dataset": unrelated.pk, "name": "Calendar", "active": "on",
      "key_columns": [column.pk],
    })
    dimension = SemanticDimension.objects.get(source_dataset=unrelated)
    self.assertRedirects(response, reverse("semantic_dimension_detail", args=[dimension.pk]))
    self.assertEqual(resolve_calendar_source(dimension.source_dataset).definitions, ())
    self.assertEqual({issue.code for issue in validate_calendar_dimension(dimension)}, {"NO_CALENDAR"})
    self.assertNotContains(self.client.get(reverse("semantic_dimension_detail", args=[dimension.pk])), "Calendar Definition:")

  def test_calendar_contract_rejects_non_daily_key_and_grain(self):
    from metadata.services.calendar_contracts import validate_calendar_dimension
    from metadata.services.semantic_dimensions import set_dimension_key

    definition, publication, dimension = self._calendar_dimension()
    year = publication.target_columns.get(target_column_name="Year")
    set_dimension_key(dimension, key_column_ids=[year.pk])
    self.assertIn("CALENDAR_DIMENSION_KEY", {issue.code for issue in validate_calendar_dimension(dimension)})
    code = publication.target_columns.get(target_column_name="Calendar Code")
    set_dimension_key(dimension, key_column_ids=[code.pk])
    self.assertEqual(validate_calendar_dimension(dimension), ())
    DatasetGrain.objects.filter(target_dataset=publication).update(status="needs_review")
    dimension.refresh_from_db()
    self.assertIn("CALENDAR_GRAIN", {issue.code for issue in validate_calendar_dimension(dimension)})

  def test_calendar_contract_rejects_inactive_lineage_without_losing_ownership(self):
    from metadata.services.calendar_contracts import resolve_calendar_source, validate_calendar_dimension

    from metadata.architecture.semantic_contract_state import build_semantic_contract_state

    definition, publication, dimension = self._calendar_dimension()
    before = build_semantic_contract_state()
    TargetDatasetInput.objects.filter(target_dataset=publication).update(active=False)
    self.assertNotEqual(before, build_semantic_contract_state())
    self.assertEqual(resolve_calendar_source(dimension.source_dataset).definition, definition)
    self.assertIn("SERVING_LINEAGE", {issue.code for issue in validate_calendar_dimension(dimension)})
    with self.assertRaises(ProtectedError), transaction.atomic():
      definition.delete()
    self.assertTrue(CalendarDefinition.objects.filter(pk=definition.pk).exists())

  def test_calendar_contract_rejects_inactive_or_transformed_date_column(self):
    from metadata.services.calendar_contracts import validate_calendar_dimension

    _, publication, dimension = self._calendar_dimension()
    date = publication.target_columns.get(target_column_name="Date")
    TargetColumnInput.objects.filter(target_column=date).update(active=False)
    self.assertIn("CALENDAR_DIMENSION_KEY", {issue.code for issue in validate_calendar_dimension(dimension)})
    TargetColumnInput.objects.filter(target_column=date).update(active=True, portable_expression={
      "version": 1, "expression": {"type": "cast", "expression": {
        "type": "column", "name": "calendar_date",
      }, "target_type": "DATE"},
    })
    self.assertIn("CALENDAR_DIMENSION_KEY", {issue.code for issue in validate_calendar_dimension(dimension)})

  def test_ambiguous_calendar_sources_are_never_selected(self):
    from metadata.services.calendar_contracts import resolve_calendar_source, validate_calendar_dimension
    from metadata.architecture.semantic_contract_state import build_semantic_contract_state

    definition, publication, dimension = self._calendar_dimension()
    second, second_source, _ = create_calendar_architecture(
      definition=CalendarDefinition(name="Second Calendar"),
      bizcore_name="bc_calendar_second", serving_name="Second Calendar",
    )
    TargetDatasetInput.objects.create(target_dataset=publication, upstream_target_dataset=second_source, role="enrichment")
    resolved = resolve_calendar_source(dimension.source_dataset)
    self.assertIsNone(resolved.definition)
    self.assertEqual(set(resolved.definitions), {definition, second})
    self.assertIn("CALENDAR_SOURCE_AMBIGUOUS", {issue.code for issue in validate_calendar_dimension(dimension)})
    state = next(row for row in build_semantic_contract_state()
      if row["kind"] == "dimension" and row["key"] == str(dimension.logical_key))
    self.assertIsNone(state["calendar"])
    self.assertEqual(set(state["calendar_candidates"]), {str(definition.logical_key), str(second.logical_key)})

  def test_calendar_hierarchy_and_time_context_follow_existing_ownership(self):
    from metadata.models import (
      SemanticDimension, SemanticHierarchy, SemanticHierarchyLevel,
      SemanticHierarchyLevelKeyComponent, SemanticModel, SemanticRelationship,
      SemanticRelationshipComponent, SemanticMetric, SemanticMetricExpressionNode,
      SemanticMetricTimeContext,
    )
    from metadata.services.calendar_contracts import validate_calendar_hierarchy, validate_calendar_relationship
    from metadata.services.semantic_time import validate_time_context, set_metric_time_context, supported_time_ranges
    from metadata.views_semantic import MetricTimeForm

    definition, publication, dimension = self._calendar_dimension()
    hierarchy = SemanticHierarchy.objects.create(dimension=dimension, name="Gregorian", calendar_kind="gregorian")
    for ordinal, (period, name) in enumerate((
      ("date", "Date"), ("month", "Year Month"), ("quarter", "Year Quarter"), ("year", "Year"),
    ), 1):
      level = SemanticHierarchyLevel.objects.create(hierarchy=hierarchy, name=name, ordinal_position=ordinal, calendar_period=period)
      SemanticHierarchyLevelKeyComponent.objects.create(hierarchy_level=level,
        target_column=publication.target_columns.get(target_column_name=name))
    self.assertEqual(validate_calendar_hierarchy(hierarchy), ())
    fact = TargetDataset.objects.create(target_schema=self.serving, target_dataset_name="Sales")
    fact_date = TargetColumn.objects.create(target_dataset=fact, target_column_name="Order Date", datatype="DATE", ordinal_position=1)
    fact_value = TargetColumn.objects.create(target_dataset=fact, target_column_name="Amount", datatype="INTEGER", ordinal_position=2)
    model = SemanticModel.objects.create(name="Sales", fact_dataset=fact)
    relationship = SemanticRelationship.objects.create(semantic_model=model, dimension=dimension, role="Order Date", cardinality="n_to_1")
    SemanticRelationshipComponent.objects.create(relationship=relationship, source_column=fact_date,
      target_column=publication.target_columns.get(target_column_name="Date"))
    self.assertEqual(validate_calendar_relationship(relationship), ())
    ordinary_source = TargetDataset.objects.create(target_schema=self.serving, target_dataset_name="Ordinary Date")
    ordinary = SemanticDimension.objects.create(name="Ordinary Date", source_dataset=ordinary_source)
    SemanticRelationship.objects.create(semantic_model=model, dimension=ordinary, role="Ordinary Date", cardinality="n_to_1")
    base = SemanticMetric.objects.create(semantic_model=model, name="Amount", metric_type="base", source_column=fact_value, base_aggregation="sum")
    create_url = reverse("semantic_derived_metric_create", args=[model.pk])
    invalid = self.client.post(create_url, {
      "name": "Missing operand", "operator": "add", "left_metric": base.pk,
    })
    self.assertEqual(invalid.status_code, 200)
    self.assertIn("right_metric", invalid.context["form"].errors)
    response = self.client.post(create_url, {
      "name": "Amount YTD", "operator": "metric_reference", "left_metric": base.pk,
    })
    derived = SemanticMetric.objects.get(semantic_model=model, name="Amount YTD")
    detail_url = reverse("semantic_metric_detail", args=[model.pk, derived.pk])
    self.assertRedirects(response, detail_url)
    node = derived.expression_nodes.get()
    self.assertEqual(node.node_type, "metric_reference")
    self.assertEqual(node.referenced_metric_id, base.pk)
    self.assertIsNone(node.parent_id)
    self.assertContains(self.client.get(detail_url), "Metric Expression")
    self.assertContains(self.client.get(detail_url), "Current evaluation context")
    share_response = self.client.post(create_url, {
      "name": "Sales Share", "operator": "divide", "left_metric": base.pk, "right_metric": base.pk,
    })
    share = SemanticMetric.objects.get(semantic_model=model, name="Sales Share")
    share_url = reverse("semantic_metric_detail", args=[model.pk, share.pk])
    self.assertRedirects(share_response, share_url)
    share_detail = self.client.get(share_url)
    rows = share_detail.context["expression_rows"]
    self.assertEqual([row["label"] for row in rows], ["Numerator", "Denominator"])
    self.assertEqual(rows[1]["preceding_operator"], "÷")
    self.assertContains(share_detail, '<div class="ps-3 mb-2"><div class="text-center fs-4" style="width: 11rem; max-width: 100%;">÷</div></div>', html=True)
    denominator = rows[1]["node"]
    context_url = reverse("semantic_metric_context_edit", args=[model.pk, share.pk, denominator.pk])
    model_url = reverse("semantic_model_detail", args=[model.pk])
    base_url = reverse("semantic_metric_detail", args=[model.pk, base.pk])
    for editor_name, args, destination in (
      ("semantic_base_metric_create", [model.pk], model_url),
      ("semantic_derived_metric_create", [model.pk], model_url),
      ("semantic_base_metric_edit", [model.pk, base.pk], base_url),
      ("semantic_derived_metric_edit", [model.pk, share.pk], share_url),
      ("semantic_metric_rollup", [model.pk, base.pk], base_url),
      ("semantic_metric_reference_edit", [model.pk, share.pk, denominator.pk], share_url),
      ("semantic_metric_context_edit", [model.pk, share.pk, denominator.pk], share_url),
      ("semantic_metric_time_edit", [model.pk, derived.pk, node.pk], detail_url),
    ):
      with self.subTest(editor=editor_name):
        page = self.client.get(reverse(editor_name, args=args))
        self.assertContains(page, f'<a class="btn btn-outline-secondary" href="{destination}">Cancel</a>', html=True)
    editor = self.client.get(context_url)
    self.assertContains(editor, "metric-context-options")
    self.assertEqual(editor.context["form"].fields["state"].label, "Evaluation Context")
    self.assertEqual(editor.context["context_options"]["hierarchies"][str(hierarchy.pk)], dimension.pk)
    response = self.client.post(context_url, {"relationship": relationship.pk, "state": "remove"})
    self.assertRedirects(response, share_url)
    editor = self.client.get(context_url)
    self.assertEqual(editor.context["form"].initial["state"], "remove")
    self.assertEqual(editor.context["form"].initial["relationship"], relationship.pk)
    self.assertContains(self.client.get(share_url), "Order Date: Remove")
    level = hierarchy.levels.get(calendar_period="month")
    other_role = model.relationships.get(role="Ordinary Date")
    invalid = self.client.post(context_url, {"relationship": other_role.pk, "state": "roll_up",
      "hierarchy": hierarchy.pk, "target_level": level.pk})
    self.assertEqual(invalid.status_code, 200)
    self.assertIn("hierarchy", invalid.context["form"].errors)
    self.assertEqual(denominator.context_overrides.get().state, "remove")
    response = self.client.post(context_url, {"relationship": relationship.pk, "state": "roll_up",
      "hierarchy": hierarchy.pk, "target_level": level.pk})
    self.assertRedirects(response, share_url)
    self.assertEqual(denominator.context_overrides.get().target_level_id, level.pk)
    response = self.client.post(context_url, {"relationship": relationship.pk, "state": "current"})
    self.assertRedirects(response, share_url)
    self.assertFalse(denominator.context_overrides.exists())
    form = MetricTimeForm(node=node)
    self.assertEqual(list(form.fields["relationship"].queryset), [relationship])
    self.assertEqual(list(form.fields["hierarchy"].queryset), [hierarchy])
    self.assertEqual(supported_time_ranges(hierarchy), {
      "current", "rolling", "year_to_date", "quarter_to_date", "month_to_date",
    })
    iso = SemanticHierarchy.objects.create(dimension=dimension, name="ISO Week", calendar_kind="iso_week")
    for ordinal, (period, name) in enumerate((
      ("date", "Date"), ("iso_week", "ISO Year Week"), ("iso_week_year", "ISO Week Year"),
    ), 1):
      level = SemanticHierarchyLevel.objects.create(hierarchy=iso, name=name, ordinal_position=ordinal, calendar_period=period)
      SemanticHierarchyLevelKeyComponent.objects.create(hierarchy_level=level,
        target_column=publication.target_columns.get(target_column_name=name))
    custom = SemanticHierarchy.objects.create(dimension=dimension, name="Custom")
    self.assertEqual(supported_time_ranges(iso), {"current", "rolling"})
    time_url = reverse("semantic_metric_time_edit", args=[model.pk, derived.pk, node.pk])
    editor = self.client.get(time_url)
    self.assertContains(editor, 'metric-time-options')
    self.assertNotIn(custom, editor.context["form"].fields["hierarchy"].queryset)
    self.assertEqual(editor.context["time_options"]["hierarchies"][str(iso.pk)]["ranges"], ["current", "rolling"])
    invalid = self.client.post(time_url, {
      "relationship": relationship.pk, "hierarchy": iso.pk,
      "range_strategy": "year_to_date", "shift_strategy": "none",
    })
    self.assertEqual(invalid.status_code, 200)
    self.assertIn("range_strategy", invalid.context["form"].errors)
    self.assertFalse(SemanticMetricTimeContext.objects.filter(metric_reference=node).exists())
    response = self.client.post(time_url, {
      "relationship": relationship.pk, "hierarchy": hierarchy.pk,
      "range_strategy": "year_to_date", "shift_strategy": "none",
    })
    self.assertRedirects(response, detail_url)
    context = SemanticMetricTimeContext.objects.get(metric_reference=node)
    self.assertTrue(validate_time_context(context).valid)
    self.assertTrue(SemanticMetricTimeContext.objects.filter(pk=context.pk).exists())
    delete_url = reverse("semantic_hierarchy_delete", args=[hierarchy.pk])
    blocked = self.client.post(delete_url, follow=True)
    self.assertContains(blocked, "cannot be deleted while referenced")
    self.assertTrue(SemanticHierarchy.objects.filter(pk=hierarchy.pk).exists())
    self.assertTrue(SemanticMetricTimeContext.objects.filter(pk=context.pk).exists())
    relationship.components.update(target_column=publication.target_columns.get(target_column_name="Calendar Code"))
    self.assertIn("CALENDAR_DATE_KEY", {issue.code for issue in validate_time_context(context).issues})
    relationship.components.update(target_column=publication.target_columns.get(target_column_name="Date"))
    definition.active = False
    definition.save(update_fields=["active", "retired_at"])
    self.assertIn("CALENDAR_NOT_READY", {issue.code for issue in validate_time_context(context).issues})
    detail = self.client.get(detail_url)
    self.assertFalse(detail.context["validation"].valid)
    self.assertIn("TIME_CALENDAR_NOT_READY", {issue.code for issue in detail.context["validation"].issues})


  def test_calendar_hierarchy_editor_initializes_typed_paths(self):
    from metadata.models import SemanticHierarchy
    from metadata.services.calendar_contracts import validate_calendar_hierarchy

    _, publication, dimension = self._calendar_dimension()
    url = reverse("semantic_hierarchy_create", args=[dimension.pk])
    form = self.client.get(url).context["form"]
    self.assertNotIn("fiscal", dict(form.fields["calendar_kind"].choices))
    self.assertEqual(dict(form.fields["calendar_kind"].choices)[""], "Custom hierarchy")
    for kind, expected in (
      ("gregorian", ["Date", "Year Month", "Year Quarter", "Year"]),
      ("iso_week", ["Date", "ISO Year Week", "ISO Week Year"]),
    ):
      response = self.client.post(url, {"name": kind, "calendar_kind": kind})
      hierarchy = SemanticHierarchy.objects.get(dimension=dimension, name=kind)
      self.assertRedirects(response, reverse("semantic_hierarchy_detail", args=[hierarchy.pk]))
      self.assertEqual(validate_calendar_hierarchy(hierarchy), ())
      self.assertEqual([level.key_components.get().target_column.target_column_name
        for level in hierarchy.levels.all()], expected)
      self.assertEqual(self.client.get(reverse("semantic_hierarchy_add_level", args=[hierarchy.pk])).status_code, 403)
    self.client.post(url, {"name": "Fiscal", "calendar_kind": "fiscal"})
    self.assertFalse(SemanticHierarchy.objects.filter(dimension=dimension, name="Fiscal").exists())

  def test_calendar_hierarchy_initialization_rolls_back_if_period_missing(self):
    from metadata.models import SemanticHierarchy

    _, publication, dimension = self._calendar_dimension()
    publication.target_columns.filter(target_column_name="Year Month").update(active=False)
    response = self.client.post(reverse("semantic_hierarchy_create", args=[dimension.pk]),
      {"name": "Gregorian", "calendar_kind": "gregorian"})
    self.assertEqual(response.status_code, 200)
    self.assertContains(response, "Publish exactly one unchanged Month period key")
    self.assertFalse(SemanticHierarchy.objects.filter(dimension=dimension, name="Gregorian").exists())


  def test_calendar_hierarchy_uses_lineage_not_serving_field_name(self):
    from metadata.models import SemanticHierarchy
    from metadata.services.calendar_contracts import validate_calendar_hierarchy

    _, publication, dimension = self._calendar_dimension()
    publication.target_columns.filter(target_column_name="Year Month").update(target_column_name="Accounting Month")
    self.client.post(reverse("semantic_hierarchy_create", args=[dimension.pk]),
      {"name": "Gregorian", "calendar_kind": "gregorian"})
    hierarchy = SemanticHierarchy.objects.get(dimension=dimension, name="Gregorian")
    self.assertEqual(validate_calendar_hierarchy(hierarchy), ())
    self.assertEqual(hierarchy.levels.get(calendar_period="month").key_components.get().target_column.target_column_name,
      "Accounting Month")

  def test_calendar_hierarchy_presentation_edit_and_delete_preserve_calendar(self):
    from django.core.exceptions import ValidationError
    from metadata.models import SemanticHierarchy
    from metadata.services.calendar_contracts import validate_calendar_hierarchy
    from metadata.services.semantic_hierarchies import (
      set_hierarchy_level_keys, reorder_hierarchy_levels, remove_hierarchy_level,
    )
    definition, publication, dimension = self._calendar_dimension()
    self.client.post(reverse("semantic_hierarchy_create", args=[dimension.pk]),
      {"name": "Gregorian", "calendar_kind": "gregorian"})
    hierarchy = SemanticHierarchy.objects.get(dimension=dimension, name="Gregorian")
    month = hierarchy.levels.get(calendar_period="month")
    month_key = month.logical_key
    detail = reverse("semantic_hierarchy_detail", args=[hierarchy.pk])
    edit = reverse("semantic_hierarchy_edit_level", args=[hierarchy.pk, month.pk])
    page = self.client.get(edit)
    self.assertNotIn("key_columns", page.context["form"].fields)
    self.assertEqual(page.context["protected_level_keys"], ["Year Month"])
    self.assertContains(page, 'aria-label="Protected level key fields"')
    page = self.client.get(detail)
    self.assertFalse(page.context["show_add_level"])
    self.assertFalse(page.context["show_reorder"])
    self.assertFalse(page.context["show_remove_level"])
    self.assertNotContains(page, "Add Level")
    self.assertRedirects(self.client.post(edit, {"name": "Calendar Month",
      "label_column": publication.target_columns.get(target_column_name="Month Name").pk}), detail)
    month.refresh_from_db()
    self.assertEqual(month.logical_key, month_key)
    self.assertEqual(month.name, "Calendar Month")
    self.assertEqual(month.label_column.target_column_name, "Month Name")
    self.assertEqual(month.key_components.get().target_column.target_column_name, "Year Month")
    self.assertEqual(validate_calendar_hierarchy(hierarchy), ())
    with self.assertRaises(ValidationError):
      set_hierarchy_level_keys(month, column_ids=[publication.target_columns.get(target_column_name="Year").pk])
    with self.assertRaises(ValidationError):
      reorder_hierarchy_levels(hierarchy, level_ids=list(reversed(list(hierarchy.levels.values_list("pk", flat=True)))))
    with self.assertRaises(ValidationError):
      remove_hierarchy_level(month)
    self.assertRedirects(self.client.post(reverse("semantic_hierarchy_delete", args=[hierarchy.pk])),
      reverse("semantic_dimension_detail", args=[dimension.pk]))
    self.assertFalse(SemanticHierarchy.objects.filter(pk=hierarchy.pk).exists())
    self.assertTrue(CalendarDefinition.objects.filter(pk=definition.pk).exists())
    self.assertTrue(TargetDataset.objects.filter(pk=publication.pk).exists())
    self.assertTrue(type(dimension).objects.filter(pk=dimension.pk).exists())

  def test_ordered_rollup_protects_last_valid_calendar_path(self):
    from django.core.exceptions import ValidationError
    from metadata.models import (
      SemanticHierarchy, SemanticModel, SemanticRelationship,
      SemanticRelationshipComponent, SemanticMetric,
    )
    from metadata.services.semantic_hierarchies import (
      delete_hierarchy, hierarchy_required_by_ordered_rollup,
    )
    from metadata.services.semantic_metrics import (
      set_metric_rollup, derive_base_metric_additivity,
    )

    _, publication, dimension = self._calendar_dimension()
    for kind in ("gregorian", "iso_week"):
      self.client.post(reverse("semantic_hierarchy_create", args=[dimension.pk]),
        {"name": kind, "calendar_kind": kind})
    gregorian = SemanticHierarchy.objects.get(dimension=dimension, calendar_kind="gregorian")
    iso = SemanticHierarchy.objects.get(dimension=dimension, calendar_kind="iso_week")
    fact = TargetDataset.objects.create(target_schema=self.serving, target_dataset_name="Balances")
    date = TargetColumn.objects.create(target_dataset=fact, target_column_name="Date", datatype="DATE", ordinal_position=1)
    amount = TargetColumn.objects.create(target_dataset=fact, target_column_name="Balance", datatype="INTEGER", ordinal_position=2)
    model = SemanticModel.objects.create(name="Balances", fact_dataset=fact)
    role = SemanticRelationship.objects.create(semantic_model=model, dimension=dimension, role="Balance Date", cardinality="n_to_1")
    SemanticRelationshipComponent.objects.create(relationship=role, source_column=date,
      target_column=publication.target_columns.get(target_column_name="Date"))
    metric = SemanticMetric.objects.create(semantic_model=model, name="Balance", metric_type="base",
      source_column=amount, base_aggregation="sum")
    self.assertEqual(derive_base_metric_additivity(metric), "additive")
    add_url = reverse("semantic_metric_rollup", args=[model.pk, metric.pk])
    detail_url = reverse("semantic_metric_detail", args=[model.pk, metric.pk])
    page = self.client.get(add_url)
    self.assertIn("last_available", page.context["aggregation_options"][str(role.pk)])
    self.assertContains(page, "Base Aggregation:")
    self.assertRedirects(self.client.post(add_url, {"relationship": role.pk,
      "strategy": "last_available"}), detail_url)
    page = self.client.get(detail_url)
    self.assertContains(page, '<button type="button" class="btn btn-sm btn-outline-primary" disabled>Add Override</button>', html=True)
    self.assertContains(page, "All Relationship Roles already have an aggregation override.")
    override = metric.rollup_behaviors.get()
    edit_url = reverse("semantic_metric_rollup_edit", args=[model.pk, metric.pk, override.pk])
    remove_url = reverse("semantic_metric_rollup_remove", args=[model.pk, metric.pk, override.pk])
    page = self.client.get(edit_url)
    self.assertTrue(page.context["form"].fields["relationship"].disabled)
    self.assertEqual(page.context["form"].initial["strategy"], "last_available")
    self.assertFalse(self.client.get(add_url).context["form"].fields["relationship"].queryset.exists())
    duplicate = self.client.post(add_url, {"relationship": role.pk, "strategy": "average"})
    self.assertEqual(duplicate.status_code, 200)
    self.assertEqual(metric.rollup_behaviors.get().strategy, "last_available")
    self.assertRedirects(self.client.post(edit_url, {"strategy": "first_available"}), detail_url)
    self.assertEqual(metric.rollup_behaviors.get().pk, override.pk)
    self.assertEqual(metric.rollup_behaviors.get().strategy, "first_available")
    self.assertContains(self.client.get(detail_url), "Override the Base Aggregation for individual analysis axes")
    self.assertEqual(self.client.get(remove_url).status_code, 405)
    self.assertRedirects(self.client.post(remove_url), detail_url)
    self.assertFalse(metric.rollup_behaviors.exists())
    self.assertEqual(derive_base_metric_additivity(metric), "additive")
    self.assertContains(self.client.get(detail_url), add_url)
    self.assertNotContains(self.client.get(detail_url), "All Relationship Roles already have an aggregation override.")
    for strategy in ("first_available", "last_available"):
      set_metric_rollup(metric=metric, relationship=role, strategy=strategy)
      self.assertEqual(derive_base_metric_additivity(metric), "semi_additive")
    self.assertFalse(hierarchy_required_by_ordered_rollup(iso))
    delete_hierarchy(iso)
    self.assertTrue(hierarchy_required_by_ordered_rollup(gregorian))
    response = self.client.get(reverse("semantic_hierarchy_detail", args=[gregorian.pk]))
    self.assertTrue(response.context["required_by_ordered_rollup"])
    with self.assertRaisesMessage(ValidationError, "last valid Calendar hierarchy"):
      delete_hierarchy(gregorian)
    set_metric_rollup(metric=metric, relationship=role, strategy="average")
    self.assertEqual(derive_base_metric_additivity(metric), "non_additive")
    self.assertFalse(hierarchy_required_by_ordered_rollup(gregorian))
    delete_hierarchy(gregorian)
    with self.assertRaisesMessage(ValidationError, "valid typed Calendar hierarchy"):
      set_metric_rollup(metric=metric, relationship=role, strategy="first_available")
    self.assertEqual(metric.rollup_behaviors.get().strategy, "average")
    set_metric_rollup(metric=metric, relationship=role, strategy="default")
    self.assertFalse(metric.rollup_behaviors.exists())
    self.assertEqual(derive_base_metric_additivity(metric), "additive")
