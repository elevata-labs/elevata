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
    column = TargetColumn.objects.create(target_dataset=unrelated, target_column_name="Date", datatype="DATE", ordinal_position=1)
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
    from metadata.services.semantic_time import validate_time_context, set_metric_time_context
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
    derived = SemanticMetric.objects.create(semantic_model=model, name="Amount YTD", metric_type="derived")
    node = SemanticMetricExpressionNode.objects.create(metric=derived, node_type="metric_reference", referenced_metric=base)
    form = MetricTimeForm(node=node)
    self.assertEqual(list(form.fields["relationship"].queryset), [relationship])
    self.assertEqual(list(form.fields["hierarchy"].queryset), [hierarchy])
    context = set_metric_time_context(metric_reference=node, relationship=relationship,
      hierarchy=hierarchy, range_strategy="year_to_date")
    self.assertTrue(validate_time_context(context).valid)
    self.assertTrue(SemanticMetricTimeContext.objects.filter(pk=context.pk).exists())
    relationship.components.update(target_column=publication.target_columns.get(target_column_name="Calendar Code"))
    self.assertIn("CALENDAR_DATE_KEY", {issue.code for issue in validate_time_context(context).issues})
    relationship.components.update(target_column=publication.target_columns.get(target_column_name="Date"))
    definition.active = False
    definition.save(update_fields=["active", "retired_at"])
    self.assertIn("CALENDAR_NOT_READY", {issue.code for issue in validate_time_context(context).issues})
