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

import pytest

from generic import GenericCRUDView
from metadata.forms import TargetColumnForm
from metadata.models import TargetColumn, TargetDataset, TargetSchema


@pytest.mark.django_db
def test_upstream_column_choices_exclude_inactive_columns_in_all_form_paths():
  schema = TargetSchema.objects.get(short_name="bizcore")
  source = TargetDataset.objects.create(
    target_schema=schema, target_dataset_name="bc_upstream_source_test",
  )
  target = TargetDataset.objects.create(
    target_schema=schema, target_dataset_name="bc_upstream_target_test",
  )
  target.upstream_datasets.add(source)

  active_col = TargetColumn.objects.create(
    target_dataset=source, target_column_name="active_field",
    ordinal_position=1, datatype="STRING", active=True,
  )
  inactive_col = TargetColumn.objects.create(
    target_dataset=source, target_column_name="retired_field",
    ordinal_position=2, datatype="STRING", active=False,
  )
  unrelated = TargetDataset.objects.create(
    target_schema=schema, target_dataset_name="bc_other_source_test",
  )
  TargetColumn.objects.create(
    target_dataset=unrelated, target_column_name="other_field",
    ordinal_position=1, datatype="STRING", active=True,
  )

  instance = TargetColumn(target_dataset=target)
  form = TargetColumnForm(instance=instance)
  assert list(form.fields["upstream_columns"].queryset.values_list("pk", flat=True)) == [active_col.pk]

  # Generic CRUD enhancement must not widen the form's choices again.
  view = GenericCRUDView()
  view.model = TargetColumn
  enhanced = view.enhance_domain_fields(form)
  assert list(enhanced.fields["upstream_columns"].queryset.values_list("pk", flat=True)) == [active_col.pk]
  assert inactive_col.pk not in enhanced.fields["upstream_columns"].queryset.values_list("pk", flat=True)
