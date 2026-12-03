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

from django.db import migrations


def verify_calendar_ownership(apps, schema_editor):
  """Refuse to discard a stored association that disagrees with existing lineage."""
  Dimension = apps.get_model('metadata', 'SemanticDimension')
  Calendar = apps.get_model('metadata', 'CalendarDefinition')
  DatasetInput = apps.get_model('metadata', 'TargetDatasetInput')
  alias = schema_editor.connection.alias
  calendars = dict(Calendar.objects.using(alias).exclude(
    generated_dataset_id__isnull=True,
  ).values_list('generated_dataset_id', 'pk'))
  for dimension_id, dataset_id, calendar_id, layer in Dimension.objects.using(alias).exclude(
      calendar_definition_id__isnull=True,
    ).values_list('pk', 'source_dataset_id', 'calendar_definition_id', 'source_dataset__target_schema__short_name').iterator():
    upstream_ids = DatasetInput.objects.using(alias).filter(
      target_dataset_id=dataset_id,
    ).values_list('upstream_target_dataset_id', flat=True)
    owners = {calendars[upstream_id] for upstream_id in upstream_ids if upstream_id in calendars}
    if layer != "serving" or owners != {calendar_id}:
      raise RuntimeError(
        f'Semantic Dimension {dimension_id} has a Calendar association that does not '
        'match a unique existing Calendar source. Review its lineage before migration.'
      )


class Migration(migrations.Migration):
  dependencies = [('metadata', '0018_business_semantics')]

  operations = [
    # Reversing the schema change restores a nullable field, not the historical
    # selection. A backup is required to restore the previous metadata exactly.
    migrations.RunPython(verify_calendar_ownership, migrations.RunPython.noop),
    migrations.RemoveField(model_name='semanticdimension', name='calendar_definition'),
  ]
