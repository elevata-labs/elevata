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

from metadata.models import (
  QueryNode, QueryWindowNode, QueryWindowColumn,
  TargetColumn, TargetDataset, TargetSchema,
)


@pytest.mark.django_db
def test_window_output_rename_keeps_targetcolumn_bk_and_identity():
  schema = TargetSchema.objects.get(short_name="bizcore")
  dataset = TargetDataset.objects.create(
    target_schema=schema, target_dataset_name="bc_window_rename_role",
  )
  node = QueryNode.objects.create(target_dataset=dataset, node_type="window")
  window = QueryWindowNode.objects.create(node=node, input_node=node)
  output = QueryWindowColumn.objects.create(
    window_node=window, output_name="row_number", function="ROW_NUMBER",
    ordinal_position=1,
  )
  column = TargetColumn.objects.create(
    target_dataset=dataset, target_column_name="row_number",
    lineage_origin="query_derived", system_role="business_key",
    is_system_managed=False, datatype="INTEGER", ordinal_position=1,
  )
  output.output_name = "row_no"
  output.save(update_fields=["output_name"])
  column.refresh_from_db()
  assert column.target_column_name == "row_no"
  assert column.system_role == "business_key"
  assert "row_number" in column.former_names
  assert TargetColumn.objects.filter(target_dataset=dataset).count() == 1


@pytest.mark.django_db
def test_window_output_rename_does_not_overwrite_existing_column():
  schema = TargetSchema.objects.get(short_name="bizcore")
  dataset = TargetDataset.objects.create(
    target_schema=schema, target_dataset_name="bc_window_rename_collision",
  )
  node = QueryNode.objects.create(target_dataset=dataset, node_type="window")
  window = QueryWindowNode.objects.create(node=node, input_node=node)
  output = QueryWindowColumn.objects.create(
    window_node=window, output_name="row_number", function="ROW_NUMBER",
    ordinal_position=1,
  )
  previous = TargetColumn.objects.create(
    target_dataset=dataset, target_column_name="row_number",
    lineage_origin="query_derived", system_role="business_key",
    is_system_managed=False, datatype="INTEGER", ordinal_position=1,
  )
  existing = TargetColumn.objects.create(
    target_dataset=dataset, target_column_name="row_no",
    lineage_origin="query_derived", datatype="INTEGER", ordinal_position=2,
  )
  output.output_name = "row_no"
  output.save(update_fields=["output_name"])
  previous.refresh_from_db()
  existing.refresh_from_db()
  assert previous.target_column_name == "row_number"
  assert existing.target_column_name == "row_no"
