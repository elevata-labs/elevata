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

from __future__ import annotations

from django.core.exceptions import ValidationError

from metadata.rendering.builder import build_logical_select_for_target, _get_plan_output_column_names
from metadata.rendering.renderer import render_sql
from metadata.services.atomic_merge import build_atomic_merge_plan
from metadata.services.bizcore_merge_contract import resolve_bizcore_merge_contract
from metadata.services.bizcore_delete_contract import resolve_bizcore_delete_contract


def is_bizcore_delete_context(dataset):
  """Whether a saved dataset can author the optional delete contract."""
  return bool(getattr(getattr(dataset, "target_schema", None), "short_name", None) == "bizcore"
    and dataset.can_author_merge_delete_policy)


def resolve_bizcore_load_contract(dataset):
  """Resolve the full-source contract before any physical target changes."""
  if (dataset.target_schema.short_name != "bizcore" or not dataset.active or
      dataset.is_system_managed or dataset.effective_materialization_type != "table" or
      dataset.incremental_strategy != "merge" or dataset.incremental_source_id is not None):
    raise ValidationError("Bizcore merge requires an active user-modeled table without an incremental source.")
  logical = build_logical_select_for_target(dataset)
  identity = resolve_bizcore_merge_contract(dataset, plan=logical)
  delete = resolve_bizcore_delete_contract(dataset, plan=logical) if dataset.handle_deletes else None
  return logical, identity, delete


def prepare_bizcore_merge(dataset, dialect):
  """Return source SQL and its atomic execution plan for runtime and preview."""
  logical, identity, delete = resolve_bizcore_load_contract(dataset)
  columns = tuple(c.target_column_name for c in dialect.get_effective_target_columns(dataset))
  output = _get_plan_output_column_names(logical)
  if len(output) != len(columns) or set(output) != set(columns):
    raise ValidationError("Bizcore merge projection does not match the active physical target columns.")
  # Snapshot population is positional on some dialects. The snapshot and
  # INSERT lists are explicitly named, so use the canonical projection order.
  columns = tuple(output)
  source_sql = render_sql(delete.source_plan if delete else logical, dialect)
  alternate = (identity.identity_business_keys,) if (identity.identity_business_keys and
    identity.identity_business_keys != identity.match_keys) else ()
  plan = build_atomic_merge_plan(
    dialect=dialect,
    target_sql=dialect.render_table_identifier(dataset.target_schema.schema_name, dataset.target_dataset_name),
    source_select_sql=source_sql, columns=columns, match_keys=identity.match_keys,
    immutable_columns=identity.immutable_columns, alternate_identity_keys=alternate,
    validate_identity_consistency=not identity.adopted_equivalent_identity,
    delete_missing=delete is not None,
    source_complete=delete.source_complete if delete else False,
    protected_flags=delete.protected_flags if delete else None,
    snapshot_guard_column=delete.snapshot_guard_column if delete else None,
    design_source_select_sql=render_sql(logical, dialect) if delete else None,
  )
  return source_sql, plan
