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

from metadata.architecture.physical_state import (
  PhysicalArchitectureDiscoveryError, verify_external_raw_landing, _desired_physical_type,
)
from metadata.materialization.plan import MaterializationPlan, MaterializationStep
from metadata.materialization.applier import apply_materialization_plan


def _is_lossless_widening(before, after):
  """Only capacity increases in the same logical type, with unchanged nullability."""
  if before.unknown_contract_fields or after.unknown_contract_fields:
    return False
  if not before.active or not after.active or before.nullable != after.nullable:
    return False
  if before.datatype != after.datatype:
    return False
  if before.datatype == "STRING":
    a, b = before.max_length, after.max_length
    return a is not None and b is not None and 0 < a < b
  if before.datatype == "DECIMAL":
    p, s = before.decimal_precision, before.decimal_scale
    q, t = after.decimal_precision, after.decimal_scale
    return (None not in (p, s, q, t) and 0 <= s <= p and 0 <= t <= q
            and t >= s and q - t >= p - s and (p, s) != (q, t))
  return False


def evolve_external_raw_landing(*, target_dataset, dialect, engine, dataset_key,
                                recorded_state, current_state, migration_plan,
                                no_type_changes=False, fail_on_type_drift=False):
  """Apply only planned in-place, non-destructive landing schema evolution.

  A recorded contract is the authority for the old shape. Catalog evidence
  must match either that shape or the desired shape for each planned change;
  all other active fields must already match. This also supports a retry after
  partially committed DDL. Never use a full-refresh or table-copy fallback.
  External writers must be quiesced by the operator during schema evolution.
  """
  before = recorded_state.datasets_by_key.get(dataset_key) if recorded_state else None
  after = current_state.datasets_by_key.get(dataset_key) if current_state else None
  if before is None or after is None or migration_plan is None:
    return False
  if before.dataset_fingerprint_payload() != after.dataset_fingerprint_payload():
    return False
  actions = [a for a in migration_plan.actions
             if a.dataset_key == dataset_key or a.previous_dataset_key == dataset_key]
  if any(a.action_type not in {"ADD_COLUMN", "ALTER_COLUMN", "UPDATE_COLUMN_CONTRACT"}
         for a in actions):
    return False
  candidates = {}
  for action in actions:
    name = action.column_name
    old = before.columns_by_name.get(name)
    new = after.columns_by_name.get(name)
    if new is None or not new.active or new.unknown_contract_fields:
      continue
    if action.action_type == "ADD_COLUMN" and old is None and new.nullable:
      candidates[name] = None
    elif (action.action_type == "ALTER_COLUMN" and old is not None
          and not no_type_changes and not fail_on_type_drift
          and _is_lossless_widening(old, new)):
      candidates[name] = old
  if not candidates:
    return False

  # Verify the entire declared landing before generating or applying any DDL.
  pending = verify_external_raw_landing(
    target_dataset=target_dataset, dialect=dialect, exec_engine=engine,
    pending_columns=candidates,
  )
  if not pending:
    return False
  schema = target_dataset.target_schema.schema_name
  table = target_dataset.target_dataset_name
  plan = MaterializationPlan(dataset_key=dataset_key, steps=[], warnings=[], blocking_errors=[])
  for name in sorted(pending):
    old = candidates[name]
    new = after.columns_by_name[name]
    new_type = _desired_physical_type(target_column=new, dialect=dialect)
    if not new_type:
      raise PhysicalArchitectureDiscoveryError(f"{dataset_key}.{name}: desired physical type unavailable.")
    if old is None:
      sql = dialect.render_landing_nullable_column(
        schema=schema, table=table, column=name, physical_type=new_type,
      )
      op = "ADD_COLUMN"
    else:
      old_type = _desired_physical_type(target_column=old, dialect=dialect)
      if not old_type:
        raise PhysicalArchitectureDiscoveryError(f"{dataset_key}.{name}: previous physical type unavailable.")
      sql = dialect.render_landing_column_widening(
        schema=schema, table=table, column=name, new_type=new_type,
        old_type=old_type, nullable=new.nullable,
      )
      op = "ALTER_COLUMN_TYPE"
    if not sql or not str(sql).strip():
      raise PhysicalArchitectureDiscoveryError(
        f"{dataset_key}.{name}: dialect cannot apply the planned change in place. "
        "Reconcile the landing structure before applying its contract."
      )
    plan.steps.append(MaterializationStep(op=op, sql=sql, safe=True,
                                         reason=f"Planned external RAW schema evolution: {name}"))
  apply_materialization_plan(plan=plan, exec_engine=engine)
  return True
