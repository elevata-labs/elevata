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

from contextlib import contextmanager
from dataclasses import dataclass
from time import perf_counter
from uuid import uuid4
import logging

logger = logging.getLogger(__name__)

from django.core.exceptions import ValidationError
from metadata.services.merge_validation import iter_merge_validation_checks, validate_merge_data


@dataclass(frozen=True)
class AtomicMergePlan:
  """Rendered upsert plan, bound to a dialect and one source snapshot."""

  dialect_name: str
  target_sql: str
  snapshot_sql: str
  setup_sql: tuple[str, ...]
  merge_sql: str
  cleanup_sql: str
  match_keys: tuple[str, ...]
  immutable_columns: tuple[str, ...]
  alternate_identity_keys: tuple[tuple[str, ...], ...]
  delete_missing: bool = False
  protected_flags: tuple[str, ...] = ()
  snapshot_guard_column: str | None = None
  design_sql: str = ""
  validate_identity_consistency: bool = True


def build_atomic_merge_plan(
  *, dialect, target_sql: str, source_select_sql: str,
  columns: tuple[str, ...], match_keys: tuple[str, ...],
  immutable_columns: tuple[str, ...],
  alternate_identity_keys: tuple[tuple[str, ...], ...] = (),
  delete_missing: bool = False,
  source_complete: bool = False,
  protected_flags: tuple[str, ...] | None = None,
  snapshot_guard_column: str | None = None,
  design_source_select_sql: str | None = None,
  validate_identity_consistency: bool = True,
) -> AtomicMergePlan:
  """Build a full-scope upsert plan without touching the database.

  The caller supplies the canonical projection and rendered target identifier.
  The snapshot is populated by name, using physical target types before any
  key comparison. Deletion requires an explicit completeness and member
  protection contract from the metadata caller. An empty flags tuple asserts
  that no member protection is necessary; None means protection is unknown.
  """
  if not columns or len(set(columns)) != len(columns) or any(not c for c in columns):
    raise ValueError("Atomic merge requires distinct, non-empty output columns.")
  if not match_keys or len(set(match_keys)) != len(match_keys):
    raise ValueError("Atomic merge requires distinct, non-empty match keys.")
  if not set(match_keys).issubset(immutable_columns):
    raise ValueError("Match keys must be immutable columns.")
  if not set(immutable_columns).issubset(columns) or len(set(immutable_columns)) != len(immutable_columns):
    raise ValueError("Immutable columns must be distinct output columns.")
  for keys in alternate_identity_keys:
    if not keys or len(set(keys)) != len(keys) or not set(keys).issubset(immutable_columns):
      raise ValueError("Alternate identity keys must be distinct immutable columns.")
  if delete_missing:
    if source_complete is not True:
      raise ValueError("Delete detection requires a complete authoritative source projection.")
    if protected_flags is None:
      raise ValueError("Delete detection requires an explicit system-member protection contract.")
    if len(set(protected_flags)) != len(protected_flags) or not set(protected_flags).issubset(columns):
      raise ValueError("Protected member flags must be distinct projected columns.")
  if snapshot_guard_column is not None:
    if (not delete_missing or not snapshot_guard_column or
        snapshot_guard_column.casefold() in {c.casefold() for c in columns}):
      raise ValueError("Invalid merge snapshot default-member guard contract.")
  source_select_sql = source_select_sql.strip().rstrip(";").rstrip()
  if not target_sql.strip() or not source_select_sql:
    raise ValueError("Atomic merge requires target and source SQL.")
  snapshot, setup, cleanup = dialect.render_atomic_merge_snapshot(
    target_sql=target_sql, snapshot_name="elevata_merge_" + uuid4().hex,
    source_select_sql=source_select_sql, columns=columns,
    **({"snapshot_guard_column": snapshot_guard_column} if snapshot_guard_column else {}),
  )
  q = dialect.render_identifier
  projected = ", ".join(q(c) for c in columns)
  render = dialect.render_full_source_merge if delete_missing else dialect.render_merge_statement
  def render_dml(source):
    return render(
      target_fqn=target_sql, source_select_sql=source,
      key_columns=list(match_keys),
      update_columns=[c for c in columns if c not in immutable_columns],
      insert_columns=list(columns),
      **({"protected_flags": protected_flags} if delete_missing else {}),
    )
  merge = render_dml(f"SELECT {projected} FROM {snapshot}")
  # The design view deliberately omits the snapshot-only guard field.
  design_source = source_select_sql
  if design_source_select_sql is not None:
    design_source = design_source_select_sql.strip().rstrip(";").rstrip()
  elif snapshot_guard_column:
    alias = q("merge_source")
    design_source = (f"SELECT {', '.join(f'{alias}.{q(c)}' for c in columns)} "
                     f"FROM (\n{source_select_sql}\n) AS {alias}")
  design_sql = render_dml(design_source)
  return AtomicMergePlan(
    dialect_name=dialect.DIALECT_NAME, target_sql=target_sql,
    snapshot_sql=snapshot, setup_sql=setup, merge_sql=merge,
    cleanup_sql=cleanup, match_keys=match_keys,
    immutable_columns=immutable_columns, alternate_identity_keys=alternate_identity_keys,
    delete_missing=delete_missing, protected_flags=tuple(protected_flags or ()) if delete_missing else (),
    snapshot_guard_column=snapshot_guard_column, design_sql=design_sql,
    validate_identity_consistency=validate_identity_consistency,
  )


def render_atomic_merge_preview(*, dialect, plan: AtomicMergePlan) -> str:
  """Describe the real operation; non-scripted previews are not executable scripts."""
  if dialect.DIALECT_NAME != plan.dialect_name:
    raise ValueError("Merge preview requires a matching dialect.")
  if plan.dialect_name == "bigquery":
    return build_atomic_merge_script(dialect=dialect, plan=plan)
  sections = ["-- Runtime-managed execution; abort on any validation failure."]
  if plan.dialect_name in ("databricks", "snowflake"):
    sections.append("-- Native atomic target DML; validation and DML do not share a transaction.")
  else:
    sections.append("-- Snapshot, validation and target DML execute in one runtime-managed transaction.")
  sections.append("-- Source Snapshot\n" + "\n\n".join(plan.setup_sql))
  checks = iter_merge_validation_checks(
    dialect=dialect, source_sql=plan.snapshot_sql, target_sql=plan.target_sql,
    match_keys=plan.match_keys, immutable_columns=plan.immutable_columns,
    alternate_identity_keys=plan.alternate_identity_keys, target_scope="full",
    validate_identity_consistency=plan.validate_identity_consistency,
  )
  if not plan.validate_identity_consistency:
    sections.append("-- Cross-load identity consistency is assumed by the identity contract; not validated.")
  sections.append("-- Identity Validation (each check must return zero)\n" +
    "\n\n".join(f"-- {message}\n{sql}" for sql, message in checks))
  if plan.delete_missing:
    sections.append("-- Delete Safety Validation (each check must return zero)\n" +
      "\n\n".join(f"-- {message}\n{sql}" for sql, message in _delete_source_checks(dialect, plan)))
  sections.append("-- Merge Execution\n" + plan.merge_sql)
  return "\n\n".join(sections)


def build_atomic_merge_script(*, dialect, plan: AtomicMergePlan) -> str:
  """Render the same server-side script for preview and execution."""
  if dialect.DIALECT_NAME != plan.dialect_name:
    raise ValueError("Merge script requires a matching dialect.")
  checks = tuple(iter_merge_validation_checks(
    dialect=dialect, source_sql=plan.snapshot_sql, target_sql=plan.target_sql,
    match_keys=plan.match_keys, immutable_columns=plan.immutable_columns,
    alternate_identity_keys=plan.alternate_identity_keys, target_scope="full",
    validate_identity_consistency=plan.validate_identity_consistency,
  ))
  if plan.delete_missing:
    checks += tuple(_delete_source_checks(dialect, plan))
  script = dialect.render_atomic_merge_script(
    setup_sql=plan.setup_sql, validation_checks=checks,
    merge_sql=plan.merge_sql, cleanup_sql=plan.cleanup_sql,
  )
  if not plan.validate_identity_consistency:
    return "-- Cross-load identity consistency is assumed by the identity contract; not validated.\n" + script
  return script


def _empty_source_check(dialect, plan):
  return (dialect.render_merge_empty_source_violation(source_sql=plan.snapshot_sql),
          "Delete detection refused an empty source snapshot.")


def _delete_source_checks(dialect, plan):
  yield _empty_source_check(dialect, plan)
  if plan.snapshot_guard_column:
    yield (
      dialect.render_merge_default_status_violation(
        source_sql=plan.snapshot_sql, guard_column=plan.snapshot_guard_column,
      ),
      "Delete detection refused a source snapshot with only default members.",
    )
  if plan.protected_flags:
    yield (
      dialect.render_merge_no_ordinary_source_violation(
        source_sql=plan.snapshot_sql, protected_flags=plan.protected_flags,
      ),
      "Delete detection refused a source snapshot without ordinary members.",
    )


def _validate_delete_source(dialect, plan, scalar, measure):
  if plan.delete_missing:
    for sql, message in _delete_source_checks(dialect, plan):
      with measure("Delete safety check: " + message):
        if scalar(sql) != 0:
          raise ValidationError(message)


@dataclass(frozen=True)
class MergeTiming:
  phase: str
  elapsed_ms: float
  succeeded: bool


@contextmanager
def _measure(timings, phase):
  started = perf_counter()
  succeeded = False
  try:
    yield
    succeeded = True
  finally:
    if timings is not None:
      timings.append(MergeTiming(phase, (perf_counter() - started) * 1000, succeeded))


def execute_atomic_merge(*, dialect, engine, plan: AtomicMergePlan, timings=None) -> int | None:
  """Execute the merge and optionally collect wall-clock phase timings."""
  with _measure(timings, "Atomic merge total (including session and transaction overhead)"):
    return _execute_atomic_merge(dialect=dialect, engine=engine, plan=plan, timings=timings)


def _execute_atomic_merge(*, dialect, engine, plan: AtomicMergePlan, timings) -> int | None:
  """Execute a prepared upsert using the engine's supported safety strategy.

  Transactional engines roll back setup, validation and DML together. Native
  engines use a stable snapshot and a single atomic target DML statement.
  """
  def measure(phase):
    return _measure(timings, phase)

  if (dialect.DIALECT_NAME != plan.dialect_name or
      getattr(engine, "dialect_name", None) != plan.dialect_name):
    raise NotImplementedError("Merge requires a matching dialect and execution engine.")
  if getattr(engine, "supports_scripted_merge", False) is True:
    script = build_atomic_merge_script(dialect=dialect, plan=plan)
    with measure("Server-side merge script (all phases)"):
      engine.execute(script)
    # Script result rows do not represent the number of merged rows.
    return None
  if getattr(engine, "supports_native_merge", False) is True:
    return execute_native_merge(dialect=dialect, engine=engine, plan=plan, timings=timings)
  if getattr(engine, "supports_atomic_merge", False) is not True:
    raise NotImplementedError("Atomic merge requires a matching supported dialect and execution engine.")

  with engine.atomic_merge_transaction(target_sql=plan.target_sql) as cursor:
    for index, sql in enumerate(plan.setup_sql):
      with measure(f"Source snapshot / target coordination (statement {index + 1})"):
        cursor.execute(sql)
        # Consume a lock probe result before executing the next statement.
        if getattr(cursor, "description", None) is not None:
          cursor.fetchall()

    def scalar(sql):
      cursor.execute(sql)
      row = cursor.fetchone()
      return row[0] if row is not None else None

    validate_merge_data(
      dialect=dialect, execute_scalar=scalar,
      source_sql=plan.snapshot_sql, target_sql=plan.target_sql,
      match_keys=plan.match_keys, immutable_columns=plan.immutable_columns,
      alternate_identity_keys=plan.alternate_identity_keys, target_scope="full",
      validate_identity_consistency=plan.validate_identity_consistency,
      measure=measure,
    )
    _validate_delete_source(dialect, plan, scalar, measure)
    with measure("Merge execution"):
      cursor.execute(plan.merge_sql)
      # Some dialects render multiple DML statements; their last rowcount is
      # not necessarily the total. Report no count rather than a partial total.
      rowcount = engine.atomic_merge_rowcount(cursor)
    with measure("Snapshot cleanup"):
      cursor.execute(plan.cleanup_sql)
    return rowcount


def execute_native_merge(*, dialect, engine, plan: AtomicMergePlan, timings=None) -> int | None:
  """Validate a stable snapshot, then execute one native atomic DML statement.

  Unlike the transaction path, validation and DML do not share a database
  transaction. Coordination is limited to cooperating writers. Cleanup after
  a successful DML must not report that the committed merge rolled back.
  """
  def measure(phase):
    return _measure(timings, phase)

  with engine.native_merge_session(target_sql=plan.target_sql) as cursor:
    created = False
    try:
      for index, sql in enumerate(plan.setup_sql):
        with measure(f"Source snapshot (statement {index + 1})"):
          cursor.execute(sql)
          if index == 0:
            created = True
      def scalar(sql):
        cursor.execute(sql)
        row = cursor.fetchone()
        return row[0] if row is not None else None
      validate_merge_data(
        dialect=dialect, execute_scalar=scalar,
        source_sql=plan.snapshot_sql, target_sql=plan.target_sql,
        match_keys=plan.match_keys, immutable_columns=plan.immutable_columns,
        alternate_identity_keys=plan.alternate_identity_keys, target_scope="full",
        validate_identity_consistency=plan.validate_identity_consistency,
        measure=measure,
      )
      _validate_delete_source(dialect, plan, scalar, measure)
      with measure("Merge execution"):
        cursor.execute(plan.merge_sql)
      return None
    finally:
      if created:
        try:
          with measure("Snapshot cleanup"):
            cursor.execute(plan.cleanup_sql)
        except Exception:
          logger.warning("Could not remove merge snapshot %s", plan.snapshot_sql, exc_info=True)
