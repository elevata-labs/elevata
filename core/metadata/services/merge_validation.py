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

from collections.abc import Iterator
from contextlib import nullcontext

from django.core.exceptions import ValidationError


def iter_merge_validation_checks(
  *, dialect, source_sql: str, target_sql: str,
  match_keys: tuple[str, ...], immutable_columns: tuple[str, ...],
  alternate_identity_keys: tuple[tuple[str, ...], ...] = (),
  target_scope: str = "full",
  validate_identity_consistency: bool = True,
) -> Iterator[tuple[str, str]]:
  """Render ordered SQL checks and diagnostics for merge identity validation.

  The caller owns source snapshot stability and target write isolation until
  merge completion. Relations must be dialect-rendered SQL identifiers.
  Full scope checks all target keys. Matched scope checks target uniqueness
  only for identities present in the source, including alternate identities;
  it does not establish global target integrity or detect unmatched NULL keys.
  The caller must separately guarantee global integrity when required and
  must not use matched scope as a completeness guarantee for delete detection.
  Disabling consistency checks delegates cross-load identity stability to the
  caller; source and target key checks remain mandatory.
  """
  if target_scope not in ("full", "matched"):
    raise ValueError("Invalid merge target validation scope.")
  key_sets = list(dict.fromkeys((match_keys, *alternate_identity_keys)))
  if any(not keys or len(set(keys)) != len(keys) for keys in key_sets):
    raise ValueError("Merge validation requires non-empty, distinct key columns.")
  if any(not set(keys).issubset(immutable_columns) for keys in key_sets):
    raise ValueError("Merge identity keys must be immutable columns.")

  for keys in key_sets:
    yield (
      dialect.render_merge_key_violation(relation_sql=source_sql, keys=keys),
      f"Merge source contains NULL or duplicate keys ({', '.join(keys)})",
    )
    if target_scope == "full":
      sql = dialect.render_merge_key_violation(relation_sql=target_sql, keys=keys)
    else:
      sql = dialect.render_merge_matched_target_key_violation(
        source_sql=source_sql, target_sql=target_sql, keys=keys,
      )
    yield sql, f"Merge target contains NULL or duplicate keys ({', '.join(keys)})"

  if not validate_identity_consistency:
    return

  for keys in key_sets:
    if not set(immutable_columns).difference(keys):
      continue
    yield (
      (dialect.render_merge_full_identity_violation if target_scope == "full"
       else dialect.render_merge_identity_violation)(
        source_sql=source_sql, target_sql=target_sql, match_keys=keys,
        immutable_columns=immutable_columns,
      ),
      f"Merge identity changed for matching keys ({', '.join(keys)})",
    )


def validate_merge_data(
  *, dialect, execute_scalar, source_sql: str, target_sql: str,
  match_keys: tuple[str, ...], immutable_columns: tuple[str, ...],
  alternate_identity_keys: tuple[tuple[str, ...], ...] = (),
  target_scope: str = "full",
  validate_identity_consistency: bool = True,
  measure=nullcontext,
) -> None:
  """Execute ordered merge identity checks before target DML; fail closed."""
  for sql, message in iter_merge_validation_checks(
    dialect=dialect, source_sql=source_sql, target_sql=target_sql,
    match_keys=match_keys, immutable_columns=immutable_columns,
    alternate_identity_keys=alternate_identity_keys, target_scope=target_scope,
    validate_identity_consistency=validate_identity_consistency,
  ):
    with measure("Identity check: " + message):
      if execute_scalar(sql) != 0:
        raise ValidationError(message + " or validation did not return a clear result.")
