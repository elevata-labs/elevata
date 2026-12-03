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
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Dict, List, Literal, Optional

ArgType = Literal["column", "int", "str"]


@dataclass(frozen=True)
class WindowFnSpec:
  name: str
  min_args: int
  max_args: int
  # positional argument schemas; if shorter than max_args, remaining positions are flexible
  arg_schema: List[List[ArgType]]
  requires_order_by: bool
  frame_policy: Literal["forbidden", "optional", "required"] = "forbidden"


WINDOW_FN_REGISTRY: Dict[str, WindowFnSpec] = {
  "ROW_NUMBER": WindowFnSpec(
    name="ROW_NUMBER",
    min_args=0,
    max_args=0,
    arg_schema=[],
    requires_order_by=True,
  ),
  "RANK": WindowFnSpec(
    name="RANK",
    min_args=0,
    max_args=0,
    arg_schema=[],
    requires_order_by=True,
  ),
  "DENSE_RANK": WindowFnSpec(
    name="DENSE_RANK",
    min_args=0,
    max_args=0,
    arg_schema=[],
    requires_order_by=True,
  ),
  "NTILE": WindowFnSpec(
    name="NTILE",
    min_args=1,
    max_args=1,
    arg_schema=[["int"]],
    requires_order_by=True,
  ),
  "LAG": WindowFnSpec(
    name="LAG",
    min_args=1,
    max_args=3,
    arg_schema=[["column"], ["int"], ["int", "str"]],
    requires_order_by=True,
  ),
  "LEAD": WindowFnSpec(
    name="LEAD",
    min_args=1,
    max_args=3,
    arg_schema=[["column"], ["int"], ["int", "str"]],
    requires_order_by=True,
  ),
  
  # Value navigation
  "FIRST_VALUE": WindowFnSpec(
    name="FIRST_VALUE",
    min_args=1,
    max_args=1,
    arg_schema=[["column"]],
    requires_order_by=True,
    frame_policy="required",
  ),
  "LAST_VALUE": WindowFnSpec(
    name="LAST_VALUE",
    min_args=1,
    max_args=1,
    arg_schema=[["column"]],
    requires_order_by=True,
    frame_policy="required",
  ),


  # Windowed aggregates (optional ORDER BY; semantics still deterministic without it)
  "SUM": WindowFnSpec(
    name="SUM",
    min_args=1,
    max_args=1,
    arg_schema=[["column"]],
    requires_order_by=False,
    frame_policy="optional",
  ),
  "AVG": WindowFnSpec(
    name="AVG",
    min_args=1,
    max_args=1,
    arg_schema=[["column"]],
    requires_order_by=False,
    frame_policy="optional",
  ),
  "MIN": WindowFnSpec(
    name="MIN",
    min_args=1,
    max_args=1,
    arg_schema=[["column"]],
    requires_order_by=False,
    frame_policy="optional",
  ),
  "MAX": WindowFnSpec(
    name="MAX",
    min_args=1,
    max_args=1,
    arg_schema=[["column"]],
    requires_order_by=False,
    frame_policy="optional",
  ),
  "COUNT": WindowFnSpec(
    name="COUNT",
    # Allow COUNT(*) OVER (...) (0 args) and COUNT(col) OVER (...) (1 arg)
    min_args=0,
    max_args=1,
    arg_schema=[["column"]],
    requires_order_by=False,
    frame_policy="optional",
  ),
}


def get_window_fn_spec(name: str) -> Optional[WindowFnSpec]:
  return WINDOW_FN_REGISTRY.get((name or "").strip().upper())

def _window_frame_boundary_position(boundary: str, offset: int | None) -> tuple[int, int]:
  """Return a sortable logical position for a validated window-frame boundary."""
  kind = (boundary or "").strip().upper()
  if kind == "UNBOUNDED_PRECEDING":
    return (-2, 0)
  if kind == "PRECEDING":
    value = int(offset or 0)
    return (0, 0) if value == 0 else (-1, -value)
  if kind == "CURRENT_ROW":
    return (0, 0)
  if kind == "FOLLOWING":
    value = int(offset or 0)
    return (0, 0) if value == 0 else (1, value)
  if kind == "UNBOUNDED_FOLLOWING":
    return (2, 0)
  raise ValueError(f"Unsupported window frame boundary: {boundary!r}.")


def window_column_issues(c, input_cols=None):
  """Return portable configuration diagnostics for one active or proposed output."""
  issues = []
  out_name = (c.output_name or "").strip()
  fn = (c.function or "").strip().upper()
  if not out_name:
    issues.append(("error", "Window column has empty output_name."))
    return [message for _, message in issues]

  spec = get_window_fn_spec(fn)
  if not spec:
    issues.append(("error", f"Unsupported window function '{fn}' (column '{out_name}')."))
    return [message for _, message in issues]

  args = list(c.args.all().order_by("ordinal_position", "id"))

  if not (spec.min_args <= len(args) <= spec.max_args):
    issues.append((
      "error",
      f"Window function {fn} expects {spec.min_args}..{spec.max_args} args, got {len(args)} (column '{out_name}')."
    ))

  # Validate positional arg types (where defined)
  for idx, a in enumerate(args):
    at = (a.arg_type or "").strip().lower()
    if idx < len(spec.arg_schema):
      allowed = spec.arg_schema[idx]
      if at not in allowed:
        issues.append((
          "error",
          f"Window function {fn} arg {idx+1} must be one of {allowed}, got '{at}' (column '{out_name}')."
        ))

    if at == "int" and a.int_value is None:
      issues.append(("error", f"Window function {fn} arg {idx+1} integer value is empty (column '{out_name}')."))

    # extra numeric constraints
    if fn == "NTILE" and at == "int" and a.int_value is not None and a.int_value <= 0:
      issues.append(("error", f"Window function NTILE requires n > 0 (column '{out_name}')."))
    if fn in ("LAG", "LEAD") and idx == 1 and at == "int" and a.int_value is not None and a.int_value < 0:
      issues.append(("error", f"Window function {fn} offset must be >= 0 (column '{out_name}')."))

    # Verify referenced columns exist in input projection
    if at == "column":
      nm = (a.column_name or "").strip()
      if not nm:
        issues.append(("error", f"Window function {fn} arg {idx+1} column name is empty (column '{out_name}')."))
      elif input_cols is not None and nm.lower() not in input_cols:
        issues.append(("error", f"Window function {fn} arg references missing input column '{nm}' (used by '{out_name}')."))

  if spec.requires_order_by and not c.order_by:
    issues.append(("error", f"Window function {fn} requires ORDER BY (column '{out_name}')."))

  if c.order_by:
    items = list(c.order_by.items.all())
    if not items:
      issues.append(("error", f"Window column '{out_name}' references ORDER BY '{c.order_by.name}' with no items."))
    for it in items:
      nm = (it.input_column_name or "").strip()
      if input_cols is not None and nm.lower() not in input_cols:
        issues.append(("error", f"ORDER BY '{c.order_by.name}' references missing input column '{nm}' (used by window column '{out_name}')."))
  if c.partition_by:
    items = list(c.partition_by.items.all())
    if not items:
      issues.append(("error", f"Window column '{out_name}' references PARTITION BY '{c.partition_by.name}' with no items."))
    for it in items:
      nm = (it.input_column_name or "").strip()
      if input_cols is not None and nm.lower() not in input_cols:
        issues.append(("error", f"PARTITION BY '{c.partition_by.name}' references missing input column '{nm}' (used by window column '{out_name}')."))

  frame_type = (getattr(c, "frame_type", "") or "").strip().upper()
  frame_start = (getattr(c, "frame_start", "") or "").strip().upper()
  frame_end = (getattr(c, "frame_end", "") or "").strip().upper()
  start_offset = getattr(c, "frame_start_offset", None)
  end_offset = getattr(c, "frame_end_offset", None)
  frame_defined = bool(frame_type or frame_start or frame_end or start_offset is not None or end_offset is not None)

  if frame_defined and not frame_type:
    issues.append(("error", f"Window column '{out_name}' defines frame boundaries without a frame type."))
  elif frame_type:
    if not c.order_by:
      issues.append(("error", f"Window column '{out_name}' defines an explicit frame but has no ORDER BY."))
    if not frame_start or not frame_end:
      issues.append(("error", f"Window column '{out_name}' explicit frame requires both start and end boundaries."))
    if spec.frame_policy == "forbidden":
      issues.append(("error", f"Window function {fn} does not accept an explicit frame in elevata."))
    if frame_type == "RANGE" and (frame_start in {"PRECEDING", "FOLLOWING"} or frame_end in {"PRECEDING", "FOLLOWING"}):
      issues.append(("error", f"Window column '{out_name}' uses RANGE with an offset boundary, which is not portable across supported platforms."))

    for label, boundary, offset in (
      ("start", frame_start, start_offset),
      ("end", frame_end, end_offset),
    ):
      needs_offset = boundary in {"PRECEDING", "FOLLOWING"}
      if needs_offset and offset is None:
        issues.append(("error", f"Window column '{out_name}' frame {label} '{boundary}' requires an offset."))
      if not needs_offset and offset is not None:
        issues.append(("error", f"Window column '{out_name}' frame {label} offset is only valid for PRECEDING/FOLLOWING."))

    if frame_start and frame_end:
      try:
        start_position = _window_frame_boundary_position(frame_start, start_offset)
        end_position = _window_frame_boundary_position(frame_end, end_offset)
      except ValueError as exc:
        issues.append(("error", f"Window column '{out_name}' has invalid frame boundaries: {exc}"))
      else:
        if start_position > end_position:
          issues.append(("error", f"Window column '{out_name}' frame start must not be after its frame end."))

  if spec.frame_policy == "required" and not frame_type:
    issues.append(("error", f"Window function {fn} requires an explicit frame (column '{out_name}')."))
  if fn in {"SUM", "AVG", "MIN", "MAX", "COUNT"} and c.order_by and not frame_type:
    issues.append(("error", f"Ordered window aggregate {fn} requires an explicit frame (column '{out_name}')."))

  return [message for _, message in issues]


_authoring_projection = ContextVar("window_authoring_projection", default=False)

@contextmanager
def window_authoring_projection():
  """Only authoring may project past incomplete outputs; execution remains strict."""
  token = _authoring_projection.set(True)
  try:
    yield
  finally:
    _authoring_projection.reset(token)

def window_authoring_enabled():
  return _authoring_projection.get()

class IncompleteWindowConfiguration(ValueError):
  """An active window output cannot yet be rendered safely."""


def projected_window_columns(window, input_cols=None, *, strict=False):
  columns = list(window.columns.filter(active=True).order_by("ordinal_position", "id"))
  if not strict and not window_authoring_enabled():
    return columns
  result = []
  for column in columns:
    issues = window_column_issues(column, input_cols)
    if issues and window_authoring_enabled():
      continue
    if issues and strict:
      raise IncompleteWindowConfiguration("; ".join(issues))
    result.append(column)
  return result
