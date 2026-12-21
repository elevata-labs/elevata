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

from dataclasses import dataclass
from typing import Any, Iterable, Optional
import re

from django.db import transaction
from metadata.constants import DATATYPE_CHOICES

from metadata.models import TargetColumn, TargetColumnInput, TargetDataset


def _norm(name: str) -> str:
  return (name or "").strip().lower().replace(" ", "_")


def _merge_former_names(existing: Optional[Iterable[str]], new_names: Optional[Iterable[str]]) -> list[str]:
  seen = set()
  out: list[str] = []
  for x in list(existing or []) + list(new_names or []):
    s = (x or "").strip()
    if not s:
      continue
    k = s.lower()
    if k in seen:
      continue
    seen.add(k)
    out.append(s)
  return out


@dataclass(frozen=True)
class ContractCol:
  name: str
  canonical_type: str
  nullable: bool
  max_length: Optional[int] = None
  decimal_precision: Optional[int] = None
  decimal_scale: Optional[int] = None


class QueryContractColumnSyncService:
  """
  Sync TargetColumn rows to match Query Output Contract.

  Policy:
  - Only touches columns that are query-derived (lineage_origin='query_derived').
  - Adds missing contract columns.
  - Applies rename if desired name matches a former_names entry.
  - Deletes query-derived columns that are no longer in contract (NOT retire).
  - Does not manage elevata tech columns (they already exist elsewhere).
  """

  LINEAGE_ORIGIN_QUERY = "query_derived"


  def __init__(self, actor=None):
    self.actor = actor if getattr(actor, "is_authenticated", False) else None


  def _save_instance(self, obj, update_fields=None):
    """
    Persist an ORM instance and explicitly carry audit attribution for
    query-builder driven contract sync.
    """
    if self.actor is not None:
      if not obj.pk and not getattr(obj, "created_by_id", None):
        obj.created_by = self.actor
      obj.updated_by = self.actor

      if update_fields is not None:
        fields = list(update_fields)
        if "updated_by" not in fields:
          fields.append("updated_by")
        update_fields = list(dict.fromkeys(fields))

    if update_fields is None:
      obj.save()
    else:
      obj.save(update_fields=update_fields)


  def _create_instance(self, model_cls, **kwargs):
    """
    Create an ORM instance with explicit audit attribution.
    """
    if self.actor is not None:
      kwargs.setdefault("created_by", self.actor)
      kwargs.setdefault("updated_by", self.actor)
    return model_cls.objects.create(**kwargs)


  def _stamp_missing_audit(self, obj):
    """
    Conservative backfill for pre-existing rows with missing audit fields.
    """
    if self.actor is None or obj is None:
      return

    update_fields = []

    if hasattr(obj, "created_by_id") and not getattr(obj, "created_by_id", None):
      obj.created_by = self.actor
      update_fields.append("created_by")

    if hasattr(obj, "updated_by_id") and not getattr(obj, "updated_by_id", None):
      obj.updated_by = self.actor
      update_fields.append("updated_by")

    if update_fields:
      obj.save(update_fields=update_fields)


  def _backfill_target_column_inputs_for_dataset(self, td: TargetDataset) -> None:
    """
    Conservative audit backfill for column-level lineage rows of a dataset.

    We only fill missing created_by / updated_by and never overwrite existing values.
    """
    if self.actor is None or td is None:
      return

    qs = (
      TargetColumnInput.objects
      .filter(target_column__target_dataset=td)
      .select_related("target_column")
    )
   
    for obj in qs:
      # ensure audit even for rows created outside this sync cycle
      self._stamp_missing_audit(obj)


  def _allowed_datatypes(self) -> set[str]:
    return {str(k) for (k, _label) in (DATATYPE_CHOICES or [])}


  def _has_datatype(self, key: str) -> bool:
    return key in self._allowed_datatypes()  


  def _norm_fn(self, fn: str) -> str:
    """
    Normalize function tokens from DB choices / UI (e.g. 'ROW NUMBER', 'ROW_NUMBER()', 'row-number').
    """
    s = (fn or "").strip().lower()
    # Replace any non-alnum sequences with underscore (space, dash, parentheses, etc.)
    s = re.sub(r"[^a-z0-9]+", "_", s).strip("_")
    return s


  def _should_defer_empty_contract_sync(self, td: TargetDataset, desired: list[Any]) -> bool:
    """Keep persisted columns intact while a query tree has no output contract."""
    if desired:
      return False

    query_root = getattr(td, "query_root", None)
    query_head = getattr(td, "query_head", None) or query_root
    return query_root is not None and query_head is not None


  def sync_for_dataset(self, td: TargetDataset) -> None:
    if td is None:
      return
    # JOIN authoring can persist an incomplete definition. Never infer or
    # reconcile the published columns from an incomplete JOIN structure.
    if td.query_root_id and td.has_incomplete_joins:
      return

    from metadata.generation.window_fn_registry import window_authoring_projection
    with window_authoring_projection():
      contract_cols = self._infer_contract_cols(td)
    desired = [c for c in contract_cols if c.name]

    # Query authoring is multi-step. Operators such as AGGREGATE and UNION can
    # temporarily expose an empty contract before their output metadata is
    # configured. Never interpret that transient state as an instruction to
    # delete the dataset's persisted columns. Once the query head exposes at
    # least one output column, normal contract reconciliation resumes.
    if self._should_defer_empty_contract_sync(td, desired):
      return

    desired_norm = [_norm(c.name) for c in desired]

    inferred_type_by_norm = self._infer_query_output_types(td)

    # Load current columns once.
    current = list(TargetColumn.objects.filter(target_dataset=td))
    current_by_norm = {_norm(c.target_column_name): c for c in current}

    # Query authoring must never make pre-existing dataset columns destructive state.
    # Only columns created by the query contract sync belong to this service.
    managed_cols = self._managed_query_columns(current)

    with transaction.atomic():
      # 1) Apply renames via former_names
      # If desired name does not exist, but matches former_names of an existing query-derived col -> rename that col.
      for dc in desired:
        dn = _norm(dc.name)
        if not dn or dn in current_by_norm:
          continue

        rename_src = None
        for c in managed_cols:
          fn = list(getattr(c, "former_names", None) or [])
          if any(_norm(x) == dn for x in fn):
            rename_src = c
            break

        if rename_src is not None:
          old_name = rename_src.target_column_name
          rename_src.target_column_name = dc.name
          rename_src.former_names = _merge_former_names(rename_src.former_names, [old_name])
          # Keep it query-derived
          rename_src.lineage_origin = self.LINEAGE_ORIGIN_QUERY

          inferred = inferred_type_by_norm.get(_norm(dc.name))
          if inferred:
            rename_src.datatype = self._coerce_datatype(
              inferred.get("datatype") or self._fallback_type(dc.canonical_type)
            )
            rename_src.max_length = inferred.get("max_length")
            rename_src.decimal_precision = inferred.get("decimal_precision")
            rename_src.decimal_scale = inferred.get("decimal_scale")
          else:
            rename_src.datatype = self._coerce_datatype(self._fallback_type(dc.canonical_type))
            rename_src.max_length = dc.max_length
            rename_src.decimal_precision = dc.decimal_precision
            rename_src.decimal_scale = dc.decimal_scale

          rename_src.nullable = bool(dc.nullable)
          rename_src.active = True
          self._save_instance(rename_src)
          current_by_norm[_norm(dc.name)] = rename_src

      # 2) Create / update desired columns
      # IMPORTANT:
      # New query-derived columns need a collision-free temporary ordinal before the
      # final normalization pass. Existing query-derived columns may already occupy
      # the ordinals directly after the non-query segment, so creation must start
      # above the current maximum ordinal of the whole dataset.
      ord_base = self._query_derived_creation_ordinal_base(current)

      created_or_seen: list[TargetColumn] = []
      for idx, dc in enumerate(desired, start=1):
        dn = _norm(dc.name)
        if not dn:
          continue

        obj = current_by_norm.get(dn)
        if obj is None:
          inferred = inferred_type_by_norm.get(dn)

          if inferred:
            dtype = self._coerce_datatype(inferred.get("datatype") or self._fallback_type(dc.canonical_type))

            max_length = inferred.get("max_length")
            decimal_precision = inferred.get("decimal_precision")
            decimal_scale = inferred.get("decimal_scale")
          else:
            dtype = self._coerce_datatype(self._fallback_type(dc.canonical_type))

            max_length = dc.max_length
            decimal_precision = dc.decimal_precision
            decimal_scale = dc.decimal_scale

          obj = self._create_instance(
            TargetColumn,
            target_dataset=td,
            target_column_name=dc.name,
            datatype=dtype,
            nullable=bool(dc.nullable),
            max_length=max_length,
            decimal_precision=decimal_precision,
            decimal_scale=decimal_scale,
            lineage_origin=self.LINEAGE_ORIGIN_QUERY,
            # Query-derived columns are still user-editable in UI (no locking).
            is_system_managed=False,
            active=True,
            ordinal_position=ord_base + idx,
            retired_at=None,
          )

          current_by_norm[dn] = obj
        else:
          # Update only if it is query-derived or if you explicitly allow upgrading an existing column.
          # Conservative rule: only mutate columns that are already query_derived.
          if self._is_query_owned_column(obj):
            changed = False
            inferred = inferred_type_by_norm.get(dn)
            if inferred:
              t = self._coerce_datatype(inferred.get("datatype") or self._fallback_type(dc.canonical_type))
              max_length = inferred.get("max_length")
              decimal_precision = inferred.get("decimal_precision")
              decimal_scale = inferred.get("decimal_scale")
            else:
              t = self._coerce_datatype(self._fallback_type(dc.canonical_type))
              max_length = dc.max_length
              decimal_precision = dc.decimal_precision
              decimal_scale = dc.decimal_scale

            if obj.datatype != t:
              obj.datatype = t
              changed = True
            if obj.nullable != bool(dc.nullable):
              obj.nullable = bool(dc.nullable)
              changed = True
            if obj.max_length != max_length:
              obj.max_length = max_length
              changed = True
            if obj.decimal_precision != decimal_precision:
              obj.decimal_precision = decimal_precision
              changed = True
            if obj.decimal_scale != decimal_scale:
              obj.decimal_scale = decimal_scale
              changed = True
            if not obj.active:
              obj.active = True
              changed = True
            if changed:
              self._save_instance(obj)
            else:
              self._stamp_missing_audit(obj)
        created_or_seen.append(obj)

      # 3) Delete only orphaned query-derived columns.
      # Intermediate query-node outputs remain valid authoring metadata even when a
      # downstream aggregate becomes the current head. They are removed only after
      # no active query node defines them anymore.
      retained_query_outputs = self._query_defined_output_names(td)
      retained_query_outputs.update(desired_norm)
      removed = []
      for c in managed_cols:
        cn = _norm(getattr(c, "target_column_name", "") or "")
        if cn and cn not in retained_query_outputs:
          removed.append(c)

      if removed:
        from metadata.services.bizcore_surrogate_keys import reconcile_generated_bizcore_sk
        # A removed BK component invalidates its generated SK. Delete that SK
        # within this transaction, before deleting the orphaned query columns.
        # If another contract PROTECTs the SK, the entire sync rolls back.
        lost_bk = any(c.active and c.system_role == "business_key" for c in removed)
        if lost_bk:
          reconcile_generated_bizcore_sk(td.pk, lost_bk=True)
        # Remove column inputs first (safety).
        TargetColumnInput.objects.filter(target_column__in=removed).delete()
        # Then delete the columns.
        TargetColumn.objects.filter(pk__in=[c.pk for c in removed]).delete()

      for c in created_or_seen:
        self._stamp_missing_audit(c)

      # 4) Normalize ordinals of query-derived columns to follow contract order
      # Keep query-derived ordinals stable *within their own appended segment* (no collisions).
      self._normalize_query_derived_ordinals(td, desired_norm)

      # 5) Conservative backfill for column-level lineage rows belonging to this dataset
      self._backfill_target_column_inputs_for_dataset(td)




  def _is_query_owned_column(self, column: TargetColumn) -> bool:
    """Keep declared BK/adopted SK columns under Query Builder ownership.

    A curated key role describes the column, not its owner. System-managed
    columns and generated SK expressions are never reconciled by this service.
    """
    if (getattr(column, "lineage_origin", "") or "") != self.LINEAGE_ORIGIN_QUERY:
      return False
    if getattr(column, "is_system_managed", False):
      return False
    role = (getattr(column, "system_role", "") or "").strip()
    if role not in {"", "business_key", "surrogate_key"}:
      return False
    if role == "surrogate_key" and (getattr(column, "surrogate_expression", "") or "").strip():
      return False
    return True

  def _managed_query_columns(self, columns) -> list[TargetColumn]:
    """Return Query Builder owned columns, including declared BK/adopted SK."""
    return [col for col in columns or [] if self._is_query_owned_column(col)]

  def _query_defined_output_names(self, td: TargetDataset) -> set[str]:
    """Return normalized output names still defined by active query nodes."""
    try:
      from metadata.models import QueryNode
    except Exception:
      return set()

    td_id = getattr(td, "pk", None) or getattr(td, "id", None)
    if not isinstance(td_id, int):
      return set()

    names: set[str] = set()
    try:
      nodes = QueryNode.objects.filter(target_dataset_id=td_id, active=True)
    except Exception:
      return set()

    for node in nodes:
      node_type = (getattr(node, "node_type", "") or "").strip().lower()

      if node_type == "window":
        window = getattr(node, "window", None)
        if window is None:
          continue
        try:
          columns = window.columns.filter(active=True)
        except Exception:
          columns = []
        for column in columns:
          name = _norm(getattr(column, "output_name", "") or "")
          if name:
            names.add(name)
        continue

      if node_type == "aggregate":
        aggregate = getattr(node, "aggregate", None)
        if aggregate is None:
          continue
        try:
          group_keys = aggregate.group_keys.all()
        except Exception:
          group_keys = []
        for group_key in group_keys:
          output_name = (getattr(group_key, "output_name", "") or "").strip()
          input_name = (getattr(group_key, "input_column_name", "") or "").strip()
          name = _norm(output_name or input_name)
          if name:
            names.add(name)
        try:
          measures = aggregate.measures.all()
        except Exception:
          measures = []
        for measure in measures:
          name = _norm(getattr(measure, "output_name", "") or "")
          if name:
            names.add(name)
        continue

      if node_type == "union":
        union = getattr(node, "union", None)
        if union is None:
          continue
        try:
          output_columns = union.output_columns.all()
        except Exception:
          output_columns = []
        for output_column in output_columns:
          name = _norm(getattr(output_column, "output_name", "") or "")
          if name:
            names.add(name)

    return names

  # -----------------------------
  # Contract inference + typing
  # -----------------------------

  def _infer_contract_cols(self, td: TargetDataset) -> list[ContractCol]:
    """
    Uses existing contract inference (preferred).
    Fallback: empty.
    """
    try:
      from metadata.generation.query_contract import infer_query_node_contract
    except Exception:
      return []

    head = getattr(td, "query_head", None) or getattr(td, "query_root", None)
    if not head:
      return []

    try:
      contract = infer_query_node_contract(head)
    except Exception:
      return []

    raw_cols = getattr(contract, "columns", None) or getattr(contract, "output_columns", None) or []

    out: list[ContractCol] = []

    for c in raw_cols:
      # Support plain string columns (common minimal contract representation)      
      # Support either dict-like or attribute-like column objects.
      name = None
      canonical_type = None
      nullable = None
      max_length = None
      decimal_precision = None
      decimal_scale = None

      if isinstance(c, str):
        # Plain string column name (minimal contract representation)
        name = c
        canonical_type = ""
        nullable = True
        max_length = None
        decimal_precision = None
        decimal_scale = None
      elif isinstance(c, dict):
        name = c.get("name")
        canonical_type = c.get("canonical_type") or c.get("datatype") or c.get("type")
        nullable = c.get("nullable")
        max_length = c.get("max_length")
        decimal_precision = c.get("decimal_precision")
        decimal_scale = c.get("decimal_scale")
      else:
        name = getattr(c, "name", None) or getattr(c, "output_name", None)
        canonical_type = getattr(c, "canonical_type", None) or getattr(c, "datatype", None) or getattr(c, "type", None)
        nullable = getattr(c, "nullable", None)
        max_length = getattr(c, "max_length", None)
        decimal_precision = getattr(c, "decimal_precision", None)
        decimal_scale = getattr(c, "decimal_scale", None)

      name_s = (str(name) if name is not None else "").strip()
      if not name_s:
        continue

      out.append(
        ContractCol(
          name=name_s,
          canonical_type=(str(canonical_type) if canonical_type else ""),
          nullable=(bool(nullable) if nullable is not None else True),
          max_length=(int(max_length) if isinstance(max_length, int) else None),
          decimal_precision=(int(decimal_precision) if isinstance(decimal_precision, int) else None),
          decimal_scale=(int(decimal_scale) if isinstance(decimal_scale, int) else None),
        )
      )

    return out

  def _fallback_type(self, canonical_type: str) -> str:
    """
    Minimal viable typing: always return something usable for DDL.
    Adjust mapping to your DATATYPE_CHOICES.
    """
    t = (canonical_type or "").strip().lower()

    if not t:
      return "STRING"

    # canonical -> your internal logical types
    if t in ("int", "integer", "bigint", "smallint"):
      return "INTEGER"
    if t in ("float", "double", "real"):
      return "FLOAT"
    if t in ("bool", "boolean"):
      return "BOOLEAN"    
    if t in ("date",):
      return "DATE"
    if t in ("time",):
      return "TIME"    
    if t in ("timestamp", "datetime"):
      return "TIMESTAMP"
    if t in ("decimal", "numeric"):
      return "DECIMAL"
    return "STRING"  

  def _coerce_datatype(self, candidate: str) -> str:
    """
    Ensure the datatype is a valid key from DATATYPE_CHOICES.
    DATATYPE_CHOICES is a list of tuples: [(key, label), ...]
    """
    allowed = self._allowed_datatypes()
    c = (candidate or "").strip()

    if c in allowed:
      return c
    cu = c.upper()
    if cu in allowed:
      return cu

    cl = c.lower()
    for k in allowed:
      if str(k).lower() == cl:
        return str(k)
    # last resort: pick STRING if available, else first allowed, else keep candidate
    if "STRING" in allowed:
      return "STRING"
    return next(iter(allowed), c or "STRING")
  
  # -----------------------------
  # Query-derived type inference
  # -----------------------------

  def _select_upstream_type_map(self, td: TargetDataset) -> dict[str, dict[str, Any]]:
    """
    Return join-aware upstream column type metadata for a dataset SELECT namespace.

    The precedence mirrors query_contract._select_upstream_column_names():
    base/left input first, then right inputs in join order, then remaining inputs.
    Duplicate unqualified names keep the first winner.
    """
    inputs = getattr(td, "input_links", None)
    if inputs is None:
      return {}

    try:
      items = inputs.all() if hasattr(inputs, "all") else list(inputs)
      items = sorted(list(items), key=lambda item: getattr(item, "id", 0) or 0)
    except Exception:
      return {}

    def _types_for_input(inp) -> dict[str, dict[str, Any]]:
      result: dict[str, dict[str, Any]] = {}

      upstream_td = getattr(inp, "upstream_target_dataset", None)
      if upstream_td is not None:
        cols = getattr(upstream_td, "target_columns", None)
        if cols is None:
          return result
        try:
          col_items = cols.filter(active=True) if hasattr(cols, "filter") else list(cols)
          if hasattr(col_items, "order_by"):
            col_items = col_items.order_by("ordinal_position", "id")
          else:
            col_items = sorted(
              list(col_items),
              key=lambda col: (
                getattr(col, "ordinal_position", 0) or 0,
                getattr(col, "id", 0) or 0,
              ),
            )
        except Exception:
          return result

        for col in col_items:
          name = (getattr(col, "target_column_name", "") or "").strip()
          dtype = (getattr(col, "datatype", "") or "").strip()
          if not name or not dtype:
            continue
          result[_norm(name)] = {
            "datatype": dtype,
            "max_length": getattr(col, "max_length", None),
            "decimal_precision": getattr(col, "decimal_precision", None),
            "decimal_scale": getattr(col, "decimal_scale", None),
          }
        return result

      source_ds = getattr(inp, "source_dataset", None)
      if source_ds is not None:
        cols = getattr(source_ds, "source_columns", None)
        if cols is None:
          return result
        try:
          col_items = cols.all() if hasattr(cols, "all") else list(cols)
          if hasattr(col_items, "order_by"):
            col_items = col_items.order_by("ordinal_position", "id")
          else:
            col_items = sorted(
              list(col_items),
              key=lambda col: (
                getattr(col, "ordinal_position", 0) or 0,
                getattr(col, "id", 0) or 0,
              ),
            )
        except Exception:
          return result

        for col in col_items:
          name = (getattr(col, "source_column_name", "") or "").strip()
          dtype = (getattr(col, "datatype", "") or "").strip()
          if not name or not dtype:
            continue
          result[_norm(name)] = {
            "datatype": dtype,
            "max_length": getattr(col, "max_length", None),
            "decimal_precision": getattr(col, "decimal_precision", None),
            "decimal_scale": getattr(col, "decimal_scale", None),
          }
        return result

      return result

    types_by_input_id = {
      getattr(item, "id", None): _types_for_input(item)
      for item in items
    }

    priority_ids: list[int] = []
    joins = getattr(td, "joins", None)
    if joins is not None:
      try:
        join_items = joins.all() if hasattr(joins, "all") else list(joins)
        if hasattr(join_items, "order_by"):
          join_items = list(join_items.order_by("join_order", "id"))
        else:
          join_items = sorted(
            list(join_items),
            key=lambda join: (
              getattr(join, "join_order", 0) or 0,
              getattr(join, "id", 0) or 0,
            ),
          )

        if join_items:
          base_left_id = getattr(join_items[0], "left_input_id", None)
          if base_left_id is None:
            base_left_id = getattr(getattr(join_items[0], "left_input", None), "id", None)
          if base_left_id is not None:
            priority_ids.append(base_left_id)

          for join in join_items:
            right_id = getattr(join, "right_input_id", None)
            if right_id is None:
              right_id = getattr(getattr(join, "right_input", None), "id", None)
            if right_id is not None and right_id not in priority_ids:
              priority_ids.append(right_id)
      except Exception:
        priority_ids = []

    for item in items:
      item_id = getattr(item, "id", None)
      if item_id is not None and item_id not in priority_ids:
        priority_ids.append(item_id)

    out: dict[str, dict[str, Any]] = {}
    for input_id in priority_ids:
      for name, inferred in types_by_input_id.get(input_id, {}).items():
        out.setdefault(name, inferred)
    return out

  def _infer_query_output_types(self, td: TargetDataset) -> dict[str, dict[str, Any]]:
    """
    Infer datatypes for query-derived columns by scanning all query nodes of the dataset.
    This avoids relying on query_head/query_root being perfectly maintained.
    """

    try:
      from metadata.models import QueryNode
    except Exception:
      return {}
   
    # ------------------------------------------------------------
    # Tests / non-ORM callers may pass a fake TD without numeric pk.
    # In that case, fall back to head-based inference (no DB access).
    # ------------------------------------------------------------
    td_id = getattr(td, "pk", None)
    if td_id is None:
      td_id = getattr(td, "id", None)
    if not isinstance(td_id, int):
      head = getattr(td, "query_head", None) or getattr(td, "query_root", None)
      if head is None:
        return {}
      return self._infer_types_from_node(head)

    out: dict[str, dict[str, Any]] = {}
    nodes = list(QueryNode.objects.filter(target_dataset_id=td_id).only("id", "node_type", "active"))

    for n in nodes:
      nt = (getattr(n, "node_type", "") or "").strip().lower()

      if nt == "window":
        win = getattr(n, "window", None)
        if not win or not getattr(n, "active", True):
          continue
        inp = getattr(win, "input_node", None)
        input_types = self._infer_types_from_node(inp) if inp else {}
        out.update(self._infer_window_output_types(win, input_types))

      elif nt == "aggregate":
        agg = getattr(n, "aggregate", None)
        if not agg:
          continue
        inp_node = getattr(agg, "input_node", None)
        input_td = self._resolve_select_input_target_dataset(inp_node) or getattr(inp_node, "target_dataset", None)
        # Resolve the actual input-node schema, not only a directly attached SELECT.
        # FILTER and WINDOW nodes preserve upstream columns, so a group key can
        # legitimately come from a joined right-side input several nodes below.
        input_type_map = self._infer_types_from_node(inp_node) if inp_node is not None else {}

        try:
          group_keys = list(agg.group_keys.all().order_by("ordinal_position", "id"))
        except Exception:
          group_keys = []
        for group_key in group_keys:
          input_name = (getattr(group_key, "input_column_name", "") or "").strip()
          output_name = (
            (getattr(group_key, "output_name", "") or "").strip()
            or input_name
          )
          if not input_name or not output_name:
            continue

          inferred = input_type_map.get(_norm(input_name))
          if inferred is None:
            inferred = self._infer_type_from_target_dataset(input_td, input_name)
          if inferred:
            out[_norm(output_name)] = inferred

        try:
          measures = list(agg.measures.all().order_by("ordinal_position", "id"))
        except Exception:
          measures = []
        for m in measures:
          out_name = (getattr(m, "output_name", "") or "").strip()
          if not out_name:
            continue
          fn = (getattr(m, "function", "") or "").strip().lower()
          arg = (getattr(m, "input_column_name", "") or "").strip()
          if fn == "count":
            out[_norm(out_name)] = {"datatype": self._best_integer_datatype()}
            continue
          if fn in ("sum", "min", "max", "avg"):
            inferred = input_type_map.get(_norm(arg))
            if inferred is None:
              inferred = self._infer_type_from_target_dataset(input_td, arg)
            out[_norm(out_name)] = self._infer_aggregate_result_type(fn, inferred)
            continue
          out[_norm(out_name)] = {"datatype": "STRING"}

    return out 


  def _infer_window_output_types(
    self, win, input_types: dict[str, dict[str, Any]],
  ) -> dict[str, dict[str, Any]]:
    """Infer window outputs from the input-node types, using canonical aggregate rules."""
    out: dict[str, dict[str, Any]] = {}
    if win is None:
      return out
    for col in win.columns.all().order_by("ordinal_position", "id"):
      if not getattr(col, "active", True):
        continue
      name = _norm(getattr(col, "output_name", "") or "")
      if not name:
        continue
      fn = self._norm_fn(
        getattr(col, "function", None)
        or getattr(col, "window_function", None)
        or getattr(col, "op", None)
        or ""
      )
      if fn in ("row_number", "rownumber", "rank", "dense_rank", "denserank", "ntile", "count"):
        out[name] = {"datatype": self._best_integer_datatype()}
        continue

      # Navigation and aggregate functions use the first positional argument.
      # LAG/LEAD offsets and default values do not determine the result type.
      args = getattr(col, "args", None)
      ordered_args = list(args.all().order_by("ordinal_position", "id")) if args is not None else []
      arg = ordered_args[0] if ordered_args else None
      input_type = None
      if arg is not None and (getattr(arg, "arg_type", "") or "").strip().lower() == "column":
        input_type = input_types.get(_norm(getattr(arg, "column_name", "") or ""))

      if fn in ("lag", "lead", "first_value", "last_value"):
        out[name] = dict(input_type) if input_type else {"datatype": "STRING"}
      elif fn in ("sum", "avg", "min", "max"):
        out[name] = self._infer_aggregate_result_type(fn, input_type)
      else:
        out[name] = {"datatype": "STRING"}
    return out


  # ------------------------------------------------------------
  # Integer datatype resolver (canonical for window/count)
  # ------------------------------------------------------------
  def _best_wide_integer_datatype(self) -> str:
    """Return the widest canonical integer type available to query inference."""
    allowed = self._allowed_datatypes()
    if "BIGINT" in allowed:
      return "BIGINT"
    if "INTEGER" in allowed:
      return "INTEGER"
    return "STRING" if "STRING" in allowed else next(iter(allowed), "STRING")


  def _infer_aggregate_result_type(
    self,
    function: str,
    input_type: Optional[dict[str, Any]],
  ) -> dict[str, Any]:
    """Return the canonical output type for a numeric aggregate function.

    MIN/MAX preserve the complete input descriptor. SUM widens integer inputs and
    gives DECIMAL inputs additional integral headroom. AVG always permits a
    fractional result for exact numeric inputs. These are logical elevata rules;
    dialects remain responsible for physical SQL type rendering.
    """
    if not input_type:
      return {"datatype": "STRING"}

    inferred = dict(input_type)
    fn = (function or "").strip().lower()
    datatype = (inferred.get("datatype") or "").strip().upper()

    if fn in ("min", "max"):
      return inferred

    if fn == "sum":
      if datatype in ("SMALLINT", "INT", "INTEGER"):
        return {
          "datatype": self._best_wide_integer_datatype(),
          "max_length": None,
          "decimal_precision": None,
          "decimal_scale": None,
        }

      if datatype == "DECIMAL":
        precision = inferred.get("decimal_precision")
        scale = inferred.get("decimal_scale")
        widened = dict(inferred)
        if isinstance(precision, int) and precision > 0:
          widened["decimal_precision"] = min(38, precision + 10)
        if isinstance(scale, int) and scale >= 0:
          widened["decimal_scale"] = scale
        return widened

      return inferred

    if fn == "avg":
      allowed = self._allowed_datatypes()

      if datatype in ("SMALLINT", "INT", "INTEGER", "BIGINT"):
        if "DECIMAL" in allowed:
          return {
            "datatype": "DECIMAL",
            "max_length": None,
            "decimal_precision": 38,
            "decimal_scale": 10,
          }
        if "FLOAT" in allowed:
          return {
            "datatype": "FLOAT",
            "max_length": None,
            "decimal_precision": None,
            "decimal_scale": None,
          }
        return inferred

      if datatype == "DECIMAL":
        scale = inferred.get("decimal_scale")
        avg_scale = max(scale, 10) if isinstance(scale, int) and scale >= 0 else 10
        return {
          "datatype": "DECIMAL",
          "max_length": None,
          "decimal_precision": 38,
          "decimal_scale": min(38, avg_scale),
        }

      return inferred

    return inferred


  def _best_integer_datatype(self) -> str:
    """
    Return the preferred integer datatype defined in DATATYPE_CHOICES.
    Guarantees a valid physical datatype.
    """
    allowed = self._allowed_datatypes()

    # preferred order
    if "INTEGER" in allowed:
      return "INTEGER"
    if "BIGINT" in allowed:
      return "BIGINT"

    return "STRING" if "STRING" in allowed else next(iter(allowed), "STRING")


  def _resolve_select_input_target_dataset(self, node) -> Optional[TargetDataset]:
    """
    If the given node is a SELECT node, return its upstream TargetDataset (if present).
    This is the dataset whose columns are valid as "available input columns".
    """
    if not node:
      return None
    try:
      nt = (getattr(node, "node_type", "") or "").strip().lower()
      if nt != "select":
        return None
      td = getattr(node, "target_dataset", None)
      if not td:
        return None
      inputs = getattr(td, "input_links", None)
      if inputs is None:
        return None
      items = inputs.all() if hasattr(inputs, "all") else list(inputs)
      for inp in items:
        utd = getattr(inp, "upstream_target_dataset", None)
        if utd is not None:
          return utd
    except Exception:
      return None
    return None

  
  def infer_query_node_output_types(self, node) -> dict[str, dict[str, Any]]:
    """Return deterministic logical type metadata for one query-node output."""
    return self._infer_types_from_node(node)


  def resolve_union_output_type(self, union_node, output_column) -> dict[str, Any]:
    """Return the logical type contract for one UNION output column.

    Explicit UNION output metadata wins. If that optional metadata is absent,
    fall back to the owning dataset's persisted TargetColumn with the same name.
    """
    datatype = (getattr(output_column, "datatype", "") or "").strip()
    if datatype:
      return {
        "datatype": datatype,
        "max_length": getattr(output_column, "max_length", None),
        "decimal_precision": getattr(output_column, "decimal_precision", None),
        "decimal_scale": getattr(output_column, "decimal_scale", None),
      }

    node = getattr(union_node, "node", None)
    target_dataset = getattr(node, "target_dataset", None) if node is not None else None
    output_name = (getattr(output_column, "output_name", "") or "").strip()
    return self._infer_type_from_target_dataset(target_dataset, output_name) or {}


  def _infer_types_from_node(self, node) -> dict[str, dict[str, Any]]:
    """
    Recursively infer output column types from query nodes.
    """

    node_type = (getattr(node, "node_type", "") or "").strip().lower()
    out: dict[str, dict[str, Any]] = {}

    # -----------------------------
    # FILTER NODE
    # -----------------------------
    if node_type == "filter":
      flt = getattr(node, "filter", None)
      inp = getattr(flt, "input_node", None) if flt else None
      return self._infer_types_from_node(inp) if inp else {}

    # -----------------------------
    # WINDOW NODE
    # -----------------------------
    if node_type == "window":
      win = getattr(node, "window", None)
      inp = getattr(win, "input_node", None)
      upstream_types = self._infer_types_from_node(inp) if inp else {}
      out.update(upstream_types)
      out.update(self._infer_window_output_types(win, upstream_types))
      return out

    # -----------------------------
    # AGGREGATE NODE
    # -----------------------------
    if node_type == "aggregate":
      agg = getattr(node, "aggregate", None)
      if not agg:
        return {}

      # inherit upstream types first
      inp = getattr(agg, "input_node", None)
      upstream_types = self._infer_types_from_node(inp) if inp else {}
      out.update(upstream_types)

      input_td = getattr(inp, "target_dataset", None)

      group_keys = []
      try:
        group_keys = list(agg.group_keys.all().order_by("ordinal_position", "id"))
      except Exception:
        group_keys = []

      for group_key in group_keys:
        input_name = (getattr(group_key, "input_column_name", "") or "").strip()
        output_name = (
          (getattr(group_key, "output_name", "") or "").strip()
          or input_name
        )
        if not input_name or not output_name:
          continue

        inferred = upstream_types.get(_norm(input_name))
        if inferred is None:
          inferred = self._infer_type_from_target_dataset(input_td, input_name)
        if inferred:
          out[_norm(output_name)] = inferred

      measures = []
      try:
        measures = list(agg.measures.all().order_by("ordinal_position", "id"))
      except Exception:
        measures = []

      for m in measures:
        out_name = (getattr(m, "output_name", "") or "").strip()
        if not out_name:
          continue

        fn = (getattr(m, "function", "") or "").strip().lower()
        arg = (getattr(m, "input_column_name", "") or "").strip()

        if fn == "count":
          out[_norm(out_name)] = {"datatype": self._best_integer_datatype()}
          continue

        if fn in ("sum", "min", "max", "avg"):
          inferred = upstream_types.get(_norm(arg))
          if inferred is None:
            inferred = self._infer_type_from_target_dataset(input_td, arg)
          out[_norm(out_name)] = self._infer_aggregate_result_type(fn, inferred)
          continue

        out[_norm(out_name)] = {"datatype": "STRING"}

      return out

    # -----------------------------
    # UNION NODE
    # -----------------------------
    if node_type == "union":
      un = getattr(node, "union", None)
      if not un:
        return {}

      try:
        output_columns = list(un.output_columns.all().order_by("ordinal_position", "id"))
      except Exception:
        output_columns = []

      for output_column in output_columns:
        output_name = (getattr(output_column, "output_name", "") or "").strip()
        if not output_name:
          continue
        inferred = self.resolve_union_output_type(un, output_column)
        if inferred:
          out[_norm(output_name)] = inferred
      return out

    # -----------------------------
    # SELECT or fallback
    # -----------------------------
    if node_type == "select":
      td = getattr(node, "target_dataset", None)
      if td is not None:
        out.update(self._select_upstream_type_map(td))

        # Authored SELECT columns are the closest visible definitions and shadow
        # equally named upstream inputs.
        try:
          target_columns = getattr(td, "target_columns", None)
          if target_columns is not None:
            items = target_columns.all() if hasattr(target_columns, "all") else list(target_columns)
            if hasattr(items, "order_by"):
              items = items.order_by("ordinal_position", "id")
            for column in items:
              if (getattr(column, "lineage_origin", "") or "") == self.LINEAGE_ORIGIN_QUERY:
                continue
              name = (getattr(column, "target_column_name", "") or "").strip()
              dtype = (getattr(column, "datatype", "") or "").strip()
              if not name or not dtype:
                continue
              out[_norm(name)] = {
                "datatype": dtype,
                "max_length": getattr(column, "max_length", None),
                "decimal_precision": getattr(column, "decimal_precision", None),
                "decimal_scale": getattr(column, "decimal_scale", None),
              }
        except Exception:
          pass
      return out

    try:
      sel = getattr(node, "select", None)
      inp = getattr(sel, "input_node", None) if sel else None
      if inp:
        return self._infer_types_from_node(inp)
    except Exception:
      pass

    return {}


  def _infer_type_from_target_dataset(self, td: TargetDataset, col_name: str) -> Optional[dict[str, Any]]:
    """
    Take datatype/length/precision/scale from an existing TargetColumn in the given dataset.
    No widening: we keep the existing physical/canonical choice as-is.
    """
    name = (col_name or "").strip()
    if not name or not td:
      return None

    tc = (
      TargetColumn.objects
        .filter(target_dataset=td, active=True, target_column_name=name)
        .order_by("id")
        .first()
    )
    if not tc:
      return None

    dtype = (getattr(tc, "datatype", "") or "").strip()
    if not dtype:
      return None

    return {
      "datatype": dtype,
      "max_length": getattr(tc, "max_length", None),
      "decimal_precision": getattr(tc, "decimal_precision", None),
      "decimal_scale": getattr(tc, "decimal_scale", None),
    }


  # -----------------------------
  # Ordinals
  # -----------------------------
  def _query_derived_creation_ordinal_base(self, columns) -> int:
    """Return a collision-free base ordinal for newly created query-derived columns."""
    base = 0
    for column in columns or []:
      ordinal = getattr(column, "ordinal_position", None) or 0
      if ordinal > base:
        base = ordinal
    return base


  def _next_query_derived_ordinal_base(self, td: TargetDataset) -> int:
    """
    Base ordinal = max ordinal among NON query_derived columns.
    Query-derived columns are appended after that segment to avoid unique collisions.
    """
    base = 0
    qs = TargetColumn.objects.filter(target_dataset=td).only("ordinal_position", "lineage_origin")
    for c in qs:
      if (getattr(c, "lineage_origin", "") or "") == self.LINEAGE_ORIGIN_QUERY:
        continue
      op = getattr(c, "ordinal_position", None) or 0
      if op > base:
        base = op
    return base


  def _normalize_query_derived_ordinals(self, td: TargetDataset, desired_norm: list[str]) -> None:
    """
    Keep query_derived columns ordered like the contract, but NEVER collide with
    existing dataset ordinals (unique constraint on (target_dataset, ordinal_position)).

    Policy: place query_derived columns AFTER all non-query_derived columns.
    Uses a 2-pass update to avoid collisions among query_derived columns themselves.
    """
    if not desired_norm:
      return

    all_cols = list(
      TargetColumn.objects
      .filter(target_dataset=td)
      .only("id", "target_column_name", "ordinal_position", "lineage_origin", "system_role", "is_system_managed", "surrogate_expression")
    )

    qcols = self._managed_query_columns(all_cols)
    if not qcols:
      return

    by_norm = {_norm(c.target_column_name): c for c in qcols}

    # Base = max ordinal among columns outside Query Builder ownership.
    # Do not move technical columns simply because they happen to be query-derived.
    managed_ids = {c.pk for c in qcols}
    base = 0
    for c in all_cols:
      if c.pk in managed_ids:
        continue
      op = getattr(c, "ordinal_position", None) or 0
      if op > base:
        base = op

    # Safe high range that cannot collide with anything currently in the dataset
    max_ord = 0
    for c in all_cols:
      op = getattr(c, "ordinal_position", None) or 0
      if op > max_ord:
        max_ord = op
    safe_base = max_ord + 1000

    # Pass 1: move query_derived cols into safe high range in contract order
    ordered = []
    for dn in desired_norm:
      c = by_norm.get(dn)
      if c is not None:
        ordered.append(c)
    # Append any remaining query_derived cols not in contract (should be rare; keeps determinism)
    rest = [c for c in qcols if c not in ordered]
    rest.sort(key=lambda x: ((getattr(x, "ordinal_position", None) or 0), x.id))
    ordered.extend(rest)

    for idx, c in enumerate(ordered, start=1):
      c.ordinal_position = safe_base + idx
      self._save_instance(c, update_fields=["ordinal_position"])

    # Pass 2: final positions directly after non-query columns
    for idx, c in enumerate(ordered, start=1):
      final_pos = base + idx
      if c.ordinal_position != final_pos:
        c.ordinal_position = final_pos
        self._save_instance(c, update_fields=["ordinal_position"])
