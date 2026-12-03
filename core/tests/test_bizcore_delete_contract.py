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
from django.core.exceptions import ValidationError

from metadata.models import (
  CalendarDefinition, SemanticDimension, SemanticModel, SemanticRelationship,
  TargetColumn, TargetColumnInput, TargetDataset, TargetDatasetInput, TargetSchema,
)
from metadata.rendering.expr import BooleanOp, ColumnRef, Comparison, FuncCall, Literal, RawSql
from metadata.rendering.logical_plan import LogicalSelect, LogicalUnion, SelectItem, SourceTable, SubquerySource, Join
from metadata.services.bizcore_delete_contract import resolve_bizcore_delete_contract


pytestmark = pytest.mark.django_db


def dataset(layer, name, **kwargs):
  return TargetDataset.objects.create(
    target_schema=TargetSchema.objects.get(short_name=layer),
    target_dataset_name=name, materialization_type="table", **kwargs,
  )


def add_column(td, name, datatype, role="", managed=False):
  return TargetColumn.objects.create(target_dataset=td, target_column_name=name,
    datatype=datatype, system_role=role, is_system_managed=managed)


def map_column(td, source, name, role=""):
  col = add_column(td, name, source.datatype, role)
  TargetColumnInput.objects.create(target_column=col, upstream_target_column=source)
  return col


def connect(td, source):
  return TargetDatasetInput.objects.create(target_dataset=td, upstream_target_dataset=source, role="primary")


def projection(td, source):
  return LogicalSelect(
    from_=SourceTable(source.target_schema.schema_name, source.target_dataset_name, "s"),
    select_list=[SelectItem(ColumnRef("s", c.input_links.get().upstream_target_column.target_column_name),
                            c.target_column_name) for c in td.target_columns.filter(active=True)],
  )


@pytest.fixture
def adopted():
  rc = dataset("rawcore", "rc_delete_contract")
  td = dataset("bizcore", "bc_delete_contract", incremental_strategy="merge")
  connect(td, rc)
  key = add_column(rc, "raw_key", "STRING", "surrogate_key", True)
  add_column(rc, "customer", "STRING", "business_key", True)
  map_column(td, key, "customer_key", "surrogate_key")
  for role in ("default_member", "inferred_member"):
    flag = add_column(rc, role, "BOOLEAN", role, True)
    map_column(td, flag, "is_" + role)
  return td, rc


def test_adopted_sk_without_bk_and_renamed_default_flag(adopted):
  td, rc = adopted
  contract = resolve_bizcore_delete_contract(td, plan=projection(td, rc))
  assert contract.source_complete is True
  assert contract.protected_flags == ()

  assert contract.snapshot_guard_column


def test_regular_builder_projection(adopted):
  td, _ = adopted
  contract = resolve_bizcore_delete_contract(td)
  assert contract.protected_flags == ()



@pytest.mark.parametrize("operation", ["filter", "nested_filter", "join", "group", "distinct", "union", "aggregate", "opaque"])
def test_unproven_projection_rejected(adopted, operation):
  td, rc = adopted
  plan = projection(td, rc)
  predicate = Comparison(ColumnRef("s", "raw_key"), "=", Literal("key"))
  if operation == "filter":
    plan.where = predicate
  elif operation == "nested_filter":
    plan.where = predicate
    plan = LogicalSelect(from_=SubquerySource(plan, "f"), select_list=[
      SelectItem(ColumnRef("f", item.alias), item.alias) for item in plan.select_list])
  elif operation == "join":
    plan.joins.append(Join("s", SourceTable("rawcore", "other", "j"), Literal(True)))
  elif operation == "group":
    plan.group_by.append(ColumnRef("s", "raw_key"))
  elif operation == "distinct":
    plan.distinct = True
  elif operation == "union":
    plan = LogicalUnion([plan, plan])
  elif operation == "aggregate":
    plan.select_list.append(SelectItem(FuncCall("COUNT", [ColumnRef("s", "raw_key")]), "n"))
  else:
    plan.select_list.append(SelectItem(RawSql("opaque"), "n"))
  with pytest.raises(ValidationError, match="completeness|unfiltered"):
    resolve_bizcore_delete_contract(td, plan=plan)


@pytest.mark.parametrize("mode", ["missing", "constant", "wrong_lineage", "inactive_source"])
def test_authoritative_default_marker_does_not_require_target_lineage(adopted, mode):
  td, rc = adopted
  flag = td.target_columns.get(target_column_name="is_default_member")
  plan = projection(td, rc)
  if mode == "missing":
    flag.active = False
    flag.save()
    plan = projection(td, rc)
  elif mode == "constant":
    next(item for item in plan.select_list if item.alias == flag.target_column_name).expr = Literal(False)
  elif mode == "wrong_lineage":
    next(item for item in plan.select_list if item.alias == flag.target_column_name).expr = ColumnRef("s", "inferred_member")
  else:
    rc.target_columns.filter(system_role="default_member").update(active=False)
  if mode == "inactive_source":
    contract = resolve_bizcore_delete_contract(td, plan=plan)
    assert contract.source_complete
    assert contract.snapshot_guard_column is None
    assert contract.source_plan is plan
    plan.where = Comparison(ColumnRef("s", "default_member"), "=", Literal(False))
    with pytest.raises(ValidationError, match="default_member"):
      resolve_bizcore_delete_contract(td, plan=plan)
  else:
    contract = resolve_bizcore_delete_contract(td, plan=plan)
    assert contract.protected_flags == ()

    assert contract.snapshot_guard_column not in {item.alias for item in plan.select_list}
    assert contract.source_plan.select_list[-1].alias == contract.snapshot_guard_column


def test_plain_single_source_subquery_preserves_completeness(adopted):
  td, rc = adopted
  inner = projection(td, rc)
  plan = LogicalSelect(from_=SubquerySource(inner, "q"), select_list=[
    SelectItem(ColumnRef("q", item.alias), item.alias) for item in inner.select_list])
  assert resolve_bizcore_delete_contract(td, plan=plan).source_complete


def test_changed_identity_type_rejected(adopted):
  td, rc = adopted
  td.target_columns.filter(system_role="surrogate_key").update(max_length=12)
  with pytest.raises(ValidationError, match="authoritative identity"):
    resolve_bizcore_delete_contract(td, plan=projection(td, rc))


def test_composite_bk_requires_all_components(adopted):
  td, rc = adopted
  td.target_columns.filter(system_role="surrogate_key").update(active=False)
  tenant = add_column(rc, "tenant", "STRING", "business_key", True)
  map_column(td, rc.target_columns.get(target_column_name="customer"), "customer", "business_key")
  with pytest.raises(ValidationError, match="authoritative identity"):
    resolve_bizcore_delete_contract(td, plan=projection(td, rc))
  map_column(td, tenant, "tenant", "business_key")
  assert resolve_bizcore_delete_contract(td, plan=projection(td, rc)).source_complete


def test_calendar_authoritative_source_needs_no_member_flags():
  cal = dataset("bizcore", "bc_delete_calendar", is_system_managed=True, biz_entity_role="dimension")
  CalendarDefinition.objects.create(name="Delete test calendar", generated_dataset=cal)
  td = dataset("bizcore", "bc_delete_dates", incremental_strategy="merge")
  connect(td, cal)
  map_column(td, add_column(cal, "calendar_date", "DATE", "business_key", True), "date_key", "business_key")
  assert resolve_bizcore_delete_contract(td, plan=projection(td, cal)).protected_flags == ()


def test_serving_and_semantic_relationship_preserve_delete_contract(adopted):
  td, rc = adopted
  serving = dataset("serving", "Delete Dimension")
  fact = dataset("serving", "Delete Fact")
  connect(serving, td)
  assert resolve_bizcore_delete_contract(td, plan=projection(td, rc)).source_complete
  dim = SemanticDimension.objects.create(name="Delete Dimension", source_dataset=serving)
  model = SemanticModel.objects.create(name="Delete Model", fact_dataset=fact)
  SemanticRelationship.objects.create(semantic_model=model, dimension=dim, cardinality="n_to_1")
  assert resolve_bizcore_delete_contract(td, plan=projection(td, rc)).source_complete


def test_mismatched_input_and_projection_rejected(adopted):
  td, rc = adopted
  plan = projection(td, rc)
  plan.from_.name = "other_table"
  with pytest.raises(ValidationError, match="authoritative source table"):
    resolve_bizcore_delete_contract(td, plan=plan)


def test_generated_sk_uses_complete_source_bk(adopted, monkeypatch):
  from metadata.generation.hashing import build_surrogate_expression
  td, rc = adopted
  td.target_columns.filter(system_role="surrogate_key").update(active=False)
  map_column(td, rc.target_columns.get(target_column_name="customer"), "customer", "business_key")
  sk = add_column(td, "generated_key", "STRING", "surrogate_key", True)
  schema = td.target_schema
  TargetColumn.objects.filter(pk=sk.pk).update(surrogate_expression=build_surrogate_expression(
    ["customer"], "", schema.surrogate_key_null_token,
    schema.surrogate_key_pair_separator, schema.surrogate_key_component_separator,
  ))
  monkeypatch.setenv("ELEVATA_PEPPER", "test-pepper")
  assert resolve_bizcore_delete_contract(td).source_complete


@pytest.mark.parametrize("include_inferred", [True, False])
def test_inferred_marker_is_not_required_for_delete(adopted, include_inferred):
  td, rc = adopted
  if not include_inferred:
    td.target_columns.filter(target_column_name="is_inferred_member").update(active=False)
    rc.target_columns.filter(system_role="inferred_member").update(active=False)
  contract = resolve_bizcore_delete_contract(td, plan=projection(td, rc))
  assert contract.protected_flags == ()

  assert contract.snapshot_guard_column


@pytest.mark.parametrize("nested", [False, True])
def test_default_exclusion_without_target_marker(adopted, nested):
  td, rc = adopted
  td.target_columns.filter(target_column_name="is_default_member").update(active=False)
  plan = projection(td, rc)
  if nested:
    plan.select_list.append(SelectItem(ColumnRef("s", "default_member"), "renamed_flag"))
    plan = LogicalSelect(from_=SubquerySource(plan, "f"), select_list=[
      SelectItem(ColumnRef("f", item.alias), item.alias)
      for item in plan.select_list if item.alias != "renamed_flag"],
      where=Comparison(ColumnRef("f", "renamed_flag"), "=", Literal(False)))
  else:
    plan.where = Comparison(ColumnRef("s", "default_member"), "=", Literal(False))
  contract = resolve_bizcore_delete_contract(td, plan=plan)

  assert contract.protected_flags == ()
  assert contract.source_plan.where == plan.where
  assert contract.snapshot_guard_column not in {item.alias for item in plan.select_list}
  assert contract.source_plan.select_list[-1].alias == contract.snapshot_guard_column
  if nested:
    assert contract.source_plan.from_.select.select_list[-1].alias == contract.snapshot_guard_column


@pytest.mark.parametrize("mode", ["other", "mixed", "true", "fake", "numeric"])
def test_only_proven_default_exclusion_is_allowed(adopted, mode):
  td, rc = adopted
  plan = projection(td, rc)
  predicate = Comparison(ColumnRef("s", "default_member"), "=", Literal(False))
  if mode == "other":
    predicate = Comparison(ColumnRef("s", "inferred_member"), "=", Literal(False))
  elif mode == "mixed":
    predicate = BooleanOp("AND", [predicate, Comparison(ColumnRef("s", "raw_key"), "=", Literal("x"))])
  elif mode == "true":
    predicate = Comparison(ColumnRef("s", "default_member"), "=", Literal(True))
  elif mode == "numeric":
    predicate = Comparison(ColumnRef("s", "default_member"), "=", Literal(0))
  elif mode == "fake":
    plan.select_list.append(SelectItem(Literal(False), "fake_flag"))
    plan = LogicalSelect(from_=SubquerySource(plan, "f"), select_list=[
      SelectItem(ColumnRef("f", item.alias), item.alias)
      for item in plan.select_list if item.alias != "fake_flag"])
    predicate = Comparison(ColumnRef("f", "fake_flag"), "=", Literal(False))
  plan.where = predicate
  with pytest.raises(ValidationError, match="unfiltered"):
    resolve_bizcore_delete_contract(td, plan=plan)


def test_guard_alias_avoids_case_insensitive_collision(adopted):
  td, rc = adopted
  plan = projection(td, rc)
  plan.select_list.append(SelectItem(Literal(7), "ELEVATA_MERGE_DEFAULT_STATUS"))
  contract = resolve_bizcore_delete_contract(td, plan=plan)
  assert contract.snapshot_guard_column == "elevata_merge_default_status_"
  assert len(contract.source_plan.select_list) == len(plan.select_list) + 1


@pytest.mark.parametrize("delete_missing", [False, True])
def test_bizcore_load_plan_and_preview_use_full_source(adopted, delete_missing):
  from metadata.generation.validators import validate_incremental_target_dataset
  from metadata.rendering.dialects.mssql import MssqlDialect
  from metadata.rendering.load_planner import build_load_plan
  from metadata.rendering.load_sql import render_load_sql_for_target
  from metadata.services.bizcore_merge_runtime import prepare_bizcore_merge
  from metadata.services.atomic_merge import render_atomic_merge_preview

  td, _ = adopted
  td.handle_deletes = delete_missing
  td.save(update_fields=["handle_deletes"])
  assert validate_incremental_target_dataset(td) == []
  load = build_load_plan(td)
  assert load.mode == "merge"
  assert load.handle_deletes is delete_missing
  dialect = MssqlDialect()
  source, plan = prepare_bizcore_merge(td, dialect)
  assert "rc_delete_contract" in source
  assert "DELTA_CUTOFF" not in source
  assert plan.match_keys == ("customer_key",)
  assert plan.delete_missing is delete_missing
  assert bool(plan.snapshot_guard_column) is delete_missing
  preview = render_atomic_merge_preview(dialect=dialect, plan=plan)
  assert plan.merge_sql in preview
  assert "Identity Validation" in preview
  assert ("Delete Safety Validation" in preview) is delete_missing
  assert ("WHEN NOT MATCHED BY SOURCE" in plan.merge_sql.upper()) is delete_missing
  assert "Merge Execution" in render_load_sql_for_target(td, dialect)
  from metadata.rendering.sql_service import render_merge_sql
  design = render_merge_sql(td, dialect, presentation=True)
  assert "Design preview only" in design
  assert "rc_delete_contract" in design
  assert plan.snapshot_sql not in design
  assert "Identity Validation" not in design
  assert ("WHEN NOT MATCHED BY SOURCE" in design.upper()) is delete_missing
  if plan.snapshot_guard_column:
    assert plan.snapshot_guard_column not in design



def test_bizcore_invalid_identity_does_not_fall_back(adopted):
  from metadata.generation.validators import validate_incremental_target_dataset
  from metadata.rendering.dialects.mssql import MssqlDialect
  from metadata.rendering.load_planner import build_load_plan
  from metadata.rendering.load_sql import render_load_sql_for_target

  td, _ = adopted
  td.target_columns.filter(system_role="surrogate_key").update(system_role="")
  assert build_load_plan(td).mode == "merge"
  assert validate_incremental_target_dataset(td)
  with pytest.raises(ValidationError, match="qualified Surrogate Key"):
    render_load_sql_for_target(td, MssqlDialect())


def test_bizcore_approved_full_rebuild_preserves_strategy(adopted):
  from metadata.management.commands.elevata_load import _apply_execution_impact_to_load_plan
  from metadata.rendering.load_planner import build_load_plan
  td, _ = adopted
  td.handle_deletes = True
  configured = build_load_plan(td)
  effective = _apply_execution_impact_to_load_plan(td=td, load_plan=configured, impact_decision="FULL_REBUILD")
  assert effective.mode == "full" and not effective.handle_deletes
  assert configured.mode == "merge" and configured.handle_deletes
  assert td.incremental_strategy == "merge"


@pytest.mark.parametrize("delete_missing", [False, True])
def test_equivalent_adopted_identity_uses_operation_safety(adopted, delete_missing):
  from metadata.rendering.dialects.mssql import MssqlDialect
  from metadata.services.bizcore_merge_runtime import prepare_bizcore_merge
  from metadata.services.atomic_merge import render_atomic_merge_preview

  td, rc = adopted
  map_column(td, rc.target_columns.get(system_role="business_key"), "customer_id", "business_key")
  td.handle_deletes = delete_missing
  td.save(update_fields=["handle_deletes"])
  dialect = MssqlDialect()
  _, plan = prepare_bizcore_merge(td, dialect)
  assert plan.match_keys == ("customer_key",)
  assert plan.alternate_identity_keys == (("customer_id",),)
  assert set(plan.immutable_columns) == {"customer_id", "customer_key"}
  assert plan.validate_identity_consistency is False
  preview = render_atomic_merge_preview(dialect=dialect, plan=plan)
  assert preview.count("contains NULL or duplicate keys") == 4
  assert "Merge identity changed" not in preview
  assert "not validated" in preview
  assert ("Delete Safety Validation" in preview) is delete_missing


@pytest.mark.parametrize("layer", ["rawcore", "bizcore"])
@pytest.mark.parametrize("strategy", ["full", "merge", "append", "snapshot", "historize"])
@pytest.mark.parametrize("enabled", [False, True])
def test_merge_delete_authoring_visibility(layer, strategy, enabled):
  from generic import GenericCRUDView
  td = dataset(layer, f"{layer}_delete_visibility", incremental_strategy=strategy,
    handle_deletes=enabled)
  view = GenericCRUDView()
  view.model = TargetDataset
  assert ("handle_deletes" not in view.get_schema_hidden_fields(td)) is (strategy == "merge")
  td.materialization_type = "view"
  assert "handle_deletes" in view.get_schema_hidden_fields(td)


@pytest.mark.parametrize("layer", ["raw", "stage", "serving"])
def test_delete_policy_hidden_in_other_layers(layer):
  from generic import GenericCRUDView
  td = dataset(layer, f"{layer}_delete_visibility", incremental_strategy="merge", handle_deletes=True)
  view = GenericCRUDView()
  view.model = TargetDataset
  assert "handle_deletes" in view.get_schema_hidden_fields(td)


def _delete_authoring_form(td, strategy, **extra):
  from django.forms import modelform_factory
  from generic import GenericCRUDView
  from metadata.forms import TargetDatasetForm
  form_class = modelform_factory(TargetDataset, form=TargetDatasetForm, fields=(
    "target_schema", "target_dataset_name", "incremental_strategy", "materialization_type",
    "active", "handle_deletes",
  ))
  data = {"target_schema": str(td.target_schema_id), "target_dataset_name": td.target_dataset_name,
    "incremental_strategy": strategy, "materialization_type": "table", "active": "on", **extra}
  view = GenericCRUDView()
  view.model = TargetDataset
  form = form_class(data=data, instance=td)
  view.apply_system_managed_locking(form, td)
  return form


@pytest.mark.parametrize("layer", ["rawcore", "bizcore"])
@pytest.mark.parametrize("enabled", [False, True])
def test_delete_policy_survives_full_strategy(layer, enabled, monkeypatch):
  from metadata.services import bizcore_merge_runtime
  td = dataset(layer, f"{layer}_delete_transition", incremental_strategy="merge", handle_deletes=enabled)
  def reject_unexpected_validation(*args, **kwargs):
    pytest.fail("A dormant delete policy must not trigger Bizcore contract validation")
  monkeypatch.setattr(bizcore_merge_runtime, "resolve_bizcore_load_contract", reject_unexpected_validation)
  form = _delete_authoring_form(td, "full")
  assert "handle_deletes" not in form.fields
  assert form.is_valid(), form.errors
  saved = form.save()
  saved.refresh_from_db()
  assert saved.handle_deletes is enabled
  assert saved.incremental_strategy == "full"

  monkeypatch.setattr(bizcore_merge_runtime, "resolve_bizcore_load_contract", lambda *a, **kw: None)
  restored = _delete_authoring_form(saved, "merge")
  assert "handle_deletes" in restored.fields
  assert restored.is_valid(), restored.errors
  saved = restored.save()
  saved.refresh_from_db()
  assert saved.handle_deletes is enabled
  assert saved.incremental_strategy == "merge"


def test_invalid_reactivated_bizcore_delete_policy_can_be_disabled(adopted, monkeypatch):
  from metadata.services import bizcore_merge_runtime
  td, _ = adopted
  td.incremental_strategy = "full"
  td.handle_deletes = True
  td.save(update_fields=["incremental_strategy", "handle_deletes"])
  def reject(*args, **kwargs):
    raise ValidationError("Delete source is not complete.")
  monkeypatch.setattr(bizcore_merge_runtime, "resolve_bizcore_load_contract", reject)
  form = _delete_authoring_form(td, "merge")
  assert not form.is_valid()
  assert "Delete source is not complete." in form.errors["handle_deletes"]
  marker = form.add_initial_prefix("handle_deletes")
  assert marker in str(form["handle_deletes"])
  td.refresh_from_db()
  assert td.incremental_strategy == "full" and td.handle_deletes

  # An unchecked checkbox is now an explicit edit, not an omitted field.
  retry = _delete_authoring_form(td, "merge", **{marker: "True"})
  assert retry.is_valid(), retry.errors
  saved = retry.save()
  saved.refresh_from_db()
  assert saved.incremental_strategy == "merge" and not saved.handle_deletes


def test_bizcore_delete_context_excludes_managed_and_view(adopted):
  from metadata.services.bizcore_merge_runtime import is_bizcore_delete_context
  td, _ = adopted
  assert is_bizcore_delete_context(td)
  td.is_system_managed = True
  assert not is_bizcore_delete_context(td)
  td.is_system_managed = False
  td.materialization_type = "view"
  assert not is_bizcore_delete_context(td)
