"""
elevata - Metadata-driven Data Platform Framework
Copyright © 2026 Ilona Tag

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

from io import StringIO

import pytest

from metadata.generation.target_generation_control import (
  build_target_generation_approval,
  build_target_generation_review,
)
from metadata.generation.target_generation_plan import (
  render_target_generation_plan_json,
)
from metadata.generation.target_generation_service import (
  TargetGenerationService,
)
from metadata.management.commands import generate_targets as command_module
from metadata.models import (
  SourceColumn,
  SourceDataset,
  System,
  TargetColumn,
  TargetColumnInput,
  TargetDataset,
  TargetDatasetInput,
  TargetSchema,
)


def _target_schema(
  short_name: str,
  *,
  default_historize: bool = False,
  surrogate_keys_enabled: bool = False,
) -> TargetSchema:
  prefix_by_schema = {
    "raw": "raw",
    "stage": "stg",
    "rawcore": "rc",
  }
  schema, _ = TargetSchema.objects.get_or_create(
    short_name=short_name,
    defaults={
      "display_name": short_name.title(),
      "schema_name": short_name,
    },
  )
  schema.display_name = short_name.title()
  schema.schema_name = short_name
  schema.physical_prefix = prefix_by_schema[short_name]
  schema.generate_layer = True
  schema.is_system_managed = True
  schema.default_historize = default_historize
  schema.surrogate_keys_enabled = surrogate_keys_enabled
  schema.incremental_strategy_default = "merge"
  schema.save()
  return schema


def _source_dataset(
  *,
  system_short_name: str,
  dataset_name: str = "Customer",
) -> tuple[SourceDataset, SourceColumn]:
  source_system = System.objects.create(
    short_name=system_short_name,
    name=f"{system_short_name.title()} Source",
    type="db",
    is_source=True,
    is_target=False,
    target_short_name=system_short_name,
    generate_raw_tables=True,
  )
  source_dataset = SourceDataset.objects.create(
    source_system=source_system,
    schema_name="dbo",
    source_dataset_name=dataset_name,
    description="Customer source",
    integrate=True,
    active=True,
    generate_raw_table=True,
  )
  source_column = SourceColumn.objects.create(
    source_dataset=source_dataset,
    source_column_name="customer_id",
    ordinal_position=1,
    datatype="INTEGER",
    nullable=False,
    primary_key_column=True,
    integrate=True,
  )
  SourceColumn.objects.create(
    source_dataset=source_dataset,
    source_column_name="customer_name",
    ordinal_position=2,
    datatype="STRING",
    max_length=100,
    nullable=True,
    primary_key_column=False,
    integrate=True,
  )
  return source_dataset, source_column


def _target_counts() -> tuple[int, int, int, int]:
  return (
    TargetDataset.objects.count(),
    TargetColumn.objects.count(),
    TargetDatasetInput.objects.count(),
    TargetColumnInput.objects.count(),
  )


def _action_payloads(plan, action_type: str) -> list[dict]:
  return [
    action.to_dict()
    for action in plan.actions
    if action.action_type == action_type
  ]


@pytest.mark.django_db
def test_build_plan_is_read_only_and_describes_initial_raw_generation(
  monkeypatch,
) -> None:
  raw_schema = _target_schema("raw")
  source_dataset, _ = _source_dataset(
    system_short_name="plan_read_only",
  )
  service = TargetGenerationService(pepper="test-pepper")
  before_counts = _target_counts()

  def _unexpected_mutation(*args, **kwargs):
    raise AssertionError("Target Generation planning must not persist metadata.")

  for method_name in (
    "_save_instance",
    "_create_instance",
    "_get_or_create_instance",
    "_update_or_create_instance",
    "ensure_hist_dataset_for_rawcore",
  ):
    monkeypatch.setattr(service, method_name, _unexpected_mutation)

  plan = service.build_plan(
    [source_dataset],
    raw_schema,
    reconcile_lifecycle=False,
  )

  assert _target_counts() == before_counts
  assert plan.scope_mode == "schema"
  assert plan.target_schema_short_names == ("raw",)
  assert plan.source_dataset_keys == (
    f"source_dataset:{source_dataset.pk}",
  )
  assert plan.action_counts["CREATE_TARGET_DATASET"] == 1
  assert plan.action_counts["CREATE_TARGET_COLUMN"] >= 2
  assert plan.action_counts["SYNC_TARGET_DATASET_INPUTS"] == 1
  assert plan.action_counts["SYNC_TARGET_COLUMN_INPUTS"] >= 2


@pytest.mark.django_db
def test_build_plan_is_empty_after_stable_raw_apply() -> None:
  raw_schema = _target_schema("raw")
  source_dataset, _ = _source_dataset(
    system_short_name="plan_raw_parity",
  )
  service = TargetGenerationService(pepper="test-pepper")

  initial_plan = service.build_plan(
    [source_dataset],
    raw_schema,
  )
  assert initial_plan.action_count > 0

  service.apply_all_result(
    [source_dataset],
    raw_schema,
  )

  stable_plan = service.build_plan(
    [source_dataset],
    raw_schema,
  )

  assert stable_plan.action_count == 0
  assert stable_plan.actions == ()


@pytest.mark.django_db
def test_build_plan_reports_source_column_change_without_target_mutation() -> None:
  raw_schema = _target_schema("raw")
  source_dataset, source_column = _source_dataset(
    system_short_name="plan_column_change",
  )
  service = TargetGenerationService(pepper="test-pepper")
  service.apply_all_result(
    [source_dataset],
    raw_schema,
  )

  target_column = TargetColumn.objects.get(
    target_dataset__target_schema=raw_schema,
    input_links__source_column=source_column,
  )
  assert target_column.datatype == "INTEGER"
  assert target_column.nullable is False

  source_column.datatype = "STRING"
  source_column.max_length = 40
  source_column.nullable = True
  source_column.save(
    update_fields=[
      "datatype",
      "max_length",
      "nullable",
    ]
  )

  plan = service.build_plan(
    [source_dataset],
    raw_schema,
  )
  updates = _action_payloads(plan, "UPDATE_TARGET_COLUMN")
  matching = [
    action
    for action in updates
    if action["after"]["target_column_name"] == "customer_id"
  ]

  assert len(matching) == 1
  assert matching[0]["before"]["datatype"] == "INTEGER"
  assert matching[0]["after"]["datatype"] == "STRING"
  assert matching[0]["after"]["max_length"] == 40
  assert matching[0]["after"]["nullable"] is True

  target_column.refresh_from_db()
  assert target_column.datatype == "INTEGER"
  assert target_column.max_length is None
  assert target_column.nullable is False


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("integrate_columns", [True, False])
def test_build_plan_is_empty_after_stable_rawcore_history_apply(integrate_columns) -> None:
  raw_schema = _target_schema("raw")
  stage_schema = _target_schema(
    "stage",
    surrogate_keys_enabled=True,
  )
  rawcore_schema = _target_schema(
    "rawcore",
    default_historize=True,
    surrogate_keys_enabled=True,
  )
  source_dataset, _ = _source_dataset(
    system_short_name="plan_hist_parity",
  )
  if not integrate_columns:
    SourceColumn.objects.filter(source_dataset=source_dataset, primary_key_column=False).update(integrate=False)
  service = TargetGenerationService(pepper="test-pepper")

  service.apply_all_result([source_dataset], raw_schema)
  service.apply_all_result([source_dataset], stage_schema)

  initial_plan = service.build_plan(
    [source_dataset],
    rawcore_schema,
  )
  assert initial_plan.action_count > 0
  assert any(
    action.effect_origin == "HISTORY_COMPANION"
    for action in initial_plan.actions
  )
  before_counts = _target_counts()

  repeated_plan = service.build_plan(
    [source_dataset],
    rawcore_schema,
  )
  assert repeated_plan.plan_fingerprint == initial_plan.plan_fingerprint
  assert _target_counts() == before_counts

  result = service.apply_plan(initial_plan)
  assert result.converged is True
  assert result.residual_action_count == 0

  base = TargetDataset.objects.exclude(incremental_strategy="historize").get(
    target_schema=rawcore_schema,
    lineage_key=service.build_lineage_key_for_bucket(rawcore_schema, [source_dataset]),
  )
  columns = list(base.target_columns.order_by("ordinal_position"))
  assert [column.ordinal_position for column in columns] == list(range(1, len(columns) + 1))
  planned_columns = {
    action.to_dict()["after"]["target_column_name"]:
      action.to_dict()["after"]["ordinal_position"]
    for action in initial_plan.actions
    if action.action_type == "CREATE_TARGET_COLUMN"
    and action.effect_origin != "HISTORY_COMPANION"
  }
  assert planned_columns == {
    column.target_column_name: column.ordinal_position for column in columns
  }
  stable_plan = service.build_plan([source_dataset], rawcore_schema)
  assert stable_plan.action_count == 0


@pytest.mark.django_db
def test_build_plan_describes_lifecycle_retirement_without_applying_it() -> None:
  stage_schema = _target_schema("stage")
  source_dataset, _ = _source_dataset(
    system_short_name="plan_lifecycle",
  )
  service = TargetGenerationService(pepper="test-pepper")
  service.apply_all_result(
    [source_dataset],
    stage_schema,
    reconcile_lifecycle=True,
  )
  generated = TargetDataset.objects.get(
    target_schema=stage_schema,
    lineage_key=service.build_lineage_key_for_bucket(
      stage_schema,
      [source_dataset],
    ),
  )

  plan = service.build_plan(
    [],
    stage_schema,
    reconcile_lifecycle=True,
  )
  retire_actions = _action_payloads(plan, "RETIRE_TARGET_DATASET")

  assert len(retire_actions) == 1
  assert retire_actions[0]["effect_origin"] == "GENERATED_LIFECYCLE"
  assert retire_actions[0]["before"]["active"] is True
  assert retire_actions[0]["after"]["active"] is False
  assert retire_actions[0]["after"]["retired_at_state"] == "set"

  generated.refresh_from_db()
  assert generated.active is True
  assert generated.retired_at is None


@pytest.mark.django_db
def test_generate_targets_command_dry_run_matches_plan_without_mutation(
  monkeypatch,
) -> None:
  """Verify command dry-run renders the exact read-only planner result."""
  raw_schema = _target_schema("raw")
  source_dataset, _ = _source_dataset(
    system_short_name="command_dry_run",
  )
  service = TargetGenerationService(pepper="test-pepper")
  expected_plan = service.build_plan(
    [source_dataset],
    raw_schema,
    reconcile_lifecycle=True,
  )
  before_counts = _target_counts()

  monkeypatch.setattr(
    command_module,
    "get_runtime_pepper",
    lambda: "test-pepper",
  )

  stdout = StringIO()
  command = command_module.Command(stdout=stdout, no_color=True)
  command.handle(
    actor_id=None,
    schema_short_name="raw",
    dry_run=True,
  )

  assert _target_counts() == before_counts
  assert render_target_generation_plan_json(expected_plan) in stdout.getvalue()
  assert TargetDataset.objects.count() == 0
  assert TargetColumn.objects.count() == 0
  assert TargetDatasetInput.objects.count() == 0
  assert TargetColumnInput.objects.count() == 0


@pytest.mark.django_db(transaction=True)
def test_guarded_apply_consumes_exact_raw_plan_after_signal_completion() -> None:
  """Verify guarded apply consumes the reviewed plan and reaches parity."""
  raw_schema = _target_schema("raw")
  source_dataset, _ = _source_dataset(
    system_short_name="guarded_apply_raw",
  )
  service = TargetGenerationService(pepper="test-pepper")
  plan = service.build_plan(
    [source_dataset],
    raw_schema,
    reconcile_lifecycle=True,
  )

  result = service.apply_plan(plan)

  assert result.plan_fingerprint == plan.plan_fingerprint
  assert result.generation_review_fingerprint == (
    build_target_generation_review(plan).review_fingerprint
  )
  assert result.generation_approval_id is None
  assert result.planned_action_count == plan.action_count
  assert result.consumed_action_count == plan.action_count
  assert result.residual_action_count == 0
  assert result.converged is True
  assert result.target_metadata_fingerprint_before == (
    plan.target_metadata_fingerprint
  )
  assert result.target_metadata_fingerprint_after != (
    plan.target_metadata_fingerprint
  )
  assert TargetDataset.objects.filter(target_schema=raw_schema).exists()


@pytest.mark.django_db(transaction=True)
def test_guarded_apply_records_exact_generation_approval_evidence() -> None:
  """Verify guarded metadata mutation records its distinct approval binding."""
  raw_schema = _target_schema("raw")
  source_dataset, _ = _source_dataset(
    system_short_name="guarded_apply_approved_raw",
  )
  service = TargetGenerationService(pepper="test-pepper")
  plan = service.build_plan(
    [source_dataset],
    raw_schema,
    reconcile_lifecycle=True,
  )
  review = build_target_generation_review(plan)
  approval = build_target_generation_approval(
    review=review,
    decided_by="Ilona Tag",
    decided_at="2026-07-30T17:30:00Z",
  )

  result = service.apply_plan(
    plan,
    approval=approval,
    require_approval=True,
  )

  assert result.converged is True
  assert result.generation_review_fingerprint == review.review_fingerprint
  assert result.generation_approval_id == approval.approval_id


@pytest.mark.django_db(transaction=True)
def test_guarded_apply_rejects_source_metadata_drift() -> None:
  """Verify a reviewed plan cannot be applied after Source Metadata changes."""
  from metadata.generation.target_generation_guarded_apply import (
    TargetGenerationPlanDriftError,
  )

  raw_schema = _target_schema("raw")
  source_dataset, source_column = _source_dataset(
    system_short_name="guarded_source_drift",
  )
  service = TargetGenerationService(pepper="test-pepper")
  plan = service.build_plan(
    [source_dataset],
    raw_schema,
    reconcile_lifecycle=True,
  )

  source_column.datatype = "STRING"
  source_column.max_length = 30
  source_column.save(update_fields=["datatype", "max_length"])

  with pytest.raises(
    TargetGenerationPlanDriftError,
    match="source metadata",
  ):
    service.apply_plan(plan)

  assert TargetDataset.objects.filter(target_schema=raw_schema).count() == 0


@pytest.mark.django_db(transaction=True)
def test_guarded_apply_rejects_target_metadata_drift() -> None:
  """Verify a reviewed plan cannot be applied after Target Metadata changes."""
  from metadata.generation.target_generation_guarded_apply import (
    TargetGenerationPlanDriftError,
  )

  raw_schema = _target_schema("raw")
  source_dataset, _ = _source_dataset(
    system_short_name="guarded_target_drift",
  )
  service = TargetGenerationService(pepper="test-pepper")
  plan = service.build_plan(
    [source_dataset],
    raw_schema,
    reconcile_lifecycle=True,
  )

  TargetDataset.objects.create(
    target_schema=raw_schema,
    target_dataset_name="manual_drift",
  )

  with pytest.raises(
    TargetGenerationPlanDriftError,
    match="target metadata",
  ):
    service.apply_plan(plan)

  assert not TargetDataset.objects.filter(
    target_schema=raw_schema,
    target_dataset_name__contains="guarded_target_drift",
  ).exists()


@pytest.mark.django_db(transaction=True)
def test_guarded_apply_empty_plan_skips_generation_replay(monkeypatch) -> None:
  """Verify a converged plan does not rebuild stable metadata relationships."""
  raw_schema = _target_schema("raw")
  source_dataset, _ = _source_dataset(
    system_short_name="guarded_empty_plan",
  )
  service = TargetGenerationService(pepper="test-pepper")
  service.apply_all_result(
    [source_dataset],
    raw_schema,
    reconcile_lifecycle=True,
  )
  plan = service.build_plan(
    [source_dataset],
    raw_schema,
    reconcile_lifecycle=True,
  )
  assert plan.action_count == 0
  before_counts = _target_counts()

  def _unexpected_apply(*args, **kwargs):
    raise AssertionError("An empty guarded plan must not replay generation.")

  monkeypatch.setattr(service, "apply_all_result", _unexpected_apply)

  result = service.apply_plan(plan)

  assert result.converged is True
  assert result.planned_action_count == 0
  assert result.processed_dataset_count == 0
  assert result.processed_column_count == 0
  assert _target_counts() == before_counts


@pytest.mark.django_db
@pytest.mark.parametrize("schema_short", ["raw", "stage", "rawcore"])
def test_generation_rejects_empty_integration_without_writes(schema_short):
  schema = _target_schema(schema_short, surrogate_keys_enabled=schema_short == "rawcore")
  source, _ = _source_dataset(system_short_name="empty_guard")
  SourceColumn.objects.filter(source_dataset=source).update(integrate=False)
  service = TargetGenerationService(pepper="test-pepper")
  before = _target_counts()
  with pytest.raises(ValueError, match="No source columns selected for integration"):
    service.build_plan([source], schema)
  with pytest.raises(ValueError, match="No source columns selected for integration"):
    service.apply_all_result([source], schema)
  assert _target_counts() == before


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("problem", ["missing_key", "excluded_key", "partial_key"])
def test_incomplete_rawcore_identity_allows_generation_but_not_execution(problem):
  from metadata.generation.validators import validate_surrogate_key_integrity

  raw = _target_schema("raw")
  stage = _target_schema("stage")
  rawcore = _target_schema("rawcore", surrogate_keys_enabled=True)
  source, key = _source_dataset(system_short_name="key_guard")
  if problem == "missing_key":
    SourceColumn.objects.filter(pk=key.pk).update(primary_key_column=False)
  elif problem == "excluded_key":
    SourceColumn.objects.filter(pk=key.pk).update(integrate=False)
  else:
    SourceColumn.objects.create(
      source_dataset=source, source_column_name="client_id", ordinal_position=3,
      datatype="INTEGER", primary_key_column=True, integrate=False,
    )
  service = TargetGenerationService(pepper="test-pepper")
  service.apply_all_result([source], raw)
  service.apply_all_result([source], stage)
  plan = service.build_plan([source], rawcore)
  assert plan.action_count > 0
  assert service.rawcore_identity_warnings([source], rawcore)
  result = service.apply_plan(plan)
  assert result.converged
  target = TargetDataset.objects.get(
    target_schema=rawcore,
    lineage_key=service.build_lineage_key_for_bucket(rawcore, [source]),
  )
  sk = target.target_columns.get(system_role="surrogate_key")
  assert not sk.surrogate_expression
  assert validate_surrogate_key_integrity(target)

  # The existing source metadata authoring path can complete the key later.
  SourceColumn.objects.filter(pk=key.pk).update(primary_key_column=True, integrate=True)
  if problem == "partial_key":
    SourceColumn.objects.filter(source_dataset=source, source_column_name="client_id").update(integrate=True)
  service.apply_all_result([source], raw)
  service.apply_all_result([source], stage)
  service.apply_all_result([source], rawcore)
  sk.refresh_from_db()
  assert "{expr:customer_id}" in sk.surrogate_expression
  if problem == "partial_key":
    assert "{expr:client_id}" in sk.surrogate_expression
  assert not validate_surrogate_key_integrity(target)
  assert not service.rawcore_identity_warnings([source], rawcore)
  assert service.build_plan([source], rawcore).action_count == 0


@pytest.mark.django_db
def test_source_column_authoring_defaults_new_key_but_respects_exclusion():
  from metadata.forms import SourceColumnForm
  from django.forms import model_to_dict

  source, key = _source_dataset(system_short_name="key_authoring")
  data = model_to_dict(key)
  data.update(source_column_name="new_key", ordinal_position=3, integrate=False)
  form = SourceColumnForm(data)
  assert form.is_valid(), form.errors
  new_key = form.save()
  assert new_key.primary_key_column and new_key.integrate
  data = model_to_dict(new_key)
  data["integrate"] = False
  form = SourceColumnForm(data, instance=new_key)
  assert form.is_valid(), form.errors
  new_key = form.save()
  assert new_key.primary_key_column and not new_key.integrate
  # Re-saving an intentionally excluded key does not silently re-include it.
  form = SourceColumnForm(model_to_dict(new_key), instance=new_key)
  assert form.is_valid(), form.errors
  assert not form.save().integrate
  data.update(primary_key_column=False, integrate=False)
  form = SourceColumnForm(data, instance=new_key)
  assert form.is_valid(), form.errors
  new_key = form.save()
  assert not new_key.primary_key_column and not new_key.integrate
  data.update(primary_key_column=True, integrate=False)
  form = SourceColumnForm(data, instance=new_key)
  assert form.is_valid(), form.errors
  new_key = form.save()
  assert new_key.integrate
  data = model_to_dict(new_key)
  data["primary_key_column"] = False
  form = SourceColumnForm(data, instance=new_key)
  assert form.is_valid(), form.errors
  assert form.save().integrate


@pytest.mark.django_db
def test_empty_integration_reports_existing_renamed_target_and_respects_scope():
  rawcore = _target_schema("rawcore", surrogate_keys_enabled=True)
  source, _ = _source_dataset(system_short_name="empty_renamed", dataset_name="Supplier")
  other, _ = _source_dataset(system_short_name="empty_other")
  service = TargetGenerationService(pepper="test-pepper")
  target = TargetDataset.objects.create(
    target_schema=rawcore,
    target_dataset_name="rc_supplier_renamed",
    lineage_key=service.build_lineage_key_for_bucket(rawcore, [source]),
  )
  SourceColumn.objects.filter(source_dataset=source).update(integrate=False)
  before = _target_counts()
  with pytest.raises(ValueError) as exc:
    service.apply_all_result([other, source], rawcore)
  assert "rawcore.rc_supplier_renamed" in str(exc.value)
  assert "Supplier" in str(exc.value)
  assert _target_counts() == before
  assert service.build_plan([other], rawcore).action_count > 0


@pytest.mark.django_db
def test_fingerprint_batch_reads_preserve_plan_and_reduce_queries(monkeypatch):
  from django.db import connection
  from django.test.utils import CaptureQueriesContext
  from metadata.generation.target_generation_planner import TargetGenerationPlanner

  raw = _target_schema("raw")
  stage = _target_schema("stage", surrogate_keys_enabled=True)
  rawcore = _target_schema("rawcore", default_historize=True, surrogate_keys_enabled=True)
  source, _ = _source_dataset(system_short_name="plan_batch_reads")
  service = TargetGenerationService(pepper="test-pepper")
  for schema in (raw, stage, rawcore):
    service.apply_all_result([source], schema)

  planner = TargetGenerationPlanner(service)
  with CaptureQueriesContext(connection) as batched_queries:
    batched = planner._target_metadata_fingerprint(target_schema=rawcore)
  batched_plan = service.build_plan([source], rawcore)

  def unbatched(self, schemas):
    return list(
      TargetDataset.objects.filter(target_schema__in=schemas)
      .select_related("target_schema", "incremental_source")
      .order_by("target_schema__short_name", "target_dataset_name", "id")
    )

  monkeypatch.setattr(TargetGenerationPlanner, "_fingerprint_datasets", unbatched)
  with CaptureQueriesContext(connection) as unbatched_queries:
    unbatched_fingerprint = planner._target_metadata_fingerprint(target_schema=rawcore)
  unbatched_plan = service.build_plan([source], rawcore)
  assert batched == unbatched_fingerprint
  assert batched_plan.plan_fingerprint == unbatched_plan.plan_fingerprint
  assert batched_plan.actions == unbatched_plan.actions
  assert len(batched_queries) < len(unbatched_queries)


@pytest.mark.django_db
@pytest.mark.parametrize("changed", [False, True])
def test_projection_batch_reads_preserve_plan_and_reduce_queries(monkeypatch, changed):
  from django.db import connection
  from django.test.utils import CaptureQueriesContext
  from metadata.generation.target_generation_planner import TargetGenerationPlanner

  raw = _target_schema("raw")
  stage = _target_schema("stage", surrogate_keys_enabled=True)
  rawcore = _target_schema("rawcore", default_historize=True, surrogate_keys_enabled=True)
  source, _ = _source_dataset(system_short_name="projection_batch")
  for position in range(3, 15):
    SourceColumn.objects.create(
      source_dataset=source, source_column_name=f"attribute_{position}",
      ordinal_position=position, datatype="INTEGER", nullable=True,
      integrate=True,
    )
  service = TargetGenerationService(pepper="test-pepper")
  for schema in (raw, stage, rawcore):
    service.apply_all_result([source], schema)
  if changed:
    SourceColumn.objects.filter(
      source_dataset=source, source_column_name="attribute_3",
    ).update(integrate=False)
  with CaptureQueriesContext(connection) as batched_queries:
    batched = service.build_plan([source], rawcore)

  def unbatched(self, dataset):
    if dataset.pk not in self._projection_column_cache:
      self._projection_column_cache[dataset.pk] = list(
        TargetColumn.objects.filter(target_dataset=dataset)
        .order_by("ordinal_position", "id")
      )
    return self._projection_column_cache[dataset.pk]

  monkeypatch.setattr(TargetGenerationPlanner, "_projection_columns", unbatched)
  with CaptureQueriesContext(connection) as unbatched_queries:
    unbatched_plan = service.build_plan([source], rawcore)
  assert batched.plan_fingerprint == unbatched_plan.plan_fingerprint
  assert batched.actions == unbatched_plan.actions
  assert len(batched_queries) < len(unbatched_queries)


@pytest.mark.parametrize(
  "schema, before_role, after_role, before_expression, after_expression, expected",
  [
    ("raw", "", "business_key", None, None, "NEUTRAL"),
    ("stage", "business_key", "", None, None, "NEUTRAL"),
    ("rawcore", "", "business_key", None, None, "BREAKING"),
    ("rawcore", "business_key", "", None, None, "BREAKING"),
    ("rawcore", "entity_key", "", None, None, "BREAKING"),
    ("rawcore", "surrogate_key", "surrogate_key", "old", "new", "BREAKING"),
    ("rawcore", "surrogate_key", "surrogate_key", "old", None, "BREAKING"),
    ("rawcore", "surrogate_key", "surrogate_key", None, "new", "ADDITIVE"),
    ("rawcore", "row_hash", "row_hash", "old", "new", "BREAKING"),
    ("rawcore", "row_hash", "row_hash", "old", None, "BREAKING"),
    ("rawcore", "row_hash", "row_hash", "same", "same", "NEUTRAL"),
    ("rawcore", "", "", None, None, "NEUTRAL"),
  ],
)
def test_generated_identity_column_update_classification(
  schema, before_role, after_role, before_expression, after_expression, expected,
):
  from metadata.generation.target_generation_planner import TargetGenerationPlanner

  planner = TargetGenerationPlanner(TargetGenerationService(pepper="test-pepper"))
  before = {
    "target_column_name": "test_column",
    "datatype": "STRING",
    "nullable": False,
    "active": True,
    "system_role": before_role,
    "surrogate_expression": before_expression,
  }
  after = dict(before, system_role=after_role, surrogate_expression=after_expression)
  assert planner._column_update_classification(
    before, after, schema_short_name=schema,
  ) == expected


@pytest.mark.django_db(transaction=True)
def test_rawcore_composite_key_evolution_requires_generation_approval(tmp_path):
  from metadata.generation.target_generation_control import TargetGenerationApprovalStore
  from metadata.generation.target_generation_operations import (
    TargetGenerationOperationsError,
    apply_target_generation_operations_plan,
    build_target_generation_operations_context,
    create_target_generation_operations_approval,
  )

  raw = _target_schema("raw")
  stage = _target_schema("stage")
  rawcore = _target_schema("rawcore", default_historize=True, surrogate_keys_enabled=True)
  source, _ = _source_dataset(system_short_name="identity_evolution")
  SourceColumn.objects.create(
    source_dataset=source, source_column_name="customer_region", ordinal_position=3,
    datatype="STRING", max_length=50, nullable=True, integrate=True,
  )
  service = TargetGenerationService(pepper="test-pepper")
  for schema in (raw, stage, rawcore):
    plan = service.build_plan([source], schema, reconcile_lifecycle=True)
    assert not build_target_generation_review(plan).has_breaking_changes
    assert service.apply_plan(plan).converged

  SourceColumn.objects.filter(source_dataset=source, source_column_name="customer_name").update(
    primary_key_column=True,
  )
  for schema in (raw, stage):
    plan = service.build_plan([source], schema, reconcile_lifecycle=True)
    updates = _action_payloads(plan, "UPDATE_TARGET_COLUMN")
    assert len(updates) == 1
    assert updates[0]["after"]["system_role"] == "business_key"
    assert updates[0]["change_classification"] == "NEUTRAL"
    assert not build_target_generation_review(plan).has_breaking_changes
    assert service.apply_plan(plan).converged

  store = TargetGenerationApprovalStore(tmp_path)
  context = build_target_generation_operations_context(
    "rawcore", approval_store=store, service=service,
  )
  breaking = [
    action for action in _action_payloads(context.plan, "UPDATE_TARGET_COLUMN")
    if action["change_classification"] == "BREAKING"
  ]
  assert len(breaking) == 4
  assert sorted(action["after"]["system_role"] for action in breaking) == [
    "business_key", "business_key", "row_hash", "surrogate_key",
  ]
  key_updates = [action for action in breaking if action["after"]["system_role"] == "business_key"]
  assert {action["effect_origin"] for action in key_updates} == {"DIRECT", "HISTORY_COMPANION"}
  sk = next(action for action in breaking if action["after"]["system_role"] == "surrogate_key")
  row_hash = next(action for action in breaking if action["after"]["system_role"] == "row_hash")
  assert "{expr:customer_id}" in sk["after"]["surrogate_expression"]
  assert "{expr:customer_name}" in sk["after"]["surrogate_expression"]
  assert "{expr:customer_name}" in row_hash["before"]["surrogate_expression"]
  assert "{expr:customer_name}" not in row_hash["after"]["surrogate_expression"]
  assert "{expr:customer_region}" in row_hash["after"]["surrogate_expression"]
  assert context.approval_required and not context.can_apply

  fingerprint = context.review.review_fingerprint
  with pytest.raises(TargetGenerationOperationsError, match="matching Generation Approval is required"):
    apply_target_generation_operations_plan(
      "rawcore", expected_review_fingerprint=fingerprint,
      approval_store=store, service=service,
    )
  unchanged = build_target_generation_operations_context(
    "rawcore", approval_store=store, service=service,
  )
  assert unchanged.plan.plan_fingerprint == context.plan.plan_fingerprint

  approved = create_target_generation_operations_approval(
    "rawcore", expected_review_fingerprint=fingerprint, approved_by="reviewer",
    approval_store=store, service=service,
  )
  result = apply_target_generation_operations_plan(
    "rawcore", expected_review_fingerprint=fingerprint,
    approval_store=store, service=service,
  )
  assert result.apply_result.generation_approval_id == approved.artifact.approval_id
  assert result.apply_result.converged
  assert result.residual_context.plan.action_count == 0

  # Reversing the source declaration must clear the generated BK role in
  # every layer, and restore the original identity/change-detection expressions.
  SourceColumn.objects.filter(source_dataset=source, source_column_name="customer_name").update(
    primary_key_column=False,
  )
  for schema in (raw, stage):
    plan = service.build_plan([source], schema, reconcile_lifecycle=True)
    updates = _action_payloads(plan, "UPDATE_TARGET_COLUMN")
    assert len(updates) == 1
    assert updates[0]["before"]["system_role"] == "business_key"
    assert updates[0]["after"]["system_role"] == ""
    assert updates[0]["after"]["active"] is True
    assert updates[0]["change_classification"] == "NEUTRAL"
    assert service.apply_plan(plan).converged
    assert service.build_plan([source], schema, reconcile_lifecycle=True).action_count == 0

  reverse = build_target_generation_operations_context(
    "rawcore", approval_store=store, service=service,
  )
  updates = _action_payloads(reverse.plan, "UPDATE_TARGET_COLUMN")
  assert len(updates) == 4
  assert all(action["change_classification"] == "BREAKING" for action in updates)
  removals = [action for action in updates if action["before"]["system_role"] == "business_key"]
  assert {action["effect_origin"] for action in removals} == {"DIRECT", "HISTORY_COMPANION"}
  assert all(action["after"]["system_role"] == "" and action["after"]["active"] for action in removals)
  reverse_sk = next(action for action in updates if action["after"]["system_role"] == "surrogate_key")
  reverse_hash = next(action for action in updates if action["after"]["system_role"] == "row_hash")
  assert reverse_sk["after"]["surrogate_expression"] == sk["before"]["surrogate_expression"]
  assert reverse_hash["after"]["surrogate_expression"] == row_hash["before"]["surrogate_expression"]
  assert reverse.approval_required and not reverse.can_apply
  with pytest.raises(TargetGenerationOperationsError, match="matching Generation Approval is required"):
    apply_target_generation_operations_plan(
      "rawcore", expected_review_fingerprint=reverse.review.review_fingerprint,
      approval_store=store, service=service,
    )
  create_target_generation_operations_approval(
    "rawcore", expected_review_fingerprint=reverse.review.review_fingerprint,
    approved_by="reviewer", approval_store=store, service=service,
  )
  restored = apply_target_generation_operations_plan(
    "rawcore", expected_review_fingerprint=reverse.review.review_fingerprint,
    approval_store=store, service=service,
  )
  assert restored.apply_result.converged
  assert restored.residual_context.plan.action_count == 0
  for schema in (raw, stage, rawcore):
    assert service.build_plan([source], schema, reconcile_lifecycle=True).action_count == 0
