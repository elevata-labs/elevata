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

from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from django.urls import NoReverseMatch, reverse

from metadata.models import ConsumerKeyMapping, TargetColumn, TargetDataset, TargetSchema
from metadata.promotion.approval import build_environment_promotion_approval
from metadata.promotion.apply import apply_environment_promotion_plan
from metadata.promotion.planner import _consumer_key_mapping_transition_issues, build_environment_promotion_plan
from metadata.promotion.record_store import EnvironmentPromotionRecordStore
from metadata.promotion.release import ArchitectureReleaseBundle
from metadata.promotion.release_validation import _validate_semantic_transport_graph
from metadata.promotion.snapshot_builder import build_environment_metadata_snapshot


def item(model, key, **fields):
  return SimpleNamespace(model_name=model, object_key=key, fields=fields)


def mapping(key, owner):
  return item("ConsumerKeyMapping", key, owner_column=owner)


def transition(desired, current, aliases=None):
  return _consumer_key_mapping_transition_issues(
    desired_objects={obj.object_key: obj for obj in desired},
    current_objects={obj.object_key: obj for obj in current},
    aliases=aliases or {},
  )


def test_mapping_owner_rename_is_not_reassignment():
  assert not transition([mapping("mapping", "new-owner")], [mapping("mapping", "old-owner")],
    {"old-owner": "new-owner"})


def test_promotion_rejects_rebinding_mapping_or_claiming_occupied_owner():
  issues = transition([mapping("mapping", "new-owner")], [mapping("mapping", "old-owner")])
  assert [issue.code for issue in issues] == ["consumer_key_mapping_owner_changed"]
  issues = transition([mapping("mapping", "new-owner")], [mapping("mapping", None)])
  assert [issue.code for issue in issues] == ["consumer_key_mapping_owner_changed"]
  issues = transition([mapping("other", "owner")], [mapping("mapping", "owner")])
  assert [issue.code for issue in issues] == ["consumer_key_mapping_owner_conflict"]
  assert not transition([mapping("mapping", None), mapping("other", "owner")],
    [mapping("mapping", "owner")])


def test_release_validates_mapping_owners_and_accepts_detached_definition():
  schema = item("TargetSchema", "schema", short_name="serving")
  dataset = item("TargetDataset", "dataset", target_schema="schema")
  owner = item("TargetColumn", "owner", target_dataset="dataset")
  objects = [schema, dataset, owner, mapping("one", "owner"), mapping("two", "owner"), mapping("detached", None)]
  bundle = SimpleNamespace(snapshot=SimpleNamespace(metadata=SimpleNamespace(objects=objects)))
  issues = _validate_semantic_transport_graph(bundle)
  assert {issue.code for issue in issues} == {
    "consumer_key_mapping_duplicate_owner", "consumer_key_mapping_requires_bizcore",
  }
  schema.fields["short_name"] = "bizcore"
  bundle.snapshot.metadata.objects = [schema, dataset, owner, mapping("one", "owner"), mapping("detached", None)]
  assert not _validate_semantic_transport_graph(bundle)


def test_mapping_has_no_generic_authoring_crud():
  for action in ("list", "create", "delete"):
    with pytest.raises(NoReverseMatch):
      reverse(f"consumerkeymapping_{action}", args=[1] if action == "delete" else [])


@pytest.mark.django_db
def test_promotes_replacement_only_after_explicit_detach(tmp_path):
  schema = TargetSchema.objects.get(short_name="bizcore")
  dataset = TargetDataset.objects.create(target_schema=schema, target_dataset_name="bc_mapping_promotion")
  owner = TargetColumn.objects.create(target_dataset=dataset, target_column_name="identity", datatype="STRING", max_length=64)
  old = ConsumerKeyMapping.objects.create(owner_column=owner)
  target = build_environment_metadata_snapshot(environment_label="prod")
  # Simulate the independent desired authoring graph (no warehouse data).
  ConsumerKeyMapping.objects.filter(pk=old.pk).update(owner_column=None)
  new = ConsumerKeyMapping.objects.create(owner_column=owner)
  new_key = new.logical_key
  desired = build_environment_metadata_snapshot(environment_label="dev")
  new.delete()
  ConsumerKeyMapping.objects.filter(pk=old.pk).update(owner_column=owner)
  bundle = ArchitectureReleaseBundle(
    release_name="consumer-key-owner-replacement",
    release_version="1.0.0",
    created_at=datetime.now(timezone.utc),
    created_by="release@example.com",
    snapshot=desired,
  )
  plan = build_environment_promotion_plan(bundle=bundle, target_snapshot=target)
  approval = build_environment_promotion_approval(plan=plan, decided_by="reviewer@example.com")
  apply_environment_promotion_plan(
    plan=plan, bundle=bundle, approval=approval,
    applied_by="deployer@example.com", runtime_environment_label="prod",
    record_store=EnvironmentPromotionRecordStore(tmp_path),
  )
  old.refresh_from_db()
  assert old.owner_column_id is None
  assert ConsumerKeyMapping.objects.get(logical_key=new_key).owner_column_id == owner.pk
  assert ConsumerKeyMapping.objects.count() == 2
