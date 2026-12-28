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

from types import SimpleNamespace

from metadata.promotion.release_validation import _validate_semantic_transport_graph


def _item(model, key, **fields):
  return SimpleNamespace(model_name=model, object_key=key, fields=fields)


def _bundle(*items):
  return SimpleNamespace(snapshot=SimpleNamespace(
    metadata=SimpleNamespace(objects=items),
  ))


def test_semantic_release_rejects_missing_fact_dataset_reference():
  bundle = _bundle(_item(
    'SemanticModel', 'model-sales', fact_dataset='missing-dataset',
  ))
  errors = _validate_semantic_transport_graph(bundle)
  assert len(errors) == 1
  assert errors[0].code == 'semantic_reference_missing'
  assert errors[0].field_path == 'SemanticModel.fact_dataset'


def test_semantic_release_requires_serving_fact_dataset():
  bundle = _bundle(
    _item('TargetSchema', 'schema-bizcore', short_name='bizcore'),
    _item('TargetDataset', 'dataset-fact', target_schema='schema-bizcore'),
    _item('SemanticModel', 'model-sales', fact_dataset='dataset-fact'),
  )
  errors = _validate_semantic_transport_graph(bundle)
  assert [(item.code, item.field_path) for item in errors] == [
    ('semantic_requires_serving', 'SemanticModel.fact_dataset'),
  ]


def test_semantic_release_rejects_missing_dimension_column():
  bundle = _bundle(
    _item('SemanticDimensionAttribute', 'attribute-key',
      dimension='dimension-key', target_column='missing-column'),
    _item('SemanticDimension', 'dimension-key', source_dataset=None,
      label_column=None),
  )
  errors = _validate_semantic_transport_graph(bundle)
  assert any(item.code == 'semantic_reference_missing'
    and item.field_path == 'SemanticDimensionAttribute.target_column'
    for item in errors)


def test_semantic_release_accepts_consistent_serving_links():
  bundle = _bundle(
    _item('TargetSchema', 'schema-serving', short_name='serving'),
    _item('TargetDataset', 'dataset-fact', target_schema='schema-serving'),
    _item('TargetDataset', 'dataset-customer', target_schema='schema-serving'),
    _item('SemanticDomain', 'domain-sales'),
    _item('SemanticModel', 'model-sales',
      domain='domain-sales', fact_dataset='dataset-fact'),
    _item('SemanticDimension', 'dimension-customer',
      source_dataset='dataset-customer', label_column=None),
  )
  assert _validate_semantic_transport_graph(bundle) == []


def test_semantic_release_rejects_calendar_outside_bizcore():
  bundle = _bundle(
    _item('TargetSchema', 'schema-serving', short_name='serving'),
    _item('TargetDataset', 'dataset-calendar', target_schema='schema-serving'),
    _item('CalendarDefinition', 'calendar-key',
      generated_dataset='dataset-calendar'),
  )
  assert any(item.code == 'calendar_requires_bizcore'
    for item in _validate_semantic_transport_graph(bundle))


def test_release_validator_invokes_portable_semantic_guard(monkeypatch):
  from metadata.promotion import release_validation as validation

  monkeypatch.setattr(validation, '_validate_target_schema_registry', lambda _: [])
  monkeypatch.setattr(validation, '_validate_source_ingestion_configs', lambda _: [])
  monkeypatch.setattr(validation,
    '_validate_surrogate_expression_runtime_bindings', lambda _: [])

  bundle = _bundle(_item('SemanticModel', 'model-sales',
    fact_dataset='missing-dataset'))
  result = validation.validate_architecture_release_bundle(bundle)
  assert not result.is_valid
  assert [issue.code for issue in result.errors] == ['semantic_reference_missing']


def test_semantic_release_rejects_duplicate_dimension_dataset_even_if_retired():
  bundle = _bundle(
    _item('TargetSchema', 'schema-serving', short_name='serving'),
    _item('TargetDataset', 'dataset-customer', target_schema='schema-serving'),
    _item('SemanticDimension', 'dimension-customer', source_dataset='dataset-customer', active=True),
    _item('SemanticDimension', 'dimension-retired', source_dataset='dataset-customer', active=False),
  )
  errors = _validate_semantic_transport_graph(bundle)
  assert [item.code for item in errors] == ['semantic_dimension_dataset_duplicate']


def test_semantic_release_rejects_colliding_analytical_relationship_names():
  bundle = _bundle(
    _item('SemanticModel', 'model'),
    _item('SemanticDimension', 'customer', name='Customer'),
    _item('SemanticDimension', 'product', name='Product'),
    _item('SemanticRelationship', 'r1', semantic_model='model', dimension='customer', role=''),
    _item('SemanticRelationship', 'r2', semantic_model='model', dimension='product', role='Customer'),
  )
  assert any(item.code == 'semantic_relationship_name_conflict' for item in _validate_semantic_transport_graph(bundle))


def test_calendar_ownership_is_not_a_separate_promotion_field():
  from metadata.promotion.model_contracts import MODEL_CONTRACTS

  assert "calendar_definition" not in MODEL_CONTRACTS["SemanticDimension"].transport_fields
  assert "source_dataset" in MODEL_CONTRACTS["SemanticDimension"].transport_fields
  assert "generated_dataset" in MODEL_CONTRACTS["CalendarDefinition"].transport_fields
  assert "upstream_target_dataset" in MODEL_CONTRACTS["TargetDatasetInput"].transport_fields


def test_calendar_publication_uses_existing_transport_relationships():
  bundle = _bundle(
    _item('TargetSchema', 'bizcore', short_name='bizcore'),
    _item('TargetSchema', 'serving', short_name='serving'),
    _item('TargetDataset', 'calendar-source', target_schema='bizcore'),
    _item('TargetDataset', 'calendar-serving', target_schema='serving'),
    _item('CalendarDefinition', 'calendar', generated_dataset='calendar-source'),
    _item('TargetDatasetInput', 'calendar-input', target_dataset='calendar-serving',
      upstream_target_dataset='calendar-source', active=True),
    _item('SemanticDimension', 'calendar-dimension', source_dataset='calendar-serving'),
  )
  assert _validate_semantic_transport_graph(bundle) == []



def test_release_rejects_nullable_semantic_keys_but_not_attributes():
  bundle = _bundle(
    _item('TargetColumn', 'field', nullable=True),
    _item('SemanticDimension', 'dimension', source_dataset=None, label_column='field'),
    _item('SemanticDimensionAttribute', 'attribute', dimension='dimension', target_column='field'),
    _item('SemanticDimensionKeyComponent', 'key', dimension='dimension', target_column='field'),
  )
  assert [(issue.code, issue.object_key) for issue in _validate_semantic_transport_graph(bundle)] == [
    ('semantic_key_nullable', 'key'),
  ]



def test_semantic_release_accepts_global_consumer_key_configuration():
  for enabled in (False, True):
    bundle = _bundle(_item("SemanticLayer", "global", scope="global", use_consumer_keys=enabled))
    assert _validate_semantic_transport_graph(bundle) == []


def test_semantic_release_rejects_non_global_or_duplicate_configuration():
  bundle = _bundle(
    _item("SemanticLayer", "global", scope="global", use_consumer_keys=False),
    _item("SemanticLayer", "other", scope="other", use_consumer_keys=True),
  )
  errors = _validate_semantic_transport_graph(bundle)
  assert [item.code for item in errors] == ["semantic_layer_scope_invalid"]
  duplicate = _bundle(
    _item("SemanticLayer", "global", scope="global", use_consumer_keys=False),
    _item("SemanticLayer", "duplicate", scope="global", use_consumer_keys=True),
  )
  assert [item.code for item in _validate_semantic_transport_graph(duplicate)] == ["semantic_layer_scope_invalid"]


def test_semantic_release_rejects_non_boolean_consumer_key_setting():
  bundle = _bundle(_item("SemanticLayer", "global", scope="global", use_consumer_keys="true"))
  assert [item.code for item in _validate_semantic_transport_graph(bundle)] == ["semantic_layer_setting_invalid"]
