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

"""Export-only Consumer Key projection. No canonical metadata is mutated."""

from collections import defaultdict
from copy import deepcopy
import re

from metadata.services.semantic_tmdl_binding import TMDLCompatibilityError


def _fail():
  raise TMDLCompatibilityError("Consumer Key bindings no longer match the Semantic Model. Review Consumer Key Provisioning.")


def project_tmdl_consumer_keys(contract, published_plan):
  """Substitute eligible hash identities throughout a detached TMDL contract.

  The caller independently verifies the publication on its selected target.
  For one unambiguous mapping, retain the original semantic field identity and
  public name, replacing its type and physical source. Attributes, labels,
  hierarchies and identity-counting Metrics then share that single integer
  field. Separate mapping namespaces receive distinct technical fields only
  when their usage is unambiguous. Unchanged Relationships are never retyped.
  """
  if published_plan.get("deployment_preflight") != "already_projected":
    raise TMDLCompatibilityError("Consumer Key Serving publication must be verified before export.")
  result = deepcopy(contract)
  model_key = result["model"]["key"]
  decisions = [row for row in published_plan["relationships"] if row["model_key"] == model_key]
  roles = result["relationships"]
  by_role = {row["relationship_key"]: row for row in decisions}
  if len(by_role) != len(decisions) or set(by_role) != {row["key"] for row in roles}:
    _fail()
  datasets = {ds["key"]: ds for ds in result["datasets"]}
  dimensions = {dim["key"]: dim for dim in result["dimensions"]}
  fact = datasets[result["model"]["fact_dataset"]]
  inventory = {key: {field["key"]: field for field in ds["fields"]} for key, ds in datasets.items()}
  physical = {}
  for row in published_plan["bindings"]:
    field = row["source_field"]
    identity = (field["dataset_key"], row["proposed_field"])
    if identity in physical:
      _fail()
    physical[identity] = row

  # Non-relationship references share a single unambiguous identity
  # substitution rather than importing a second copy of the original hash.
  semantic_required = defaultdict(set)
  unchanged_required = defaultdict(set)
  semantic_required[fact["key"]].update(
    metric["source_field"] for metric in result["metrics"]
    if metric.get("type") == "base" and metric.get("source_field") is not None)
  for dim in result["dimensions"]:
    needed = semantic_required[dim["dataset"]]
    needed.update(dim["attributes"])
    if dim.get("label_field") is not None:
      needed.add(dim["label_field"])
    for hierarchy in dim["hierarchies"]:
      for level in hierarchy["levels"]:
        needed.update(level["key_fields"])
        if level.get("label_field") is not None:
          needed.add(level["label_field"])

  requested = defaultdict(dict)
  dimension_keys = {}
  translated = 0

  def generated(ds, original_key, alias, mapping_key):
    source = inventory[ds["key"]].get(original_key)
    binding = physical.get((ds["key"], alias))
    if source is None or binding is None or not isinstance(alias, str) or not re.fullmatch(r"ck_[0-9a-f]{32}", alias):
      _fail()
    ref = binding["source_field"]
    if (binding["datatype"] != "BIGINT" or binding["mapping_key"] != mapping_key
        or ref["layer"] != "serving" or ref["dataset_name"] != ds["name"]
        or ref["column_key"] != original_key or ref["column_name"] != source["name"]
        or source["datatype"] != "STRING" or source.get("max_length") != 64
        or ds["schema"] != published_plan["serving_schema"]):
      _fail()
    key = "consumer_key:" + alias
    previous = requested[ds["key"]].get(key)
    if previous is not None and previous != (original_key, alias):
      _fail()
    requested[ds["key"]][key] = (original_key, alias)
    return key

  for role in roles:
    decision = by_role[role["key"]]
    dim = dimensions.get(role["dimension"])
    if dim is None or dim["dataset"] not in datasets:
      _fail()
    dataset = datasets[dim["dataset"]]
    components = role["components"]
    if decision["state"] == "unchanged":
      unchanged_required[fact["key"]].update(c["source_field"] for c in components)
      unchanged_required[dataset["key"]].update(dim["key_fields"])
      wanted = tuple(dim["key_fields"])
    elif decision["state"] == "planned":
      if (len(components) != 1 or dim.get("calendar") is not None
          or role["cardinality"] != "n_to_1" or decision["fact_dataset"] != fact["name"]
          or decision["dimension_dataset"] != dataset["name"]):
        _fail()
      component = components[0]
      if dim["key_fields"] != [component["target_field"]]:
        _fail()
      component["source_field"] = generated(fact, component["source_field"],
        decision["fact_field"], decision["mapping_key"])
      component["target_field"] = generated(dataset, component["target_field"],
        decision["dimension_field"], decision["mapping_key"])
      wanted = (component["target_field"],)
      translated += 1
    else:
      _fail()
    if dim["key"] in dimension_keys and dimension_keys[dim["key"]] != wanted:
      _fail()
    dimension_keys[dim["key"]] = wanted

  resolved = defaultdict(dict)
  for dataset_key, bindings in requested.items():
    ds = datasets[dataset_key]
    originals = inventory[dataset_key]
    groups = defaultdict(list)
    for new_key, (original_key, alias) in bindings.items():
      groups[original_key].append((new_key, alias))
    claimed_names = {field["name"].casefold() for field in ds["fields"]}
    # The original field key survives single, unambiguous substitution. All
    # existing references (including hierarchy level identities, labels,
    # Metrics and Grain) keep their semantic identity without a second column.
    output = []
    for original in ds["fields"]:
      key = original["key"]
      consumers = groups.get(key, [])
      if not consumers:
        output.append(original)
        continue
      ambiguous = len(consumers) != 1 or key in unchanged_required[dataset_key]
      if ambiguous and key in semantic_required[dataset_key]:
        raise TMDLCompatibilityError(
          f"Field {ds['name']!r}.{original['name']!r}: Consumer Key substitution is ambiguous "
          "for an attribute, label, hierarchy or Metric. Use separate semantic fields for the different relationships.")
      if not ambiguous and dataset_key == fact["key"]:
        for metric in result["metrics"]:
          if (metric.get("type") == "base" and metric.get("source_field") == key
              and metric.get("base_aggregation") not in {"count", "count_distinct"}):
            raise TMDLCompatibilityError(
              f"Metric {metric['name']!r}: Consumer Keys represent identities, not numeric amounts. "
              "Use Count or Count Distinct for this field.")
      # An unchanged Relationship must keep its original endpoint. With
      # several independent mapping namespaces it is also safe to retain the
      # original inventory entry: the ordinary TMDL field-scope projection
      # imports it only if an unchanged Relationship actually requires it.
      if ambiguous:
        output.append(original)
      for new_key, alias in sorted(consumers):
        if new_key in originals or alias.casefold() in claimed_names:
          _fail()
        model_key = new_key if ambiguous else key
        model_name = alias if ambiguous else original["name"]
        resolved[dataset_key][new_key] = model_key
        claimed_names.add(alias.casefold())
        output.append({**original, "key": model_key, "name": model_name,
          "datatype": "BIGINT", "max_length": None, "precision": None, "scale": None,
          "system_role": "consumer_key", "_tmdl_source_column": alias})
    ds["fields"] = output

  # Finalize the planned endpoints with their effective field identities.
  # Non-relationship references already point to the original semantic field
  # key and deliberately need no rewriting when substitution is unambiguous.
  for role in roles:
    dataset_key = dimensions[role["dimension"]]["dataset"]
    for component in role["components"]:
      source = component["source_field"]
      target = component["target_field"]
      component["source_field"] = resolved[fact["key"]].get(source, source)
      component["target_field"] = resolved[dataset_key].get(target, target)
  for dim in result["dimensions"]:
    if dim["key"] in dimension_keys:
      dim["key_fields"] = [
        resolved[dim["dataset"]].get(key, key) for key in dimension_keys[dim["key"]]
      ]
  return result, translated


def prepare_tmdl_consumer_keys(contract, *, target=None, binding_values=None, profile_name=None, state_path=None):
  """Resolve and verify current target publication for a trusted export boundary.

  Read-only verification occurs only for models with eligible active demand.
  Never silently fall back to hash relationships if requested keys are missing.
  Client connection parameters (including a DSN or SQL Server alias) are
  explicitly supplied endpoints, not warehouse evidence.
  """
  from metadata.models import SemanticLayer
  if not SemanticLayer.current().use_consumer_keys:
    return contract, None
  from metadata.services.consumer_key_planning import build_consumer_key_plan
  plan = build_consumer_key_plan()
  payload = plan.to_payload()
  decisions = [row for row in payload["relationships"] if row["model_key"] == contract["model"]["key"]]
  if {row["relationship_key"] for row in decisions} != {row["key"] for row in contract["relationships"]}:
    _fail()
  if not any(row["state"] != "unchanged" for row in decisions):
    return contract, None
  if plan.status != "planned" or any(row["state"] == "blocked" for row in decisions):
    raise TMDLCompatibilityError("Consumer Key demand is blocked. Review Consumer Key Provisioning.")
  if target is None or target.type not in {"duckdb", "mssql"}:
    raise TMDLCompatibilityError("This model requests Consumer Keys. Verified export requires a modeled DuckDB or SQL Server target with published Consumer Keys.")
  from metadata.architecture.paths import resolve_architecture_artifact_context
  from metadata.architecture.service import ArchitectureStateService
  from metadata.architecture.store import ArchitectureStateStore
  from metadata.config.profiles import load_profile
  from metadata.config.targets import get_target_system
  from metadata.rendering.dialects.dialect_factory import get_active_dialect
  from metadata.services.consumer_key_provisioning import _applied_contracts
  from metadata.services.consumer_key_serving_publication import _review
  engine = None
  try:
    profile = load_profile(None).name
    if profile_name is not None and profile != profile_name:
      raise TMDLCompatibilityError("Runtime profile changed. Review the export again.")
    system = get_target_system(target.short_name)
    if not system.active or system.type != target.type:
      raise TMDLCompatibilityError("Selected runtime target changed. Review the export again.")
    dialect = get_active_dialect(system.type)
    client_endpoint_override = None
    if system.type == "mssql":
      # Runtime evidence is independent of the consumer's addressing.
      # An IP in the runtime and localhost on the consumer can resolve to
      # the same warehouse. Never connect to the override with runtime
      # credentials or claim verification of the client-side connection.
      binding = dialect.tmdl_binding()
      binding.validate(binding_values or {})
      endpoint = binding.defaults(system.security.get("connection_string"))
      client_endpoint_override = binding_values != endpoint
    context = resolve_architecture_artifact_context(profile_name=profile, target_system_short=system.short_name)
    store = ArchitectureStateStore(context=context)
    _, issues = _applied_contracts(plan, current=ArchitectureStateService().build_desired_state(), recorded=store.load())
    if issues:
      raise TMDLCompatibilityError("Consumer Key identity contracts are not applied. Review Consumer Key Provisioning.")
    engine = dialect.get_execution_engine(system)
    review, _, inspected = _review(dialect=dialect, engine=engine, state_store=store,
      target_system_short=system.short_name, profile_name=profile, state_path=state_path)
    if (review["status"] != "published" or inspected is None
        or inspected["semantic_plan_fingerprint"] != payload["fingerprint"]):
      raise TMDLCompatibilityError("Consumer Key Serving publication is not currently verified. Review Consumer Key Provisioning on the selected target.")
    transformed, count = project_tmdl_consumer_keys(contract, inspected)
    if not count:
      _fail()
    evidence = {"relationship_count": count, "fingerprint": review["fingerprint"]}
    if client_endpoint_override is not None:
      evidence["client_endpoint_override"] = client_endpoint_override
    return transformed, evidence
  except TMDLCompatibilityError:
    raise
  except Exception as exc:
    # Provider and native SQL diagnostics can contain credentials or pepper.
    raise TMDLCompatibilityError(
      f"Consumer Key export verification could not be completed ({type(exc).__name__}). Review the selected target.") from None
  finally:
    if engine is not None:
      try:
        engine.close()
      except Exception:
        pass
