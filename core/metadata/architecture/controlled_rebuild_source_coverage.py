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

from dataclasses import asdict, dataclass
import hashlib
import json

from .controlled_rebuild_raw_validation import (
  RawSourceCoverageContract, build_raw_source_coverage_contract,
)


@dataclass(frozen=True, order=True)
class SourceCoverageIssue:
  dataset_key: str
  code: str
  detail: str = ""


@dataclass(frozen=True)
class RebuildSourceCoveragePreparation:
  """Source acquisition contracts tied to an exact rebuild proposal.

  Preparation is read-only. It neither certifies a completed source read nor
  establishes coverage of retained relations, query inputs or history.
  """

  proposal_fingerprint: str
  raw_contracts: tuple[RawSourceCoverageContract, ...]
  unresolved_source_requirements: tuple[SourceCoverageIssue, ...]

  def fingerprint_payload(self):
    return {
      "artifact_type": "rebuild_source_coverage_preparation",
      "artifact_version": 1,
      "proposal_fingerprint": self.proposal_fingerprint,
      "raw_contracts": [contract.to_dict() for contract in self.raw_contracts],
      "unresolved_source_requirements": [asdict(issue) for issue in self.unresolved_source_requirements],
    }

  @property
  def fingerprint(self):
    canonical = json.dumps(self.fingerprint_payload(), sort_keys=True,
                           ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()

  def to_dict(self):
    return {**self.fingerprint_payload(), "preparation_fingerprint": self.fingerprint}


def prepare_rebuild_source_coverage(*, proposal, graph):
  """Inspect authoritative metadata; no source or target data reads."""
  from metadata.models import SourceDataset, TargetDataset

  keys = {item.dataset_key for item in proposal.coverage_requirements
          if item.dataset_key.startswith("raw.")}
  source_ids = {pk for item in proposal.coverage_requirements for pk in item.source_dataset_ids}
  raw_targets = TargetDataset.objects.filter(
    active=True, target_schema__short_name="raw",
    target_dataset_name__in=[key.split(".", 1)[1] for key in sorted(keys)],
  ).select_related("target_schema")
  sources = SourceDataset.objects.filter(
    pk__in=source_ids, active=True,
  ).select_related("source_system")
  return _prepare(
    proposal=proposal, graph=graph,
    targets_by_key={f"raw.{target.target_dataset_name}": target for target in raw_targets},
    sources_by_id={source.pk: source for source in sources},
  )


def _prepare(*, proposal, graph, targets_by_key, sources_by_id):
  requirements = proposal.coverage_requirements
  keys = tuple(item.dataset_key for item in requirements)
  if (proposal.plan.dependency_graph_fingerprint != graph.fingerprint
      or tuple(sorted(keys)) != proposal.plan.full_coverage_required_dataset_keys
      or len(set(keys)) != len(keys)):
    raise ValueError("Source coverage preparation requires the complete current rebuild proposal.")
  nodes = graph.by_key
  actions = {action.dataset_key: action.kind for action in proposal.plan.actions}
  contracts, issues = [], []

  def issue(key, code, detail=""):
    issues.append(SourceCoverageIssue(key, code, detail))

  for item in requirements:
    key = item.dataset_key
    node = nodes.get(key)
    if node is None or item.source_dataset_ids != tuple(source.source_dataset_id for source in node.source_inputs):
      raise ValueError("Source coverage requirement does not match the current graph.")
    if item.provision == "RETAINED_SNAPSHOT" and node.layer == "raw":
      # A RAW landing may be only the last delta. Even a configured full
      # read in an old log cannot establish completeness of its current rows.
      issue(key, "RETAINED_RAW_SNAPSHOT_REQUIRES_EVIDENCE")
      continue
    if item.provision not in {"FULL_EXTRACTION", "CONFIGURED_SOURCE_READ"}:
      if item.provision in {"UNRESOLVED", "EXTERNAL"} and (node.source_inputs or node.layer == "raw"):
        issue(key, "SOURCE_COVERAGE_UNRESOLVED")
      continue
    expected_action, mode = (
      ("FULL_EXTRACT", "full") if item.provision == "FULL_EXTRACTION"
      else ("CONFIGURED_LOAD", "configured")
    )
    if node.layer != "raw":
      issue(key, "DIRECT_SOURCE_COVERAGE_REQUIRES_QUALIFICATION")
      continue
    if actions.get(key) != expected_action or len(node.source_inputs) != 1:
      raise ValueError("Source acquisition requirement does not match the proposed RAW action.")
    source_input, = node.source_inputs
    target, source = targets_by_key.get(key), sources_by_id.get(source_input.source_dataset_id)
    if (target is None or source is None or getattr(source, "pk", None) != source_input.source_dataset_id
        or getattr(source, "incremental", None) is not source_input.incremental):
      issue(key, "SOURCE_METADATA_CHANGED_OR_UNAVAILABLE")
      continue
    try:
      contract = build_raw_source_coverage_contract(
        source_dataset=source, target_dataset=target, extraction_mode=mode,
      )
    except (ValueError, TypeError) as exc:
      issue(key, "SOURCE_ACQUISITION_NOT_QUALIFIED", str(exc))
      continue
    if contract.dataset_key != key:
      raise ValueError("RAW source contract does not match its planned dataset.")
    contracts.append(contract)
  return RebuildSourceCoveragePreparation(
    proposal_fingerprint=proposal.fingerprint,
    raw_contracts=tuple(sorted(contracts, key=lambda contract: contract.dataset_key)),
    unresolved_source_requirements=tuple(sorted(issues)),
  )
