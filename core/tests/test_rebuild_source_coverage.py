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

from copy import deepcopy
from decimal import Decimal
from types import SimpleNamespace
import unittest

from metadata.architecture.controlled_rebuild_planning import propose_initial_load, propose_identity_rebuild
from metadata.architecture.controlled_rebuild_scope import (
  ControlledRebuildGraph, RebuildDatasetNode as Node, RebuildDependencyEdge as Edge,
  RebuildSourceInput as Source,
)
from metadata.architecture.controlled_rebuild_source_coverage import _prepare
from metadata.architecture.controlled_rebuild_raw_validation import (
  build_raw_source_coverage_contract, validate_raw_source_coverage_contract,
  verify_completed_raw_for_rebuild,
)
from tests.test_full_source_extraction import Rows
from tests.test_controlled_rebuild_planning import execution_resolution


RAW = "raw.orders"
STAGE = "stage.orders"
BASE = "rawcore.orders"
BIZ = "bizcore.orders"
OTHER_RAW = "raw.other"
CONTEXT = dict(profile_name="dev", target_system_short="pgdwh",
               batch_run_id="batch", load_run_id="load")
PLAN_CONTEXT = dict(
  profile_name="dev", target_system_short="pgdwh", scope_key="all",
  architecture_fingerprint="a"*64, baseline_fingerprint="b"*64, report_fingerprint="c"*64,
)


def source_target(*, kind="mssql", incremental=True, name="orders", pk=1, config=None):
  cols = Rows([SimpleNamespace(pk=11, source_column_name="id", integrate=True,
                                ordinal_position=1, datatype="INTEGER", json_path="$.id")])
  source = SimpleNamespace(
    pk=pk, active=True, integrate=True, generate_raw_table=True,
    source_system=SimpleNamespace(pk=3, active=True, type=kind, short_name="src", include_ingest="native"),
    incremental=incremental, schema_name="dbo", source_dataset_name=name, source_columns=cols,
    portable_static_filter=None, portable_increment_filter=None,
    ingestion_config=config or ({"uri": "orders.csv"} if kind == "csv" else {}),
  )
  def target_col(n, pos, datatype, role=""):
    return SimpleNamespace(pk=100+pos, target_column_name=n, ordinal_position=pos,
                           active=True, datatype=datatype, system_role=role)
  target = SimpleNamespace(
    pk=1000+pk, id=1000+pk, active=True, effective_materialization_type="table",
    target_schema=SimpleNamespace(schema_name="raw", short_name="raw"), target_dataset_name=name,
    input_links=Rows([SimpleNamespace(source_dataset_id=pk, upstream_target_dataset_id=None, active=True)]),
    target_columns=Rows([target_col("id", 1, "INTEGER"), target_col("payload", 2, "STRING", "payload"),
                         target_col("load_run_id", 3, "STRING", "load_run_id")]),
  )
  return source, target


def contract(source, target, mode="full"):
  return build_raw_source_coverage_contract(source_dataset=source, target_dataset=target, extraction_mode=mode)


def graph(*, incremental=True, shared=False):
  g = ControlledRebuildGraph(
    (Node(RAW, "table", "full", source_inputs=(Source(1, incremental),)),
     Node(STAGE, "view", "full"),
     Node(BASE, "table", "merge"),
     Node(BIZ, "table", "merge")),
    (Edge(RAW, STAGE, "lineage"), Edge(STAGE, BASE, "lineage"), Edge(BASE, BIZ, "lineage")),
  )
  if shared:
    return ControlledRebuildGraph(
      g.nodes + (Node(OTHER_RAW, "table", "full", source_inputs=(Source(2, True),)),),
      g.edges + (Edge(OTHER_RAW, STAGE, "lineage"),),
    )
  return g


def source_resolution(g):
  raw_keys = tuple(key for key in (RAW, OTHER_RAW) if key in g.by_key)
  return execution_resolution(*raw_keys, STAGE, BASE, roots=(BASE,))


def prepared(proposal, g, source, target):
  return _prepare(proposal=proposal, graph=g, targets_by_key={RAW: target}, sources_by_id={source.pk: source})


def result_for(c, rows):
  # Precisely the existing native adapter results; no rebuild-specific flag
  # or source evidence field is added to ingestion.
  if c.acquisition_kind == "CSV":
    return {"rows_extracted": rows, "landing": {"rows_inserted": rows}}
  return {
    "status": "success", "rows_affected": rows, "batch_run_id": "batch",
    "load_run_id": "load", "target_dataset": c.table_name,
    "source_sql": "SELECT id FROM dbo.orders",
    **({"source_extraction_mode": "full"} if c.extraction_mode == "full" else {}),
  }


class RawSourceCoverageTests(unittest.TestCase):
  def test_full_relational_contract_and_configured_nonincremental(self):
    source, target = source_target()
    self.assertEqual(contract(source, target).acquisition_kind, "RELATIONAL")
    with self.assertRaisesRegex(ValueError, "incremental"):
      contract(source, target, "configured")
    source.incremental = False
    self.assertEqual(contract(source, target, "configured").extraction_mode, "configured")

  def test_source_filters_config_and_column_contract_are_bound(self):
    source, target = source_target()
    before = contract(source, target)
    for change in (
      lambda s, t: setattr(s, "portable_static_filter", {"expression": {"value": 1}}),
      lambda s, t: setattr(s, "portable_increment_filter", {"expression": {"value": 2}}),
      lambda s, t: setattr(s, "ingestion_config", {"query": {"page": 2}}),
      lambda s, t: setattr(s.source_columns[0], "datatype", "BIGINT"),
      lambda s, t: setattr(t.target_columns[0], "datatype", "BIGINT"),
      lambda s, t: setattr(t.target_schema, "schema_name", "raw_other"),
    ):
      with self.subTest(change=change):
        s, t = deepcopy(source), deepcopy(target)
        change(s, t)
        self.assertNotEqual(before.fingerprint, contract(s, t).fingerprint)
        with self.assertRaisesRegex(ValueError, "changed"):
          validate_raw_source_coverage_contract(before, source_dataset=s, target_dataset=t,
                                               extraction_mode="full")
    self.assertEqual(before, contract(source, target))

  def test_source_read_evidence_requires_load_provenance(self):
    source, target = source_target()
    target.target_columns.pop()
    with self.assertRaisesRegex(ValueError, "load_run_id"):
      contract(source, target)

  def test_csv_qualifies_configured_local_full_read_without_hidden_override(self):
    source, target = source_target(kind="csv", incremental=False)
    c = contract(source, target, "configured")
    self.assertEqual(c.acquisition_kind, "CSV")
    self.assertEqual(c.extraction_mode, "configured")
    with self.assertRaises(ValueError):
      contract(source, target, "full")
    # Input config fingerprint does not expose the URI in the public artifact.
    self.assertNotIn("orders.csv", str(c.to_dict()))

  def test_native_csv_download_qualifies_without_an_extension_or_network_access(self):
    for uri in (
      "https://example.test/orders.csv",
      "http://example.test/download?name=orders.csv",
      "https://drive.google.com/uc?id=example&export=download",
    ):
      with self.subTest(uri=uri):
        source, target = source_target(kind="csv", incremental=False, config={"uri": uri})
        c = contract(source, target, "configured")
        self.assertEqual(c.acquisition_kind, "CSV")
        self.assertEqual(c.extraction_mode, "configured")
        self.assertNotIn(uri, str(c.to_dict()))
        self.assertEqual(self._verify(source, target, c, result_for(c, 100), [(100, 100)]).rows, 100)
        source.ingestion_config["uri"] += "&changed=true"
        with self.assertRaisesRegex(ValueError, "changed"):
          validate_raw_source_coverage_contract(c, source_dataset=source, target_dataset=target,
                                               extraction_mode="configured")

  def test_csv_does_not_infer_completeness_with_filters_limits_or_unsupported_uri(self):
    source, target = source_target(kind="csv", incremental=False)
    for configure in (
      lambda s: setattr(s, "portable_static_filter", {"expression": True}),
      lambda s: setattr(s, "portable_increment_filter", {"expression": True}),
      lambda s: s.ingestion_config.update(max_rows=5),
      lambda s: s.ingestion_config.update(max_bytes=3),
      lambda s: s.ingestion_config.update(uri="ftp://example.test/orders.csv"),
      lambda s: s.ingestion_config.update(uri="https:///orders.csv"),
      lambda s: s.ingestion_config.update(uri="https://example.test/orders.json?download=1"),
      lambda s: s.ingestion_config.update(uri="orders.json"),
      lambda s: setattr(s.source_columns[0], "json_path", "$.unmodeled.path"),
    ):
      with self.subTest(configure=configure):
        s = deepcopy(source)
        configure(s)
        with self.assertRaises(ValueError):
          contract(s, target, "configured")

  def test_unsupported_adapter_and_external_ingest_fail_closed(self):
    for kind in ("rest", "excel", "parquet", "json"):
      source, target = source_target(kind=kind, incremental=False)
      with self.subTest(kind=kind), self.assertRaises(ValueError):
        contract(source, target, "configured")
    source, target = source_target()
    source.source_system.include_ingest = "external"
    with self.assertRaises(ValueError):
      contract(source, target)

  def _verify(self, source, target, c, result, counts, **context_overrides):
    queries = []
    dialect = SimpleNamespace(render_raw_coverage_counts=lambda **kw: "count current run")
    engine = SimpleNamespace(fetch_all=lambda sql: queries.append(sql) or counts)
    verified = verify_completed_raw_for_rebuild(
      expected=c, source_dataset=source, target_dataset=target, ingestion_result=result,
      dialect=dialect, engine=engine, **(CONTEXT | context_overrides),
    )
    self.assertEqual(queries, ["count current run"])
    return verified

  def test_complete_read_and_landing_counts_must_match_exact_run(self):
    source, target = source_target()
    c = contract(source, target)
    result = result_for(c, 100)
    verified = self._verify(source, target, c, result, [(100, 100)])
    self.assertEqual(verified.rows, 100)
    self.assertEqual(verified.load_run_id, "load")
    self._verify(source, target, c, result, [(Decimal(100), Decimal(100))])
    for counts in ([(99,99)], [(100,99)], [(101,100)], [(100, None)], [(100.0,100)],
                   [(100,Decimal("100.5"))], [], [(100,100),(100,100)]):
      with self.subTest(counts=counts), self.assertRaises(ValueError):
        self._verify(source, target, c, result, counts)

  def test_zero_relational_snapshot_and_existing_csv_empty_noop(self):
    source, target = source_target()
    c = contract(source, target)
    self.assertEqual(self._verify(source, target, c, result_for(c, 0), [(0,0)]).rows, 0)
    with self.assertRaises(ValueError):
      self._verify(source, target, c, result_for(c, 0), [(7,0)])
    source, target = source_target(kind="csv", incremental=False)
    c = contract(source, target, "configured")
    # Existing CSV ingestion returns no landing for an empty file. Never
    # reinterpret that no-op as a successful replacement of the old RAW.
    with self.assertRaisesRegex(ValueError, "complete RAW landing"):
      self._verify(source, target, c, {"rows_extracted": 0, "landing": None}, [(0,0)])

  def test_old_log_success_or_wrong_run_never_proves_coverage(self):
    source, target = source_target()
    c = contract(source, target)
    for result in ({"status": "success", "rows_affected": 100, "source_extraction_mode": "full"},
                   {**result_for(c,100), "status": "error"},
                   {**result_for(c,100), "rows_affected": 99}):
      with self.subTest(result=result), self.assertRaises(ValueError):
        self._verify(source, target, c, result, [(100,100)])
    with self.assertRaisesRegex(ValueError, "planned mode and run"):
      self._verify(source, target, c, result_for(c,100), [(100,100)], load_run_id="different")

  def test_configured_relational_success_uses_existing_result_without_new_marker(self):
    source, target = source_target(incremental=False)
    c = contract(source, target, "configured")
    result = result_for(c, 3)
    self.assertNotIn("source_extraction_mode", result)
    self.assertEqual(self._verify(source, target, c, result, [(3,3)]).rows, 3)

  def test_wrong_mode_never_queries_raw(self):
    source, target = source_target()
    c = contract(source, target)
    result = result_for(c, 100)
    result.pop("source_extraction_mode")
    def unexpected(sql):
      self.fail("An unqualified result must fail before reading RAW")
    with self.assertRaisesRegex(ValueError, "planned mode and run"):
      verify_completed_raw_for_rebuild(
        expected=c, source_dataset=source, target_dataset=target, ingestion_result=result,
        dialect=SimpleNamespace(render_raw_coverage_counts=lambda **kw: "count"),
        engine=SimpleNamespace(fetch_all=unexpected), **CONTEXT,
      )

  def test_csv_requires_both_extracted_and_landed_count(self):
    source, target = source_target(kind="csv", incremental=False)
    c = contract(source, target, "configured")
    result = result_for(c, 100)
    result["landing"]["rows_inserted"] = 99
    with self.assertRaisesRegex(ValueError, "complete RAW landing"):
      self._verify(source, target, c, result, [(100,100)])


class RebuildSourceCoveragePreparationTests(unittest.TestCase):
  def test_source_initial_load_binds_exact_contract_to_proposal(self):
    g = graph()
    source, target = source_target()
    proposal = propose_initial_load(g, source_dataset_ids=(1,), execution_scope_resolution=source_resolution(g), **PLAN_CONTEXT)
    preparation = prepared(proposal, g, source, target)
    self.assertEqual(preparation.proposal_fingerprint, proposal.fingerprint)
    self.assertEqual(preparation.raw_contracts, (contract(source, target),))
    self.assertEqual(preparation.unresolved_source_requirements, ())
    source.portable_static_filter = {"expression": {"value": 3}}
    changed = prepared(proposal, g, source, target)
    self.assertNotEqual(changed.fingerprint, preparation.fingerprint)

  def test_csv_identity_rebuild_uses_configured_native_read(self):
    g = graph(incremental=False)
    proposal = propose_identity_rebuild(g, changed_dataset_keys=(BASE,), **PLAN_CONTEXT)
    for uri in ("orders.csv", "https://drive.google.com/uc?id=example&export=download"):
      with self.subTest(uri=uri):
        source, target = source_target(kind="csv", incremental=False, config={"uri": uri})
        preparation = prepared(proposal, g, source, target)
        self.assertEqual(preparation.raw_contracts, (contract(source, target, "configured"),))
        self.assertFalse(preparation.unresolved_source_requirements)

  def test_bizcore_only_does_not_require_new_upstream_raw_reads(self):
    g = graph()
    source, target = source_target()
    proposal = propose_initial_load(g, bizcore_dataset_keys=(BIZ,), execution_scope_resolution=execution_resolution(BIZ, target_only=True), **PLAN_CONTEXT)
    preparation = prepared(proposal, g, source, target)
    self.assertFalse(preparation.raw_contracts)
    # This preparation says nothing about whether the retained Rawcore is valid.
    self.assertFalse(preparation.unresolved_source_requirements)

  def test_additional_raw_delta_source_never_silently_certified(self):
    g = graph(shared=True)
    source, target = source_target()
    proposal = propose_initial_load(g, source_dataset_ids=(1,), execution_scope_resolution=source_resolution(g), **PLAN_CONTEXT)
    preparation = prepared(proposal, g, source, target)
    self.assertEqual(len(preparation.raw_contracts), 1)
    issue, = preparation.unresolved_source_requirements
    self.assertEqual((issue.dataset_key, issue.code), (OTHER_RAW, "SOURCE_COVERAGE_UNRESOLVED"))

  def test_stale_source_mode_and_unsupported_source_do_not_form_a_contract(self):
    g = graph()
    proposal = propose_initial_load(g, source_dataset_ids=(1,), execution_scope_resolution=source_resolution(g), **PLAN_CONTEXT)
    source, target = source_target(incremental=False)
    result = prepared(proposal, g, source, target)
    self.assertEqual(result.unresolved_source_requirements[0].code, "SOURCE_METADATA_CHANGED_OR_UNAVAILABLE")
    source, target = source_target(kind="rest")
    result = prepared(proposal, g, source, target)
    self.assertEqual(result.unresolved_source_requirements[0].code, "SOURCE_ACQUISITION_NOT_QUALIFIED")
    self.assertFalse(result.raw_contracts)


def test_dialect_owns_raw_provenance_count_sql():
  from metadata.rendering.dialects.duckdb import DuckDBDialect
  from metadata.rendering.dialects.postgres import PostgresDialect
  from metadata.rendering.dialects.mssql import MssqlDialect
  from metadata.rendering.dialects.fabric_warehouse import FabricWarehouseDialect
  for dialect, name in (
    (DuckDBDialect(), "COUNT"), (PostgresDialect(), "COUNT"),
    (MssqlDialect(), "COUNT_BIG"), (FabricWarehouseDialect(), "COUNT_BIG"),
  ):
    sql = dialect.render_raw_coverage_counts(schema_name="raw", table_name="orders", load_run_id="run")
    assert f"{name}(*)" in sql and f"{name}(CASE WHEN" in sql
    assert "load_run_id" in sql and "'run'" in sql and "orders" in sql
