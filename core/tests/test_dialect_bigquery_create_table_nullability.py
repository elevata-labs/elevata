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

from metadata.rendering.dialects.bigquery import BigQueryDialect


def test_bigquery_render_create_table_from_columns_does_not_emit_nullable_keyword():
  d = BigQueryDialect()

  sql = d.render_create_table_from_columns(
    schema="rawcore",
    table="t1",
    columns=[
      {"name": "a", "type": "STRING", "nullable": True},
      {"name": "b", "type": "INT64", "nullable": False},
      {"name": "c", "type": "DATE", "nullable": True},
    ],
  )

  # Tokenize in a way that does not confuse "NULL," or "NULL)" etc.
  tokens_raw = sql.upper().replace("\n", " ").replace("\t", " ").split()
  tokens = [t.strip(",);") for t in tokens_raw]

  # 1) BigQuery must not contain explicit NULL (only allowed as part of NOT NULL).
  for i, tok in enumerate(tokens):
    if tok == "NULL":
      assert i > 0 and tokens[i - 1] == "NOT"

  # 2) If nullable=False is requested, ensure NOT NULL is rendered.
  # Use token pairs so "IF NOT EXISTS" does not satisfy this.
  pairs = list(zip(tokens, tokens[1:]))
  assert ("NOT", "NULL") in pairs


def test_bigquery_initial_create_and_rebuild_use_same_column_contract():
  d = BigQueryDialect()
  columns = [
    {"name": "payload", "type": "STRING", "nullable": True},
    {"name": "load_run_id", "type": "STRING", "nullable": False},
    {"name": "loaded_at", "type": "TIMESTAMP", "nullable": False},
    {"name": "optional_value", "type": "INT64"},
  ]
  initial = d.render_create_table_if_not_exists_from_columns(
    schema="raw", table="raw_sap_kna1", columns=columns,
  )
  rebuild = d.render_create_table_from_columns(
    schema="raw", table="raw_sap_kna1", columns=columns,
  )
  assert initial == rebuild
  assert initial.startswith("CREATE TABLE IF NOT EXISTS ")
  assert "payload STRING," in initial
  assert "load_run_id STRING NOT NULL," in initial
  assert "loaded_at TIMESTAMP NOT NULL," in initial
  assert "optional_value INT64\n)" in initial
  assert initial.count("NOT NULL") == 2


def test_bigquery_external_raw_creation_preserves_required_technical_columns():
  from types import SimpleNamespace

  def column(name, datatype, nullable, ordinal):
    return SimpleNamespace(
      target_column_name=name, datatype=datatype, nullable=nullable,
      ordinal_position=ordinal, active=True,
    )

  td = SimpleNamespace(
    target_schema=SimpleNamespace(schema_name="raw"),
    target_dataset_name="raw_sap_lfa1",
    target_columns=[
      column("payload", "STRING", True, 1),
      column("load_run_id", "STRING", False, 2),
      column("loaded_at", "TIMESTAMP", False, 3),
    ],
  )
  sql = BigQueryDialect().render_create_table_if_not_exists(td)
  assert "payload STRING," in sql
  assert "load_run_id STRING NOT NULL," in sql
  assert "loaded_at TIMESTAMP NOT NULL\n)" in sql
  assert sql.count("NOT NULL") == 2
