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

TYPE_CHOICES = sorted([
  # SQLAlchemy-supported (auto import)
  ("mssql", "SQL Server"),
  ("postgres", "PostgreSQL"),
  ("mysql", "MySQL / MariaDB"),
  ("sqlite", "SQLite"),
  ("oracle", "Oracle"),
  ("snowflake", "Snowflake"),
  ("redshift", "Amazon Redshift"),
  ("bigquery", "Google BigQuery"),
  ("duckdb", "DuckDB"),
  ("databricks", "Databricks SQL"),
  ("fabric_warehouse", "Microsoft Fabric Warehouse"),

  # Beta / limited SQLAlchemy reflection
  ("trino", "Trino (beta, limited reflection)"),
  ("presto", "Presto (beta, limited reflection)"),
  ("clickhouse", "ClickHouse (beta, limited reflection)"),

  # Manual / no SQLAlchemy reflection yet
  ("teradata", "Teradata (manual, no reflection)"),
  ("db2", "IBM DB2 (manual, no reflection)"),
  ("hana", "SAP HANA (manual, no reflection)"),
  ("sapr3", "SAP R/3 (manual, no reflection)"),
  ("exasol", "Exasol (manual, no reflection)"),

  # File-based
  ("csv", "CSV File(s)"),
  ("parquet", "Parquet File(s)"),
  ("excel", "Excel / XLSX File(s)"),
  ("json", "JSON File(s)"),
  ("jsonl", "JSON Lines File(s)"),

  # API-based
  ("rest", "REST API"),
  ("graphql", "GraphQL API (manual, no reflection)"),

  # Cloud / Transport layers
  ("s3", "Amazon S3 Storage (manual, no reflection)"),
  ("gcs", "Google Cloud Storage (manual, no reflection)"),
  ("azureblob", "Azure Blob Storage (manual, no reflection)"),
  ("sftp", "SFTP Location (manual, no reflection)"),
], key=lambda x: x[1])

DIALECT_HINTS = {
  # SQLAlchemy-supported
  "mssql": "Driver: ODBC Driver 18 (pyodbc). Install `sqlalchemy` + `pyodbc`. Example in docs/source_backends.md.",
  "postgres": "Driver: psycopg2. Install `sqlalchemy[postgresql]`.",
  "mysql": "Driver: mysqlclient or pymysql.",
  "sqlite": "Built-in SQLite; perfect for local tests.",
  "oracle": "Driver: python-oracledb.",
  "snowflake": "Install `snowflake-sqlalchemy`. Requires account, warehouse, and database parameters.",
  "redshift": "Install `sqlalchemy-redshift`. PostgreSQL-compatible dialect.",
  "bigquery": "Install `sqlalchemy-bigquery`. Supports ADC and service-account auth.",
  "duckdb": "Install `duckdb-engine`. Local or remote connections supported.",
  "databricks": "Install `databricks-sqlalchemy`. Use SQL Warehouse endpoints. Reflection may be limited.",

  # Beta / limited
  "trino": "Install `sqlalchemy-trino`. Beta; reflection partially supported.",
  "presto": "Install `sqlalchemy-presto`. Beta; reflection limited.",
  "clickhouse": "Install `clickhouse-sqlalchemy`. Beta; limited type mapping.",

  # Manual (document-only)
  "teradata": "Manual only; no SQLAlchemy dialect. Schema import not yet supported.",
  "db2": "Manual only; IBM DB2 dialect incomplete. Schema import not supported.",
  "hana": "Manual only; use SAP HANA SQL over ODBC/JDBC bridge if needed.",
  "sapr3": "Manual only; SAP R/3 typically via IDoc, RFC, or flat extracts.",
  "exasol": "Manual only; reflection not supported yet.",

  # File-based
  "csv": "Specify path or pattern in SourceDataset.",
  "parquet": "Specify folder/prefix.",
  "excel": "Specify workbook and sheet name.",
  "json": "Specify path or pattern.",
  "jsonl": "Specify folder or file pattern.",

  # API-based
  "rest": "Document endpoint and auth.",
  "graphql": "Manual only; document endpoint and query. Adapter planned.",

  # Cloud / Transport
  "s3": "Manual only; specify bucket and prefix. Used for file ingestion.",
  "gcs": "Manual only; specify bucket and path. Used for file ingestion.",
  "azureblob": "Manual only; specify container and path. Used for file ingestion.",
  "sftp": "Manual only; specify host and path. Used for file ingestion.",

  # Default fallback
  "default": "No specific notes. See docs/source_backends.md for examples.",
}

INGEST_CHOICES = [
  ("none", "None"), 
  ("external", "External"), 
  ("native", "Native")
]

INCREMENT_INTERVAL_CHOICES = sorted([
  ("year", "Year"), 
  ("month", "Month"), 
  ("day", "Day")
], key=lambda x: x[1])

DATATYPE_CHOICES = sorted([
  ("STRING", "String"), 
  ("INTEGER", "Integer"), 
  ("BIGINT", "Big Integer"), 
  ("DECIMAL", "Decimal"), 
  ("FLOAT", "Float"), 
  ("BOOLEAN", "Boolean"), 
  ("DATE", "Date"), 
  ("TIME", "Time"), 
  ("TIMESTAMP", "Timestamp"),
  ("BINARY", "Binary"), 
  ("UUID", "UUID"), 
  ("JSON", "JSON")
], key=lambda x: x[1])

PII_LEVEL_CHOICES = [
  ("none", "No personal data"),
  ("personal_data", "Personal data"),
  ("special_category_data", "Special category personal data"),
]

ACCESS_INTENT_CHOICES = [
  ("internal_reporting", "Internal Reporting"),
  ("analytics", "Analytics / BI"),
  ("ml_training", "Machine Learning / AI"),
  ("compliance", "Regulatory / Compliance"),
  ("exploration", "Ad-hoc Exploration"),
  ("integration", "System Integration"),
]

ROLE_CHOICES = sorted([
  ("business", "Business Owner"), 
  ("technical", "Technical Owner"), 
  ("steward", "Data Steward")
], key=lambda x: x[1])

SENSITIVITY_CHOICES = [
  ("public", "Public"),
  ("internal", "Internal"),
  ("confidential", "Confidential"),
  ("highly_confidential", "Highly Confidential")
]

MATERIALIZATION_CHOICES=[
  ("table", "table"),
  ("view", "view"),
  ("incremental", "incremental"),
  ("external_passthrough", "external_passthrough"),
]

AGGREGATE_MODE_CHOICES = [
  ("grouped", "Grouped"), 
  ("global", "Global"),
]

ORDER_BY_DIR_CHOICES = [
  ("ASC", "ASC"),
  ("DESC", "DESC"),
]

NULLS_PLACEMENT_CHOICES = [
  ("", "Dialect default"),
  ("FIRST", "NULLS FIRST"),
  ("LAST", "NULLS LAST"),
]

WINDOW_FUNCTION_CHOICES = [
  ("ROW_NUMBER", "ROW_NUMBER"),
  ("RANK", "RANK"),
  ("DENSE_RANK", "DENSE_RANK"),
  ("NTILE", "NTILE"),
  ("LAG", "LAG"),
  ("LEAD", "LEAD"),
  ("FIRST_VALUE", "FIRST_VALUE"),
  ("LAST_VALUE", "LAST_VALUE"),
  ("SUM", "SUM"),
  ("AVG", "AVG"),
  ("MIN", "MIN"),
  ("MAX", "MAX"),
  ("COUNT", "COUNT"),
]

WINDOW_FRAME_TYPE_CHOICES = [
  ("", "No explicit frame"),
  ("ROWS", "ROWS"),
  ("RANGE", "RANGE"),
]

WINDOW_FRAME_START_CHOICES = [
  ("", "Select start"),
  ("UNBOUNDED_PRECEDING", "UNBOUNDED PRECEDING"),
  ("PRECEDING", "n PRECEDING"),
  ("CURRENT_ROW", "CURRENT ROW"),
  ("FOLLOWING", "n FOLLOWING"),
]

WINDOW_FRAME_END_CHOICES = [
  ("", "Select end"),
  ("PRECEDING", "n PRECEDING"),
  ("CURRENT_ROW", "CURRENT ROW"),
  ("FOLLOWING", "n FOLLOWING"),
  ("UNBOUNDED_FOLLOWING", "UNBOUNDED FOLLOWING"),
]

WINDOW_ARG_TYPE_CHOICES = [
  ("column", "Column"),
  ("int", "Integer literal"),
  ("str", "String literal"),
]

JOIN_TYPE_CHOICES = [
  ("inner", "INNER"),
  ("left", "LEFT"),
  ("right", "RIGHT"),
  ("full", "FULL"),
  ("cross", "CROSS"),
]

OPERATOR_CHOICES = [
  ("=", "="),
  ("!=", "!="),
  ("<", "<"),
  ("<=", "<="),
  (">", ">"),
  (">=", ">="),
  ("LIKE", "LIKE"),
  ("IN", "IN"),
  ("BETWEEN", "BETWEEN"),
  ("IS NULL", "IS NULL"),
  ("IS NOT NULL", "IS NOT NULL"),
]

RELATIONSHIP_TYPE_CHOICES=[
  ("n_to_1", "n to 1"),
  ("1_to_n", "1 to n"),
  ("1_to_1", "1 to 1"),
  ("n_to_m", "n to m (future)"),
]

GRAIN_STATUS_CHOICES = [
  ("undefined", "Undefined"),
  ("suggested", "Suggested"),
  ("confirmed", "Confirmed"),
  ("needs_review", "Needs Review"),
]

GRAIN_PROVENANCE_CHOICES = [
  ("manual", "Manual"),
  ("inherited", "Inherited"),
  ("derived", "Derived"),
  ("migrated_note", "Migrated Note"),
]

ENVIRONMENT_CHOICES=[
  ("dev", "Development"),
  ("test", "Test"),
  ("prod", "Production"),
]

SYSTEM_COLUMN_ROLE_CHOICES = [
  ("", "—"),

  # Identity & keys
  ("business_key", "Business key"),
  ("surrogate_key", "Surrogate key"),
  ("foreign_key", "Foreign key"),
  ("entity_key", "Entity key"),

  # Change detection
  ("row_hash", "Row hash"),

  # Technical / forensics
  ("payload", "Payload"),
  ("load_run_id", "Load run id"),
  ("loaded_at", "Loaded at timestamp"),

  # Reference member control
  ("inferred_member", "Inferred member"),
  ("default_member", "Default member"),

  # Versioning (Hist)
  ("version_started_at", "Version started at"),
  ("version_ended_at", "Version ended at"),
  ("version_state", "Version state"),
]

LINEAGE_ORIGIN_CHOICES=[
  ("direct", "Direct"),
  ("derived", "Derived"),
  ("lookup_join", "Lookup Join"),
  ("constant", "Constant"),
  ("surrogate_key", "Surrogate Key"),
  ("foreign_key", "Foreign Key"),
  ("query_derived", "Query Derived"),
]

TARGET_COMBINATION_MODE_CHOICES=[
  ("single", "Single upstream (no combination)"),
  ("union", "Union of multiple upstream datasets"),
  # later: ("join", "Join multiple upstream datasets"),
  # later: ("manual", "Custom SQL defined by user"),  
]

TARGET_DATASET_INPUT_ROLE_CHOICES=[
  ("primary", "Primary (golden source)"),
  ("enrichment", "Enrichment (same entity, more attributes)"),
  ("reference_lookup", "Reference Lookup / Code table"),
  ("audit_only", "Audit / Technical Metadata only"),
]

BIZ_ENTITY_ROLE_CHOICES=[
  ("core_entity", "Core entity"),
  ("fact", "Fact table"),
  ("dimension", "Dimension"),
  ("reference", "Reference / master data"),
]

INCREMENTAL_STRATEGY_CHOICES = [
  ("full", "Full load (truncate + reload)"),
  ("append", "Append-only incremental load"),
  ("merge", "Merge (upsert by business key, handle deletes)"),
  ("snapshot", "Snapshot-based load"),
  ("historize", "Historization (SCD2) dataset"),
]

# Auto import via SQLAlchemy (stable)
SUPPORTED_SQLALCHEMY = {
  "mssql","postgres","mysql","sqlite","oracle",
  "snowflake","redshift","bigquery","duckdb","databricks",
}

# Beta (limited reflection)
BETA_SQLALCHEMY = {
  "trino","presto","clickhouse",
}

# Manual/documentation-only (no reflection)
MANUAL_TYPES = {
  "teradata","db2","hana","sapr3","exasol",
  "graphql", "s3","gcs","azureblob","sftp",
}

# Types that support automated metadata import without SQLAlchemy inspection.
# These types should show the "Import" button in the UI and be handled by
# ImportService via a dedicated non-relational import path.
AUTO_IMPORT_NON_SQLALCHEMY = {
  # REST API
  "rest",

  # Flat/semistructured files
  "csv",
  "json",
  "jsonl",
  "parquet",
  "excel",
}

# Optional: human labels for badges
TYPE_SUPPORT_LABEL = {
  "auto": "Auto import",
  "beta": "Beta",
  "manual": "Manual only",
}

# Optional: bootstrap badge classes
TYPE_BADGE_CLASS = {
  "auto": "bg-success",
  "beta": "bg-warning text-dark",
  "manual": "bg-secondary",
}

def classify_type(code: str) -> str:
  """
  Classifies system/source type into: 'auto' | 'beta' | 'manual'.
  """
  t = (code or "").lower()

  if t in SUPPORTED_SQLALCHEMY:
    return "auto"

  if t in BETA_SQLALCHEMY:
    return "beta"

  # Non-SQLAlchemy auto import types (REST / files).
  if t in AUTO_IMPORT_NON_SQLALCHEMY:
    return "auto"  

  return "manual"

# Business Semantics: Base Metric aggregation and relationship-specific rollup.
SEMANTIC_METRIC_TYPE_CHOICES = [
  ("base", "Base Metric"),
  ("derived", "Derived Metric"),
]

SEMANTIC_AGGREGATION_CHOICES = [
  ("sum", "SUM"),
  ("count", "COUNT"),
  ("count_distinct", "COUNT DISTINCT"),
  ("average", "AVERAGE"),
  ("min", "MIN"),
  ("max", "MAX"),
]

SEMANTIC_ROLLUP_STRATEGY_CHOICES = [
  ("default", "Default"),
  ("last_available", "Last Available"),
  ("first_available", "First Available"),
  ("average", "Average"),
]



# Business Semantics: Derived Metric expression and evaluation context.
SEMANTIC_EXPRESSION_NODE_TYPE_CHOICES = [
  ("metric_reference", "Metric Reference"),
  ("literal", "Numeric Literal"),
  ("add", "Add"),
  ("subtract", "Subtract"),
  ("multiply", "Multiply"),
  ("divide", "Divide"),
  ("negate", "Negate"),
]

SEMANTIC_CONTEXT_STATE_CHOICES = [
  ("current", "Current"),
  ("roll_up", "Roll Up"),
  ("remove", "Remove"),
]


# Business Semantics: Time Intelligence is bound to a Calendar Relationship Role.
SEMANTIC_TIME_RANGE_CHOICES = [
  ("current", "Current Period"),
  ("year_to_date", "Year to Date"),
  ("quarter_to_date", "Quarter to Date"),
  ("month_to_date", "Month to Date"),
  ("rolling", "Rolling"),
]

SEMANTIC_TIME_SHIFT_CHOICES = [
  ("none", "No Shift"),
  ("previous_period", "Previous Period"),
  ("previous_year", "Previous Year"),
]


# Generated Calendar: configuration and typed hierarchy semantics.
CALENDAR_RANGE_MODE_CHOICES = [("rolling", "Rolling years"), ("fixed", "Fixed years")]
CALENDAR_RETENTION_CHOICES = [("keep_history", "Keep history"), ("prune_to_range", "Prune to range")]
CALENDAR_HIERARCHY_KIND_CHOICES = [("", "Not a Calendar hierarchy"), ("gregorian", "Gregorian"), ("iso_week", "ISO Week"), ("fiscal", "Fiscal")]
CALENDAR_PERIOD_CHOICES = [
  ("", "Not a Calendar period"), ("date", "Date"),
  ("year", "Year"), ("quarter", "Quarter"), ("month", "Month"),
  ("iso_week_year", "ISO Week Year"), ("iso_week", "ISO Week"),
  ("fiscal_year", "Fiscal Year"), ("fiscal_quarter", "Fiscal Quarter"),
  ("fiscal_month", "Fiscal Month"),
]
