# ⚙️ Load SQL Architecture

This document describes how elevata transforms metadata into executable SQL for load operations.

---

## 🔧 1. Overview

The load SQL pipeline turns metadata into **complete SQL statements** suitable for execution on analytical backends.

High‑level flow:

```
Metadata → Logical Plan → Expression AST → Dialect Rendering → SQL Load Statement → Execution
```

The system is designed so that:

- metadata remains backend‑agnostic  
- logical plans describe *what* is required, not *how* it is written  
- dialects encapsulate syntactic differences  
- execution engines are decoupled from SQL generation

> **Note**  
> This document focuses on load SQL generation, rendering and materialization contracts.  
> Execution order, orchestration semantics, retries, failure handling, and execution observability are described separately in [Load Execution & Orchestration Architecture](load_execution_architecture.md).

---

## 🔧 2. Logical Plans for Load Operations

elevata represents load operations using SQL primitives:

- `LogicalSelect` – core building block  
- `LogicalUnion` – multi-source resolution  
- `SubquerySource` – ranking, filtering, pre‑aggregation  

Logical plans are intentionally **dialect‑neutral**.

---

## 🔧 3. Expression AST in Load SQL

Every column expression is represented as an AST node during load generation.

Supported node types include:

- `ColumnRef`  
- `Literal`  
- `ExprRef`  
- `ConcatExpr`  
- `ConcatWsExpr`  
- `CoalesceExpr`  
- `WindowFunctionExpr`  
- `Hash256Expr`  

The AST guarantees that:

- hashing is consistent across dialects  
- CONCAT / COALESCE behave uniformly  
- window functions are structured, not string‑built  
- SQL remains predictable and comparable

---

## 🔧 4. Dialect Rendering

After a logical plan is constructed, the selected dialect renders the plan and its AST into concrete SQL.

```
sql = dialect.render_select(plan)
```

Each dialect implements:

- identifier quoting  
- literal rendering  
- hashing functions  
- CONCAT / CONCAT_WS  
- COALESCE  
- window functions  
- subqueries and unions  

This ensures consistent semantics while using native SQL syntax per backend.

---

## 🔧 5. Intent layer (generation + ingestion)

elevata uses a small "intent layer" to keep core decisions consistent across target generation, ingestion, drift detection and quality checks.

### 🧩 Landing intent
The function `landing_required(SourceDataset)` determines whether a dataset conceptually requires a RAW landing object.

Decision rules:

- `SourceDataset.integrate` must be True (hard gate).  
- `SourceDataset.generate_raw_table` overrides the system default.  
- If unset, inherit `System.generate_raw_tables`.  

This decision is shared across:

- RAW target generation  
- ingestion execution planning  
- drift detection and quality checks

### 🧩 Ingestion mode
The function `resolve_ingest_mode(SourceDataset)` determines how RAW is populated:

- `native`: elevata extracts and loads  
- `external`: an external tool populates RAW; elevata validates + continues  
- `none`: no landing ingestion (federated/virtual access)  

If RAW landing is required but `include_ingest='none'`, configuration is inconsistent and must fail fast.

### 🧩 Allowed states (RAW landing × include_ingest)

The decision whether a RAW landing exists is driven by `landing_required(SourceDataset)`. The execution mode is driven by `System.include_ingest`, but only becomes relevant when RAW landing is required.

| landing_required | include_ingest | Result / behavior |
|-----------------|----------------|-------------------|
| false           | none           | ✅ Valid. No RAW landing. Ingestion is skipped (federated/virtual or intentionally no landing). |
| false           | external       | ✅ Valid (ignored). No RAW landing, so ingestion is skipped. |
| false           | native         | ✅ Valid (ignored). No RAW landing, so ingestion is skipped. |
| true            | native         | ✅ Valid. elevata performs native ingestion (extract + load into RAW). |
| true            | external       | ✅ Valid. RAW is populated by an external tool; elevata ensures or checks the landing and skips ingestion. Controlled execution verifies new or changed declared landing contracts before recording them. |
| true            | none           | ❌ Invalid. Configuration inconsistency: RAW landing is required but no ingestion mode is enabled. Must fail fast. |

Notes:

- `include_ingest` is only actionable when `landing_required=True`.  
- For `include_ingest=external`, elevata does not extract data but still logs runs and can run drift/quality checks on RAW.

---

## 🔧 6. Load Runner

The **Load Runner CLI** (`elevata_load`) orchestrates SQL generation and execution.

It:

- resolves the active profile and target system  
- reads target dataset metadata  
- constructs the logical plan  
- renders SQL via the active dialect  
- optionally executes SQL in the target warehouse  

The same pipeline is used for SQL preview and execution.

A named `PartialLoad` changes only **which datasets enter the resolved execution scope**. It does not introduce a separate SQL-generation path or load mode. Every selected dataset keeps its existing `LoadPlan`, incremental strategy, delete-detection behavior, and historization semantics.

---

## 🔧 7. Deterministic Generation

The SQL generation pipeline is fully deterministic:

- stable business-key ordering  
- stable hashing patterns  
- stable helper column naming  
- stable logical plan structure  

This guarantees reproducible SQL and predictable diffs.

---

## 🔧 8. Merge‑based SQL Generation

Rawcore uses source-window incremental merge; Bizcore uses full-source merge. Sections 8.1–8.5 describe Rawcore.

### 🧩 8.1 Source Resolution

For targets using `incremental_strategy = "merge"`, the SQL layer resolves the Stage upstream dataset as the merge source:

- source: `stage.<table> AS s`  
- target: `rawcore.<table> AS t`  

Lineage metadata guarantees compatible natural keys and attribute sets.

### 🧩 8.2 Natural Key Join

Natural key fields define:

- the merge join condition  
- identification of new vs. existing rows  
- delete‑detection scope  

If no natural key is defined, SQL generation fails.

### 🧩 8.3 Logical Plan Reuse

All column expressions used in UPDATE and INSERT branches are reused from the logical plan.

Business logic is defined once and rendered consistently.

### 🧩 8.4 Dialect‑dependent Strategy

Dialects choose between:

- native `MERGE` statements  
- fallback `UPDATE` + `INSERT ... WHERE NOT EXISTS` patterns  

Both paths reuse the same logical plan expressions.

### 🧩 8.5 Delete Detection

Delete detection is implemented as a separate anti‑join statement that runs before the merge.

The SQL layer translates incremental scope filters from source lineage into target column expressions.

The incremental scope used for delete detection is derived from `SourceDataset.portable_increment_filter` and translated via lineage into target column references. The runtime delta cutoff is resolved by the load runtime and rendered through the portable predicate contract.


---

### 🧩 8.6 Bizcore Full-Source Merge

A user-modeled Bizcore table configured with `incremental_strategy = "merge"` uses its canonical logical projection as the complete upsert source, without a source incremental window. A qualified Surrogate Key takes precedence over a declared Business Key; composite Business Keys are supported. Invalid identity contracts block execution rather than falling back to a full refresh.

The runtime prepares a typed source snapshot and validates source and target match keys and any qualified alternate Business Key for NULL values and duplicates before target DML. For an adopted Rawcore Surrogate Key and its complete, unchanged Business Key from the same authoritative projection, cross-load identity consistency is assumed under the stable upstream identity contract rather than independently validated. This does not establish physical Rawcore uniqueness or detect changed key mappings between loads. Other modeled immutable identity combinations retain cross-load consistency checks, using set-based validation after full key checks. The snapshot is reused for merge and, when configured, delete detection. Key columns are immutable in matched rows. A separately authorized Architecture `FULL_REBUILD` remains a distinct execution decision.

For Rawcore and Bizcore, **Handle Deletes** is an optional policy for merge tables, not a full-refresh setting. The editor hides the field outside its applicable context without resetting the configured value. Switching back to an eligible merge context restores the saved policy; a full refresh replaces the current dataset independently of it. For an existing active user-modeled Bizcore merge table, enable Handle Deletes after saving the source model. Authoring validates the current delete contract when the policy is applicable; runtime validates it again before physical target changes. If reactivating a saved policy fails validation, the policy can be disabled in the form before retrying. Disable Handle Deletes before changing the upstream selection while remaining in the eligible merge context.

Delete detection requires a certified complete authoritative projection. Serving lineage and semantic relationships do not constrain Bizcore materialization; semantic relationships describe analytical associations, not enforced physical foreign keys. Bizcore delete detection does not enforce dependent-key referential integrity. It rejects empty snapshots and snapshots proven to contain only default members when the source marker can be traced. An unfiltered identity-preserving projection or an exclusive, proven default-member exclusion can qualify; arbitrary filters, joins, aggregates and unions cannot establish completeness. These safeguards do not prove that every upstream delivery is complete.

The Dataset Editor MERGE preview shows the canonical source projection and dialect-specific target DML, without runtime snapshot setup or validation SQL. It is a design view, not an executable load script. Controlled execution output presents the snapshot, validation checks and target DML; BigQuery uses the executable transaction script, while other dialects use a runtime-managed sequence. MSSQL, PostgreSQL, DuckDB and Fabric use transactional execution with platform-specific coordination. Databricks and Snowflake use native atomic target DML with a stable snapshot, but validation and DML do not share a transaction. External concurrent writers remain subject to platform-specific isolation limits.

On BigQuery, the populated temporary merge snapshot remains available until the transaction commits. Snapshot cleanup runs after COMMIT as a separate best-effort operation. Validation, MERGE and COMMIT failures remain execution failures; a cleanup diagnostic after a successful commit is reported separately rather than turning a committed merge into a failed load.

---

### 🧩 Generated Calendar tables

Calendar-owned Bizcore tables are maintained by the dedicated Calendar runtime inside normal load orchestration. The associated Serving view follows ordinary dataset SQL rendering. Calendar range and retention behavior is defined by the Calendar Definition, not by an analytical Metric Time Context. See [Semantic Layer & Catalog](semantic_layer.md).

---

## 🔧 9. Execution Semantics

Execution semantics are defined by target layer:

| Layer     | Behaviour |
|----------|-----------|
| `raw`    | Native acquisition replaces extracted landing contents; external landing population remains external |
| `stage`  | Table materialization replaces contents; views follow the modeled view contract |
| `rawcore`| Replace only when `mode = full`; incremental runs never truncate |
| `bizcore`| Full refresh or full-source merge; authorized rebuilds remain explicit |
| `*_hist` | Versioned updates in ordinary loads; destructive history resets require explicit authorization |

Modeled SQL transformations run **inside the target system**. Native RAW acquisition extracts and transfers data from the configured sources; generated Calendars use their dedicated runtime. An approved rebuild or reviewed [on-demand Initial Load](architecture_control_plane.md#on-demand-initial-load) is distinct from ordinary configured execution.

---

## 🔧 10. Controlled Reference Completion

Controlled Reference Completion is rendered as deterministic load-time SQL for modeled rawcore references.

The execution order is intentionally stable:

```text
1. Ensure the loaded dataset's own default member where applicable  
2. Ensure referenced parent default members for enabled fallback references  
3. Insert inferred parent members for complete missing parent keys where enabled  
4. Map still-unresolved child reference keys to the parent default member where enabled
```

This order preserves the reference priority:

```text
real parent > inferred parent > default member > unresolved
```

Default Member Fallback is controlled by `default_member_fallback_enabled` on the modeled `TargetDatasetReference`. Enabling `inferred_members_enabled` automatically enables the fallback as a modeling default, but users can disable the fallback explicitly afterwards.

Fallback updates do not create parent rows. They update child reference keys only when no matching parent row exists after real and inferred parents have been considered. Null, empty or blank values in any modeled reference component make a composite reference incomplete for fallback purposes unless the calculated child reference key still matches an existing parent row. Business-invalid but technically complete values are not interpreted by this runtime feature; they remain candidates for inferred members when enabled or for separate quality checks.

Controlled reference completion also contributes runtime execution dependencies. When inferred members or Default Member Fallback are enabled for a reference, the referenced parent dataset is scheduled before the child dataset. This strengthens execution order without turning the reference into semantic lineage.

---

## 🔧 11. Execution, Auto‑Provisioning & Warehouse Logging

### 🧩 11.1 Execution Modes

`elevata_load` supports:

- **Dry‑run**: render SQL without executing it  
- **Execute** (`--execute`): render and execute SQL in the target warehouse

### 🧩 11.2 Layer-aware execution (RAW = ingestion)

`elevata_load --execute` is intentionally **layer-aware**:

- For `raw` targets, `--execute` dispatches the configured ingestion mode. Native ingestion populates RAW; external ingestion skips population and may perform non-destructive landing provisioning or controlled contract verification.  
- For downstream layers (`stage`, `rawcore`, `*_hist`, `bizcore`, `serving`), execution applies the applicable table or view materialization contract through warehouse-native SQL. Calendar-owned tables use the dedicated Calendar runtime.

Why this matters:

- elevata treats **ingestion as a first-class citizen** of the pipeline.  
- The same lineage metadata that drives target generation also drives ingestion planning.  
- Ingestion and downstream transformations share the modeled architecture and execution scope without transferring ownership of external data population.

Practical rule:

- For native RAW ingestion, elevata brings the data in. For external ingestion, the operator or external tool supplies the data; landing verification does not verify its population.  
- If you `--execute` a Stage model, elevata assumes that its upstream exists inside the target execution context  
  (RAW landing or federated/external availability), and will fail fast otherwise.

#### 🔎 Ingestion configuration (`ingestion_config`)

For RAW ingestion, source connection details and behavior are defined via `SourceDataset.ingestion_config`.

- For relational sources, scoping is controlled through `portable_static_filter` and `portable_increment_filter`.  
- For non-relational sources (Files / REST), `ingestion_config` contains connector-specific parameters (e.g. `uri` or `url`).

Native RAW ingestion uses full replacement of the extracted landing contents. External RAW ingestion does not replace or truncate landing data. The separate [external landing schema evolution contract](schema_evolution.md) limits any controlled changes to supported non-destructive operations.

#### 🔎 Native RAW transport contract

Native RAW ingestion transfers bounded batches with the modeled column ordering through the target dialect. Qualified DuckDB batches use Arrow, PostgreSQL batches use COPY, and SQL Server batches use Microsoft ODBC parameter arrays. The SQL Server writer transports exact DECIMAL values as bounded Unicode parameters so the database retains ownership of numeric conversion, rounding and overflow; unqualified inputs or drivers retain the established parameter path. A failed native batch is not retried through another writer, and batch transactions do not imply atomic replacement of an entire RAW landing.

The relational landing is normally dropped and recreated, or emptied where the dialect uses a truncate/delete fallback, before extraction and writing. Transport selection before inserting data therefore does not mean the pre-load landing is preserved. If acquisition or a later write fails, the landing may be empty or incomplete. Inspect the failed outcome and verify the landing before permitting dependent processing. Recover through a reviewed rerun of the appropriate acquisition scope rather than appending individual files or replaying an uncertain write.

#### 🔎 BigQuery native RAW ingestion

BigQuery relational RAW ingestion selects one transport per load before the first insertion into the landing. Smaller loads keep the existing streaming insert path. A bounded lookahead selects Parquet at 50,000 prepared rows or an estimated 32 MiB of Python scalar buffers (plus at most one extraction chunk). These are conservative implementation defaults, not a universal performance crossover. Qualified flat scalar targets use an explicit Arrow schema derived from the physical BigQuery schema, including exact decimal precision and scale, microsecond timestamps, and binary values. Unqualified schemas or unavailable PyArrow retain streaming before writing; conversion and load-job errors never trigger a transport switch. Extraction pages remain bounded and are written as Parquet row groups into a single temporary file at a time. Files rotate at 1,000,000 rows or approximately 512 MiB (soft file size target, checked after each row group). Each file is appended with a distinct job ID, CREATE_NEVER, and a verified output row count. The local temporary file is removed on ordinary completion or failure; provision sufficient local temporary disk space. Multiple completed jobs are not a whole-landing transaction. File/API JSON landing retains its existing writer.

#### 🔎 Databricks native RAW ingestion

Databricks uses native positional parameters with the official SQL connector (4.x) and SQLAlchemy dialect (2.x). The RAW writer inspects the actual flat scalar target schema to preserve numeric precision, binary values, and UTC microseconds. For qualified flat scalar contracts, small relational loads and file/API landing batches use bounded, natively bound JSON with explicit physical casts and strict ANSI semantics. Unqualified physical contracts retain native DB-API binding; generic parameterized statements execute individually instead of expanding a batch into a single statement with excessive parameter markers. The JSON batch target is 256 KiB (a single row may use up to 512 KiB); oversized rows fail explicitly instead of bypassing native binding.

Relational loads with a complete flat target contract and an explicitly configured Unity Catalog select Parquet at 10,000 rows, an estimated 32 MiB of lookahead buffers (plus at most one extraction page), or when a large scalar row suggests a risk of exceeding JSON request limits (estimated scalar memory of at least 128 KiB per row). This is an initial conservative threshold, not a universal crossover. A uniquely named managed volume is created for the load in the target schema. The connector permits local staging access only within its private temporary directory. Typed Arrow row groups are written to one file at a time; files rotate at 1,000,000 rows or approximately 512 MiB. Each immutable file is uploaded once under a unique name and loaded using COPY INTO with an explicit file filter, schema evolution disabled and force disabled. Successful COPY operations are checked against the target cardinality. Only the volume created by that load is eligible for cleanup.

If Parquet is not eligible, PyArrow is unavailable, or managed-volume creation is explicitly rejected as unsupported or denied before inserting landing data, the qualified JSON transport is selected. Unknown DDL outcomes, conversion errors, upload errors and COPY errors do not trigger replay or fallback. A cleanup error is logged separately. As with other bounded RAW transports, multiple writes do not constitute a whole-landing transaction.

### 🧩 11.3 Auto‑Provisioning

When enabled, execution automatically provisions:

- target schemas  
- the meta schema  
- the `load_run_log` table  

All DDL is idempotent.

### 🧩 11.4 Warehouse‑level Load Run Log

Each executed load writes a row into `meta.load_run_log`, capturing:

- batch and load run IDs  
- target dataset and system  
- load mode and flags  
- timestamps and durations  
- execution status and error details  

This enables warehouse‑native observability and auditing.

### 🧩 11.5 Schema Evolution (MigrationPlan-driven)

Before executing generated DML, elevata applies deterministic **schema evolution steps** that align physical target tables with metadata-defined schemas:

- `ENSURE_SCHEMA` (idempotent)  
- `RENAME TABLE` (dataset rename via `former_names`)  
- `RENAME COLUMN` (column rename via `former_names`)  
- `ADD COLUMN` (when safe and supported)  
- `DROP COLUMN` (policy-gated; disabled by default)  
    - Base tables: enabled via `ELEVATA_ALLOW_AUTO_DROP_COLUMNS=true`  
    - `_hist` tables: enabled via `ELEVATA_ALLOW_AUTO_DROP_HIST_COLUMNS=true`  

Schema evolution steps are derived from the **Architecture MigrationPlan** and executed by the applier. Destructive operations remain policy-gated and are only executed when explicitly enabled.

Table creation remains the responsibility of the load runner via `ensure_target_table(...)`.

---

## 🔧 12. Load Observability & Debugging

Load runs expose structured summaries, batch grouping, and CLI‑level logging to support debugging and monitoring.

---

## 🔧 13. CLI Usage

The `elevata_load` command supports preview, debugging, batch execution, and warehouse execution.

---

## 🔧 14. Execute Mode

The `--execute` flag enables direct execution of load SQL in the target warehouse via dialect‑specific execution engines.

---

© 2025-2026 elevata - Technical Documentation
