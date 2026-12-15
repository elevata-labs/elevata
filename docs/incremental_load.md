# ⚙️ Incremental Load Architecture

> How elevata uses metadata-defined identities for Rawcore incremental processing and Bizcore full-source merge.

---

## 🔧 1. Overview
The incremental loading framework in elevata provides a **metadata-driven, deterministic** way to keep Rawcore datasets up to date. It relies entirely on the metadata model - especially lineage - rather than hardcoded mapping rules.

Sections 2–7 describe the source-window incremental Rawcore workflow. User-modeled Bizcore merge tables use a separate full-source merge contract, described in section 8 below.

Incremental logic is configured per `TargetDataset` using:

- `incremental_strategy = "full" | "merge"`  
- `handle_deletes = True | False`  

Supported strategies:

- **full** → full rebuild  
- **merge** → incremental upsert based on natural key lineage  

---

## 🔧 2. Source-side incremental scoping (Ingestion)

Rawcore incremental processing can be paired with **incremental scoping during source ingestion**.

This is controlled at the SourceDataset level via:

- `portable_static_filter` - permanent source-row scoping applied during ingestion  
- `portable_increment_filter` - time-based incremental source-row scoping using the runtime delta cutoff  

Key rules:

- `portable_static_filter` is applied only during ingestion (RAW or stage-direct-source)  
- `portable_increment_filter` is applied during ingestion and delete detection  
- Incremental scoping during native ingestion does **not** imply incremental RAW storage; the native ingestion path replaces the landing contents. External ingestion owns data population and is not executed by elevata.

This ensures consistency between:

- extracted source data  
- incremental merge logic  
- delete detection scope  

### 🧩 2.1 Interaction with Partial Loads

A `PartialLoad` is an **architecture execution scope**, not a row-level or time-window filter. It selects explicit `TargetDataset` execution roots; elevata resolves their required upstream dependencies and mandatory system-managed companions.

Partial Load execution therefore does **not** create separate incremental semantics:

- `SourceDataset.portable_static_filter` and `SourceDataset.portable_increment_filter` define source row scoping.  
- Each `TargetDataset` keeps its normal full, merge, delete-detection, and historization behavior.  
- Partial Loads do not create, reset, or replace incremental state or watermarks.  
- A dataset reached through a Partial Load is processed exactly as it would be in the full execution scope.

This separation prevents architecture subsetting from being confused with source-data subsetting.

---

## 🔧 3. Core Concepts

### 🧩 Metadata-driven behavior
Incremental behavior is determined solely by metadata. No external configuration or custom SQL is needed.

### 🧩 Lineage as the authoritative contract
Lineage defines:

- which columns form the natural key  
- how Stage maps to Rawcore  
- which columns participate in merge  
- which expressions are used upstream  

This eliminates the need for a separate incremental field map.

### 🧩 Stable surrogate keys
Rawcore surrogate keys are deterministic hash keys derived from the natural key and the environment-local runtime pepper. Portable metadata stores `{runtime:pepper}`; the concrete secret is resolved when parsed for runtime SQL rendering.  
They are not the match key for Rawcore merge. Qualified Surrogate Keys can be used by Bizcore full-source merge.

---

## 🔧 4. Incremental Strategies

### 🧩 Full Load
A full load recreates or truncates the Rawcore table and inserts *all* upstream rows.
Used when:

- initial load  
- upstream structure changed heavily  
- incremental strategy is intentionally disabled  

### 🧩 Merge Load (Incremental Upsert)
A merge load performs:

1. **INSERT** new records  
2. **UPDATE** existing records when upstream attributes changed  
3. optional **DELETE detection** for records that disappeared upstream  

Natural key lineage defines the merge join condition.

Rawcore merge requires effective materialization as a **table**. The Metadata Health Check prevents invalid configurations.

---

## 🔧 5. Delete Detection
If `handle_deletes=True`, elevata generates a dialect-aware anti-join delete.

Example pattern:
```sql
DELETE FROM rc_table rc
WHERE NOT EXISTS (
  SELECT 1
  FROM stg_table s
  WHERE <natural key match>
);
```

Key characteristics:

- derived entirely from natural key lineage  
- removes rows no longer present in *any* Stage input  
- executed after merge  
- implemented for all dialects via the `SqlDialect` abstraction  

---

## 🔧 6. Lineage-Driven Mapping
Lineage determines all mappings:

- natural key → merge condition  
- business keys → declared identity (analytical Grain is a separate contract)  
- additional attributes → column-level lineage expressions  

This ensures:

- no manual mapping maintenance  
- automatic propagation of renames, datatypes, and transformations  
- SQL preview shows the real executed logic  

Example effects:

- If a source column is renamed, merge logic updates automatically.  
- If a Stage dataset adds an enrichment column, Rawcore will reflect it.  

---

## 🔧 7. SQL Rendering & Dialect Abstraction
All incremental SQL uses the active SQL dialect:
```python
dialect = get_active_dialect()
```

The dialect determines:

- merge syntax (`MERGE INTO` vs. UPDATE+INSERT emulation)  
- identifier quoting  
- concat and hash functions  
- delete detection patterns  

DuckDB is the default fallback dialect to ensure consistent behavior when no active profile is set.

---

## 🔧 8. Bizcore full-source merge

Bizcore supports merge for eligible user-modeled tables. Unlike Rawcore incremental merge, the upsert source is the complete canonical logical projection; the load does not use a source incremental window. A qualified Surrogate Key takes precedence over a declared Business Key. Composite Business Keys are supported.

Optional delete detection requires an eligible authoritative projection and a valid identity contract. Arbitrary filters, joins, aggregates and unions cannot establish the completeness required for safe delete detection. Empty snapshots are rejected, as are snapshots proven to contain only default members when the source marker can be traced. These checks do not prove upstream data completeness or enforce dependent-key referential integrity.

Bizcore does not create automatic Rawcore-style history companions. A full-source merge does not imply a full refresh: matching rows are updated and new rows inserted, with deletion only under the applicable policy and contract. See [Bizcore - Business Semantics by Design](bizcore.md) and [Load SQL Architecture](load_sql_architecture.md#86-bizcore-full-source-merge) for the detailed contract, execution behavior and safeguards.

---

© 2025-2026 elevata - Technical Documentation
