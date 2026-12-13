# ⚙️ Generation Logic

This document describes how elevata transforms *metadata* into a structured, dialect-neutral **Logical Plan** and then into optimized SQL through the Expression AST and dialect adapters.

---

## 🔧 1. Overview

elevata follows a simple principle:

> **Metadata-in → SQL-out**

The generator inspects datasets, columns, lineage, relationships, and configuration to derive target metadata and produce a stable, deterministic SQL Logical Plan. Target metadata mutation is controlled separately through an immutable Target Generation Plan before SQL planning and rendering.

Pipeline:

```
Metadata → Logical Plan → Expression AST → Dialect Rendering → SQL
```


### 🧩 1.1 Controlled Target Metadata Generation

The existing generator semantics are projected into a read-only **Target Generation Plan** before metadata is changed. The plan records exact dataset, column and input actions together with source and target fingerprints.

```text
Source Metadata
  ↓
Target Generation Plan
  ↓
Source-to-Target Generation Review
  ↓
Generation Approval, when required
  ↓
Guarded Target Metadata Apply
  ↓
Target Metadata
  ↓
SQL Logical Plan and Dialect Rendering
```

A Target Generation Plan is not a SQL Logical Plan:

- **Target Generation Plan** - describes how TargetDataset and TargetColumn metadata will change  
- **SQL Logical Plan** - describes the vendor-neutral query structure rendered after target metadata exists

Planning is read-only. Guarded apply validates the current source metadata, target metadata and generation decisions against the reviewed plan before consuming it.

The primary user workflow lives in Architecture Control. The CLI remains available for debugging, CI and explicit automation. See [Controlled Target Generation](controlled_target_generation.md).

---

## 🔧 2. Target Schema Layers & Generation Rules

The generation logic depends heavily on the TargetSchema layer in which a TargetDataset resides.

In elevata, `raw`, `stage`, `rawcore`, `bizcore`, and `serving` are logical architecture layers represented by TargetSchema metadata.  
TargetDatasets inherit default behavior from their TargetSchema, such as materialization, historization, incremental strategy, surrogate-key policy, and governance defaults.

Dataset-level settings may override or refine this behavior, but the architectural intent is defined by the layer.

### 🧩 2.1 RAW layer
- Direct mapping from source fields  
- Column expressions are simple column references  
- No surrogate keys or transformations

### 🧩 2.2 STAGE layer
STAGE datasets unify multiple upstream sources:

#### 🔎 Identity Mode
Used when the upstream provides a `source_identity_id`.

- No ranking logic  
- Multi-source is handled via `UNION ALL`  
- Each branch injects a literal identity ID

#### 🔎 Non-Identity Mode
Used when multiple upstream sources require conflict resolution.

- All branches are UNIONed  
- Wrapped into a subquery  
- A `ROW_NUMBER() OVER (...)` window assigns a rank  
- Only rows with rank = 1 are selected

#### 🔎 Multi-Source UNION Nullability

The generated STAGE column contract is derived from every participating UNION branch:

- a column missing from any branch is nullable  
- a column nullable in any branch is nullable  
- only a column present and non-nullable in every branch remains non-nullable  
- synthetic generated columns such as `source_identity_id` keep their explicit contract

This prevents the representative source from incorrectly imposing a stricter physical constraint on the complete multi-source output.

### 🧩 2.3 CORE / BUSINESS layers
- Surrogate keys are generated from BK columns  
- Foreign keys reference parent surrogate key structure  
- Expression AST builds deterministic hashing expressions

### 🧩 2.4 RAWCORE layer & HISTORY datasets (HIST)

#### 🔎 RAWCORE:
- historizable architecture layer and source for *_hist datasets.  
- `historize=True` on a Rawcore base dataset controls whether a `_hist` dataset is generated.  
- `TargetSchema.default_historize` is a creation default only; after dataset creation, `TargetDataset.historize` is authoritative.

#### 🔎 HISTORY (*_hist):
- lives in the same TargetSchema layer as rawcore.  
- naming: `<rawcore_name>_hist`.  
- generated automatically and fully system-managed.  
- schema structure:  
    - `<rawcore_name>_hist_key` (history SK),  
    - 1:1 copy of rawcore columns (including rawcore SK),  
    - version_started_at, version_ended_at, version_state, load_run_id.  
- linkage:  
    - dataset-level via lineage_key (rename-safe),
    - column-level via TargetColumnInput from rawcore → hist.

#### 🔎 Execution Semantics

History datasets generate fully executable SCD Type 2 SQL.

The historization pipeline is rendered via the active SqlDialect and includes:

- closing changed versions (UPDATE)  
- closing deleted versions (UPDATE)  
- inserting new changed versions (INSERT..SELECT)  
- inserting first versions for new business keys (INSERT..SELECT)

History SQL is execution-ready.

---

## 🔧 3. Column Expression Generation

Each target column is associated with a **Column Mapping** and an expression. Expressions are built using the **Expression DSL** and then parsed into the **Expression AST**.

Example DSL:
```text
HASH256(
  CONCAT_WS('|',
    CONCAT('productid', '~', COALESCE({expr:productid}, 'null_replaced')),
    {runtime:pepper}
  )
)
```

The builder never writes SQL directly.

---

## 🔧 4. Business Keys & Surrogate Keys

For curated Bizcore and Serving datasets, explicit key roles, key adoption and optional generated Bizcore Surrogate Keys are described in [Grain and Identity Contracts](grain_and_identity.md). The following hashing rules describe the underlying generated key mechanism.

### 🧩 4.1 Business Keys (BK)
- Defined in metadata per dataset  
- For generated layers, derived from integrated source columns marked as natural/business key components; a physical source PK constraint is not required  
- Sorted lexicographically for deterministic ordering  
- Used as inputs to surrogate key expressions

Metadata generation can precede key definition. A RAWCORE dataset requiring deterministic surrogate keys cannot execute without a complete declared identity and usable key expression. Until then its generated key column has no surrogate expression. See [Controlled Target Generation](controlled_target_generation.md).

### 🧩 4.2 Surrogate Key Expression
Surrogate keys use a fully dialect-agnostic hashing pattern:

- Each BK yields a *pair expression*: `CONCAT(name, '~', COALESCE(value, 'null_replaced'))`  
- All pairs joined via `CONCAT_WS('|', ...)`  
- Symbolic `{runtime:pepper}` appended as the last portable component and resolved when parsed for runtime SQL rendering  
- Entire structure wrapped in `HASH256()`  

The resulting Expression AST is rendered differently depending on the dialect.

---

### 🧩 4.3 Portable Generated Identity

Generated TargetDataset identity must remain stable when metadata is moved to another metadata database.

Generated dataset lineage therefore uses deterministic logical inputs rather than local database PKs:

```text
generated:<schema-short-name>:<sha256>
```

Reference-derived FK lineage is likewise derived from portable TargetDatasetReference identity. This keeps generated dataset/FK metadata comparable across DEV, TEST and PROD.

---

## 🔧 5. Foreign Keys

Foreign keys reuse the exact same hashing structure as the parent surrogate key, but with child column references.

Process:

1. Inspect parent BK columns  
2. Build pair expressions with child columns  
3. Build ordered AST structure  
4. Wrap in `Hash256Expr`  

This guarantees SK/FK parity across dialects.

### 🧩 Foreign Key Rename Safety

Foreign key columns are system-managed and bound to their originating TargetDatasetReference via a stable internal lineage key.

This ensures that:

- renaming a parent or child dataset automatically renames the FK column  
- existing FK columns are reused instead of duplicated  
- multiple references per child dataset are handled safely

Physical FK column renames are emitted via schema evolution (MigrationPlan-driven) using `RENAME COLUMN`, preserving data and lineage.

---

## 🔧 6. Expression AST

All expressions use a vendor-neutral AST:

- `ColumnRef`  
- `Literal`  
- `ExprRef`  
- `ConcatExpr`  
- `ConcatWsExpr`  
- `CoalesceExpr`  
- `WindowFunctionExpr`  
- `Hash256Expr`  

The AST is consumed by the dialect renderer, which decides on actual SQL syntax.

---

## 🔧 7. Logical Plan Construction

Logical Plans represent SQL structures without dialect specifics.

Main node types:

- `LogicalSelect`  
- `LogicalUnion`  
- `SubquerySource`  

Examples:

### 🧩 Single-source STAGE
```
LogicalSelect(
  from_=source,
  select_list=[...]
)
```

### 🧩 Multi-source STAGE (identity mode)
```
LogicalSelect(
  from_=LogicalUnion([branch1, branch2])
)
```

### 🧩 Multi-source STAGE (non-identity mode)
```
LogicalSelect(
  from_=SubquerySource(
    select=LogicalSelect(
      from_=LogicalUnion(...),
      select_list=[..., WindowFunctionExpr(...)]
    ),
    alias="ranked"
  ),
  where=rank == 1
)
```

---

## 🔧 8. Dialect Rendering

After Logical Plan + AST construction, SQL is produced by:

```
dialect.render_select(logical_select)
```

Dialect responsibilities:

- identifier quoting  
- literal rendering  
- hashing syntax  
- function names  
- window functions  
- formatting  

The Logical Plan and AST guarantee correctness; the dialect guarantees syntactic validity.

---

## 🔧 8.5 Schema Evolution & Renames (MigrationPlan)

elevata supports safe schema evolution driven by metadata:

- `TargetDataset.former_names` tracks previous physical table names  
  → schema evolution emits `RENAME TABLE` when the new table name is missing but a former name exists.

- `TargetColumn.former_names` tracks previous physical column names  
  → schema evolution emits `RENAME COLUMN` when the desired column is missing but a former name exists.

- For historization tables (`*_hist`), schema sync is derived from the corresponding base dataset.  
  Column renames are therefore expected to be reflected in the hist metadata as well, so schema evolution can rename instead of adding duplicate columns.

Schema evolution never provisions missing tables. Provisioning is handled by the load runner via `ensure_target_table(...)` before executing DML.

---

## 🔧 9. Generated Target Lifecycle

Complete schema-level target generation reconciles generator-owned TargetDatasets with the current eligible source scope.

When a previously generated dataset is no longer produced:

- the TargetDataset metadata is retained  
- `active` is set to `False`  
- `retired_at` is recorded  
- the physical target object is not dropped automatically  
- the inactive dataset is excluded from manifests, Execution Impact, Execution Preview, and Run Plans

Only system-managed datasets with generator-owned lineage keys participate in this reconciliation. Targeted generation keeps lifecycle reconciliation disabled so a partial source selection cannot retire unrelated targets.

When the source scope becomes eligible again, the existing TargetDataset is reactivated in place and `retired_at` is cleared. This preserves stable identifiers, lineage, and audit continuity.

Architecture Control represents retirement atomically:

```text
DATASET_REMOVED
  ↓
RETIRE_DATASET
  ↓
METADATA_ONLY
```

The structured generation apply result distinguishes processing volume from actual lifecycle changes. CLI summaries report processed dataset and column counts separately from retired and reactivated dataset counts:

```text
Total: 25 target datasets processed and 168 target columns processed;
0 target datasets retired and 0 reactivated.
```

`processed` means that generation evaluated and synchronized the object. It does not claim that every existing object changed.

---

## 🔧 10. Deterministic Generation

elevata enforces determinism:

- Sorted BK pairs  
- Stable column ordering  
- Consistent naming of technical fields (e.g. `__src_rank_ord`)  
- Identical AST for SK/FK  

This ensures:

- reproducible SQL  
- stable diffs  
- predictable behavior across dialects

---

## 🔧 11. Bizcore Generation Semantics

Bizcore datasets follow the **same generation pipeline** as datasets in the Raw, Stage, Rawcore, and Serving layers.

There is no special-case SQL generation for Bizcore.

Key properties:

- Bizcore datasets are planned via the same Logical Plan builder  
- Expressions, joins, and calculations are compiled identically  
- Execution semantics (ordering, retries, blocking) are unchanged  
- Lineage is preserved across Core → Bizcore boundaries

This ensures that business semantics are:

- deterministic  
- testable  
- explainable  
- warehouse-native

Bizcore implements executable business semantics as metadata. The separate [Semantic Layer](semantic_layer.md) defines analytical contracts over published Serving datasets.

---

## 🔧 12. Summary

The generation logic is the heart of elevata:

- metadata describes the transformation  
- Logical Plan formalizes the operation  
- Expression AST encodes column semantics  
- Dialect renders valid SQL  
- Deterministic generation of historization datasets from Rawcore-layer metadata

This architecture supports multiple SQL backends without changing metadata or Logical Plans.

---

## 🔧 13. Default Generation vs Explicit Query Logic

elevata uses one Logical Plan and dialect-rendering pipeline for both standard generation and explicit semantic query logic.

### 🧩 Default Generation

SQL is derived from:

- dataset inputs and joins  
- TargetColumns and column-level lineage  
- portable calculated expressions  
- generated key expressions  
- metadata rules and execution semantics  

No explicit Query Tree is required.

### 🧩 Explicit Query Logic (Query Tree)

`bizcore` and `serving` datasets can define a Query Tree whose Base select uses the normal dataset definition. Typed FILTER, AGGREGATE, UNION, and WINDOW nodes then define additional relational structure.

Portable expressions describe calculated values. Portable predicates describe row-selection conditions. The Query Tree describes relational shape. These semantics compile into the same vendor-neutral Logical Plan used by standard generation.

The output contract of the effective query head is the physical materialization contract for the dataset. Authored TargetColumns remain metadata inputs and are not destructively removed when a Query Tree temporarily exposes a smaller output.

This keeps advanced transformation logic explicit, deterministic, and platform-neutral.

---

© 2025-2026 elevata - Technical Documentation
