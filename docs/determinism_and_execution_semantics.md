# ⚙️ Determinism & Execution Semantics

This document defines elevata’s rules for **deterministic target metadata generation, SQL generation, and execution**. It applies to controlled Target Generation Plans, standard SQL generation, and custom query logic (Query Trees).

---

## 🔧 1. Why determinism matters in elevata

elevata is built for reproducibility:

- SQL previews must match executed SQL  
- CI checks must be stable  
- the same metadata must produce the same output across runs  
- Target Generation Plans and Reviews must produce stable fingerprints  
- architecture reports must produce stable fingerprints  
- architecture execution records must preserve stable audit references  
- multi-dialect rendering must not introduce semantic drift

Determinism is therefore treated as a correctness requirement, not a “best practice”.

---

## 🔧 2. Determinism model: errors vs warnings

elevata classifies findings as:

- **ERROR (blocking):** execution is ambiguous or unsafe  
- **WARNING (advisory):** execution is valid, but quality or semantics may be degraded

The Query Builder UI surfaces this via:

- deterministic / needs ordering badges  
- error/warning counts

---

## 🔧 3. Preflight Validation Phase

elevata includes a preflight validation phase executed before any DDL or DML statements are applied.

The preflight phase guarantees that execution behavior is fully predictable.

### 🧩 Responsibilities

The preflight phase performs:

- schema introspection  
- schema evolution planning (MigrationPlan → deterministic DDL steps)  
- type drift detection  
- validation of blocking conditions  
- execution safety checks

No SQL affecting data or schema is executed before preflight completes successfully.

### 🧩 Deterministic Failure Modes

Execution may fail during preflight when:

- unsafe schema evolution is required  
- narrowing or incompatible type drift is detected  
- required dialect capabilities are missing  
- metadata inconsistencies are found

Failures always occur before execution starts.

This guarantees:

- no partially applied schema changes  
- no partial data loads  
- reproducible execution behavior.

### 🧩 Full Refresh Exception

Datasets using full refresh materialization are exempt from type drift blocking because the table is recreated during execution.

Type drift warnings may still be emitted for visibility.

---

## 🔧 4. Architecture Report Determinism

Generation reviews, architecture reports, and their approval artifacts are deterministic artifacts.

The same architecture state, scope, migration intent, and policy configuration produce the same report fingerprint.

Deterministic report artifacts include:

- Target Generation Plan fingerprint  
- Target Generation Review fingerprint  
- Generation Approval Artifact fingerprint  
- Architecture State fingerprint  
- Architecture Change Report fingerprint  
- Architecture State Comparison (`Architecture Promotion Report`) fingerprint  
- Architecture Approval Artifact fingerprint  
- Architecture Execution Record fingerprint

These fingerprints are derived from canonical JSON representations.

Approval artifact fingerprints are derived from the approval payload and review decision. They bind an approval to one exact Architecture Change Report reference.

Report JSON uses stable ordering and contains semantic architecture information:

- scope  
- architecture state fingerprints  
- dataset changes  
- column changes  
- MigrationPlan actions  
- policy decisions

The selected report scope is part of the deterministic artifact contract. For scoped reports, dataset changes, column changes, MigrationPlan actions, policy decisions and summary counts are restricted to the selected scope.

The reports do not require SQL rendering, warehouse introspection, or execution
engines.

Approval artifacts do not alter execution policy. A matching approval confirms that an Architecture Change Report was reviewed, while load execution remains protected by preflight checks, policy decisions and materialization guardrails.

Architecture Control displays the resulting review state, execution readiness, dependency mode, controlled execution output, and Architecture Execution Record.

---

## 🔧 4.1 Controlled Target Generation Determinism

Target metadata generation is governed by immutable, canonical artifacts.

The same source metadata, target metadata, schema scope, lifecycle mode and generator contract produce the same:

- ordered generation actions  
- canonical before and after state  
- effect origins and change classifications  
- source and target metadata fingerprints  
- Target Generation Plan fingerprint  
- Target Generation Review fingerprint

Planning and review are read-only. Dry-run uses the same plan contract as guarded apply.

Immediately before mutation, guarded apply rebuilds the current plan and rejects:

- source metadata drift  
- target metadata drift  
- changed generation decisions

After apply, elevata builds a residual plan. A zero-action residual plan means the metadata state converged. Existing multi-pass semantics remain visible rather than being hidden: a non-empty residual plan requires another review and guarded apply.

Generation Approval binds to one exact Review and Plan fingerprint. It cannot authorize another plan and cannot be reused as an Architecture Approval.

---

## 🔧 4.2 Environment Promotion Determinism

Environment Promotion applies the same deterministic/fingerprint discipline across separate metadata environments.

Deterministic artifacts include:

- `EnvironmentMetadataSnapshot` metadata + snapshot fingerprints  
- `ArchitectureReleaseBundle` metadata + bundle fingerprints  
- `EnvironmentPromotionPlan` plan fingerprint  
- `EnvironmentPromotionApprovalArtifact` approval fingerprint  
- `EnvironmentPromotionDeploymentPackage` package fingerprint  
- `EnvironmentPromotionRecord` record fingerprint

Core rule:

```text
same Architecture Release
+ same target Environment Metadata Snapshot
= same Environment Promotion Plan
```

Approval binds to one exact plan. The Deployment Package binds the exact Release + Plan + Approval + target environment.

Apply does not trust the earlier review indefinitely. The target state is checked again before mutation. Successful apply must produce a post-apply metadata fingerprint equal to the approved Release metadata fingerprint, and post-apply planning must converge to a plan with no mutating actions.

A later independent plan against the same Release should therefore return `no_changes` unless the target metadata has changed again.

Environment Promotion reconstruction suppresses normal modeling/generation derivation callbacks while the approved artifact is being reconstructed. This prevents transport from silently reinterpreting the immutable release through model-side generation behavior.

See [Environment Promotion](environment_promotion.md).

---

## 🔧 5. Architecture Control Execution Semantics

Architecture Control provides a constrained UI path into the same deterministic load runner.

It does not bypass:

- preflight validation  
- schema evolution policy checks  
- Architecture Guard enforcement  
- approval matching  
- dialect-owned SQL rendering

The Architecture Control UI exposes controlled execution scopes:

| Scope | Dependency behavior |
|---|---|
| All datasets | Executes all active target datasets with dependency ordering |
| Schema | Executes selected schema roots with dependency ordering |
| TargetDataset | Executes the selected TargetDataset with dependency ordering |
| TargetDataset, target-only | Executes only the selected TargetDataset |

The default execution path remains lineage-aware.

Target-only execution is restricted to TargetDataset scopes and is intended for focused iteration when upstream data is already available.

Controlled execution produces an Architecture Execution Record.

The record captures:

- execution identifier  
- operator  
- timestamps and duration  
- execution status  
- Architecture Control scope  
- dependency mode  
- report fingerprint  
- approval identifier  
- preview fingerprint  
- command invocation metadata  
- output and error tails  
- output and error line counts  
- deterministic record fingerprint

Architecture Execution Records are deterministic audit artifacts. They answer:

```text
Who executed which controlled architecture scope, under which review and dependency context, and what happened?
```

The record fingerprint is derived from the canonical JSON representation of the execution record.

Stored Architecture Execution Records remain deterministic audit artifacts when displayed through Architecture Control history, opened as detail views, downloaded as JSON, or removed by retention cleanup. History filtering and retention operate on stored record metadata and do not change the canonical record payload or its fingerprint.

---

## 🔧 6. Window functions

Some window functions are inherently nondeterministic without ordering.

Rule:

- If a window function requires ordering, an ORDER BY clause is mandatory.  
Missing ORDER BY → **ERROR**

Examples of functions requiring ORDER BY:

- ROW_NUMBER, RANK, DENSE_RANK  
- LAG, LEAD  
- FIRST_VALUE, LAST_VALUE  
- NTILE

Windowed aggregates (`SUM`, `AVG`, `MIN`, `MAX`, `COUNT`) do not require ordering when used as unordered window aggregates. When an ORDER BY is supplied, an explicit frame is required so cumulative/windowed semantics remain portable and reviewable.

`FIRST_VALUE` and `LAST_VALUE` require an explicit frame. Numeric PRECEDING/FOLLOWING offsets on RANGE frames are rejected because backend semantics are not portable.

---

## 🔧 7. Aggregation determinism

Aggregations can become nondeterministic if result ordering is undefined in the aggregation semantics.

Rule patterns:

- Ordered aggregates (e.g. STRING_AGG) require explicit ORDER BY inside the function.  
Missing ordering → **ERROR** (or strict WARNING, depending on policy)

Other aggregates (SUM, COUNT, MIN, MAX, AVG) are deterministic without ordering.

---


## 🔧 8. Portable expression determinism

Portable expressions and predicates are normalized and validated before they participate in a Logical Plan. Determinism requires explicit resolution of every semantic reference.

Rules:

- unknown column references -> **ERROR**  
- ambiguous column references -> **ERROR**  
- unsupported functions or function signatures -> **ERROR**  
- unsupported logical cast targets -> **ERROR**  
- vendor-specific functions, types, or raw SQL inside a portable contract -> **ERROR**  
- invalid runtime-value references -> **ERROR**  

Input-specific TargetColumn expressions are validated against their concrete input mapping. Query FILTER predicates are validated against the output contract of their input QueryNode.

## 🔧 9. Contract stability and collisions

The output contract must be stable and unambiguous.

Rules:

- Output column name collisions → **ERROR**  
- Missing inputs / disconnected tree → **ERROR**  
- Cycles in the Query Tree → **ERROR**

---

## 🔧 10. Dataset execution and analytical semantics

Business transformations belong in Bizcore, consumer-facing dataset shaping in Serving. Both use the deterministic dataset execution pipeline, with explicit lineage and query contracts.

The [Semantic Layer](semantic_layer.md) adds analytical metadata over Serving: Grain, Dimensions, Relationships, hierarchies, Metrics and contexts. Its validation and change evidence are metadata-native. These contracts are not executed as consumer queries by the dataset SQL pipeline, and do not establish consumer-result determinism by themselves.

---

## 🔧 11. References

- [Query Tree & Query Builder](query_builder_and_query_tree.md)    
- [Lineage Model & Logical Plan](logical_plan.md)   
- [Dialect System](dialect_system.md)

---

© 2025-2026 elevata - Technical Documentation
