# ⚙️ Grain and Identity Contracts

## 🔧 1. Distinct responsibilities

Grain describes the business observation level of a dataset (for example one Order Line). Business Keys identify business entities or observations. Surrogate Keys provide an alternative technical identity. These contracts are related but not interchangeable: a key is evidence for a Grain suggestion, not automatic confirmation of the analytical meaning.

## 🔧 2. Structured Grain

A Grain Contract contains an observation-level name, optional description, selected TargetColumn components, status and provenance. Status is Undefined, Suggested, Confirmed or Needs Review; provenance is Manual, Inherited, Derived or Migrated Note. A migrated free-text note is not a confirmed Grain. Grain is optional for ordinary dataset execution; a Semantic Model requires a confirmed Fact Grain.

The Grain Analyzer is read-only. It examines the actual dataset and query structure and provides evidence and explanations rather than silently confirming business semantics.

- A final AGGREGATE can provide structural evidence from its output group keys.  
- UNION and potentially grain-changing joins can make the result ambiguous.  
- A valid unchanged upstream Grain can provide an inheritance suggestion when the lineage establishes the corresponding output components.  
- Active Business Key columns can provide a suggestion when no stronger evidence is available.  
- Inactive Grain components invalidate the existing contract; DISTINCT alone does not establish a different observation level.

Filtering and window calculations need not change the declared observation level. The complete input and output contracts still matter. Declared cardinalities and direct output lineage are evidence, not data profiling or a guarantee of physical uniqueness. Review and confirm the suggested components in the Grain editor before semantic use.

## 🔧 3. Business and Surrogate Keys in curated datasets

Bizcore and Serving support declared key roles on their published columns. A key-adoption proposal identifies complete upstream Business Key and Surrogate Key groups through unchanged direct lineage and identity-preserving relationships. It does not overwrite existing key definitions. Aggregate or UNION transformations require an explicit key definition rather than automatic adoption.

An adopted Surrogate Key retains the upstream identity. A generated Bizcore Surrogate Key is an optional system-managed column derived from the declared Business Key using the canonical deterministic hash expression. It requires an active Bizcore dataset, enabled schema policy, an existing active Business Key and an available output name. The renderer adds the generated key over the completed logical query output; it does not rewrite the authored query graph. Business Key components must be available in the final output.

Key changes are subject to dependency and output-contract protection. Generated keys are reconciled with their Business Key definitions rather than silently retaining an obsolete identity. A generated key is not a database sequence and does not prove that the declared Business Key is unique in the data.

## 🔧 4. Relationship to execution

A qualified Surrogate Key or declared Business Key provides identity for supported Bizcore full-source merge. Delete detection has its own stronger completeness contract; a key or confirmed Grain alone cannot establish delete safety. See [Load SQL Architecture](load_sql_architecture.md).

Semantic Dimensions independently declare their analytical key and Models bind to a confirmed Fact Grain. These metadata contracts are carried through architecture state and portable release definitions. See [Semantic Layer & Catalog](semantic_layer.md) and [Environment Promotion](environment_promotion.md).

---

© 2025-2026 elevata - Technical Documentation
