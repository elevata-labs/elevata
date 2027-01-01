# 🧭 elevata Documentation Index

Welcome to the **elevata Documentation Hub** - your guide to metadata-defined, discoverable, controllable, and executable data architecture.

This documentation describes the current behavior and architecture of elevata. Release history and feature introductions are documented in the CHANGELOG.

This index gives you an overview of all major topics and how they fit together.

---

## 🗺️ Table of Contents

### 🚀 Getting Started

- [Getting Started](getting_started.md)  
  Install elevata, apply the metadata migrations, and open the UI.

- [Secure Metadata Connectivity](secure_metadata_connectivity.md)  
  Configure profiles, environment variables, secrets, peppers and secure access to source/target systems.

---

### 🧩 Metadata Model & Generation

- [Generation Logic](generation_logic.md)  
  How metadata is transformed into TargetDataset structures, SQL Logical Plans and final SQL. Includes dataset types, multi-source contracts, generated TargetDataset lifecycle, dependencies and generation rules.

- [Metadata Naming Guidance](metadata_naming_guidance.md)  
  Deterministic, project-specific naming assistance for TargetColumn modeling based on existing mappings.

- [Incremental Load Architecture](incremental_load.md)  
  Incremental patterns, MERGE semantics, deletion handling, and how elevata models change propagation.

- [Load SQL Architecture](load_sql_architecture.md)  
  How elevata transforms lineage and metadata into executable SQL through the logical plan, renderer, and dialect adapters - covering native RAW transports, full loads, merge operations, and delete detection.

- [Historization Architecture](historization_architecture.md)  
  Complete SCD Type 2 historization model: versioning, change detection, deletion, surrogate keys, lineage-based attribute mapping, and SQL generation.

- [Schema Evolution](schema_evolution.md)  
  Schema evolution is metadata-driven, deterministic, and lineage-safe. Structural changes are never inferred implicitly from SQL but are always derived from explicit metadata changes.

---

### 🎨 SQL Rendering & Dialects

- [SQL Rendering Conventions](sql_rendering_conventions.md)  
  General rules for how SQL is formatted and rendered (identifiers, literals, ordering, readability).

- [Dialect System](dialect_system.md)  
  Overview of the dialect abstraction, the dialect registry, and how BigQuery, Databricks, DuckDB, Fabric Warehouse, MSSQL, Postgres and Snowflake are implemented.

- [Target Backends](target_backends.md)  
  Which engines are supported and how they fit into a Lakehouse or Warehouse architecture.

---

### 🛡️ Control & Promotion

- [Environment Promotion](environment_promotion.md)  
  Controlled cross-environment metadata deployment through immutable Releases, deterministic Promotion Plans, exact Promotion Approval, Deployment Packages, authenticated target runners, live drift guards and remote convergence history.

- [Controlled Target Generation](controlled_target_generation.md)  
  How Source-to-Target metadata changes are planned, reviewed, approved where required, drift-guarded and applied inside one metadata environment.

- [Architecture Control Plane](architecture_control_plane.md)  
  How generated metadata becomes reviewable physical architecture intent, approvals, immutable execution contracts and audit evidence inside one environment.

---

### ▶️ Execution & Observability

- [Load Execution & Orchestration Architecture](load_execution_architecture.md)  
  How elevata executes load plans through dependency graphs, Execution Impact, immutable Run Plans, Planned Architecture State, structured outcomes, finalization, retries and observability.

- [Architecture Catalog](architecture_catalog.md)  
  End-to-end read-only discovery layer from Source Systems through Target Datasets to Data Products, including Source Readiness, Portfolio, Maps, Insights, lineage, contracts and execution evidence references.

- [Architecture Catalog Source Systems](architecture_catalog_source_systems.md)  
  Grouped source landscape with deterministic Source Ingestion Readiness, ingestion posture, RAW landing intent and SourceDataset-to-RAW handoffs.

- [Architecture Catalog Portfolio](architecture_catalog_portfolio.md)  
  Executive architecture posture lens across Source ingestion readiness, Data Product readiness, ownership, contracts, health, review state, execution evidence and layer distribution.

- [Architecture Catalog Data Products](architecture_catalog_data_products.md)  
  Consumer-readiness perspective for serving-layer datasets, derived from ownership, health, lineage, contracts, review state and execution evidence.

- [Reference Integrity](reference_integrity.md)  
  Read-only, on-demand review of modeled outgoing references against loaded target data, plus controlled default member, inferred member, Default Member Fallback and reference-parent execution readiness behavior during load execution.

---

### 💡 Concepts

- [Architecture Overview](architecture_overview.md)  
  High-level view of elevata’s architecture: source integration, metadata, lineage, controlled native execution and analytical consumption.

- [Query Builder & Query Tree](query_builder_and_query_tree.md)  
  Reference for visual Query Structure authoring, position-aware graph mutations, FILTER, AGGREGATE, UNION reconciliation, WINDOW, query contracts, join-aware inputs, and the boundary between relational query shape and Expressions.

- [Determinism & Execution Semantics](determinism_and_execution_semantics.md)  
  Rules and guarantees for deterministic SQL generation, including ORDER BY requirements, window functions, aggregation semantics and error vs warning classification.

- [Lineage Model & Logical Plan](logical_plan.md)  
  How datasets depend on each other, how lineage is represented, and how the Logical Plan encodes queries.

- [Expression DSL & AST](expression_dsl_and_ast.md)  
  Portable Expression and predicate contracts, generated Expression DSL, the shared AST, fail-closed reference resolution, and dialect-owned rendering.

- [Hashing Architecture](hashing_architecture.md)  
  Surrogate key and foreign key hashing: deterministic rules, cross-dialect SHA-256, null handling and pepper strategy.

- [SQL Preview & Rendering Pipeline](sql_preview_pipeline.md)  
  How the UI builds previews from metadata, Logical Plan and dialect selection (HTMX-based).

- [Bizcore - Business Semantics Layer](bizcore.md)  
  Bizcore implements business rules and calculations as executable dataset metadata.

- [Semantic Layer & Catalog](semantic_layer.md)  
  Analytical Models, Dimensions, Relationships, Calendars, Metrics and evaluation contexts over Serving, including optional Consumer Keys, the canonical Consumer Contract, read-only API and selective native TMDL export.

- [Semantic Evaluation Contract](semantic_evaluation_contract.md)  
  Required consumer interpretation of Metrics, contexts, missing values and supported aggregation combinations.

- [Grain and Identity Contracts](grain_and_identity.md)  
  Structured observation levels, Grain Analyzer, key adoption and generated Bizcore keys.

- [Metadata Health Check](health_check.md)  
  Built-in checks for incomplete or inconsistent metadata, and how to interpret them.

---

### 🌐 Source Integration

- [Source Backends](source_backends.md)  
  Overview of supported source systems, file and REST configuration contracts, and how Source Ingestion Readiness evaluates those contracts.

- [Source Metadata Import Review](source_metadata_import_review.md)  
  Deterministic import outcome review for SourceDataset and SourceSystem metadata imports, including created, changed, unchanged, removed and review-needed signals.

- [Source Ingestion Configuration](source_backends.md#5-file-based-sources-raw-ingestion)  
  (Manual: `ingestion_config` for Files / REST)

---

### ✅ Testing & Quality

- [Test Setup & Guidelines](tests.md)  
  How the core test suite is structured, how to add tests for new features, and how to reason about coverage.

---

## ♟️ Strategy & Architecture

- [elevata Platform Strategy](strategy/elevata_platform_strategy.md)  
  Conceptual overview of elevata’s metadata-native execution and business semantics.

---

### 📦 Project

- [Main Project README](readme_ref.md)  
  The top-level README from the Git repository (architecture, goals, roadmap).

- [Changelog](changelog_ref.md)  
  Release history

---

## 🧭 Where to start?

If you are new to elevata, a good reading path is:

1. [Getting Started](getting_started.md)  
2. [Architecture Overview](architecture_overview.md)  
3. [Generation Logic](generation_logic.md)  
4. [Controlled Target Generation](controlled_target_generation.md)  
5. [Environment Promotion](environment_promotion.md)  
6. [Architecture Control Plane](architecture_control_plane.md)  
7. [Dialect System](dialect_system.md)  
8. [Hashing Architecture](hashing_architecture.md)  

This will give you a mental model for how metadata flows through the platform and becomes executable SQL.

---

## 🧭 Advanced Reading Path: Semantic Modeling & Query Logic

If you want to understand how elevata models advanced business logic while remaining metadata-native and deterministic, continue with:

1. [Bizcore - Business Semantics Layer](bizcore.md)  
2. [Grain and Identity Contracts](grain_and_identity.md)  
3. [Semantic Layer & Catalog](semantic_layer.md)  
4. [Semantic Evaluation Contract](semantic_evaluation_contract.md)  
5. [Query Builder & Query Tree](query_builder_and_query_tree.md)  
6. [Determinism & Execution Semantics](determinism_and_execution_semantics.md)  
7. [Architecture Control Plane](architecture_control_plane.md)  
8. [Lineage Model & Logical Plan](logical_plan.md)  
9. [SQL Preview & Rendering Pipeline](sql_preview_pipeline.md)  

---

### 🧡 About

elevata is an open-source Architecture Runtime for modern data platforms – turning metadata into explicit, discoverable, controllable, executable, auditable, and deterministic data architecture.

From source integration through transformation and business logic to analytical semantics and native consumption.

**From Source to Insight. Driven by Metadata.**

> Built for data architects, engineers, analytics engineers, and platform teams.
> **elevata: architecture made explicit through metadata.**

---

👩‍💻 **Created and maintained by [Ilona Tag](https://www.linkedin.com/in/ilona-tag-a96ab1124) – Founder of elevata® and Independent Data Platform Architect**

elevata is an independent open-source project and a concrete implementation of metadata-defined, platform-independent, governed, deterministic, and executable data architecture.

Professional services for Data Platform Architecture, Architecture Control, elevata adoption, and Enablement are available separately. See [ilonatag.de](https://ilonatag.de).

---

_Last updated: 2027-01-01_

© 2025-2027 elevata - Technical Documentation  
Built with purpose. Rendered with precision. 🪶
